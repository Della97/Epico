//! Event envelope abstraction.
//!
//! The transport moves opaque bytes. This module is the stage-boundary adapter:
//! it decodes those bytes into Wasmtime component values before `process-event`
//! and encodes the returned event back into bytes after the call.
//!
//! Two wire formats:
//!   * JSON — the compatible default. Self-describing, debuggable with `jq`,
//!     accepted from any external producer at the ingress.
//!   * Binary (v1) — a compact little-endian row codec for interior hops.
//!     Decode is format-SNIFFED (magic byte), so mixed pipelines work without
//!     coordination: the loadgen keeps emitting JSON, the first stage decodes
//!     JSON and (with `EPICO_BINARY_EDGES=1`) encodes binary out, downstream
//!     stages and the collector sniff binary. EOS uses the separate framed
//!     transport-control namespace defined by `epico-wire` and never enters
//!     application-envelope decoding.
//!
//! Binary layout (all integers/floats little-endian):
//!   [0]   u8  magic   = 0xEB
//!   [1]   u8  version = 0x01
//!   [2]   u8  flags        (bit0 is legacy/reserved; not EOS control)
//!   [3]   u8  bench bitmap (bit0 = ts_wall, bit1 = ts, bit2 = seq)
//!   ...   [f64 ts_wall] [f64 ts] [u64 seq]  — present per bitmap
//!   u16 hop_count, then per hop:
//!         u8 name_len, name bytes, f64 enter, f64 exit
//!   u16 field_count, then per field:
//!         u8 kind (FieldKind tag), u8 present (0|1),
//!         u8 name_len, name bytes (JSON/snake_case name),
//!         payload if present:
//!           string: u16 len + utf8 | f64/u64/s64: 8B | f32/u32/s32: 4B | bool: 1B

use anyhow::{bail, Result};
use bytes::Bytes;
use wasmtime::component::{Type, Val};

// The binary wire format lives in the shared `epico-wire` crate so the loadgen
// can emit the identical layout without depending on `master`. We re-use its
// constants, the `Scalar` type (aliased to the historical `BinScalar` name),
// the header/field writers, and the reader/decoder here.
use epico_wire::{self as wire, Scalar as BinScalar};
pub(crate) use epico_wire::is_binary;

use crate::conversion::{
    bench_val_to_json, json_to_bench_val, json_to_record_val, record_val_to_json, FieldKind,
    RecordField,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnvelopeFormat {
    Json,
    Binary,
}

impl EnvelopeFormat {
    pub(crate) fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "" | "json" => Ok(Self::Json),
            "binary" | "epico-binary" => Ok(Self::Binary),
            other => bail!("unknown event_format {other:?}; expected `json` or `binary`"),
        }
    }
}

/// Telemetry-only header view decoded directly from binary or JSON events
/// without allocating a `serde_json::Value` map on the binary hot path.
pub(crate) struct TelemetryEvent {
    pub ts_wall: Option<f64>,
    pub seq: Option<u64>,
    pub hops: Vec<(String, f64, f64)>,
}

pub(crate) fn decode_telemetry_event(bytes: &[u8]) -> Option<TelemetryEvent> {
    if is_binary(bytes) {
        let h = wire::decode_header_only(bytes).ok()?;
        return Some(TelemetryEvent {
            ts_wall: h.ts_wall,
            seq: h.seq,
            hops: h.hops,
        });
    }
    let ev: serde_json::Value = serde_json::from_slice(bytes).ok()?;
    let ts_wall = ev.get("bench_ts_wall").and_then(|v| v.as_f64());
    let seq = ev.get("bench_seq").and_then(|v| v.as_u64());
    let mut hops = Vec::new();
    if let Some(arr) = ev.get("bench_hops").and_then(|v| v.as_array()) {
        hops.reserve(arr.len().min(64));
        for hop in arr.iter().take(64) {
            if let Some(a) = hop.as_array() {
                if a.len() >= 3 {
                    if let (Some(n), Some(e), Some(x)) =
                        (a[0].as_str(), a[1].as_f64(), a[2].as_f64())
                    {
                        hops.push((n.to_string(), e, x));
                    }
                }
            }
        }
    }
    Some(TelemetryEvent { ts_wall, seq, hops })
}

pub enum EventEnvelope {
    Json(JsonEnvelope),
    Binary(BinaryEnvelope),
}

impl EventEnvelope {
    /// Decode is format-sniffed: the declared `format` is only a fallback for
    /// payloads without the binary magic (i.e. everything JSON today). This
    /// lets the first stage of a binary-edges pipeline accept JSON from the
    /// loadgen with zero configuration.
    pub(crate) fn decode(_format: EnvelopeFormat, bytes: Bytes) -> Result<Self> {
        if is_binary(bytes.as_ref()) {
            Ok(Self::Binary(BinaryEnvelope::decode(bytes)?))
        } else {
            Ok(Self::Json(JsonEnvelope::decode(bytes)?))
        }
    }

    pub(crate) fn input_val(&self, fields: &[RecordField], record_type: &Type) -> Result<Val> {
        match self {
            Self::Json(j) => j.input_val(fields, record_type),
            Self::Binary(b) => b.input_val(fields),
        }
    }

    pub(crate) fn bench_val(&self, bench_type: &Type) -> Result<Val> {
        match self {
            Self::Json(j) => j.bench_val(bench_type),
            Self::Binary(b) => Ok(b.bench_val(bench_type)),
        }
    }

    /// Routing/shard key hash of the INPUT event, header-only. JSON events
    /// carry none (interior edges default to binary; the first binary encode
    /// is where a key would be computed once key-affine routing lands).
    pub(crate) fn key_hash(&self) -> Option<u64> {
        match self {
            Self::Json(_) => None,
            Self::Binary(b) => b.key_hash,
        }
    }

    /// Encode the post-call event. `out` selects the wire format of the
    /// OUTGOING bytes independently of the input format, so a JSON-in
    /// stage can emit binary (first stage of a binary-edges pipeline) and
    /// vice versa.
    pub(crate) fn encode_output(
        &self,
        event_val: &Val,
        output_fields: &[RecordField],
        bench_val: &Val,
        stage_name: &str,
        enter_ts: f64,
        exit_ts: f64,
        out: EnvelopeFormat,
    ) -> Result<Bytes> {
        self.encode_output_hops(
            event_val,
            output_fields,
            bench_val,
            &[(stage_name, enter_ts, exit_ts)],
            out,
        )
    }

    /// Multi-hop encode: append N hops in one shot instead of one.
    ///
    /// A fused physical stage runs several logical stages back to back in one
    /// worker (M2 host-level fusion), so it emits ONE encoded event carrying one
    /// hop per half. Each half stays individually attributable in
    /// `per_stage_latency_ms` — which is what makes informed scission possible —
    /// while the contracted edge's `inter_stage` gap collapses to ~0 because the
    /// two hops are adjacent with no transport between them.
    pub(crate) fn encode_output_hops(
        &self,
        event_val: &Val,
        output_fields: &[RecordField],
        bench_val: &Val,
        new_hops: &[wire::Hop<'_>],
        out: EnvelopeFormat,
    ) -> Result<Bytes> {
        match out {
            EnvelopeFormat::Json => {
                let bench_json = match self {
                    Self::Json(j) => bench_val_to_json(bench_val, &j.value, new_hops),
                    Self::Binary(b) => b.bench_json_with_hops(new_hops),
                };
                let out_json = record_val_to_json(event_val, output_fields)?;
                let mut final_obj = match out_json {
                    serde_json::Value::Object(m) => m,
                    _ => serde_json::Map::new(),
                };
                if let serde_json::Value::Object(bm) = bench_json {
                    for (k, v) in bm {
                        final_obj.insert(k, v);
                    }
                }
                Ok(Bytes::from(serde_json::to_vec(
                    &serde_json::Value::Object(final_obj),
                )?))
            }
            EnvelopeFormat::Binary => {
                let (ts_wall, ts, seq, hops) = self.bench_parts();
                write_binary(
                    ts_wall,
                    ts,
                    seq,
                    self.key_hash(),
                    &hops,
                    new_hops,
                    Some((event_val, output_fields)),
                )
            }
        }
    }

    /// Bench metadata of the INPUT event, format-independent:
    /// (ts_wall, ts, seq, hops).
    fn bench_parts(&self) -> (Option<f64>, Option<f64>, Option<u64>, Vec<(String, f64, f64)>) {
        match self {
            Self::Json(j) => {
                let v = &j.value;
                let hops = v
                    .get("bench_hops")
                    .and_then(|h| h.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|hop| {
                                let a = hop.as_array()?;
                                Some((
                                    a.first()?.as_str()?.to_string(),
                                    a.get(1)?.as_f64()?,
                                    a.get(2)?.as_f64()?,
                                ))
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                (
                    v.get("bench_ts_wall").and_then(|x| x.as_f64()),
                    v.get("bench_ts").and_then(|x| x.as_f64()),
                    v.get("bench_seq").and_then(|x| x.as_u64()),
                    hops,
                )
            }
            Self::Binary(b) => (b.ts_wall, b.ts, b.seq, b.hops.clone()),
        }
    }

    /// Identity re-encode for the native-bypass experiment
    /// (`EPICO_NATIVE_STAGE=serde`): re-serialize the original event
    /// unchanged except for the appended bench hop, in the SAME format it
    /// arrived in. Replays the full envelope cost with zero Val construction
    /// and zero wasm involvement, isolating the serde share of service time.
    pub(crate) fn encode_identity(
        &self,
        stage_name: &str,
        enter_ts: f64,
        exit_ts: f64,
    ) -> Result<Bytes> {
        match self {
            Self::Json(j) => {
                let mut obj = j.value.clone();
                if let serde_json::Value::Object(ref mut map) = obj {
                    let mut hops = map
                        .get("bench_hops")
                        .and_then(|v| v.as_array())
                        .cloned()
                        .unwrap_or_default();
                    hops.push(serde_json::json!([stage_name, enter_ts, exit_ts]));
                    map.insert("bench_hops".to_string(), serde_json::Value::Array(hops));
                }
                Ok(Bytes::from(serde_json::to_vec(&obj)?))
            }
            Self::Binary(b) => write_binary_raw_fields(
                b.ts_wall,
                b.ts,
                b.seq,
                b.key_hash,
                &b.hops,
                &[(stage_name, enter_ts, exit_ts)],
                &b.fields,
            ),
        }
    }
}

// ── JSON envelope ─────────────────────────────────────────────────────────────

pub struct JsonEnvelope {
    value: serde_json::Value,
}

impl JsonEnvelope {
    fn decode(bytes: Bytes) -> Result<Self> {
        let value = serde_json::from_slice(bytes.as_ref())?;
        validate_json_bench_metadata(&value)?;
        Ok(Self { value })
    }

    fn input_val(&self, fields: &[RecordField], record_type: &Type) -> Result<Val> {
        json_to_record_val(&self.value, fields, record_type)
    }

    fn bench_val(&self, bench_type: &Type) -> Result<Val> {
        json_to_bench_val(&self.value, bench_type)
    }
}

fn validate_json_bench_metadata(value: &serde_json::Value) -> Result<()> {
    let object = value
        .as_object()
        .ok_or_else(|| anyhow::anyhow!("event envelope must be a JSON object"))?;
    strict_optional_f64(value, "bench_ts_wall")?;
    strict_optional_f64(value, "bench_ts")?;
    strict_optional_u64(value, "bench_seq")?;

    let Some(hops) = object.get("bench_hops") else {
        return Ok(());
    };
    if hops.is_null() {
        return Ok(());
    }
    let hops = hops
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("field \"bench_hops\": expected array, got {hops}"))?;
    if hops.len() > usize::from(u16::MAX) {
        bail!("field \"bench_hops\": count exceeds {}", u16::MAX);
    }
    for (index, hop) in hops.iter().enumerate() {
        let hop = hop.as_array().ok_or_else(|| {
            anyhow::anyhow!("field \"bench_hops\"[{index}]: expected [stage, enter, exit]")
        })?;
        if hop.len() != 3 {
            bail!(
                "field \"bench_hops\"[{index}]: expected exactly 3 elements, got {}",
                hop.len()
            );
        }
        let stage = hop[0].as_str().ok_or_else(|| {
            anyhow::anyhow!("field \"bench_hops\"[{index}][0]: expected string")
        })?;
        if stage.len() > usize::from(u8::MAX) {
            bail!(
                "field \"bench_hops\"[{index}][0]: UTF-8 name length exceeds {} bytes",
                u8::MAX
            );
        }
        for (position, label) in [(1, "enter"), (2, "exit")] {
            let timestamp = hop[position].as_f64().ok_or_else(|| {
                anyhow::anyhow!(
                    "field \"bench_hops\"[{index}][{position}] ({label}): expected finite f64"
                )
            })?;
            if !timestamp.is_finite() {
                bail!(
                    "field \"bench_hops\"[{index}][{position}] ({label}): expected finite f64"
                );
            }
        }
    }
    Ok(())
}

// ── Binary envelope ───────────────────────────────────────────────────────────

// `BinScalar` is `epico_wire::Scalar` (aliased in the imports above). Variants
// and pattern matches below are unchanged; the type now lives in the shared
// wire crate so encoder and decoder can never drift.

#[derive(Debug, Clone)]
pub(crate) struct BinField {
    name: String,
    kind: u8,
    scalar: Option<BinScalar>,
}

pub struct BinaryEnvelope {
    ts_wall: Option<f64>,
    ts: Option<f64>,
    seq: Option<u64>,
    key_hash: Option<u64>,
    hops: Vec<(String, f64, f64)>,
    fields: Vec<BinField>,
}

impl BinaryEnvelope {
    fn decode(bytes: Bytes) -> Result<Self> {
        let (header, fields) = wire::decode(bytes.as_ref())?;
        Ok(Self {
            ts_wall: header.ts_wall,
            ts: header.ts,
            seq: header.seq,
            key_hash: header.key_hash,
            hops: header.hops,
            fields: fields
                .into_iter()
                .map(|field| BinField {
                    name: field.name,
                    kind: field.kind,
                    scalar: field.scalar,
                })
                .collect(),
        })
    }

    /// Build the event `Val::Record` from decoded fields. Required fields and
    /// present optional fields must match the component's declared scalar type.
    fn input_val(&self, fields: &[RecordField]) -> Result<Val> {
        let mut vals = Vec::with_capacity(fields.len());
        for field in fields {
            let found = self.fields.iter().find(|bf| bf.name == field.json_name);
            let val = match found {
                None if field.is_option => Val::Option(None),
                None => bail!(
                    "required field {:?} is missing (expected {})",
                    field.json_name,
                    crate::conversion::kind_name(field.inner_kind)
                ),
                Some(BinField { scalar: None, .. }) if field.is_option => Val::Option(None),
                Some(BinField { scalar: None, .. }) => bail!(
                    "required field {:?} is absent (expected {})",
                    field.json_name,
                    crate::conversion::kind_name(field.inner_kind)
                ),
                Some(bin_field) => {
                    let scalar = bin_field.scalar.as_ref().expect("present field checked above");
                    let converted = scalar_to_val(scalar, field.inner_kind).ok_or_else(|| {
                        anyhow::anyhow!(
                            "field {:?}: wire kind {} is incompatible with required {}",
                            field.json_name,
                            bin_field.kind,
                            crate::conversion::kind_name(field.inner_kind)
                        )
                    })?;
                    if field.is_option {
                        Val::Option(Some(Box::new(converted)))
                    } else {
                        converted
                    }
                }
            };
            vals.push((field.name.clone(), val));
        }
        Ok(Val::Record(vals))
    }

    /// Same fixed shape as `json_to_bench_val`.
    fn bench_val(&self, bench_type: &Type) -> Val {
        if let Type::Record(_) = bench_type {
            let opt_f64 = |v: Option<f64>| match v {
                Some(x) => Val::Option(Some(Box::new(Val::Float64(x)))),
                None => Val::Option(None),
            };
            let opt_u64 = |v: Option<u64>| match v {
                Some(x) => Val::Option(Some(Box::new(Val::U64(x)))),
                None => Val::Option(None),
            };
            Val::Record(vec![
                ("bench-ts-wall".to_string(), opt_f64(self.ts_wall)),
                ("bench-ts".to_string(), opt_f64(self.ts)),
                ("bench-seq".to_string(), opt_u64(self.seq)),
                ("bench-hops".to_string(), Val::List(vec![])),
            ])
        } else {
            Val::Bool(false)
        }
    }

    /// Bench JSON (for binary-in -> json-out), with the new hops appended —
    /// mirrors `bench_val_to_json` semantics.
    fn bench_json_with_hops(&self, new_hops: &[wire::Hop<'_>]) -> serde_json::Value {
        let mut map = serde_json::Map::new();
        if let Some(v) = self.ts_wall {
            map.insert("bench_ts_wall".into(), serde_json::json!(v));
        }
        if let Some(v) = self.ts {
            map.insert("bench_ts".into(), serde_json::json!(v));
        }
        if let Some(v) = self.seq {
            map.insert("bench_seq".into(), serde_json::json!(v));
        }
        let mut hops: Vec<serde_json::Value> = self
            .hops
            .iter()
            .map(|(n, e, x)| serde_json::json!([n, e, x]))
            .collect();
        for (n, e, x) in new_hops {
            hops.push(serde_json::json!([n, e, x]));
        }
        map.insert("bench_hops".into(), serde_json::Value::Array(hops));
        serde_json::Value::Object(map)
    }
}

fn scalar_to_val(s: &BinScalar, kind: FieldKind) -> Option<Val> {
    // Exact-kind match only: a wire/type mismatch means the producing stage's
    // output schema differs from this stage's input schema, which the
    // validator should have rejected; default rather than coerce.
    Some(match (s, kind) {
        (BinScalar::Str(v), FieldKind::String) => Val::String(v.clone()),
        (BinScalar::F64(v), FieldKind::F64) => Val::Float64(*v),
        (BinScalar::F32(v), FieldKind::F32) => Val::Float32(*v),
        (BinScalar::U64(v), FieldKind::U64) => Val::U64(*v),
        (BinScalar::U32(v), FieldKind::U32) => Val::U32(*v),
        (BinScalar::S64(v), FieldKind::S64) => Val::S64(*v),
        (BinScalar::S32(v), FieldKind::S32) => Val::S32(*v),
        (BinScalar::Bool(v), FieldKind::Bool) => Val::Bool(*v),
        _ => return None,
    })
}

// ── Binary writer ─────────────────────────────────────────────────────────────

fn kind_tag(kind: FieldKind) -> u8 {
    match kind {
        FieldKind::String => wire::tag::STR,
        FieldKind::F64 => wire::tag::F64,
        FieldKind::F32 => wire::tag::F32,
        FieldKind::U64 => wire::tag::U64,
        FieldKind::U32 => wire::tag::U32,
        FieldKind::S64 => wire::tag::S64,
        FieldKind::S32 => wire::tag::S32,
        FieldKind::Bool => wire::tag::BOOL,
    }
}

// `write_header` and `write_field_payload` now live in `epico-wire` (imported as
// `wire::write_header` / `wire::write_field` / `wire::write_field_payload`).

/// Encode from a post-call `Val::Record` (the normal output path).
fn write_binary(
    ts_wall: Option<f64>,
    ts: Option<f64>,
    seq: Option<u64>,
    key_hash: Option<u64>,
    hops: &[(String, f64, f64)],
    new_hops: &[wire::Hop<'_>],
    event: Option<(&Val, &[RecordField])>,
) -> Result<Bytes> {
    let mut out = Vec::with_capacity(96 + (hops.len() + new_hops.len()) * 40);
    wire::write_header_hops(&mut out, ts_wall, ts, seq, key_hash, hops, new_hops)?;

    let count_pos = out.len();
    out.extend_from_slice(&0u16.to_le_bytes());
    let mut n_fields: u16 = 0;

    if let Some((val, fields)) = event {
        if let Val::Record(rec) = val {
            for (name, fval) in rec.iter() {
                let Some(f) = fields.iter().find(|f| f.name == *name) else { continue };
                let scalar = val_to_scalar(fval, f);
                wire::write_field(
                    &mut out,
                    &f.json_name,
                    kind_tag(f.inner_kind),
                    scalar.as_ref(),
                )?;
                n_fields = n_fields.checked_add(1).ok_or_else(|| {
                    anyhow::anyhow!("binary envelope: field count exceeds {}", u16::MAX)
                })?;
            }
        }
    }
    out[count_pos..count_pos + 2].copy_from_slice(&n_fields.to_le_bytes());
    Ok(Bytes::from(out))
}

/// Encode from already-decoded `BinField`s (the serde-bypass identity path).
fn write_binary_raw_fields(
    ts_wall: Option<f64>,
    ts: Option<f64>,
    seq: Option<u64>,
    key_hash: Option<u64>,
    hops: &[(String, f64, f64)],
    new_hops: &[wire::Hop<'_>],
    fields: &[BinField],
) -> Result<Bytes> {
    let field_count = u16::try_from(fields.len())
        .map_err(|_| anyhow::anyhow!("binary envelope: field count exceeds {}", u16::MAX))?;
    let mut out = Vec::with_capacity(96 + (hops.len() + new_hops.len()) * 40);
    wire::write_header_hops(&mut out, ts_wall, ts, seq, key_hash, hops, new_hops)?;
    out.extend_from_slice(&field_count.to_le_bytes());
    for f in fields {
        // An absent field still carries its original kind tag so the schema
        // kind survives the hop.
        wire::write_field(&mut out, &f.name, f.kind, f.scalar.as_ref())?;
    }
    Ok(Bytes::from(out))
}

/// Extract a wire scalar from a post-call field Val, honoring option-ness.
fn val_to_scalar(val: &Val, field: &RecordField) -> Option<BinScalar> {
    let inner: &Val = if field.is_option {
        match val {
            Val::Option(Some(b)) => b.as_ref(),
            Val::Option(None) => return None,
            other => other,
        }
    } else {
        val
    };
    Some(match inner {
        Val::String(s) => BinScalar::Str(s.clone()),
        Val::Float64(f) => BinScalar::F64(*f),
        Val::Float32(f) => BinScalar::F32(*f),
        Val::U64(n) => BinScalar::U64(*n),
        Val::U32(n) => BinScalar::U32(*n),
        Val::S64(n) => BinScalar::S64(*n),
        Val::S32(n) => BinScalar::S32(*n),
        Val::Bool(b) => BinScalar::Bool(*b),
        _ => return None,
    })
}

// ── Cursor ────────────────────────────────────────────────────────────────────
// The strict byte cursor and full-frame decoder live in `epico-wire`.

// ── Typed-dispatch support ────────────────────────────────────────────────────

use crate::typed::{EventView, WireValue};

impl EventEnvelope {
    /// Bench scalars of the input event: (ts_wall, ts, seq).
    pub(crate) fn bench_scalars(&self) -> Result<(Option<f64>, Option<f64>, Option<u64>)> {
        match self {
            Self::Json(j) => Ok((
                strict_optional_f64(&j.value, "bench_ts_wall")?,
                strict_optional_f64(&j.value, "bench_ts")?,
                strict_optional_u64(&j.value, "bench_seq")?,
            )),
            Self::Binary(b) => Ok((b.ts_wall, b.ts, b.seq)),
        }
    }

    /// Encode a typed stage's output: wire fields + carried bench metadata +
    /// the new hops (one per logical stage the call ran), in the requested
    /// format. The typed twin of encode_output_hops.
    pub(crate) fn encode_typed(
        &self,
        fields: &[(&'static str, WireValue)],
        new_hops: &[wire::Hop<'_>],
        out: EnvelopeFormat,
    ) -> Result<Bytes> {
        if new_hops.iter().any(|(_, enter, exit)| !enter.is_finite() || !exit.is_finite()) {
            bail!("typed output hop timestamps must be finite");
        }
        for (name, value) in fields {
            match value {
                WireValue::F64(value) if !value.is_finite() => {
                    bail!("field {name:?}: typed output f64 must be finite")
                }
                WireValue::F32(value) if !value.is_finite() => {
                    bail!("field {name:?}: typed output f32 must be finite")
                }
                _ => {}
            }
        }
        match out {
            EnvelopeFormat::Json => {
                let mut map = serde_json::Map::with_capacity(fields.len() + 4);
                for (name, v) in fields {
                    let jv = match v {
                        WireValue::Str(s) => serde_json::json!(s),
                        WireValue::F64(x) => serde_json::json!(x),
                        WireValue::F32(x) => serde_json::json!(x),
                        WireValue::U64(x) => serde_json::json!(x),
                        WireValue::U32(x) => serde_json::json!(x),
                        WireValue::S64(x) => serde_json::json!(x),
                        WireValue::S32(x) => serde_json::json!(x),
                        WireValue::Bool(x) => serde_json::json!(x),
                        WireValue::Absent => continue,
                    };
                    map.insert((*name).to_string(), jv);
                }
                let bench_json = match self {
                    Self::Json(j) => {
                        // Reuse the existing hop-append semantics.
                        let mut bm = serde_json::Map::new();
                        for key in ["bench_ts_wall", "bench_ts", "bench_seq"] {
                            if let Some(v) = j.value.get(key) {
                                bm.insert(key.to_string(), v.clone());
                            }
                        }
                        let mut hops = j
                            .value
                            .get("bench_hops")
                            .and_then(|v| v.as_array())
                            .cloned()
                            .unwrap_or_default();
                        for (label, enter, exit) in new_hops {
                            hops.push(serde_json::json!([label, enter, exit]));
                        }
                        bm.insert("bench_hops".to_string(), serde_json::Value::Array(hops));
                        serde_json::Value::Object(bm)
                    }
                    Self::Binary(b) => b.bench_json_with_hops(new_hops),
                };
                if let serde_json::Value::Object(bm) = bench_json {
                    for (k, v) in bm {
                        map.insert(k, v);
                    }
                }
                Ok(Bytes::from(serde_json::to_vec(&serde_json::Value::Object(map))?))
            }
            EnvelopeFormat::Binary => {
                let (ts_wall, ts, seq, hops) = self.bench_parts();
                write_binary_typed(
                    ts_wall, ts, seq, self.key_hash(), &hops,
                    new_hops,
                    fields,
                )
            }
        }
    }
}

impl EventView for EventEnvelope {
    fn str_field(&self, n: &str) -> crate::typed::EventResult<Option<String>> {
        match self {
            Self::Json(j) => json_optional(&j.value, n)?
                .map(|v| v.as_str().map(str::to_string).ok_or_else(|| field_type_error(n, "string", v)))
                .transpose(),
            Self::Binary(b) => binary_optional(b, n)?
                .map(|s| match s {
                    BinScalar::Str(v) => Ok(v.clone()),
                    _ => Err(field_wire_type_error(n, "string", s)),
                })
                .transpose(),
        }
    }
    fn f64_field(&self, n: &str) -> crate::typed::EventResult<Option<f64>> {
        match self {
            Self::Json(j) => json_optional(&j.value, n)?
                .map(|v| {
                    let value = v.as_f64().ok_or_else(|| field_type_error(n, "f64", v))?;
                    if !value.is_finite() {
                        bail!("field {n:?}: expected finite f64, got {value}");
                    }
                    Ok(value)
                })
                .transpose(),
            Self::Binary(b) => binary_optional(b, n)?
                .map(|s| match s {
                    BinScalar::F64(v) if v.is_finite() => Ok(*v),
                    BinScalar::F64(v) => Err(anyhow::anyhow!("field {n:?}: expected finite f64, got {v}")),
                    _ => Err(field_wire_type_error(n, "f64", s)),
                })
                .transpose(),
        }
    }
    fn f32_field(&self, n: &str) -> crate::typed::EventResult<Option<f32>> {
        match self {
            Self::Json(j) => json_optional(&j.value, n)?
                .map(|v| {
                    let source = v.as_f64().ok_or_else(|| field_type_error(n, "f32", v))?;
                    let value = source as f32;
                    if !source.is_finite() || !value.is_finite() {
                        bail!("field {n:?}: value {source} is outside the finite f32 range");
                    }
                    Ok(value)
                })
                .transpose(),
            Self::Binary(b) => binary_optional(b, n)?
                .map(|s| match s {
                    BinScalar::F32(v) if v.is_finite() => Ok(*v),
                    BinScalar::F32(v) => Err(anyhow::anyhow!("field {n:?}: expected finite f32, got {v}")),
                    _ => Err(field_wire_type_error(n, "f32", s)),
                })
                .transpose(),
        }
    }
    fn u64_field(&self, n: &str) -> crate::typed::EventResult<Option<u64>> {
        match self {
            Self::Json(j) => json_optional(&j.value, n)?
                .map(|v| v.as_u64().ok_or_else(|| field_type_error(n, "u64", v)))
                .transpose(),
            Self::Binary(b) => binary_optional(b, n)?
                .map(|s| match s {
                    BinScalar::U64(v) => Ok(*v),
                    _ => Err(field_wire_type_error(n, "u64", s)),
                })
                .transpose(),
        }
    }
    fn u32_field(&self, n: &str) -> crate::typed::EventResult<Option<u32>> {
        match self {
            Self::Json(j) => json_optional(&j.value, n)?
                .map(|v| {
                    let value = v.as_u64().ok_or_else(|| field_type_error(n, "u32", v))?;
                    u32::try_from(value)
                        .map_err(|_| anyhow::anyhow!("field {n:?}: value {value} is outside u32 range"))
                })
                .transpose(),
            Self::Binary(b) => binary_optional(b, n)?
                .map(|s| match s {
                    BinScalar::U32(v) => Ok(*v),
                    _ => Err(field_wire_type_error(n, "u32", s)),
                })
                .transpose(),
        }
    }
    fn s64_field(&self, n: &str) -> crate::typed::EventResult<Option<i64>> {
        match self {
            Self::Json(j) => json_optional(&j.value, n)?
                .map(|v| v.as_i64().ok_or_else(|| field_type_error(n, "s64", v)))
                .transpose(),
            Self::Binary(b) => binary_optional(b, n)?
                .map(|s| match s {
                    BinScalar::S64(v) => Ok(*v),
                    _ => Err(field_wire_type_error(n, "s64", s)),
                })
                .transpose(),
        }
    }
    fn s32_field(&self, n: &str) -> crate::typed::EventResult<Option<i32>> {
        match self {
            Self::Json(j) => json_optional(&j.value, n)?
                .map(|v| {
                    let value = v.as_i64().ok_or_else(|| field_type_error(n, "s32", v))?;
                    i32::try_from(value)
                        .map_err(|_| anyhow::anyhow!("field {n:?}: value {value} is outside s32 range"))
                })
                .transpose(),
            Self::Binary(b) => binary_optional(b, n)?
                .map(|s| match s {
                    BinScalar::S32(v) => Ok(*v),
                    _ => Err(field_wire_type_error(n, "s32", s)),
                })
                .transpose(),
        }
    }
    fn bool_field(&self, n: &str) -> crate::typed::EventResult<Option<bool>> {
        match self {
            Self::Json(j) => json_optional(&j.value, n)?
                .map(|v| v.as_bool().ok_or_else(|| field_type_error(n, "bool", v)))
                .transpose(),
            Self::Binary(b) => binary_optional(b, n)?
                .map(|s| match s {
                    BinScalar::Bool(v) => Ok(*v),
                    _ => Err(field_wire_type_error(n, "bool", s)),
                })
                .transpose(),
        }
    }
}

fn json_optional<'a>(
    json: &'a serde_json::Value,
    name: &str,
) -> Result<Option<&'a serde_json::Value>> {
    match json.get(name) {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(value) => Ok(Some(value)),
    }
}

fn strict_optional_f64(json: &serde_json::Value, name: &str) -> Result<Option<f64>> {
    json_optional(json, name)?
        .map(|value| {
            let value = value
                .as_f64()
                .ok_or_else(|| field_type_error(name, "finite f64", value))?;
            if !value.is_finite() {
                bail!("field {name:?}: expected finite f64, got {value}");
            }
            Ok(value)
        })
        .transpose()
}

fn strict_optional_u64(json: &serde_json::Value, name: &str) -> Result<Option<u64>> {
    json_optional(json, name)?
        .map(|value| {
            value
                .as_u64()
                .ok_or_else(|| field_type_error(name, "u64", value))
        })
        .transpose()
}

fn binary_optional<'a>(
    envelope: &'a BinaryEnvelope,
    name: &str,
) -> Result<Option<&'a BinScalar>> {
    Ok(envelope
        .fields
        .iter()
        .find(|field| field.name == name)
        .and_then(|field| field.scalar.as_ref()))
}

fn field_type_error(name: &str, expected: &str, value: &serde_json::Value) -> anyhow::Error {
    anyhow::anyhow!("field {name:?}: expected {expected}, got {value}")
}

fn field_wire_type_error(name: &str, expected: &str, value: &BinScalar) -> anyhow::Error {
    anyhow::anyhow!("field {name:?}: expected {expected}, got wire kind {}", value.tag())
}

/// Encode a binary envelope from typed wire fields.
fn write_binary_typed(
    ts_wall: Option<f64>,
    ts: Option<f64>,
    seq: Option<u64>,
    key_hash: Option<u64>,
    hops: &[(String, f64, f64)],
    new_hops: &[wire::Hop<'_>],
    fields: &[(&'static str, WireValue)],
) -> Result<Bytes> {
    let field_count = u16::try_from(fields.len())
        .map_err(|_| anyhow::anyhow!("binary envelope: field count exceeds {}", u16::MAX))?;
    let mut out = Vec::with_capacity(96 + hops.len() * 40);
    wire::write_header_hops(&mut out, ts_wall, ts, seq, key_hash, hops, new_hops)?;
    out.extend_from_slice(&field_count.to_le_bytes());
    for (name, v) in fields {
        let (tag, scalar): (u8, Option<BinScalar>) = match v {
            WireValue::Str(s) => (wire::tag::STR, Some(BinScalar::Str(s.clone()))),
            WireValue::F64(x) => (wire::tag::F64, Some(BinScalar::F64(*x))),
            WireValue::F32(x) => (wire::tag::F32, Some(BinScalar::F32(*x))),
            WireValue::U64(x) => (wire::tag::U64, Some(BinScalar::U64(*x))),
            WireValue::U32(x) => (wire::tag::U32, Some(BinScalar::U32(*x))),
            WireValue::S64(x) => (wire::tag::S64, Some(BinScalar::S64(*x))),
            WireValue::S32(x) => (wire::tag::S32, Some(BinScalar::S32(*x))),
            WireValue::Bool(x) => (wire::tag::BOOL, Some(BinScalar::Bool(*x))),
            WireValue::Absent => (wire::tag::STR, None),
        };
        wire::write_field(&mut out, name, tag, scalar.as_ref())?;
    }
    Ok(Bytes::from(out))
}
