//! JSON ↔ Wasmtime `Val` conversion — the dynamic-dispatch layer.
//!
//! Stages are invoked with `Func::call` using the untyped `Vec<Val>`
//! API, so the host never imports a stage-specific type. This module
//! does the two conversions that happen on every event:
//!
//!   1. Incoming JSON  → `Val::Record` for the domain event, plus a
//!      `Val::Record` for `bench-ctx`. Field layout is learned at
//!      worker boot time via `extract_record_fields` and cached for
//!      the lifetime of the worker.
//!
//!   2. Outgoing `Val::Record` → JSON map, merged with a bench-ctx
//!      JSON object that carries the current stage's hop.
//!
//! Scope boundaries on purpose:
//!   - Only scalar field types are handled today (strings, ints, floats,
//!     bools, and `option<T>` of each). Nested records and lists are
//!     not supported — a stage requiring those would need new cases
//!     in `type_to_kind` / `json_scalar_to_val` / `scalar_val_to_json`.
//!   - Invalid or missing required values return structured errors. Optional
//!     absence/null remains `None`; a present optional value must still have
//!     the declared type.

use anyhow::{anyhow, bail, Result};
use wasmtime::component::{Type, Val};

// ---------------------------------------------------------------------------
// Field metadata cached per worker
// ---------------------------------------------------------------------------

/// Field metadata extracted from a component's type at boot time.
/// Cached per worker, used for JSON ↔ Val conversion on every event.
#[derive(Debug, Clone)]
pub(crate) struct RecordField {
    /// WIT name (kebab-case, e.g. "sensor-id").
    pub name: String,
    /// JSON key (snake_case, e.g. "sensor_id").
    pub json_name: String,
    /// Whether the WIT type is `option<T>`.
    pub is_option: bool,
    pub inner_kind: FieldKind,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum FieldKind {
    String,
    F64,
    F32,
    U64,
    U32,
    S64,
    S32,
    Bool,
}

/// Bench-ctx field layout (fixed — not user-defined).
///
/// Pairs are `(wit-name, json-name)`; the host constructs bench-ctx
/// records from a known shape rather than introspecting per worker.
pub(crate) const BENCH_FIELDS: &[(&str, &str)] = &[
    ("bench-ts-wall", "bench_ts_wall"),
    ("bench-ts", "bench_ts"),
    ("bench-seq", "bench_seq"),
    ("bench-hops", "bench_hops"),
];

pub(crate) fn wit_name_to_json(wit: &str) -> String {
    wit.replace('-', "_")
}

// ---------------------------------------------------------------------------
// Type introspection
// ---------------------------------------------------------------------------

/// Extract the record's field layout from a component Func's parameter
/// or result type. Produces the cached layout used on every event.
pub(crate) fn extract_record_fields(ty: &Type) -> Vec<RecordField> {
    let mut fields = Vec::new();
    if let Type::Record(rec) = ty {
        for field in rec.fields() {
            let name = field.name.to_string();
            let field_ty = field.ty;
            let (is_option, inner) = match &field_ty {
                Type::Option(opt) => (true, opt.ty()),
                other => (false, other.clone()),
            };
            let inner_kind = type_to_kind(&inner);
            fields.push(RecordField {
                json_name: wit_name_to_json(&name),
                name,
                is_option,
                inner_kind,
            });
        }
    }
    fields
}

/// Extract the event record fields from a `process-event` result type.
///
/// The current WIT shape returns `tuple<event, bench-ctx>`, which Wasmtime
/// exposes as one `Type::Tuple` result. The domain event is the first tuple
/// member. Older/future shapes that return the event record directly are also
/// accepted.
pub(crate) fn extract_result_event_fields(ty: &Type) -> Vec<RecordField> {
    match ty {
        Type::Tuple(tuple) => tuple
            .types()
            .next()
            .map(|event_ty| extract_record_fields(&event_ty))
            .unwrap_or_default(),
        Type::Record(_) => extract_record_fields(ty),
        _ => Vec::new(),
    }
}

fn type_to_kind(ty: &Type) -> FieldKind {
    match ty {
        Type::String => FieldKind::String,
        Type::Float64 => FieldKind::F64,
        Type::Float32 => FieldKind::F32,
        Type::U64 => FieldKind::U64,
        Type::U32 => FieldKind::U32,
        Type::S64 => FieldKind::S64,
        Type::S32 => FieldKind::S32,
        Type::Bool => FieldKind::Bool,
        _ => FieldKind::String, // fallback — see module docs
    }
}

// ---------------------------------------------------------------------------
// JSON → Val (input path)
// ---------------------------------------------------------------------------

/// Build a `Val::Record` from JSON using the cached field layout.
///
/// `_record_type` is kept in the signature for future use (nested
/// records would need access to the WIT type to recurse); today it's
/// unread because everything is scalar.
pub(crate) fn json_to_record_val(
    json: &serde_json::Value,
    fields: &[RecordField],
    _record_type: &Type,
) -> Result<Val> {
    let mut vals = Vec::with_capacity(fields.len());
    for field in fields {
        let val = json_field_to_val(json.get(&field.json_name), field)?;
        vals.push((field.name.clone(), val));
    }
    Ok(Val::Record(vals))
}

fn json_field_to_val(jv: Option<&serde_json::Value>, field: &RecordField) -> Result<Val> {
    if field.is_option {
        match jv {
            None | Some(serde_json::Value::Null) => Ok(Val::Option(None)),
            Some(value) => Ok(Val::Option(Some(Box::new(json_scalar_to_val(
                value,
                field.inner_kind,
            ).map_err(|e| anyhow!("field {:?}: {e}", field.json_name))?)))),
        }
    } else {
        match jv {
            None => bail!(
                "required field {:?} is missing (expected {})",
                field.json_name,
                kind_name(field.inner_kind)
            ),
            Some(serde_json::Value::Null) => bail!(
                "required field {:?} is null (expected {})",
                field.json_name,
                kind_name(field.inner_kind)
            ),
            Some(value) => json_scalar_to_val(value, field.inner_kind)
                .map_err(|e| anyhow!("field {:?}: {e}", field.json_name)),
        }
    }
}

fn json_scalar_to_val(v: &serde_json::Value, kind: FieldKind) -> Result<Val> {
    let wrong_type = || anyhow!("expected {}, got {v}", kind_name(kind));
    Ok(match kind {
        FieldKind::String => Val::String(v.as_str().ok_or_else(wrong_type)?.to_string()),
        FieldKind::F64 => {
            let value = v.as_f64().ok_or_else(wrong_type)?;
            if !value.is_finite() {
                bail!("expected finite f64, got {value}");
            }
            Val::Float64(value)
        }
        FieldKind::F32 => {
            let source = v.as_f64().ok_or_else(wrong_type)?;
            let value = source as f32;
            if !source.is_finite() || !value.is_finite() {
                bail!("value {source} is outside the finite f32 range");
            }
            Val::Float32(value)
        }
        FieldKind::U64 => Val::U64(v.as_u64().ok_or_else(wrong_type)?),
        FieldKind::U32 => {
            let value = v.as_u64().ok_or_else(wrong_type)?;
            Val::U32(u32::try_from(value).map_err(|_| anyhow!("value {value} is outside u32 range"))?)
        }
        FieldKind::S64 => Val::S64(v.as_i64().ok_or_else(wrong_type)?),
        FieldKind::S32 => {
            let value = v.as_i64().ok_or_else(wrong_type)?;
            Val::S32(i32::try_from(value).map_err(|_| anyhow!("value {value} is outside s32 range"))?)
        }
        FieldKind::Bool => Val::Bool(v.as_bool().ok_or_else(wrong_type)?),
    })
}

pub(crate) fn kind_name(kind: FieldKind) -> &'static str {
    match kind {
        FieldKind::String => "string",
        FieldKind::F64 => "f64",
        FieldKind::F32 => "f32",
        FieldKind::U64 => "u64",
        FieldKind::U32 => "u32",
        FieldKind::S64 => "s64",
        FieldKind::S32 => "s32",
        FieldKind::Bool => "bool",
    }
}

// ---------------------------------------------------------------------------
// Val → JSON (output path)
// ---------------------------------------------------------------------------

/// Convert a `Val::Record` back to a JSON object using the cached
/// field layout.
///
/// Fields are matched positionally against `fields` — this assumes
/// the guest preserves record field order, which wit-bindgen does by
/// construction. If output-vs-input type ordering ever diverges we'd
/// want to key by name instead.
pub(crate) fn record_val_to_json(val: &Val, fields: &[RecordField]) -> Result<serde_json::Value> {
    use serde_json::{Map, Value};
    let Val::Record(rec) = val else {
        bail!("guest output must be a record, got {val:?}");
    };
    if rec.len() != fields.len() {
        bail!(
            "guest output record has {} fields; schema requires {}",
            rec.len(),
            fields.len(),
        );
    }
    let mut map = Map::with_capacity(fields.len());
    // Fast path: wit-bindgen emits record fields in declaration order (zero HashMap alloc).
    let positional = rec
        .iter()
        .zip(fields.iter())
        .all(|((name, _), field)| name == &field.name);
    if positional {
        for ((_, value), field) in rec.iter().zip(fields.iter()) {
            if let Some(json) = val_to_json_value(value, field)
                .map_err(|error| anyhow!("field {:?}: {error}", field.json_name))?
            {
                map.insert(field.json_name.clone(), json);
            }
        }
        return Ok(Value::Object(map));
    }
    let mut values: std::collections::HashMap<&str, &Val> =
        std::collections::HashMap::with_capacity(rec.len());
    for (name, value) in rec {
        if values.insert(name.as_str(), value).is_some() {
            bail!("guest output contains duplicate field {name:?}");
        }
    }
    for field in fields {
        let value = values.get(field.name.as_str()).ok_or_else(|| {
            anyhow!("guest output is missing field {:?}", field.json_name)
        })?;
        if let Some(json) = val_to_json_value(value, field)
            .map_err(|error| anyhow!("field {:?}: {error}", field.json_name))?
        {
            map.insert(field.json_name.clone(), json);
        }
    }
    Ok(Value::Object(map))
}

fn val_to_json_value(val: &Val, field: &RecordField) -> Result<Option<serde_json::Value>> {
    if field.is_option {
        if let Val::Option(opt) = val {
            match opt {
                Some(inner) => scalar_val_to_json(inner, field.inner_kind).map(Some),
                None => Ok(None), // omit None fields from JSON
            }
        } else {
            bail!("expected option<{}>, got {val:?}", kind_name(field.inner_kind))
        }
    } else {
        scalar_val_to_json(val, field.inner_kind).map(Some)
    }
}

fn scalar_val_to_json(val: &Val, kind: FieldKind) -> Result<serde_json::Value> {
    use serde_json::json;
    let wrong = || anyhow!("expected {}, got {val:?}", kind_name(kind));
    Ok(match (kind, val) {
        (FieldKind::String, Val::String(value)) => json!(value),
        (FieldKind::F64, Val::Float64(value)) if value.is_finite() => json!(value),
        (FieldKind::F32, Val::Float32(value)) if value.is_finite() => json!(value),
        (FieldKind::U64, Val::U64(value)) => json!(value),
        (FieldKind::U32, Val::U32(value)) => json!(value),
        (FieldKind::S64, Val::S64(value)) => json!(value),
        (FieldKind::S32, Val::S32(value)) => json!(value),
        (FieldKind::Bool, Val::Bool(value)) => json!(value),
        _ => return Err(wrong()),
    })
}

// ---------------------------------------------------------------------------
// Bench-ctx conversion (fixed-shape, not user-defined)
// ---------------------------------------------------------------------------

/// Build `bench-ctx` as a `Val` from JSON. Bench-ctx has a fixed shape
/// that doesn't change across pipelines, so we hardcode the field list
/// rather than introspecting.
pub(crate) fn json_to_bench_val(json: &serde_json::Value, bench_type: &Type) -> Result<Val> {
    if let Type::Record(_rt) = bench_type {
        let vals: Vec<(String, Val)> = vec![
            (
                "bench-ts-wall".to_string(),
                json_to_opt_f64(json.get("bench_ts_wall"))?,
            ),
            ("bench-ts".to_string(), json_to_opt_f64(json.get("bench_ts"))?),
            (
                "bench-seq".to_string(),
                json_to_opt_u64(json.get("bench_seq"))?,
            ),
            (
                "bench-hops".to_string(),
                json_to_bench_hops(json.get("bench_hops"), bench_type),
            ),
        ];
        Ok(Val::Record(vals))
    } else {
        bail!("bench parameter must be a record, got {bench_type:?}")
    }
}

fn json_to_opt_f64(v: Option<&serde_json::Value>) -> Result<Val> {
    match v {
        None | Some(serde_json::Value::Null) => Ok(Val::Option(None)),
        Some(value) => {
            let value = value
                .as_f64()
                .ok_or_else(|| anyhow!("expected optional f64, got {value}"))?;
            if !value.is_finite() {
                bail!("expected finite optional f64, got {value}");
            }
            Ok(Val::Option(Some(Box::new(Val::Float64(value)))))
        }
    }
}

fn json_to_opt_u64(v: Option<&serde_json::Value>) -> Result<Val> {
    match v {
        None | Some(serde_json::Value::Null) => Ok(Val::Option(None)),
        Some(value) => {
            let value = value
                .as_u64()
                .ok_or_else(|| anyhow!("expected optional u64, got {value}"))?;
            Ok(Val::Option(Some(Box::new(Val::U64(value)))))
        }
    }
}

fn json_to_bench_hops(_v: Option<&serde_json::Value>, _bench_type: &Type) -> Val {
    // For now, pass an empty list. The host appends hops after the call.
    // Full hop passthrough requires constructing a Val::List of Val::Record
    // for bench-hop, which we can add when needed.
    Val::List(vec![])
}

/// Merge bench-ctx output back into JSON, appending the current
/// stage's hop entry.
///
/// `_val` is unused: the guest is contractually forbidden from mutating
/// bench-ctx (the SDK macro preserves it unchanged), so we rebuild from
/// `original_json` instead. Kept in the signature so a later revision
/// can verify the guest didn't tamper.
pub(crate) fn bench_val_to_json(
    _val: &Val,
    original_json: &serde_json::Value,
    new_hops: &[epico_wire::Hop<'_>],
) -> serde_json::Value {
    use serde_json::{json, Map, Value};
    let mut map = Map::new();

    // Preserve bench fields from original input JSON.
    for &(_, json_key) in BENCH_FIELDS {
        if let Some(v) = original_json.get(json_key) {
            map.insert(json_key.to_string(), v.clone());
        }
    }

    // Append this physical stage's hops — one per fused half, so both halves of
    // a fused worker stay individually attributable.
    let mut hops = original_json
        .get("bench_hops")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    for (stage_name, enter_ts, exit_ts) in new_hops {
        hops.push(json!([stage_name, enter_ts, exit_ts]));
    }
    map.insert("bench_hops".to_string(), Value::Array(hops));

    Value::Object(map)
}
