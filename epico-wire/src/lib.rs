//! Epico binary event-envelope wire format — the single source of truth.
//!
//! This crate is the *format spec*. Both `master` (the host data path) and
//! `epico-loadgen` (the producer) depend on it so the binary layout is defined
//! exactly once and can never drift between encoder and decoder. It has zero
//! dependencies on purpose: it speaks only `Vec<u8>` and primitive scalars, so
//! the heavyweight `master` (wasmtime) crate and the lightweight loadgen can
//! both pull it in cheaply.
//!
//! # Layout (binary v1, all integers/floats little-endian)
//!
//! ```text
//!   [0]   u8  magic   = 0xEB
//!   [1]   u8  version = 0x01 (0x02 when a key hash is present)
//!   [2]   u8  flags        (bit0 is legacy/reserved; transport control is
//!                           framed separately)
//!   [3]   u8  bench bitmap (bit0 = ts_wall, bit1 = ts, bit2 = seq,
//!                           bit3 = key_hash — v2 only)
//!   ...   [f64 ts_wall] [f64 ts] [u64 seq] [u64 key_hash] — per bitmap, in order
//!   u16 hop_count, then per hop:
//!         u8 name_len, name bytes, f64 enter, f64 exit
//!   u16 field_count, then per field:
//!         u8 kind (tag), u8 present (0|1),
//!         u8 name_len, name bytes (JSON/snake_case name),
//!         payload if present:
//!           string: u16 len + utf8 | f64/u64/s64: 8B | f32/u32/s32: 4B | bool: 1B
//! ```
//!
//! Writers are fallible. Values which do not fit the v1/v2 length fields are
//! rejected rather than truncated, and full decoding rejects invalid UTF-8,
//! invalid flags/booleans and trailing bytes.
//!
//! # Exact limits and scope
//!
//! Lengths count encoded UTF-8 bytes, not Unicode scalar values. A field or
//! hop name is at most 255 bytes; a string value, field count, and total hop
//! count are each at most 65,535. Presence and Boolean bytes are exactly 0 or
//! 1. v1 permits benchmark bitmap bits 0–2 and forbids a key; v2 requires bit
//!    3 and permits bits 0–3. No other flag or bitmap bit is valid.
//!
//! `decode` consumes a complete frame and rejects trailing data; `Reader` is
//! the explicitly partial cursor API. This format encodes Epico event envelopes
//! with the scalar kinds above—it is not a general application-state codec.
//!
//! # Control-frame layout
//!
//! Control messages use a transport frame which is separate from both JSON
//! fields and the binary event header:
//!
//! ```text
//!   [0..8]   magic = EC 45 50 49 43 4F 43 01
//!   [8..12]  u32 payload length, little-endian
//!   [12..]   exactly that many payload bytes
//! ```
//!
//! A control payload is limited to 64 KiB. Bytes beginning with `0xEC` reserve
//! the control namespace and malformed frames in that namespace are errors;
//! supported application frames are unaffected because JSON starts with JSON
//! syntax and Epico binary events start with [`BIN_MAGIC`] (`0xEB`). Legacy
//! unframed JSON objects such as `{"__epico_control": ...}` are application
//! data, not control messages. Control payload version/type validation belongs
//! to the control protocol layered on this framing.

use std::fmt;

/// Magic byte that prefixes every binary envelope.
pub const BIN_MAGIC: u8 = 0xEB;
/// Wire format version. Bump on any incompatible layout change.
pub const BIN_VERSION: u8 = 0x01;
/// Version emitted when the envelope carries a routing key hash (bench bitmap
/// bit 3). Key-less envelopes keep emitting v1, byte-identical to before; a
/// pre-key decoder rejects v2 loudly (BadMagic) instead of misparsing.
pub const BIN_VERSION_KEYED: u8 = 0x02;

/// First byte reserved for Epico transport-control frames.
pub const CONTROL_DISCRIMINATOR: u8 = 0xEC;
/// Complete control-frame magic. The final byte is the framing version.
pub const CONTROL_MAGIC: [u8; 8] = [
    CONTROL_DISCRIMINATOR,
    b'E',
    b'P',
    b'I',
    b'C',
    b'O',
    b'C',
    0x01,
];
/// Fixed bytes before the framed control payload.
pub const CONTROL_HEADER_LEN: usize = CONTROL_MAGIC.len() + std::mem::size_of::<u32>();
/// Maximum framed control payload: exactly 64 KiB.
pub const MAX_CONTROL_PAYLOAD_LEN: usize = 64 * 1024;

/// Classification of a complete transport message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlFrame<'a> {
    /// An ordinary application event; decode it according to its event format.
    Data,
    /// A structurally valid control frame containing the protocol payload.
    Control(&'a [u8]),
}

/// FNV-1a 64 over raw bytes — the routing/shard key hash.
///
/// STABILITY CONTRACT: this function is part of the wire format. Key-affine
/// routing and (future) cross-node shard maps require every producer and every
/// node to hash identically, forever. Do not change the algorithm or constants;
/// if a better hash is ever needed, add it as a NEW bitmap bit.
#[inline]
pub fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

/// Field-kind wire tags. The numeric value is part of the on-wire format and
/// must never be reordered; append new kinds at the end.
pub mod tag {
    pub const STR: u8 = 0;
    pub const F64: u8 = 1;
    pub const F32: u8 = 2;
    pub const U64: u8 = 3;
    pub const U32: u8 = 4;
    pub const S64: u8 = 5;
    pub const S32: u8 = 6;
    pub const BOOL: u8 = 7;
}

/// A single decoded/encodable scalar field value, format-independent.
///
/// This is the shared spelling of what `master` historically called
/// `BinScalar`; `master` re-exports it under that name.
#[derive(Debug, Clone, PartialEq)]
pub enum Scalar {
    Str(String),
    F64(f64),
    F32(f32),
    U64(u64),
    U32(u32),
    S64(i64),
    S32(i32),
    Bool(bool),
}

impl Scalar {
    /// The wire tag matching this scalar's runtime kind.
    pub fn tag(&self) -> u8 {
        match self {
            Scalar::Str(_) => tag::STR,
            Scalar::F64(_) => tag::F64,
            Scalar::F32(_) => tag::F32,
            Scalar::U64(_) => tag::U64,
            Scalar::U32(_) => tag::U32,
            Scalar::S64(_) => tag::S64,
            Scalar::S32(_) => tag::S32,
            Scalar::Bool(_) => tag::BOOL,
        }
    }
}

/// Errors raised while decoding a binary envelope. Implements
/// `std::error::Error` so callers using `anyhow` can `?` it directly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireError {
    /// Buffer was too short to satisfy a read at the given byte offset.
    Truncated(usize),
    /// Magic/version prefix did not match.
    BadMagic { magic: u8, version: u8 },
    /// Field carried an unrecognized kind tag.
    UnknownKind(u8),
    /// A value cannot be represented by the format's fixed-width length field.
    LimitExceeded {
        what: &'static str,
        len: usize,
        max: usize,
    },
    /// A length calculation overflowed `usize`.
    LengthOverflow(&'static str),
    /// A name or string payload was not valid UTF-8.
    InvalidUtf8(usize),
    /// Header flags contain bits which this wire version does not define.
    InvalidFlags(u8),
    /// The bench bitmap is invalid for the declared wire version.
    InvalidBitmap { version: u8, bitmap: u8 },
    /// A field presence byte was not exactly 0 or 1.
    InvalidPresence(u8),
    /// A Boolean payload byte was not exactly 0 or 1.
    InvalidBool(u8),
    /// A present scalar does not match the field's declared kind.
    KindMismatch { declared: u8, actual: u8 },
    /// Floating-point payloads must be finite in metadata and domain fields.
    NonFinite(&'static str),
    /// Full-frame decoding left bytes which were not declared by the frame.
    TrailingBytes(usize),
    /// A message entered the reserved control namespace but its frame was not
    /// structurally valid.
    MalformedControl(&'static str),
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WireError::Truncated(at) => write!(f, "binary envelope truncated at byte {at}"),
            WireError::BadMagic { magic, version } => {
                write!(f, "not a binary envelope (magic {magic:#x} ver {version})")
            }
            WireError::UnknownKind(k) => write!(f, "binary envelope: unknown field kind {k}"),
            WireError::LimitExceeded { what, len, max } => {
                write!(f, "binary envelope: {what} length {len} exceeds maximum {max}")
            }
            WireError::LengthOverflow(what) => {
                write!(f, "binary envelope: {what} length calculation overflowed")
            }
            WireError::InvalidUtf8(at) => {
                write!(f, "binary envelope: invalid UTF-8 at byte {at}")
            }
            WireError::InvalidFlags(flags) => {
                write!(f, "binary envelope: unsupported flags {flags:#x}")
            }
            WireError::InvalidBitmap { version, bitmap } => write!(
                f,
                "binary envelope: invalid bitmap {bitmap:#x} for version {version}",
            ),
            WireError::InvalidPresence(value) => {
                write!(f, "binary envelope: invalid presence byte {value}")
            }
            WireError::InvalidBool(value) => {
                write!(f, "binary envelope: invalid bool byte {value}")
            }
            WireError::KindMismatch { declared, actual } => write!(
                f,
                "binary envelope: declared field kind {declared} does not match scalar kind {actual}",
            ),
            WireError::NonFinite(what) => {
                write!(f, "binary envelope: non-finite {what}")
            }
            WireError::TrailingBytes(count) => {
                write!(f, "binary envelope: {count} trailing byte(s)")
            }
            WireError::MalformedControl(reason) => {
                write!(f, "malformed control frame: {reason}")
            }
        }
    }
}

impl std::error::Error for WireError {}

/// True when the buffer carries the binary envelope magic + a known version.
#[inline]
pub fn is_binary(bytes: &[u8]) -> bool {
    bytes.len() >= 4
        && bytes[0] == BIN_MAGIC
        && (bytes[1] == BIN_VERSION || bytes[1] == BIN_VERSION_KEYED)
}

/// Wrap an opaque control-protocol payload in the bounded transport frame.
pub fn encode_control_payload(payload: &[u8]) -> Result<Vec<u8>, WireError> {
    check_len(
        "control payload",
        payload.len(),
        MAX_CONTROL_PAYLOAD_LEN,
    )?;
    let capacity = CONTROL_HEADER_LEN
        .checked_add(payload.len())
        .ok_or(WireError::LengthOverflow("control frame"))?;
    let payload_len = u32::try_from(payload.len())
        .map_err(|_| WireError::LengthOverflow("control payload"))?;
    let mut frame = Vec::with_capacity(capacity);
    frame.extend_from_slice(&CONTROL_MAGIC);
    frame.extend_from_slice(&payload_len.to_le_bytes());
    frame.extend_from_slice(payload);
    Ok(frame)
}

/// Positively distinguish a complete application message from control.
///
/// Once the reserved `0xEC` discriminator is present, decoding is fail-closed:
/// truncated headers, unknown framing magic/version, oversized payloads and
/// declared-length mismatches are errors rather than application data.
pub fn classify_control_frame(bytes: &[u8]) -> Result<ControlFrame<'_>, WireError> {
    if bytes.first().copied() != Some(CONTROL_DISCRIMINATOR) {
        return Ok(ControlFrame::Data);
    }
    if bytes.len() < CONTROL_MAGIC.len() {
        return Err(WireError::MalformedControl("truncated magic"));
    }
    if bytes[..CONTROL_MAGIC.len()] != CONTROL_MAGIC {
        return Err(WireError::MalformedControl(
            "unknown magic or framing version",
        ));
    }
    if bytes.len() < CONTROL_HEADER_LEN {
        return Err(WireError::MalformedControl("truncated length header"));
    }
    let declared = u32::from_le_bytes(
        bytes[CONTROL_MAGIC.len()..CONTROL_HEADER_LEN]
            .try_into()
            .expect("control length slice is exactly four bytes"),
    ) as usize;
    check_len("control payload", declared, MAX_CONTROL_PAYLOAD_LEN)?;
    let actual = bytes.len() - CONTROL_HEADER_LEN;
    if actual < declared {
        return Err(WireError::MalformedControl(
            "payload shorter than declared length",
        ));
    }
    if actual > declared {
        return Err(WireError::MalformedControl(
            "payload longer than declared length",
        ));
    }
    Ok(ControlFrame::Control(&bytes[CONTROL_HEADER_LEN..]))
}

// ── Writer ──────────────────────────────────────────────────────────────────

/// A hop already on the event: `(name, enter_ts, exit_ts)`.
pub type Hop<'a> = (&'a str, f64, f64);

#[inline]
fn check_len(what: &'static str, len: usize, max: usize) -> Result<(), WireError> {
    if len > max {
        Err(WireError::LimitExceeded { what, len, max })
    } else {
        Ok(())
    }
}

#[inline]
fn known_kind(kind: u8) -> bool {
    matches!(
        kind,
        tag::STR | tag::F64 | tag::F32 | tag::U64 | tag::U32 | tag::S64 | tag::S32 | tag::BOOL
    )
}

#[inline]
fn finite_f64(value: f64, what: &'static str) -> Result<f64, WireError> {
    if value.is_finite() {
        Ok(value)
    } else {
        Err(WireError::NonFinite(what))
    }
}

#[inline]
fn finite_f32(value: f32, what: &'static str) -> Result<f32, WireError> {
    if value.is_finite() {
        Ok(value)
    } else {
        Err(WireError::NonFinite(what))
    }
}

fn validate_scalar_finite(scalar: &Scalar) -> Result<(), WireError> {
    match scalar {
        Scalar::F64(value) => finite_f64(*value, "f64 field").map(|_| ()),
        Scalar::F32(value) => finite_f32(*value, "f32 field").map(|_| ()),
        _ => Ok(()),
    }
}

/// Append the fixed envelope header — magic, version, flags, the bench bitmap +
/// present scalars, and the hop list (existing `hops` followed by an optional
/// freshly-appended `new_hop`). Does NOT write the field section; the caller
/// appends the `u16 field_count` and per-field bytes afterward.
pub fn write_header(
    out: &mut Vec<u8>,
    ts_wall: Option<f64>,
    ts: Option<f64>,
    seq: Option<u64>,
    key_hash: Option<u64>,
    hops: &[(String, f64, f64)],
    new_hop: Option<Hop<'_>>,
) -> Result<(), WireError> {
    match new_hop {
        Some(h) => write_header_hops(out, ts_wall, ts, seq, key_hash, hops, &[h]),
        None    => write_header_hops(out, ts_wall, ts, seq, key_hash, hops, &[]),
    }
}

/// Multi-hop form of [`write_header`]: appends `new_hops` (zero or more) after
/// the hops the event already carries.
///
/// A fused worker runs several logical stages back to back inside one host call
/// chain and appends one hop per half, so the contracted edge's `inter_stage`
/// gap collapses to ~0 while each half stays individually attributable
/// (see TODOs/M2 — host-level fusion).
pub fn write_header_hops(
    out: &mut Vec<u8>,
    ts_wall: Option<f64>,
    ts: Option<f64>,
    seq: Option<u64>,
    key_hash: Option<u64>,
    hops: &[(String, f64, f64)],
    new_hops: &[Hop<'_>],
) -> Result<(), WireError> {
    let n_hops = hops
        .len()
        .checked_add(new_hops.len())
        .ok_or(WireError::LengthOverflow("hop count"))?;
    check_len("hop count", n_hops, u16::MAX as usize)?;
    for (name, _, _) in hops {
        check_len("hop name", name.len(), u8::MAX as usize)?;
    }
    for (name, _, _) in new_hops {
        check_len("hop name", name.len(), u8::MAX as usize)?;
    }
    if let Some(value) = ts_wall {
        finite_f64(value, "bench ts_wall")?;
    }
    if let Some(value) = ts {
        finite_f64(value, "bench ts")?;
    }
    for (_, enter, exit) in hops {
        finite_f64(*enter, "hop enter timestamp")?;
        finite_f64(*exit, "hop exit timestamp")?;
    }
    for (_, enter, exit) in new_hops {
        finite_f64(*enter, "hop enter timestamp")?;
        finite_f64(*exit, "hop exit timestamp")?;
    }

    out.push(BIN_MAGIC);
    out.push(if key_hash.is_some() { BIN_VERSION_KEYED } else { BIN_VERSION });
    out.push(0); // flags
    let mut bitmap = 0u8;
    if ts_wall.is_some() {
        bitmap |= 1;
    }
    if ts.is_some() {
        bitmap |= 2;
    }
    if seq.is_some() {
        bitmap |= 4;
    }
    if key_hash.is_some() {
        bitmap |= 8;
    }
    out.push(bitmap);
    if let Some(v) = ts_wall {
        out.extend_from_slice(&v.to_le_bytes());
    }
    if let Some(v) = ts {
        out.extend_from_slice(&v.to_le_bytes());
    }
    if let Some(v) = seq {
        out.extend_from_slice(&v.to_le_bytes());
    }
    if let Some(v) = key_hash {
        out.extend_from_slice(&v.to_le_bytes());
    }

    out.extend_from_slice(&(n_hops as u16).to_le_bytes());
    let write_hop = |out: &mut Vec<u8>, name: &str, enter: f64, exit: f64| {
        let nb = name.as_bytes();
        out.push(nb.len() as u8);
        out.extend_from_slice(nb);
        out.extend_from_slice(&enter.to_le_bytes());
        out.extend_from_slice(&exit.to_le_bytes());
    };
    for (n, e, x) in hops {
        write_hop(out, n, *e, *x);
    }
    for (n, e, x) in new_hops {
        write_hop(out, n, *e, *x);
    }
    Ok(())
}

/// Append a scalar payload (no tag / no presence / no name — payload only).
pub fn write_field_payload(out: &mut Vec<u8>, s: &Scalar) -> Result<(), WireError> {
    validate_scalar_finite(s)?;
    if let Scalar::Str(v) = s {
        check_len("string", v.len(), u16::MAX as usize)?;
    }
    match s {
        Scalar::Str(v) => {
            let b = v.as_bytes();
            out.extend_from_slice(&(b.len() as u16).to_le_bytes());
            out.extend_from_slice(b);
        }
        Scalar::F64(v) => out.extend_from_slice(&v.to_le_bytes()),
        Scalar::F32(v) => out.extend_from_slice(&v.to_le_bytes()),
        Scalar::U64(v) => out.extend_from_slice(&v.to_le_bytes()),
        Scalar::U32(v) => out.extend_from_slice(&v.to_le_bytes()),
        Scalar::S64(v) => out.extend_from_slice(&v.to_le_bytes()),
        Scalar::S32(v) => out.extend_from_slice(&v.to_le_bytes()),
        Scalar::Bool(v) => out.push(u8::from(*v)),
    }
    Ok(())
}

/// Append a complete field record: `kind tag`, `present` byte, name, and the
/// payload when present. `tag` is the *declared* field kind — it is preserved
/// even for an absent (`present=0`) field so the schema kind survives the hop.
pub fn write_field(
    out: &mut Vec<u8>,
    name: &str,
    declared_kind: u8,
    scalar: Option<&Scalar>,
) -> Result<(), WireError> {
    if !known_kind(declared_kind) {
        return Err(WireError::UnknownKind(declared_kind));
    }
    let nb = name.as_bytes();
    check_len("field name", nb.len(), u8::MAX as usize)?;
    if let Some(s) = scalar {
        validate_scalar_finite(s)?;
        let actual = s.tag();
        if actual != declared_kind {
            return Err(WireError::KindMismatch {
                declared: declared_kind,
                actual,
            });
        }
        if let Scalar::Str(v) = s {
            check_len("string", v.len(), u16::MAX as usize)?;
        }
    }

    // All validation has already succeeded above, so write directly into `out`
    // without allocating a temporary per-field Vec.
    out.reserve(3 + nb.len() + 8);
    out.push(declared_kind);
    out.push(u8::from(scalar.is_some()));
    out.push(nb.len() as u8);
    out.extend_from_slice(nb);
    if let Some(s) = scalar {
        write_field_payload_unchecked(out, s);
    }
    Ok(())
}

fn write_field_payload_unchecked(out: &mut Vec<u8>, s: &Scalar) {
    match s {
        Scalar::Str(v) => {
            let b = v.as_bytes();
            out.extend_from_slice(&(b.len() as u16).to_le_bytes());
            out.extend_from_slice(b);
        }
        Scalar::F64(v) => out.extend_from_slice(&v.to_le_bytes()),
        Scalar::F32(v) => out.extend_from_slice(&v.to_le_bytes()),
        Scalar::U64(v) => out.extend_from_slice(&v.to_le_bytes()),
        Scalar::U32(v) => out.extend_from_slice(&v.to_le_bytes()),
        Scalar::S64(v) => out.extend_from_slice(&v.to_le_bytes()),
        Scalar::S32(v) => out.extend_from_slice(&v.to_le_bytes()),
        Scalar::Bool(v) => out.push(u8::from(*v)),
    }
}

/// Encode the canonical version-1 EOS control frame shared by `epico-loadgen`
/// and `master`'s in-process source generators.
pub fn encode_eos_frame(
    loadgen_sent: u64,
    expected_count: u64,
    loadgen_done_ts: f64,
) -> Result<Vec<u8>, WireError> {
    let ts = finite_f64(loadgen_done_ts, "loadgen_done_ts")?;
    let payload = format!(
        "{{\"__epico_control\":{{\"version\":1,\"kind\":\"eos\",\"topology_generation\":0}},\
         \"loadgen_sent\":{loadgen_sent},\"expected_count\":{expected_count},\
         \"loadgen_done_ts\":{ts}}}"
    );
    encode_control_payload(payload.as_bytes())
}

// ── Builder (producer-side convenience) ───────────────────────────────────────

/// Fluent builder for a fresh event at the ingress — the loadgen's path.
///
/// Collects header scalars and domain fields, then emits a complete binary
/// envelope with an empty hop list (a freshly-produced event has no hops yet).
/// Field insertion order is preserved on the wire; decoders look fields up by
/// name, so order is purely cosmetic.
#[derive(Default)]
pub struct EventBuilder {
    ts_wall: Option<f64>,
    ts: Option<f64>,
    seq: Option<u64>,
    key_hash: Option<u64>,
    fields: Vec<(String, Scalar)>,
}

impl EventBuilder {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn ts_wall(mut self, v: f64) -> Self {
        self.ts_wall = Some(v);
        self
    }
    pub fn ts(mut self, v: f64) -> Self {
        self.ts = Some(v);
        self
    }
    pub fn seq(mut self, v: u64) -> Self {
        self.seq = Some(v);
        self
    }
    /// Set the routing/shard key hash. Producers typically pass
    /// `fnv1a64(key_field_bytes)`.
    pub fn key_hash(mut self, v: u64) -> Self {
        self.key_hash = Some(v);
        self
    }
    pub fn field(mut self, name: impl Into<String>, scalar: Scalar) -> Self {
        self.fields.push((name.into(), scalar));
        self
    }
    pub fn str_field(self, name: impl Into<String>, v: impl Into<String>) -> Self {
        self.field(name, Scalar::Str(v.into()))
    }
    pub fn f64_field(self, name: impl Into<String>, v: f64) -> Self {
        self.field(name, Scalar::F64(v))
    }
    pub fn f32_field(self, name: impl Into<String>, v: f32) -> Self {
        self.field(name, Scalar::F32(v))
    }
    pub fn u64_field(self, name: impl Into<String>, v: u64) -> Self {
        self.field(name, Scalar::U64(v))
    }
    pub fn u32_field(self, name: impl Into<String>, v: u32) -> Self {
        self.field(name, Scalar::U32(v))
    }
    pub fn s64_field(self, name: impl Into<String>, v: i64) -> Self {
        self.field(name, Scalar::S64(v))
    }
    pub fn s32_field(self, name: impl Into<String>, v: i32) -> Self {
        self.field(name, Scalar::S32(v))
    }
    pub fn bool_field(self, name: impl Into<String>, v: bool) -> Self {
        self.field(name, Scalar::Bool(v))
    }

    /// Serialize to a complete binary envelope.
    pub fn finish(self) -> Result<Vec<u8>, WireError> {
        check_len("field count", self.fields.len(), u16::MAX as usize)?;
        let mut out = Vec::with_capacity(96 + self.fields.len() * 16);
        write_header(&mut out, self.ts_wall, self.ts, self.seq, self.key_hash, &[], None)?;
        out.extend_from_slice(&(self.fields.len() as u16).to_le_bytes());
        for (name, scalar) in &self.fields {
            write_field(&mut out, name, scalar.tag(), Some(scalar))?;
        }
        Ok(out)
    }
}

// ── Reader / decoder ──────────────────────────────────────────────────────────

/// A forward-only cursor over a binary envelope buffer. Mirrors the helper API
/// `master` already relied on, so its decode logic can sit on top unchanged.
pub struct Reader<'a> {
    b: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    pub fn new(b: &'a [u8]) -> Self {
        Reader { b, pos: 0 }
    }
    pub fn pos(&self) -> usize {
        self.pos
    }
    pub fn remaining(&self) -> usize {
        self.b.len().saturating_sub(self.pos)
    }
    pub fn take(&mut self, n: usize) -> Result<&'a [u8], WireError> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or(WireError::LengthOverflow("reader cursor"))?;
        if end > self.b.len() {
            return Err(WireError::Truncated(self.pos));
        }
        let s = &self.b[self.pos..end];
        self.pos = end;
        Ok(s)
    }
    pub fn u8(&mut self) -> Result<u8, WireError> {
        Ok(self.take(1)?[0])
    }
    pub fn u16(&mut self) -> Result<u16, WireError> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }
    pub fn u64(&mut self) -> Result<u64, WireError> {
        Ok(u64::from_le_bytes(self.arr8()?))
    }
    pub fn f64(&mut self) -> Result<f64, WireError> {
        Ok(f64::from_le_bytes(self.arr8()?))
    }
    pub fn arr4(&mut self) -> Result<[u8; 4], WireError> {
        Ok(self.take(4)?.try_into().unwrap())
    }
    pub fn arr8(&mut self) -> Result<[u8; 8], WireError> {
        Ok(self.take(8)?.try_into().unwrap())
    }
    pub fn str_n(&mut self, n: usize) -> Result<String, WireError> {
        let at = self.pos;
        let bytes = self.take(n)?;
        let value = std::str::from_utf8(bytes).map_err(|_| WireError::InvalidUtf8(at))?;
        Ok(value.to_owned())
    }

    /// Read one scalar payload given its kind tag.
    pub fn scalar(&mut self, kind: u8) -> Result<Scalar, WireError> {
        Ok(match kind {
            tag::STR => {
                let slen = self.u16()? as usize;
                Scalar::Str(self.str_n(slen)?)
            }
            tag::F64 => Scalar::F64(finite_f64(self.f64()?, "f64 field")?),
            tag::F32 => Scalar::F32(finite_f32(
                f32::from_le_bytes(self.arr4()?),
                "f32 field",
            )?),
            tag::U64 => Scalar::U64(self.u64()?),
            tag::U32 => Scalar::U32(u32::from_le_bytes(self.arr4()?)),
            tag::S64 => Scalar::S64(i64::from_le_bytes(self.arr8()?)),
            tag::S32 => Scalar::S32(i32::from_le_bytes(self.arr4()?)),
            tag::BOOL => match self.u8()? {
                0 => Scalar::Bool(false),
                1 => Scalar::Bool(true),
                other => return Err(WireError::InvalidBool(other)),
            },
            other => return Err(WireError::UnknownKind(other)),
        })
    }
}

/// The decoded header (everything before the field section).
#[derive(Debug, Clone, PartialEq)]
pub struct Header {
    pub flags: u8,
    pub ts_wall: Option<f64>,
    pub ts: Option<f64>,
    pub seq: Option<u64>,
    /// Routing/shard key hash (fnv1a64 over the key field's bytes). Read from
    /// the header only — O(1) for routers, no field-section parse.
    pub key_hash: Option<u64>,
    pub hops: Vec<(String, f64, f64)>,
}

/// A decoded field: name plus the scalar value, or `None` when `present=0`.
#[derive(Debug, Clone, PartialEq)]
pub struct DecodedField {
    pub name: String,
    pub kind: u8,
    pub scalar: Option<Scalar>,
}

/// Decode just the header (magic, bench scalars, hops), leaving the reader
/// positioned at the start of the field-count. Cheaper than a full decode for
/// telemetry-only consumers (the collector).
pub fn read_header(r: &mut Reader<'_>) -> Result<Header, WireError> {
    let magic = r.u8()?;
    let version = r.u8()?;
    if magic != BIN_MAGIC || (version != BIN_VERSION && version != BIN_VERSION_KEYED) {
        return Err(WireError::BadMagic { magic, version });
    }
    let flags = r.u8()?;
    let bitmap = r.u8()?;
    if flags != 0 {
        return Err(WireError::InvalidFlags(flags));
    }
    let valid_bitmap = match version {
        BIN_VERSION => bitmap & !0b0111 == 0,
        BIN_VERSION_KEYED => bitmap & !0b1111 == 0 && bitmap & 0b1000 != 0,
        _ => false,
    };
    if !valid_bitmap {
        return Err(WireError::InvalidBitmap { version, bitmap });
    }
    let ts_wall = if bitmap & 1 != 0 {
        Some(finite_f64(r.f64()?, "bench ts_wall")?)
    } else {
        None
    };
    let ts = if bitmap & 2 != 0 {
        Some(finite_f64(r.f64()?, "bench ts")?)
    } else {
        None
    };
    let seq = if bitmap & 4 != 0 { Some(r.u64()?) } else { None };
    let key_hash = if bitmap & 8 != 0 { Some(r.u64()?) } else { None };

    let hop_count = r.u16()? as usize;
    let mut hops = Vec::with_capacity(hop_count);
    for _ in 0..hop_count {
        let nlen = r.u8()? as usize;
        let name = r.str_n(nlen)?;
        let enter = finite_f64(r.f64()?, "hop enter timestamp")?;
        let exit = finite_f64(r.f64()?, "hop exit timestamp")?;
        hops.push((name, enter, exit));
    }
    Ok(Header {
        flags,
        ts_wall,
        ts,
        seq,
        key_hash,
        hops,
    })
}

/// Decode header + every domain field.
pub fn decode(bytes: &[u8]) -> Result<(Header, Vec<DecodedField>), WireError> {
    let mut r = Reader::new(bytes);
    let header = read_header(&mut r)?;
    let field_count = r.u16()? as usize;
    let mut fields = Vec::with_capacity(field_count);
    for _ in 0..field_count {
        let kind = r.u8()?;
        if !known_kind(kind) {
            return Err(WireError::UnknownKind(kind));
        }
        let present = match r.u8()? {
            0 => false,
            1 => true,
            other => return Err(WireError::InvalidPresence(other)),
        };
        let nlen = r.u8()? as usize;
        let name = r.str_n(nlen)?;
        let scalar = if present { Some(r.scalar(kind)?) } else { None };
        fields.push(DecodedField { name, kind, scalar });
    }
    if r.remaining() != 0 {
        return Err(WireError::TrailingBytes(r.remaining()));
    }
    Ok((header, fields))
}

/// Decode only the telemetry header (no domain fields).
pub fn decode_header_only(bytes: &[u8]) -> Result<Header, WireError> {
    let mut r = Reader::new(bytes);
    read_header(&mut r)
}
