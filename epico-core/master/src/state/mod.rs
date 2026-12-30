//! Host-owned keyed state, sharded FIFO mailboxes, and per-shard ownership
//! scheduling for stateful Epico stages (M3/M4).

pub(crate) mod mailbox;
pub(crate) mod scheduler;
pub(crate) mod store;

use anyhow::{bail, Result};
use epico_wire::Scalar;
use wasmtime::component::Val;

pub(crate) use mailbox::{ShardedEdge, ShardedRx, ShardedTx};
pub(crate) use scheduler::{FluidMode, ShardScheduler};
pub(crate) use store::StateManager;

/// Deterministic 64-bit shard assignment using Epico's stability-contract FNV-1a.
#[inline]
pub(crate) fn shard_for_key(key: &[u8], num_shards: usize) -> usize {
    debug_assert!(num_shards > 0);
    (epico_wire::fnv1a64(key) as usize) % num_shards
}

/// Extract canonical key bytes from a raw transport frame (binary or JSON).
pub(crate) fn extract_key_bytes(bytes: &[u8], key_field: &str) -> Result<Vec<u8>> {
    if epico_wire::is_binary(bytes) {
        let (_hdr, fields) = epico_wire::decode(bytes)?;
        for f in fields {
            if f.name == key_field {
                let Some(val) = f.scalar else {
                    bail!("key field {key_field:?} is null/absent in binary event");
                };
                return Ok(scalar_to_key_bytes(&val));
            }
        }
        bail!("key field {key_field:?} missing from binary event");
    }
    let val: serde_json::Value = serde_json::from_slice(bytes)?;
    let Some(field) = val.get(key_field) else {
        bail!("key field {key_field:?} missing from JSON event");
    };
    json_to_key_bytes(field, key_field)
}

/// Extract canonical key bytes directly from a decoded component `Val::Record`,
/// matching both `snake_case` and WIT `kebab-case` field names.
pub(crate) fn extract_key_from_val(ev: &Val, key_field: &str) -> Result<Vec<u8>> {
    let Val::Record(fields) = ev else {
        bail!("stateful event value is not a record");
    };
    let kebab = key_field.replace('_', "-");
    for (name, val) in fields {
        if name == key_field || name == &kebab {
            return val_to_key_bytes(val, key_field);
        }
    }
    bail!("key field {key_field:?} missing from decoded event record");
}

fn scalar_to_key_bytes(s: &Scalar) -> Vec<u8> {
    match s {
        Scalar::Str(v) => v.as_bytes().to_vec(),
        Scalar::U64(v) => v.to_le_bytes().to_vec(),
        Scalar::U32(v) => v.to_le_bytes().to_vec(),
        Scalar::S64(v) => v.to_le_bytes().to_vec(),
        Scalar::S32(v) => v.to_le_bytes().to_vec(),
        Scalar::F64(v) => v.to_bits().to_le_bytes().to_vec(),
        Scalar::F32(v) => v.to_bits().to_le_bytes().to_vec(),
        Scalar::Bool(v) => vec![u8::from(*v)],
    }
}

fn json_to_key_bytes(v: &serde_json::Value, key_field: &str) -> Result<Vec<u8>> {
    match v {
        serde_json::Value::String(s) => Ok(s.as_bytes().to_vec()),
        serde_json::Value::Number(n) => {
            if let Some(u) = n.as_u64() {
                Ok(u.to_le_bytes().to_vec())
            } else if let Some(i) = n.as_i64() {
                Ok(i.to_le_bytes().to_vec())
            } else if let Some(f) = n.as_f64() {
                Ok(f.to_bits().to_le_bytes().to_vec())
            } else {
                bail!("unsupported numeric key in {key_field:?}")
            }
        }
        serde_json::Value::Bool(b) => Ok(vec![u8::from(*b)]),
        other => bail!("unsupported JSON key value in {key_field:?}: {other}"),
    }
}

fn val_to_key_bytes(v: &Val, key_field: &str) -> Result<Vec<u8>> {
    match v {
        Val::Option(Some(inner)) => val_to_key_bytes(inner, key_field),
        Val::Option(None) => bail!("key field {key_field:?} is None"),
        Val::String(s) => Ok(s.as_bytes().to_vec()),
        Val::U64(u) => Ok(u.to_le_bytes().to_vec()),
        Val::U32(u) => Ok(u.to_le_bytes().to_vec()),
        Val::S64(i) => Ok(i.to_le_bytes().to_vec()),
        Val::S32(i) => Ok(i.to_le_bytes().to_vec()),
        Val::Float64(f) => Ok(f.to_bits().to_le_bytes().to_vec()),
        Val::Float32(f) => Ok(f.to_bits().to_le_bytes().to_vec()),
        Val::Bool(b) => Ok(vec![u8::from(*b)]),
        other => bail!("unsupported WIT key value in {key_field:?}: {other:?}"),
    }
}
