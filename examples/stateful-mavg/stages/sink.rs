//! Sequential-oracle sink for `stateful-mavg`.
//!
//! Independently maintains the exact single-threaded per-key sliding window
//! (`N = 5`) and verifies EVERY terminal event for:
//!   1. Strict per-key FIFO ordering (`key_seq == expected_seq`, no inversions/gaps/dups)
//!   2. Exact transformed value from `enrich`
//!   3. Bit-exact IEEE-754 moving average `avg.to_bits() == oracle_avg.to_bits()`
//!   4. Exact per-key event count `count == expected_seq + 1`
//!   5. Exact global total conservation in `finish()`

use std::collections::HashMap;
use epico_master::EventSink;

const WINDOW: usize = 5;

struct OracleKeyState {
    next_seq: u64,
    pos: usize,
    ring: [f64; WINDOW],
}

pub struct Sink {
    expected_total: u64,
    total_seen: u64,
    per_key: HashMap<String, OracleKeyState>,
    error: Option<String>,
}

impl Sink {
    pub fn new() -> Self {
        let expected_total = std::env::var("EPICO_SOURCE_COUNT")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(50_000);
        Sink {
            expected_total,
            total_seen: 0,
            per_key: HashMap::new(),
            error: None,
        }
    }

    fn verify_one(&mut self, event: &[u8]) -> Result<(), String> {
        let (sensor_id, key_seq, value, avg, count) = if epico_master::wire::is_binary(event) {
            let (_hdr, fields) =
                epico_master::wire::decode(event).map_err(|e| format!("binary decode failed: {e}"))?;
            let get_str = |name: &str| -> Result<String, String> {
                fields
                    .iter()
                    .find(|f| f.name == name)
                    .and_then(|f| match f.scalar.as_ref() {
                        Some(epico_master::wire::Scalar::Str(s)) => Some(s.clone()),
                        _ => None,
                    })
                    .ok_or_else(|| format!("missing string field {name:?}"))
            };
            let get_u64 = |name: &str| -> Result<u64, String> {
                fields
                    .iter()
                    .find(|f| f.name == name)
                    .and_then(|f| match f.scalar.as_ref() {
                        Some(epico_master::wire::Scalar::U64(v)) => Some(*v),
                        _ => None,
                    })
                    .ok_or_else(|| format!("missing u64 field {name:?}"))
            };
            let get_f64 = |name: &str| -> Result<f64, String> {
                fields
                    .iter()
                    .find(|f| f.name == name)
                    .and_then(|f| match f.scalar.as_ref() {
                        Some(epico_master::wire::Scalar::F64(v)) => Some(*v),
                        _ => None,
                    })
                    .ok_or_else(|| format!("missing f64 field {name:?}"))
            };
            (
                get_str("sensor_id")?,
                get_u64("key_seq")?,
                get_f64("value")?,
                get_f64("avg")?,
                get_u64("count")?,
            )
        } else {
            let v: serde_json::Value =
                serde_json::from_slice(event).map_err(|e| format!("JSON decode failed: {e}"))?;
            (
                v["sensor_id"]
                    .as_str()
                    .ok_or_else(|| "missing sensor_id".to_string())?
                    .to_string(),
                v["key_seq"]
                    .as_u64()
                    .ok_or_else(|| "missing key_seq".to_string())?,
                v["value"]
                    .as_f64()
                    .ok_or_else(|| "missing value".to_string())?,
                v["avg"]
                    .as_f64()
                    .ok_or_else(|| "missing avg".to_string())?,
                v["count"]
                    .as_u64()
                    .ok_or_else(|| "missing count".to_string())?,
            )
        };

        let sensor_idx: u64 = sensor_id
            .strip_prefix("sensor-")
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| format!("unexpected sensor_id format: {sensor_id:?}"))?;

        let entry = self.per_key.entry(sensor_id.clone()).or_insert(OracleKeyState {
            next_seq: 0,
            pos: 0,
            ring: [0.0; WINDOW],
        });

        if key_seq != entry.next_seq {
            return Err(format!(
                "FIFO violation on {sensor_id}: expected key_seq {}, got {key_seq}",
                entry.next_seq
            ));
        }

        let raw_val = (sensor_idx as f64) * 10.0 + ((key_seq % 97) as f64) * 0.25 + 1.5;
        let expected_val = raw_val * 2.0 + 1.0;
        if value.to_bits() != expected_val.to_bits() {
            return Err(format!(
                "value mismatch on {sensor_id}[seq={key_seq}]: expected {expected_val}, got {value}"
            ));
        }

        entry.ring[entry.pos] = expected_val;
        entry.pos = (entry.pos + 1) % WINDOW;
        entry.next_seq += 1;

        let expected_count = entry.next_seq;
        if count != expected_count {
            return Err(format!(
                "count mismatch on {sensor_id}[seq={key_seq}]: expected {expected_count}, got {count}"
            ));
        }

        let active = (expected_count as usize).min(WINDOW);
        let mut sum = 0.0_f64;
        for i in 0..active {
            sum += entry.ring[i];
        }
        let expected_avg = sum / (active as f64);
        if avg.to_bits() != expected_avg.to_bits() {
            return Err(format!(
                "BIT-EXACT avg mismatch on {sensor_id}[seq={key_seq}]: expected {expected_avg} (0x{:016x}), got {avg} (0x{:016x})",
                expected_avg.to_bits(),
                avg.to_bits()
            ));
        }

        self.total_seen += 1;
        Ok(())
    }
}

impl EventSink for Sink {
    fn consume(&mut self, event: &[u8]) {
        if self.error.is_some() {
            return;
        }
        if let Err(err) = self.verify_one(event) {
            eprintln!("[oracle-sink] FAIL: {err}");
            self.error = Some(err);
        }
    }

    fn finish(&mut self) -> Result<(), String> {
        if let Some(ref err) = self.error {
            return Err(err.clone());
        }
        if self.total_seen != self.expected_total {
            return Err(format!(
                "event conservation failed: expected {} events, sink verified {}",
                self.expected_total, self.total_seen
            ));
        }
        eprintln!(
            "[oracle-sink] BIT-EXACT PASS: verified all {} events across {} keys with zero FIFO violations",
            self.total_seen,
            self.per_key.len()
        );
        Ok(())
    }
}
