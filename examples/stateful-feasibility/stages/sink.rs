//! Sequential-oracle sink for `stateful-feasibility`.
//!
//! Independently replays BOTH stateful operators (`maple` EMA + anomaly streak,
//! `ash` affine transform, `elm` N=5 sliding-window moving average) per key and
//! asserts bit-exact IEEE-754 parity and strict per-key FIFO ordering on every
//! single event across all scaling and `fuse`/`split` transitions.

use std::collections::HashMap;
use epico_master::EventSink;

const WINDOW: usize = 5;

struct OracleState {
    next_seq: u64,
    has_maple: bool,
    ema: f64,
    anom_streak: u64,
    pos: usize,
    ring: [f64; WINDOW],
}

pub struct Sink {
    total_seen: u64,
    per_key: HashMap<String, OracleState>,
    error: Option<String>,
}

impl Sink {
    pub fn new() -> Self {
        Sink {
            total_seen: 0,
            per_key: HashMap::new(),
            error: None,
        }
    }

    fn verify_one(&mut self, event: &[u8]) -> Result<(), String> {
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
        let get_bool = |name: &str| -> Result<bool, String> {
            fields
                .iter()
                .find(|f| f.name == name)
                .and_then(|f| match f.scalar.as_ref() {
                    Some(epico_master::wire::Scalar::Bool(v)) => Some(*v),
                    _ => None,
                })
                .ok_or_else(|| format!("missing bool field {name:?}"))
        };

        let sensor_id = get_str("sensor_id")?;
        let key_seq = get_u64("key_seq")?;
        let value = get_f64("value")?;
        let anomaly = get_bool("anomaly")?;
        let ema = get_f64("ema")?;
        let anom_streak = get_u64("anom_streak")?;
        let mavg = get_f64("mavg")?;
        let count = get_u64("count")?;

        let sensor_idx: u64 = sensor_id
            .strip_prefix("sensor-")
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| format!("unexpected sensor_id: {sensor_id:?}"))?;

        let st = self.per_key.entry(sensor_id.clone()).or_insert(OracleState {
            next_seq: 0,
            has_maple: false,
            ema: 0.0,
            anom_streak: 0,
            pos: 0,
            ring: [0.0; WINDOW],
        });

        if key_seq != st.next_seq {
            return Err(format!(
                "FIFO violation on {sensor_id}: expected key_seq {}, got {key_seq}",
                st.next_seq
            ));
        }

        // 1. Source deterministic value -> maple stateful EMA + streak
        let src_val = (sensor_idx as f64) * 5.0 + ((key_seq % 113) as f64) * 0.25 + 1.0;
        if st.has_maple {
            st.ema = 0.2 * src_val + 0.8 * st.ema;
            st.anom_streak = if anomaly { st.anom_streak + 1 } else { 0 };
        } else {
            st.ema = src_val;
            st.anom_streak = if anomaly { 1 } else { 0 };
            st.has_maple = true;
        }
        if ema.to_bits() != st.ema.to_bits() {
            return Err(format!(
                "maple EMA mismatch on {sensor_id}[seq={key_seq}]: expected {}, got {ema}",
                st.ema
            ));
        }
        if anom_streak != st.anom_streak {
            return Err(format!(
                "maple anom_streak mismatch on {sensor_id}[seq={key_seq}]: expected {}, got {anom_streak}",
                st.anom_streak
            ));
        }

        // 2. ash stateless transform -> elm stateful transform + N=5 mavg
        let ash_val = src_val * 1.01 + 0.25;
        let elm_val = ash_val * 0.98 + 0.5;
        if value.to_bits() != elm_val.to_bits() {
            return Err(format!(
                "elm value mismatch on {sensor_id}[seq={key_seq}]: expected {elm_val}, got {value}"
            ));
        }

        st.ring[st.pos] = elm_val;
        st.pos = (st.pos + 1) % WINDOW;
        st.next_seq += 1;

        if count != st.next_seq {
            return Err(format!(
                "elm count mismatch on {sensor_id}[seq={key_seq}]: expected {}, got {count}",
                st.next_seq
            ));
        }
        let active = (st.next_seq as usize).min(WINDOW);
        let mut sum = 0.0_f64;
        for i in 0..active {
            sum += st.ring[i];
        }
        let expected_mavg = sum / (active as f64);
        if mavg.to_bits() != expected_mavg.to_bits() {
            return Err(format!(
                "elm BIT-EXACT mavg mismatch on {sensor_id}[seq={key_seq}]: expected {expected_mavg}, got {mavg}"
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
        if self.total_seen == 0 {
            return Err("oracle sink saw 0 events".to_string());
        }
        eprintln!(
            "[oracle-sink] BIT-EXACT PASS: verified all {} events across {} keys (maple EMA+streak + ash + elm mavg, 0 FIFO violations)",
            self.total_seen,
            self.per_key.len()
        );
        Ok(())
    }
}
