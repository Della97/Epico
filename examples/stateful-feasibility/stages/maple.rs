// Stateful `maple` stage: per-key EMA + consecutive anomaly streak counter.
//
// State blob layout (16 bytes LE):
//   [0..8]  ema: f64
//   [8..16] anom_streak: u64
//
// Compute work matches `fuse-split-reverse/stages/maple.rs` so Phase 2
// (80% anomaly) makes `maple` the dominant bottleneck requiring `fuse maple -> ash`.

use epico_sdk::stateful_stage;

const SPIN_NORMAL: u32 = 1_000;
const SPIN_ANOMALY: u32 = 300_000;
const STATE_LEN: usize = 16;

#[inline(never)]
fn work(seed: f64, n: u32) -> f64 {
    let mut acc = seed;
    for i in 0..n {
        acc = acc * 1.000_000_1 + (i as f64) * 1e-12;
    }
    acc
}

stateful_stage! {
    fn maple(ev: Reading, state: Option<Vec<u8>>) -> (MapleOut, Option<Vec<u8>>) {
        let n = if ev.anomaly { SPIN_ANOMALY } else { SPIN_NORMAL };
        let acc = work(ev.value, n);
        let value = if acc.is_finite() { ev.value } else { -1.0 };

        let (ema, anom_streak) = match state.as_deref() {
            Some(bytes) if bytes.len() == STATE_LEN => {
                let prev_ema = f64::from_le_bytes(bytes[0..8].try_into().unwrap());
                let prev_streak = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
                let next_ema = 0.2 * value + 0.8 * prev_ema;
                let next_streak = if ev.anomaly { prev_streak + 1 } else { 0 };
                (next_ema, next_streak)
            }
            _ => (value, if ev.anomaly { 1 } else { 0 }),
        };

        let mut next = Vec::with_capacity(STATE_LEN);
        next.extend_from_slice(&ema.to_le_bytes());
        next.extend_from_slice(&anom_streak.to_le_bytes());

        let out = MapleOut {
            sensor_id: ev.sensor_id,
            key_seq: ev.key_seq,
            value,
            anomaly: ev.anomaly,
            ema,
            anom_streak,
        };
        (out, Some(next))
    }
}
