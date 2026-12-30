// Stateful `elm` stage: per-key count-based sliding-window moving average (N = 5).
//
// State blob layout (52 bytes LE):
//   [0..8]   count: u64
//   [8..12]  pos: u32
//   [12..52] ring: [f64; 5]
//
// Compute work matches `fuse-split-reverse/stages/elm.rs` so Phase 1
// (high rate, 2% anomaly) makes `elm` the dominant bottleneck requiring `fuse ash -> elm`.

use epico_sdk::stateful_stage;

const SPIN_NORMAL: u32 = 60_000;
const SPIN_ANOMALY: u32 = 1_000;
const WINDOW: usize = 5;
const STATE_LEN: usize = 8 + 4 + WINDOW * 8;

#[inline(never)]
fn work(seed: f64, n: u32) -> f64 {
    let mut acc = seed;
    for i in 0..n {
        acc = acc * 1.000_000_1 + (i as f64) * 1e-12;
    }
    acc
}

stateful_stage! {
    fn elm(ev: MapleOut, state: Option<Vec<u8>>) -> (ElmOut, Option<Vec<u8>>) {
        let n = if ev.anomaly { SPIN_ANOMALY } else { SPIN_NORMAL };
        let acc = work(ev.value, n);
        let value = if acc.is_finite() { ev.value * 0.98 + 0.5 } else { -1.0 };

        let (mut count, mut pos, mut ring) = match state.as_deref() {
            Some(bytes) if bytes.len() == STATE_LEN => {
                let count = u64::from_le_bytes(bytes[0..8].try_into().unwrap());
                let pos = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize % WINDOW;
                let mut ring = [0.0_f64; WINDOW];
                for i in 0..WINDOW {
                    let off = 12 + i * 8;
                    ring[i] = f64::from_le_bytes(bytes[off..off + 8].try_into().unwrap());
                }
                (count, pos, ring)
            }
            _ => (0u64, 0usize, [0.0_f64; WINDOW]),
        };

        ring[pos] = value;
        pos = (pos + 1) % WINDOW;
        count += 1;

        let active = (count as usize).min(WINDOW);
        let mut sum = 0.0_f64;
        for i in 0..active {
            sum += ring[i];
        }
        let mavg = sum / (active as f64);

        let mut next = Vec::with_capacity(STATE_LEN);
        next.extend_from_slice(&count.to_le_bytes());
        next.extend_from_slice(&(pos as u32).to_le_bytes());
        for v in ring {
            next.extend_from_slice(&v.to_le_bytes());
        }

        let out = ElmOut {
            sensor_id: ev.sensor_id,
            key_seq: ev.key_seq,
            value,
            anomaly: ev.anomaly,
            ema: ev.ema,
            anom_streak: ev.anom_streak,
            mavg,
            count,
        };
        (out, Some(next))
    }
}
