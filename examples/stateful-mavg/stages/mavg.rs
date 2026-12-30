// Stateful count-based sliding-window moving average (`N = 5`) keyed by `sensor_id`.
//
// State blob layout (little-endian, 52 bytes):
//   [0..8]   count: u64     (total events seen for this key so far)
//   [8..12]  pos: u32       (ring buffer write cursor in 0..5)
//   [12..52] ring: [f64; 5] (last up to 5 values)

use epico_sdk::stateful_stage;

const WINDOW: usize = 5;
const STATE_LEN: usize = 8 + 4 + WINDOW * 8;

stateful_stage! {
    fn mavg(ev: Reading, state: Option<Vec<u8>>) -> (Averaged, Option<Vec<u8>>) {
        // Small deterministic compute work so scaling under load triggers reliably.
        let mut spin: u64 = ev.key_seq ^ 0xA5A5_5A5A_1234_5678;
        for _ in 0..256 {
            spin = spin.wrapping_mul(2862933555777941757).wrapping_add(3037000493);
        }
        let _keep = core::hint::black_box(spin);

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

        ring[pos] = ev.value;
        pos = (pos + 1) % WINDOW;
        count += 1;

        let active = (count as usize).min(WINDOW);
        let mut sum = 0.0_f64;
        for i in 0..active {
            sum += ring[i];
        }
        let avg = sum / (active as f64);

        let mut next = Vec::with_capacity(STATE_LEN);
        next.extend_from_slice(&count.to_le_bytes());
        next.extend_from_slice(&(pos as u32).to_le_bytes());
        for v in ring {
            next.extend_from_slice(&v.to_le_bytes());
        }

        let out = Averaged {
            sensor_id: ev.sensor_id,
            key_seq: ev.key_seq,
            value: ev.value,
            avg,
            count,
        };
        (out, Some(next))
    }
}
