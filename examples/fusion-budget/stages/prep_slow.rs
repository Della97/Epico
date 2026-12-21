// Stage: prep (balanced variant) — the `a` half of the fusible pair. ~100 us
// of real CPU per event, the same as `heavy`: the control case of
// balanced.yaml, where fusing adds no capacity.
//
// Same fairness rules as heavy: CPU, not sleep, and the result feeds a branch
// on the output so it cannot be removed, while the output stays deterministic.

use epico_sdk::stage;

const SPIN: u32 = 60_000;

#[inline(never)]
fn work(seed: f64) -> f64 {
    let mut acc = seed;
    for i in 0..SPIN {
        acc = acc * 1.000_000_1 + (i as f64) * 1e-12;
    }
    acc
}

stage! {
    fn prep(ev: Reading) -> Reading {
        let acc = work(ev.value);
        Reading {
            sensor_id: ev.sensor_id,
            value: if acc.is_finite() { ev.value.clamp(-50.0, 150.0) } else { -1.0 },
        }
    }
}
