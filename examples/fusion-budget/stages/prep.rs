// Stage: prep — the `a` half of the fusible pair. ~50 us of real CPU per
// event: half of `heavy`, the ratio at which a 4-replica budget gains the
// most from fusing (see pipeline.yaml).
//
// Same fairness rules as heavy: CPU, not sleep, and the result feeds a branch
// on the output so it cannot be removed, while the output stays deterministic.

use epico_sdk::stage;

const SPIN: u32 = 30_000;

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
