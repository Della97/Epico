// B: constant heavy per-event calibration (the same cost in both phases).
// Narrow (max 2): the phase-1 bottleneck.

use epico_sdk::stage;

const SPIN: u32 = 60_000;

#[inline(never)]
fn work(seed: f64, n: u32) -> f64 {
    let mut acc = seed;
    for i in 0..n {
        acc = acc * 1.000_000_1 + (i as f64) * 1e-12;
    }
    acc
}

stage! {
    fn calibrate(ev: Reading) -> Reading {
        let acc = work(ev.value, SPIN);
        Reading { value: if acc.is_finite() { ev.value * 0.98 + 0.5 } else { -1.0 }, ..ev }
    }
}
