// A: light per-event decode. Cheap and wide (max 4), so it has spare replicas
// that a fused `parse_calibrate` can lend to `calibrate`.

use epico_sdk::stage;

/// Spin iterations: a few microseconds of real, unremovable CPU.
const SPIN: u32 = 1_500;

#[inline(never)]
fn work(seed: f64, n: u32) -> f64 {
    let mut acc = seed;
    for i in 0..n {
        acc = acc * 1.000_000_1 + (i as f64) * 1e-12;
    }
    acc
}

stage! {
    fn parse(ev: Reading) -> Reading {
        let acc = work(ev.value, SPIN);
        Reading { value: if acc.is_finite() { ev.value } else { -1.0 }, ..ev }
    }
}
