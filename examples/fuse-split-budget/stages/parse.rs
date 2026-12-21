// A: light per-event decode (8x the fuse-split spin count). Its caps are
// sized to its own small peak, so it has little to lend.

use epico_sdk::stage;

/// Spin iterations of real, unremovable CPU.
const SPIN: u32 = 12_000;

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
