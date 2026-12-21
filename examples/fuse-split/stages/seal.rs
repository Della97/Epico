// C: audit seal. Cheap for a normal reading, very expensive for an anomaly, so
// its cost follows the anomaly share of the stream: ~2% in phase 1, ~80% in
// the phase-2 storm. Narrow (max 2): the phase-2 bottleneck.

use epico_sdk::stage;

const SPIN_NORMAL: u32 = 1_000;
const SPIN_ANOMALY: u32 = 300_000;

#[inline(never)]
fn work(seed: f64, n: u32) -> f64 {
    let mut acc = seed;
    for i in 0..n {
        acc = acc * 1.000_000_1 + (i as f64) * 1e-12;
    }
    acc
}

stage! {
    fn seal(ev: Reading) -> Reading {
        let n = if ev.anomaly { SPIN_ANOMALY } else { SPIN_NORMAL };
        let acc = work(ev.value, n);
        Reading { value: if acc.is_finite() { ev.value } else { -1.0 }, ..ev }
    }
}
