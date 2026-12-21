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
    fn maple(ev: Reading) -> Reading {
        let n = if ev.anomaly { SPIN_ANOMALY } else { SPIN_NORMAL };
        let acc = work(ev.value, n);
        Reading { value: if acc.is_finite() { ev.value } else { -1.0 }, ..ev }
    }
}
