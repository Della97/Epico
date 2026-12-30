// Stateless middle stage `ash` — light CPU donor fusible with either `maple` or `elm`.

use epico_sdk::stage;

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
    fn ash(ev: MapleOut) -> MapleOut {
        let acc = work(ev.value, SPIN);
        let value = if acc.is_finite() { ev.value * 1.01 + 0.25 } else { -1.0 };
        MapleOut { value, ..ev }
    }
}
