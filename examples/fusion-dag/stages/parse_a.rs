// Stage: parse_a — the `a` half of branch A's pair. Branch A is the real bottleneck.
//
// ~50 us of real CPU per event. The work is CPU, not sleep, and its result
// feeds a branch on the output so it cannot be optimised away, while the
// emitted value stays deterministic.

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
    fn parse_a(ev: Reading) -> Reading {
        let acc = work(ev.value);
        Reading {
            sensor_id: ev.sensor_id,
            value: if acc.is_finite() {
                if ev.value > 75.0 { ev.value } else { ev.value * 0.5 }
            } else {
                -1.0
            },
        }
    }
}
