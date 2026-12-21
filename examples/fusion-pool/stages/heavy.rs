// Stage: heavy — the `b` half of the fusible pair, and the bottleneck.
//
// ~100 us of real CPU per event, capped at 2 replicas. On an spsc pipeline the
// cap is fixed at boot (the mesh's index space), so `set-scaling` cannot raise
// it; fusing with `prep` gives the fused stage max_prep + max_heavy = 8
// replicas, each running both halves, which is the only way to put more
// workers on this work at runtime.
//
// Same fairness rules as fusion-chain's heavy fixtures: the work is CPU, not
// sleep, and its result feeds a branch on the output so it cannot be removed,
// while the emitted value stays deterministic.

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
    fn heavy(ev: Reading) -> Reading {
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
