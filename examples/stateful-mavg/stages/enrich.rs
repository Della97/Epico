// Stateless front-end stage `enrich` for `stateful-mavg`.
//
// Preserves `sensor_id` and `key_seq` unchanged, transforms `value` via a
// deterministic affine map (`value * 2.0 + 1.0`), and performs a tiny pure
// compute loop so the stage has measurable per-event service time.

use epico_sdk::stage;

stage! {
    fn enrich(ev: Reading) -> Reading {
        let mut acc: u64 = ev.key_seq.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        for _ in 0..64 {
            acc = acc.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        }
        let _keep = core::hint::black_box(acc);
        Reading {
            sensor_id: ev.sensor_id,
            key_seq: ev.key_seq,
            value: ev.value * 2.0 + 1.0,
        }
    }
}
