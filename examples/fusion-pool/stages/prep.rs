// Stage: prep — the `a` half of the fusible pair. Cheap, with a generous
// replica budget (max 6) that it rarely needs: its spare budget is what a
// fusion lends to `heavy`.

use epico_sdk::stage;

stage! {
    fn prep(ev: Reading) -> Reading {
        Reading { sensor_id: ev.sensor_id, value: ev.value.clamp(-50.0, 150.0) }
    }
}
