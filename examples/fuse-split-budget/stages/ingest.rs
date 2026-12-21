// Entry stage: clamps the reading and forwards it. Not fusible (entry).

use epico_sdk::stage;

stage! {
    fn ingest(ev: Reading) -> Reading {
        Reading { value: ev.value.max(0.0), ..ev }
    }
}
