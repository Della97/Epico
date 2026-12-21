// Stage: finalize — the tail, never fused.

use epico_sdk::stage;

stage! {
    fn finalize(ev: Reading) -> Reading {
        ev
    }
}
