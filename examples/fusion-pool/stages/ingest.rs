// Stage: ingest — the head of the chain, never fused.

use epico_sdk::stage;

stage! {
    fn ingest(ev: Reading) -> Reading {
        ev
    }
}
