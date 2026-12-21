// Stage: ingest — the head; its fan-out copies every event to both branches.

use epico_sdk::stage;

stage! {
    fn ingest(ev: Reading) -> Reading {
        ev
    }
}
