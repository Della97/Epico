// Stage: join — the fan-in: one queue fed by both branches, so it sees 2x the source rate. Never fusible.

use epico_sdk::stage;

stage! {
    fn join(ev: Reading) -> Reading {
        ev
    }
}
