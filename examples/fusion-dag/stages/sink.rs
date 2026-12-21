// Stage: sink — the cheap tail.

use epico_sdk::stage;

stage! {
    fn sink(ev: Reading) -> Reading {
        ev
    }
}
