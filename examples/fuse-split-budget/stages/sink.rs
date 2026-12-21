// Terminal stage.

use epico_sdk::stage;

stage! {
    fn sink(ev: Reading) -> Reading {
        ev
    }
}
