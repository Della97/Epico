// Stage: format — cheap. format -> sink is fusible but fusing it gains nothing: a decoy.

use epico_sdk::stage;

stage! {
    fn format(ev: Reading) -> Reading {
        ev
    }
}
