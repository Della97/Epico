// Terminal stage of the Marconi100 telemetry DAG.

use epico_sdk::stage;

stage! {
    fn sink(ev: Sample) -> Sample {
        ev
    }
}
