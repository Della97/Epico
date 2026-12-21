// Fan-in merge stage: combines Branch A (analytics/audit) and Branch B (fast
// hard-limit alerting) into one ordered egress stream.

use epico_sdk::stage;

stage! {
    fn join(ev: Sample) -> Sample {
        ev
    }
}
