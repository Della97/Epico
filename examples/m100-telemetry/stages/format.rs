// Formats telemetry records for downstream archival / SIEM ingestion.

use epico_sdk::stage;

stage! {
    fn format(ev: Sample) -> Sample {
        ev
    }
}
