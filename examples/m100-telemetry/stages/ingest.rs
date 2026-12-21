// Entry stage: validates and forwards Marconi100 node power telemetry to both
// the analytics/audit branch (Branch A) and the fast hard-limit safety branch
// (Branch B).

use epico_sdk::stage;

stage! {
    fn ingest(ev: Sample) -> Sample {
        Sample {
            node_power_w: ev.node_power_w.max(0.0),
            cpu_power_w: ev.cpu_power_w.max(0.0),
            mem_power_w: ev.mem_power_w.max(0.0),
            ..ev
        }
    }
}
