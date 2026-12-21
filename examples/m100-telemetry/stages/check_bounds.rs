// Branch B (stage 1 of 2) — check_bounds.
//
// Fast-path electrical/thermal envelope check over Marconi100 node power
// telemetry (hard node/CPU/memory watt limits). Intentionally lightweight
// compared to Branch A's RBF + SHA-256 analytics path.

use epico_sdk::stage;

const MAX_NODE_W: f64 = 1100.0;
const MAX_CPU_W: f64 = 320.0;
const MAX_MEM_W: f64 = 130.0;

stage! {
    fn check_bounds(ev: Sample) -> Sample {
        let mut margin = 0.0f64;
        // Evaluate piecewise headroom across node, CPU, and memory rails.
        let rails = [
            (ev.node_power_w, MAX_NODE_W),
            (ev.cpu_power_w, MAX_CPU_W),
            (ev.mem_power_w, MAX_MEM_W),
        ];
        for step in 0..96 {
            let scale = 0.85 + (step as f64) * 0.02;
            for (val, lim) in rails {
                let ratio = val / (lim * scale);
                margin += (ratio - 1.0).max(0.0).tanh();
            }
        }
        let breach = ev.node_power_w > MAX_NODE_W
            || ev.cpu_power_w > MAX_CPU_W
            || ev.mem_power_w > MAX_MEM_W;
        let score = (margin / 12.0).clamp(0.0, 1.0);

        Sample {
            is_anomaly: ev.is_anomaly || breach,
            score: Some(score),
            ..ev
        }
    }
}
