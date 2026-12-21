// Branch A (stage 1 of 2) — calibrate.
//
// Parses Marconi100 rack/node coordinates from `node_id` (`m100-nXXXX`),
// derives residual GPU power draw (Marconi100 nodes host 4x NVIDIA V100 GPUs
// plus dual IBM POWER9 CPUs), and evaluates a multi-component radial-basis
// power-profile deviation score against empirical Marconi100 baselines.

use epico_sdk::stage;

const NODE_BASELINE_W: f64 = 720.0;
const NODE_STD_W: f64 = 220.0;
const RBF_CENTERS: usize = 384;

fn parse_node_num(id: &str) -> u32 {
    let mut n = 0u32;
    for b in id.bytes() {
        if b.is_ascii_digit() {
            n = n.saturating_mul(10).saturating_add((b - b'0') as u32);
        }
    }
    n
}

stage! {
    fn calibrate(ev: Sample) -> Sample {
        let node_num = parse_node_num(&ev.node_id);
        let rack = (node_num / 18) as f64;
        let slot = (node_num % 18) as f64;

        // Residual accelerator/board power draw per node.
        let gpu_w = (ev.node_power_w - ev.cpu_power_w - ev.mem_power_w).max(0.0);
        let gpus_per_node = if ev.num_nodes > 0 {
            (ev.num_gpus as f64 / ev.num_nodes as f64).max(1.0)
        } else {
            4.0
        };
        let z_node = (ev.node_power_w - NODE_BASELINE_W) / NODE_STD_W;
        let gpu_ratio = gpu_w / ev.node_power_w.max(1.0);
        let cpu_ratio = ev.cpu_power_w / ev.node_power_w.max(1.0);
        let mem_ratio = ev.mem_power_w / ev.node_power_w.max(1.0);

        // Multi-center radial-basis density estimate over (z_node, gpu_ratio,
        // cpu_ratio, rack-position) to score how atypical this operating point
        // is relative to Marconi100's production operating envelope.
        let mut density = 0.0f64;
        for c in 0..RBF_CENTERS {
            let cf = c as f64;
            let cz = -1.5 + (cf / RBF_CENTERS as f64) * 4.5;
            let cg = 0.35 + ((c % 8) as f64) * 0.06;
            let cc = 0.10 + ((c % 5) as f64) * 0.04;
            let cr = (c % 18) as f64;
            let dz = z_node - cz;
            let dg = (gpu_ratio - cg) * 3.0;
            let dc = (cpu_ratio - cc) * 3.0;
            let dr = (slot - cr) * 0.05 + (rack * 0.002).sin();
            let d2 = dz * dz + dg * dg + dc * dc + dr * dr;
            density += (-0.5 * d2).exp();
        }
        let norm_density = (density / RBF_CENTERS as f64).clamp(1e-6, 1.0);
        let rbf_anomaly = (-norm_density.ln() / 6.0).clamp(0.0, 1.0);
        let gpu_load_term = (gpu_w / (gpus_per_node * 250.0)).clamp(0.0, 1.5);
        let raw_score = (0.45 * rbf_anomaly
            + 0.35 * (z_node.abs() / 4.0).clamp(0.0, 1.0)
            + 0.15 * (gpu_load_term / 1.5)
            + 0.05 * mem_ratio)
            .clamp(0.0, 1.0);

        Sample {
            score: Some(raw_score),
            ..ev
        }
    }
}
