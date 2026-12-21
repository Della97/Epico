// Branch B (stage 2 of 2) — tag_alert.
//
// Fast-path severity tagging + lightweight FNV-1a alert key derivation.
// Keeps Branch B well below saturation so `check_bounds -> tag_alert` serves
// as a realistic non-bottleneck fusible candidate alongside Branch A.

use epico_sdk::stage;

fn fnv1a_chain(seed: u64, bytes: &[u8]) -> u64 {
    let mut h = seed;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

stage! {
    fn tag_alert(ev: Sample) -> Sample {
        let s = ev.score.unwrap_or(0.0);
        let sev = if ev.job_state == "NODE_FAIL" || ev.node_power_w > 1400.0 {
            "critical"
        } else if ev.is_anomaly || s > 0.45 {
            "high"
        } else if s > 0.15 {
            "elevated"
        } else {
            "normal"
        };

        let mut h = 0xcbf29ce484222325u64;
        for round in 0..380u64 {
            h = fnv1a_chain(h ^ round, ev.node_id.as_bytes());
            h = fnv1a_chain(h, ev.job_state.as_bytes());
            h = fnv1a_chain(h, &ev.node_power_w.to_bits().to_le_bytes());
        }

        Sample {
            severity: Some(sev.to_string()),
            digest: Some(format!("{h:016x}")),
            ..ev
        }
    }
}
