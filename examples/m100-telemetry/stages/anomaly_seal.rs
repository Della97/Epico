// Branch A (stage 2 of 2) — anomaly_seal.
//
// Combines the calibrated power-profile score with Slurm job-state signals
// (`FAILED`, `OUT_OF_MEMORY`, `NODE_FAIL`, `TIMEOUT`), assigns an operational
// severity band, and seals the canonical telemetry record with an iterated
// SHA-256 tamper-evident audit digest.

use epico_sdk::stage;
use sha2::{Digest, Sha256};

/// Iterated SHA-256 rounds for tamper-evident telemetry sealing.
const SEAL_ROUNDS: usize = 144;
const DOMAIN: &[u8] = b"epico/m100-telemetry/seal/v1";

fn state_penalty(state: &str) -> f64 {
    match state {
        "NODE_FAIL" => 0.45,
        "OUT_OF_MEMORY" => 0.35,
        "FAILED" => 0.25,
        "TIMEOUT" => 0.15,
        "CANCELLED" => 0.05,
        _ => 0.0,
    }
}

fn severity_for(score: f64) -> &'static str {
    if score >= 0.80 {
        "critical"
    } else if score >= 0.55 {
        "high"
    } else if score >= 0.30 {
        "elevated"
    } else {
        "normal"
    }
}

fn hex_prefix(bytes: &[u8], n: usize) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(n * 2);
    for b in bytes.iter().take(n) {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

stage! {
    fn anomaly_seal(ev: Sample) -> Sample {
        let base_score = ev.score.unwrap_or(0.0);
        let penalty = state_penalty(&ev.job_state);
        let combined = (base_score + penalty).clamp(0.0, 1.0);
        let is_anom = ev.is_anomaly || combined >= 0.55;
        let sev = severity_for(combined);

        let mut hasher = Sha256::new();
        hasher.update(DOMAIN);
        hasher.update(ev.node_id.as_bytes());
        hasher.update(ev.partition.as_bytes());
        hasher.update(ev.job_state.as_bytes());
        hasher.update(ev.job_id.to_le_bytes());
        hasher.update(ev.node_power_w.to_bits().to_le_bytes());
        hasher.update(ev.cpu_power_w.to_bits().to_le_bytes());
        hasher.update(ev.mem_power_w.to_bits().to_le_bytes());
        hasher.update(combined.to_bits().to_le_bytes());
        let mut digest = hasher.finalize();

        for round in 1..SEAL_ROUNDS {
            let mut h = Sha256::new();
            h.update(DOMAIN);
            h.update((round as u32).to_le_bytes());
            h.update(digest);
            digest = h.finalize();
        }

        Sample {
            is_anomaly: is_anom,
            score: Some(combined),
            severity: Some(sev.to_string()),
            digest: Some(hex_prefix(&digest, 16)),
            ..ev
        }
    }
}
