// Stage 3 of 3 — fingerprint.
//
// Seals a scored reading: derives a stable content digest over the canonical
// key and the numeric payload, then buckets the score into a severity band.
// The digest is what a downstream store would dedupe on, so it has to depend
// on every field that makes the record distinct and on nothing else — in
// particular not on wall-clock time or replica identity, or two replicas
// would disagree about the same event.
//
// Stateless in the same sense as the other two stages: the only inputs are
// the event's own fields.
//
// ROUNDS is the cost knob. Iterated hashing is the normal way to derive a
// content key you also want to be expensive to enumerate (PBKDF-style), so
// the loop is representative rather than padding — and it is the dial we
// turn to land in the target ~10 us/event band.

use epico_sdk::stage;
use sha2::{Digest, Sha256};

/// Digest iterations. Each round re-hashes the previous digest together with
/// the domain separator, so the chain cannot be shortcut.
const ROUNDS: usize = 12;

/// Domain separator — keeps these digests from colliding with any other
/// SHA-256 use over the same bytes elsewhere in the system.
const DOMAIN: &[u8] = b"epico/fingerprint/v1";

/// Severity bands, ordered low to high. The score is in [0, 1).
fn severity_for(score: f64, valid: bool) -> &'static str {
    if !valid {
        "rejected"
    } else if score >= 0.75 {
        "critical"
    } else if score >= 0.50 {
        "high"
    } else if score >= 0.25 {
        "elevated"
    } else {
        "normal"
    }
}

/// Lower-case hex of the first `n` bytes.
fn hex(bytes: &[u8], n: usize) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(n * 2);
    for b in bytes.iter().take(n) {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

stage! {
    fn fingerprint(ev: Scored) -> Sealed {
        // Seed the chain with every field that makes this record distinct.
        // f64s go in as raw bit patterns so the digest is exact rather than
        // dependent on a decimal rendering.
        let mut hasher = Sha256::new();
        hasher.update(DOMAIN);
        hasher.update(ev.key.as_bytes());
        hasher.update(ev.value.to_bits().to_le_bytes());
        hasher.update(ev.calibrated.to_bits().to_le_bytes());
        hasher.update(ev.score.to_bits().to_le_bytes());
        hasher.update(ev.nearest_km.to_bits().to_le_bytes());
        hasher.update([ev.valid as u8]);
        let mut digest = hasher.finalize();

        // Iterate. Each round folds in the domain separator and the round
        // index so the chain is not a plain repeated hash.
        for round in 1..ROUNDS {
            let mut h = Sha256::new();
            h.update(DOMAIN);
            h.update((round as u32).to_le_bytes());
            h.update(digest);
            digest = h.finalize();
        }

        Sealed {
            key: ev.key,
            score: ev.score,
            digest: hex(&digest, 16),
            severity: severity_for(ev.score, ev.valid).to_string(),
        }
    }
}
