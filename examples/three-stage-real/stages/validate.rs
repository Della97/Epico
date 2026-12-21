// Stage 1 of 3 — validate.
//
// Ingest-side cleaning: canonicalize the sensor id, resolve the zone, convert
// the reading into SI-canonical units, then run it past a rule table. Pure
// `fn(Raw) -> Clean` — no state survives between events, so a replica can be
// spawned or drained at any point without a handoff.
//
// The per-event cost is dominated by string work and branchy table scanning,
// which is deliberate: the three stages in this pipeline each lean on a
// different resource (this one strings/branches, `score` floating point,
// `fingerprint` block-hashing) so a change in runtime overhead shows up
// against three different backdrops rather than one.
//
// REGISTRY is the cost knob. Resolving a possibly-corrupted sensor id against
// the registered sensor families by edit distance is what an ingest validator
// actually does — the registry SIZE is the dial we turn to place the pipeline
// in its target per-event cost band. See bench/README.md.

use epico_sdk::stage;

/// One validation rule: which sensor type it applies to (empty = all), the
/// accepted range in canonical units, and how much a violation contributes to
/// the reject score.
struct Rule {
    applies_to: &'static str,
    lo:         f64,
    hi:         f64,
    weight:     u32,
}

/// Rule table. Scanned in full for every event — the type filter is a cheap
/// reject, not an index, exactly as a hand-written validator would do it.
const RULES: &[Rule] = &[
    Rule { applies_to: "temperature", lo: -60.0,  hi: 160.0,  weight: 8 },
    Rule { applies_to: "temperature", lo: -40.0,  hi: 120.0,  weight: 4 },
    Rule { applies_to: "temperature", lo: -20.0,  hi: 90.0,   weight: 2 },
    Rule { applies_to: "temperature", lo: 0.0,    hi: 60.0,   weight: 1 },
    Rule { applies_to: "vibration",   lo: 0.0,    hi: 50.0,   weight: 8 },
    Rule { applies_to: "vibration",   lo: 0.0,    hi: 20.0,   weight: 4 },
    Rule { applies_to: "vibration",   lo: 0.0,    hi: 8.0,    weight: 2 },
    Rule { applies_to: "vibration",   lo: 0.0,    hi: 3.0,    weight: 1 },
    Rule { applies_to: "pressure",    lo: 0.0,    hi: 500.0,  weight: 8 },
    Rule { applies_to: "pressure",    lo: 50.0,   hi: 300.0,  weight: 4 },
    Rule { applies_to: "pressure",    lo: 80.0,   hi: 150.0,  weight: 2 },
    Rule { applies_to: "pressure",    lo: 95.0,   hi: 110.0,  weight: 1 },
    Rule { applies_to: "humidity",    lo: 0.0,    hi: 100.0,  weight: 8 },
    Rule { applies_to: "humidity",    lo: 5.0,    hi: 95.0,   weight: 4 },
    Rule { applies_to: "humidity",    lo: 20.0,   hi: 80.0,   weight: 2 },
    Rule { applies_to: "humidity",    lo: 30.0,   hi: 60.0,   weight: 1 },
    Rule { applies_to: "current",     lo: 0.0,    hi: 100.0,  weight: 8 },
    Rule { applies_to: "current",     lo: 0.0,    hi: 40.0,   weight: 4 },
    Rule { applies_to: "current",     lo: 0.0,    hi: 10.0,   weight: 2 },
    Rule { applies_to: "current",     lo: 0.5,    hi: 6.0,    weight: 1 },
    Rule { applies_to: "",            lo: -1.0e6, hi: 1.0e6,  weight: 16 },
    Rule { applies_to: "",            lo: -1.0e4, hi: 1.0e4,  weight: 8 },
    Rule { applies_to: "",            lo: -1.0e3, hi: 1.0e3,  weight: 4 },
    Rule { applies_to: "",            lo: -500.0, hi: 500.0,  weight: 2 },
];

/// Registered sensor families. An id arriving from the field may be truncated,
/// transposed or padded by whatever wrote it, so the validator resolves it to
/// the nearest registered family rather than rejecting outright. Scanned in
/// full: the best match is only known once every candidate has been scored.
const REGISTRY: &[&str] = &[
    "SENSOR-0000", "SENSOR-0001", "SENSOR-0002", "SENSOR-0003",
    "SENSOR-0004", "SENSOR-0005", "SENSOR-0006", "SENSOR-0007",
    "PROBE-0000",  "PROBE-0001",  "PROBE-0002",  "PROBE-0003",
    "GAUGE-0000",  "GAUGE-0001",  "GAUGE-0002",  "GAUGE-0003",
    "METER-0000",  "METER-0001",  "METER-0002",  "METER-0003",
    "RELAY-0000",  "RELAY-0001",  "RELAY-0002",  "RELAY-0003",
];

/// Longest id the distance scratch row is sized for. Ids longer than this are
/// truncated for matching purposes — the family prefix is what identifies the
/// sensor, and the tail is a serial that carries no matching signal.
const MAX_ID: usize = 24;

/// Levenshtein distance between `a` and `b`, capped at MAX_ID columns. Single
/// scratch row rather than a full matrix: only the previous row is ever read,
/// so the quadratic time stays but the space is linear and stack-resident.
fn edit_distance(a: &[u8], b: &[u8], row: &mut [u16; MAX_ID + 1]) -> u16 {
    let n = a.len().min(MAX_ID);
    let m = b.len().min(MAX_ID);

    for (j, cell) in row.iter_mut().enumerate().take(m + 1) {
        *cell = j as u16;
    }

    for i in 1..=n {
        let mut diag = row[0];
        row[0] = i as u16;
        for j in 1..=m {
            let above = row[j];
            let cost = if a[i - 1] == b[j - 1] { 0 } else { 1 };
            // deletion / insertion / substitution
            row[j] = (above + 1).min(row[j - 1] + 1).min(diag + cost);
            diag = above;
        }
    }
    row[m]
}

/// Resolve a canonical id to its nearest registered family. Returns the index
/// of the best match and its edit distance, so downstream can see how much
/// correction the match required rather than just trusting it.
fn resolve_family(id: &str) -> (usize, u16) {
    let id_bytes = id.as_bytes();
    let mut row = [0u16; MAX_ID + 1];
    let mut best_idx = 0usize;
    let mut best_dist = u16::MAX;

    for (idx, candidate) in REGISTRY.iter().enumerate() {
        let d = edit_distance(id_bytes, candidate.as_bytes(), &mut row);
        if d < best_dist {
            best_dist = d;
            best_idx = idx;
        }
    }
    (best_idx, best_dist)
}

/// Convert a reading into its canonical SI-ish unit. Returns the converted
/// value and the canonical unit tag. Unknown units pass through untouched —
/// a validator that silently zeroed them would hide upstream breakage.
fn to_canonical(value: f64, unit: &str) -> (f64, &'static str) {
    match unit {
        "\u{00b0}F" | "F" => ((value - 32.0) * 5.0 / 9.0, "C"),
        "\u{00b0}C" | "C" => (value, "C"),
        "K"               => (value - 273.15, "C"),
        "psi"             => (value * 6.894_757_293_168_36, "kPa"),
        "bar"             => (value * 100.0, "kPa"),
        "kPa"             => (value, "kPa"),
        "in/s"            => (value * 25.4, "mm/s"),
        "mm/s"            => (value, "mm/s"),
        "mA"              => (value / 1000.0, "A"),
        "A"               => (value, "A"),
        "%"               => (value, "%"),
        _                 => (value, "?"),
    }
}

/// Canonicalize a sensor id in place: upper-case ASCII letters, keep digits,
/// collapse every other byte to a single '-'. Character-at-a-time because the
/// ids are short and this avoids the intermediate allocations a
/// split/filter/collect chain would make.
fn canonical_id(raw: &str, out: &mut String) {
    let mut last_dash = false;
    for b in raw.bytes() {
        match b {
            b'a'..=b'z' => { out.push((b - 32) as char); last_dash = false; }
            b'A'..=b'Z' | b'0'..=b'9' => { out.push(b as char); last_dash = false; }
            _ if !last_dash => { out.push('-'); last_dash = true; }
            _ => {}
        }
    }
    while out.ends_with('-') {
        out.pop();
    }
}

/// Zone label ("zone-B") to a dense index. Falls back to 0 for anything
/// unrecognized, which the rule scan then treats as the default zone.
fn zone_index(location: &str) -> u64 {
    match location.rsplit('-').next() {
        Some(tag) if !tag.is_empty() => {
            let c = tag.as_bytes()[0];
            if c.is_ascii_alphabetic() { ((c | 0x20) - b'a') as u64 } else { 0 }
        }
        _ => 0,
    }
}

stage! {
    fn validate(ev: Raw) -> Clean {
        let sensor_type = ev.sensor_type;
        let unit        = ev.unit.unwrap_or_else(|| "?".to_string());

        let (value, canon_unit) = to_canonical(ev.value, &unit);
        let zone = zone_index(&ev.location);

        // Canonical key: TYPE|ZONE|ID. Downstream stages key on this string
        // and `fingerprint` hashes it, so it has to be stable and collision-
        // resistant across the id-formatting variants seen at ingest.
        let mut id = String::with_capacity(ev.sensor_id.len() + 4);
        canonical_id(&ev.sensor_id, &mut id);

        let mut key = String::with_capacity(sensor_type.len() + id.len() + 8);
        for b in sensor_type.bytes() {
            key.push(b.to_ascii_uppercase() as char);
        }
        key.push('|');
        key.push((b'A' + (zone as u8 % 26)) as char);
        key.push('|');
        key.push_str(&id);

        // Rule scan. Every rule is examined; the type filter rejects the
        // inapplicable ones. `reject` accumulates the weight of each range
        // the reading falls outside of, so a wildly-out-of-band value scores
        // higher than a marginal one.
        let mut reject: u32 = 0;
        let mut checked: u32 = 0;
        for rule in RULES {
            if !rule.applies_to.is_empty() && rule.applies_to != sensor_type {
                continue;
            }
            checked += 1;
            if value < rule.lo || value > rule.hi {
                reject = reject.saturating_add(rule.weight);
            }
        }

        // Resolve the id against the sensor registry. An exact match costs
        // the same as a fuzzy one — the best candidate is only known after
        // every family has been scored — so the distance is always reported.
        let (family_idx, id_distance) = resolve_family(&id);

        // A reading is valid if it cleared every rule that applied to it,
        // landed in a unit we understand, and resolved to a registered family
        // without needing more than a couple of corrections.
        let valid = reject == 0
            && checked > 0
            && canon_unit != "?"
            && id_distance <= 2;

        Clean {
            key,
            sensor_type,
            zone,
            value,
            reject: reject as u64,
            family: REGISTRY[family_idx].to_string(),
            id_distance: id_distance as u64,
            valid,
        }
    }
}
