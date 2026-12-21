//! Native in-process sink for the three-stage-real pipeline.
//!
//! Runs on the collector thread; `consume` is called once per finished event
//! (after the EOS marker is filtered and before host-side e2e accounting). It
//! must stay cheap, or the sink becomes the bottleneck and caps throughput the
//! same way a slow source does. Here it just counts and logs occasionally —
//! swap in file/socket writes as needed, but keep the hot path light.

use epico_master::EventSink;
use std::collections::HashSet;

pub struct Sink {
    n: u64,
    seen: HashSet<u64>,
}

impl Sink {
    pub fn new() -> Self {
        Sink { n: 0, seen: HashSet::new() }
    }
}

impl EventSink for Sink {
    fn consume(&mut self, event: &[u8]) {
        // This example doubles as the generated-workflow correctness fixture:
        // validate the source identity and the exact canonical key produced by
        // all three typed stages. A loss+duplication pair cannot hide behind a
        // matching total because every source sequence is unique here.
        let (seq, key, digest, severity) = if epico_master::wire::is_binary(event) {
            let (header, fields) = epico_master::wire::decode(event)
                .expect("terminal event must be a complete valid binary envelope");
            let string_field = |name: &str| {
                fields.iter().find(|field| field.name == name).and_then(|field| {
                    match field.scalar.as_ref() {
                        Some(epico_master::wire::Scalar::Str(value)) => Some(value.clone()),
                        _ => None,
                    }
                }).unwrap_or_else(|| panic!("terminal field `{name}` must be a string"))
            };
            (
                header.seq.expect("terminal event must preserve host sequence metadata"),
                string_field("key"),
                string_field("digest"),
                string_field("severity"),
            )
        } else {
            let value: serde_json::Value = serde_json::from_slice(event)
                .expect("terminal event must be valid JSON");
            (
                value["bench_seq"].as_u64().expect("terminal event must preserve bench_seq"),
                value["key"].as_str().expect("terminal key must be a string").to_owned(),
                value["digest"].as_str().expect("terminal digest must be a string").to_owned(),
                value["severity"].as_str().expect("terminal severity must be a string").to_owned(),
            )
        };
        assert!(self.seen.insert(seq), "duplicate terminal sequence {seq}");
        let sensor_index = (seq % std::env::var("EPICO_SOURCE_SENSORS")
            .ok().and_then(|value| value.parse::<u64>().ok()).unwrap_or(100).max(1)) as usize;
        let sensor_type = ["TEMPERATURE", "VIBRATION", "PRESSURE", "HUMIDITY", "CURRENT"]
            [sensor_index % 5];
        let zone = (b'A' + (sensor_index % 4) as u8) as char;
        let expected_key = format!("{sensor_type}|{zone}|SENSOR-{sensor_index:04}");
        assert_eq!(key, expected_key, "wrong terminal value for source sequence {seq}");
        assert_eq!(digest.len(), 32, "terminal digest must contain 16 encoded bytes");
        assert!(digest.bytes().all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()));
        assert!(matches!(severity.as_str(), "normal" | "elevated" | "high" | "critical" | "rejected"));

        self.n += 1;
        // Touch the payload so the parameter is used without real work.
        let _ = event.len();
        if self.n % 1_000_000 == 0 {
            eprintln!("[sink] consumed {} events", self.n);
        }
    }
}
