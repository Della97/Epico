//! Deterministic native source for `stateful-mavg`.
//!
//! Emits `EPICO_SOURCE_COUNT` events (default 50_000) across `EPICO_SOURCE_SENSORS`
//! keys (default 128). Each sensor receives strictly contiguous `key_seq = 0, 1, 2, ...`
//! with a deterministic value formula so the sink oracle can verify every event
//! bit-for-bit.
//!
//! Optional `EPICO_PAUSE_AT` / `EPICO_PAUSE_MS` injects an idle gap mid-stream to
//! exercise scale-to-zero (`1 -> 0 -> 1`) while verifying state persistence across
//! zero-replica intervals.

use epico_master::{wall_now, EventSource};

pub struct Source {
    global_seq: u64,
    count: u64,
    sensors: u64,
    pause_at: Option<u64>,
    pause_ms: u64,
    pace_us: u64,
    binary: bool,
}

impl Source {
    pub fn new() -> Self {
        let count = std::env::var("EPICO_SOURCE_COUNT")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(50_000);
        let sensors = std::env::var("EPICO_SOURCE_SENSORS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(128)
            .max(1);
        let pause_at = std::env::var("EPICO_PAUSE_AT")
            .ok()
            .and_then(|v| v.parse().ok());
        let pause_ms = std::env::var("EPICO_PAUSE_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(1200);
        let pace_us = std::env::var("EPICO_PACE_US")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let binary = std::env::var("EPICO_SOURCE_FORMAT")
            .map(|v| {
                let v = v.trim().to_ascii_lowercase();
                v == "binary" || v == "epico-binary"
            })
            .unwrap_or(true);
        Source {
            global_seq: 0,
            count,
            sensors,
            pause_at,
            pause_ms,
            pace_us,
            binary,
        }
    }
}

impl EventSource for Source {
    fn next_event(&mut self) -> Option<Vec<u8>> {
        let seq = self.global_seq;
        if seq >= self.count {
            return None;
        }
        if self.pause_at == Some(seq) && self.pause_ms > 0 {
            std::thread::sleep(std::time::Duration::from_millis(self.pause_ms));
        }
        if self.pace_us > 0 && seq % 64 == 0 {
            std::thread::sleep(std::time::Duration::from_micros(self.pace_us));
        }
        self.global_seq += 1;

        let sensor_idx = seq % self.sensors;
        let key_seq = seq / self.sensors;
        let sensor_id = format!("sensor-{sensor_idx:04}");
        // Deterministic, non-trivial floating-point value per (sensor_idx, key_seq).
        let value = (sensor_idx as f64) * 10.0 + ((key_seq % 97) as f64) * 0.25 + 1.5;
        let now_wall = wall_now();

        if self.binary {
            Some(
                epico_master::wire::EventBuilder::new()
                    .ts_wall(now_wall)
                    .ts(now_wall)
                    .seq(seq)
                    .key_hash(epico_master::wire::fnv1a64(sensor_id.as_bytes()))
                    .str_field("sensor_id", &sensor_id)
                    .u64_field("key_seq", key_seq)
                    .f64_field("value", value)
                    .finish()
                    .expect("stateful-mavg event fits wire limits"),
            )
        } else {
            serde_json::to_vec(&serde_json::json!({
                "bench_ts":      now_wall,
                "bench_ts_wall": now_wall,
                "bench_seq":     seq,
                "sensor_id":     sensor_id,
                "key_seq":       key_seq,
                "value":         value,
            }))
            .ok()
        }
    }
}
