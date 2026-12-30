//! 3-phase rate-paced native source for `stateful-feasibility`.
//!
//! Emits deterministic per-key `key_seq = 0, 1, 2, ...` across `EPICO_SENSORS`
//! sensors (default 128) with configurable 3-phase durations, target rates, and
//! anomaly fractions:
//!   - Phase 1 [0, p1_s):           high rate (default 40_000 ev/s),  2% anomaly -> elm-bound
//!   - Phase 2 [p1_s, p1_s+p2_s):   med rate  (default 13_000 ev/s), 80% anomaly -> maple-bound
//!   - Phase 3 [p1+p2, p1+p2+p3_s): low rate  (default 10_000 ev/s),  2% anomaly -> off-peak
//!
//! Environment overrides allow fast verification runs (e.g. 12s+12s+6s) or full
//! paper runs (50s+50s+30s) without regenerating any dataset files.

use std::time::{Duration, Instant};
use epico_master::{wall_now, EventSource};

pub struct Source {
    sensors: usize,
    per_key_seq: Vec<u64>,
    global_seq: u64,
    start: Option<Instant>,
    p1_s: f64,
    p2_s: f64,
    p3_s: f64,
    rate1: f64,
    rate2: f64,
    rate3: f64,
    phase_start_elapsed: f64,
    phase_events: u64,
    current_phase: u8,
}

fn env_f64(key: &str, default: f64) -> f64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

impl Source {
    pub fn new() -> Self {
        let sensors = std::env::var("EPICO_SENSORS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(128usize)
            .max(1);
        Source {
            sensors,
            per_key_seq: vec![0u64; sensors],
            global_seq: 0,
            start: None,
            p1_s: env_f64("EPICO_PHASE1_S", 50.0),
            p2_s: env_f64("EPICO_PHASE2_S", 50.0),
            p3_s: env_f64("EPICO_PHASE3_S", 30.0),
            rate1: env_f64("EPICO_RATE1", 40_000.0),
            rate2: env_f64("EPICO_RATE2", 13_000.0),
            rate3: env_f64("EPICO_RATE3", 10_000.0),
            phase_start_elapsed: 0.0,
            phase_events: 0,
            current_phase: 1,
        }
    }
}

impl EventSource for Source {
    fn next_event(&mut self) -> Option<Vec<u8>> {
        let start = *self.start.get_or_insert_with(Instant::now);
        let total_s = self.p1_s + self.p2_s + self.p3_s;
        let mut elapsed = start.elapsed().as_secs_f64();
        if elapsed >= total_s {
            return None;
        }

        let (phase, rate, anom_pct) = if elapsed < self.p1_s {
            (1u8, self.rate1, 2u64)
        } else if elapsed < self.p1_s + self.p2_s {
            (2u8, self.rate2, 80u64)
        } else {
            (3u8, self.rate3, 2u64)
        };

        if phase != self.current_phase {
            self.current_phase = phase;
            self.phase_start_elapsed = elapsed;
            self.phase_events = 0;
        }

        // Token-bucket-free deterministic schedule within the current phase.
        if rate > 0.0 {
            let target_t = self.phase_start_elapsed + (self.phase_events as f64) / rate;
            if target_t > elapsed {
                let wait_s = (target_t - elapsed).min(total_s - elapsed);
                if wait_s > 0.000_05 {
                    std::thread::sleep(Duration::from_secs_f64(wait_s));
                } else {
                    while start.elapsed().as_secs_f64() < target_t {
                        std::hint::spin_loop();
                    }
                }
                elapsed = start.elapsed().as_secs_f64();
                if elapsed >= total_s {
                    return None;
                }
            }
        }

        let seq = self.global_seq;
        self.global_seq += 1;
        self.phase_events += 1;

        let sensor_idx = (seq as usize) % self.sensors;
        let key_seq = self.per_key_seq[sensor_idx];
        self.per_key_seq[sensor_idx] = key_seq + 1;

        let sensor_id = format!("sensor-{sensor_idx:04}");
        let value = (sensor_idx as f64) * 5.0 + ((key_seq % 113) as f64) * 0.25 + 1.0;
        // Deterministic pseudo-random anomaly flag with exact `anom_pct`% rate.
        let hash = seq
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407)
            >> 32;
        let anomaly = (hash % 100) < anom_pct;
        let now_wall = wall_now();

        Some(
            epico_master::wire::EventBuilder::new()
                .ts_wall(now_wall)
                .ts(now_wall)
                .seq(seq)
                .key_hash(epico_master::wire::fnv1a64(sensor_id.as_bytes()))
                .str_field("sensor_id", &sensor_id)
                .u64_field("key_seq", key_seq)
                .f64_field("value", value)
                .bool_field("anomaly", anomaly)
                .finish()
                .expect("stateful-feasibility event fits wire limits"),
        )
    }
}
