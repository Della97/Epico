//! Collector-owned per-event accounting (lock-free, merged once at exit).

use std::sync::{Arc, Mutex};

use epico_logger::error;
use epico_logger::Logger;
use rand::Rng;

use super::live::LiveCollector;
use super::RunTelemetry;
use crate::envelope::TelemetryEvent;

pub(crate) const EVENTS_LIVE_CAP: usize = 20_000;
pub(crate) const LATENCY_SAMPLE_CAP: usize = 50_000;
pub(crate) const PER_STAGE_SAMPLE_CAP: usize = 4_096;
pub(crate) const PER_REPLICA_SAMPLE_CAP: usize = 512;
pub(crate) const MAX_STAGE_LABELS: usize = 256;
pub(crate) const MAX_REPLICA_LABELS: usize = 2_048;
pub(crate) const MAX_HOPS_PER_EVENT: usize = 64;
pub(crate) const MAX_HOP_LABEL_BYTES: usize = 128;
pub(crate) const RECV_BUCKET_CAP: usize = 3_600;

fn reservoir_insert<T, R: Rng + ?Sized>(
    samples: &mut Vec<T>,
    seen: u64,
    cap: usize,
    value: T,
    rng: &mut R,
) {
    if cap == 0 {
        return;
    }
    if samples.len() < cap {
        samples.push(value);
        return;
    }
    let replacement = rng.gen_range(0..seen);
    if replacement < cap as u64 {
        samples[replacement as usize] = value;
    }
}

pub(crate) struct CollectorStats {
    local: RunTelemetry,
    events_seen: u64,
    rng: rand::rngs::ThreadRng,
}

impl CollectorStats {
    pub fn new() -> Self {
        CollectorStats {
            local: RunTelemetry::default(),
            events_seen: 0,
            rng: rand::thread_rng(),
        }
    }

    /// Account one finished event (decoded directly from binary header or JSON
    /// with zero `serde_json::Value` allocation on the binary path).
    pub fn observe(
        &mut self,
        recv_wall_ts: f64,
        mono_t_s: f64,
        ev: Option<TelemetryEvent>,
        live: &mut LiveCollector,
    ) {
        let bucket = recv_wall_ts as u64;
        self.local.terminal_arrivals = self.local.terminal_arrivals.saturating_add(1);
        *self.local.recv_per_second.entry(bucket).or_default() += 1;
        if self.local.recv_per_second.len() > RECV_BUCKET_CAP {
            if let Some(oldest) = self.local.recv_per_second.keys().copied().min() {
                self.local.recv_per_second.remove(&oldest);
            }
        }

        let Some(ev) = ev else {
            self.local.latency_missing_metadata =
                self.local.latency_missing_metadata.saturating_add(1);
            return;
        };

        let mut hops_vec: Vec<(String, f64, f64)> =
            Vec::with_capacity(ev.hops.len().min(MAX_HOPS_PER_EVENT));
        for (name, enter, exit) in ev.hops.into_iter().take(MAX_HOPS_PER_EVENT) {
            if name.len() <= MAX_HOP_LABEL_BYTES
                && enter.is_finite()
                && exit.is_finite()
                && exit >= enter
            {
                hops_vec.push((name, enter, exit));
            }
        }

        for (name, enter, exit) in &hops_vec {
            let res_ms = (exit - enter) * 1000.0;
            let base = name.split('#').next().unwrap_or(name);
            if let Some(seen) = self.local.per_stage_count.get_mut(base) {
                *seen = seen.saturating_add(1);
                let n = *seen;
                if let Some(samples) = self.local.per_stage_latency_ms.get_mut(base) {
                    reservoir_insert(samples, n, PER_STAGE_SAMPLE_CAP, res_ms, &mut self.rng);
                }
            } else if self.local.per_stage_count.len() < MAX_STAGE_LABELS {
                self.local.per_stage_count.insert(base.to_string(), 1);
                self.local
                    .per_stage_latency_ms
                    .insert(base.to_string(), vec![res_ms]);
            } else {
                self.local.dropped_stage_labels =
                    self.local.dropped_stage_labels.saturating_add(1);
            }

            if name.contains('#') {
                if let Some(seen) = self.local.per_replica_count.get_mut(name) {
                    *seen = seen.saturating_add(1);
                    let n = *seen;
                    if let Some(samples) = self.local.per_replica_latency_ms.get_mut(name) {
                        reservoir_insert(
                            samples,
                            n,
                            PER_REPLICA_SAMPLE_CAP,
                            res_ms,
                            &mut self.rng,
                        );
                    }
                } else if self.local.per_replica_count.len() < MAX_REPLICA_LABELS {
                    self.local.per_replica_count.insert(name.clone(), 1);
                    self.local
                        .per_replica_latency_ms
                        .insert(name.clone(), vec![res_ms]);
                } else {
                    self.local.dropped_replica_labels =
                        self.local.dropped_replica_labels.saturating_add(1);
                }
            }
        }

        let e2e_ms = match ev.ts_wall {
            Some(value) if value.is_finite() && recv_wall_ts > value => {
                Some((recv_wall_ts - value) * 1000.0)
            }
            Some(_) => {
                self.local.latency_invalid_metadata =
                    self.local.latency_invalid_metadata.saturating_add(1);
                None
            }
            None => {
                self.local.latency_missing_metadata =
                    self.local.latency_missing_metadata.saturating_add(1);
                None
            }
        };

        live.observe(mono_t_s, &hops_vec, e2e_ms);

        let Some(lat_ms) = e2e_ms else {
            return;
        };
        let bench_ts = ev.ts_wall.unwrap();

        self.local.latency_eligible = self.local.latency_eligible.saturating_add(1);
        reservoir_insert(
            &mut self.local.e2e_ms,
            self.local.latency_eligible,
            LATENCY_SAMPLE_CAP,
            lat_ms,
            &mut self.rng,
        );

        let ingress_wait_ms = hops_vec
            .first()
            .map(|(_, enter, _)| (enter - bench_ts) * 1000.0)
            .filter(|v| v.is_finite() && *v >= 0.0);
        if let Some(wait_ms) = ingress_wait_ms {
            let seen = self.local.ingress_wait_samples_seen.saturating_add(1);
            self.local.ingress_wait_samples_seen = seen;
            reservoir_insert(
                &mut self.local.ingress_wait_ms,
                seen,
                LATENCY_SAMPLE_CAP,
                wait_ms,
                &mut self.rng,
            );
        }

        self.events_seen += 1;
        reservoir_insert(
            &mut self.local.per_event_log,
            self.events_seen,
            EVENTS_LIVE_CAP,
            (mono_t_s, lat_ms, hops_vec),
            &mut self.rng,
        );
    }

    pub fn merge_into(mut self, telemetry: &Arc<Mutex<RunTelemetry>>, log: &Logger) {
        match telemetry.lock() {
            Ok(mut tel) => {
                tel.e2e_ms = std::mem::take(&mut self.local.e2e_ms);
                tel.ingress_wait_ms = std::mem::take(&mut self.local.ingress_wait_ms);
                tel.ingress_wait_samples_seen = self.local.ingress_wait_samples_seen;
                tel.terminal_arrivals = self.local.terminal_arrivals;
                tel.latency_eligible = self.local.latency_eligible;
                tel.latency_missing_metadata = self.local.latency_missing_metadata;
                tel.latency_invalid_metadata = self.local.latency_invalid_metadata;
                tel.dropped_stage_labels = self.local.dropped_stage_labels;
                tel.dropped_replica_labels = self.local.dropped_replica_labels;
                tel.recv_per_second = std::mem::take(&mut self.local.recv_per_second);
                tel.per_stage_latency_ms = std::mem::take(&mut self.local.per_stage_latency_ms);
                tel.per_stage_count = std::mem::take(&mut self.local.per_stage_count);
                tel.per_replica_latency_ms =
                    std::mem::take(&mut self.local.per_replica_latency_ms);
                tel.per_replica_count = std::mem::take(&mut self.local.per_replica_count);
                tel.per_event_log = std::mem::take(&mut self.local.per_event_log);
            }
            Err(_) => error!(log, "telemetry mutex poisoned; collector stats lost"),
        }
    }
}
