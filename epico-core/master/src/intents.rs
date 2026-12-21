//! Intent attainment evaluation.
//!
//! Reads terminal latency and arrival rate directly from [`LiveStatsHandle`]
//! (lock-free on the collector hot path — no per-event mutex!) and resource
//! utilization from `RunTelemetry`.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::Serialize;

use crate::config::IntentsSpec;
use crate::telemetry::live::LiveStatsHandle;
use crate::telemetry::stats::round3;
use crate::telemetry::RunTelemetry;

const MIN_SAMPLES: u64 = 20;
const HISTORY_CAP: usize = 600;
const RESOURCE_STALE_S: f64 = 5.0;
const DEFAULT_WINDOW_S: u64 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Attainment {
    Met,
    Violated,
    Unavailable,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub(crate) struct Reading {
    pub status: Attainment,
    pub observed: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct IntentStatus {
    pub t_s: f64,
    pub latency: Option<Reading>,
    pub throughput: Option<Reading>,
    pub cores: Option<Reading>,
}

#[derive(Default)]
pub(crate) struct IntentState {
    history: Mutex<VecDeque<IntentStatus>>,
}

impl IntentState {
    pub(crate) fn current(&self) -> Option<IntentStatus> {
        self.history
            .lock()
            .expect("intent state poisoned")
            .back()
            .cloned()
    }

    pub(crate) fn history(&self) -> Vec<IntentStatus> {
        self.history
            .lock()
            .expect("intent state poisoned")
            .iter()
            .cloned()
            .collect()
    }

    fn publish(&self, s: IntentStatus) {
        let mut h = self.history.lock().expect("intent state poisoned");
        if h.len() >= HISTORY_CAP {
            h.pop_front();
        }
        h.push_back(s);
    }
}

fn reading(observed: Option<f64>, met: impl Fn(f64) -> bool) -> Reading {
    match observed {
        Some(v) => Reading {
            status: if met(v) {
                Attainment::Met
            } else {
                Attainment::Violated
            },
            observed: Some(v),
        },
        None => Reading {
            status: Attainment::Unavailable,
            observed: None,
        },
    }
}

pub(crate) fn run_evaluator(
    spec: IntentsSpec,
    live_stats: Arc<LiveStatsHandle>,
    telemetry: Arc<Mutex<RunTelemetry>>,
    state: Arc<IntentState>,
    test_start: Instant,
    running: Arc<AtomicBool>,
) {
    let w = spec.window_s.unwrap_or(DEFAULT_WINDOW_S).max(1);
    let cpus = crate::telemetry::resources::detect_available_cpus() as f64;
    while running.load(Ordering::Acquire) && !crate::supervisor::SHUTDOWN.load(Ordering::Acquire) {
        std::thread::sleep(Duration::from_secs(1));
        if !running.load(Ordering::Acquire) || crate::supervisor::SHUTDOWN.load(Ordering::Acquire) {
            break;
        }
        let now = test_start.elapsed().as_secs_f64();
        let snap = live_stats.load();
        let fresh = (now - snap.t_s) <= (w as f64 + 2.0);
        let latency = spec.latency.as_ref().map(|l| {
            let obs = fresh
                .then(|| snap.terminal_p99_ms(w, MIN_SAMPLES))
                .flatten();
            reading(obs, |v| v <= l.p99_ms)
        });
        let throughput = spec.throughput.as_ref().map(|t| {
            let obs = fresh.then(|| snap.terminal_rate_eps(w)).flatten();
            reading(obs, |v| v >= t.min_eps)
        });
        let cores = spec.budget.as_ref().and_then(|b| b.max_cores).map(|max| {
            let used = telemetry.lock().ok().and_then(|tel| {
                tel.resource_samples
                    .last()
                    .filter(|s| now - s.t_s <= RESOURCE_STALE_S)
                    .map(|s| s.cpu_pct as f64 / 100.0 * cpus)
            });
            reading(used, |v| v <= max)
        });
        state.publish(IntentStatus {
            t_s: round3(now),
            latency,
            throughput,
            cores,
        });
    }
}
