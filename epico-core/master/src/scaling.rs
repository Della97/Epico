//! Live regulator parameters (`min`, `max`, `queue_up`).
//!
//! Stored behind a single `Mutex<ScalingSnapshot>` so `snapshot()` never
//! observes torn `min > max` pairs across concurrent updates.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use crate::config::{PipelineStage, StageSlo};

pub(crate) struct ScalingParams {
    state: Mutex<ScalingSnapshot>,
    /// Hard limit on `max`. Set when a stage sits on an SPSC mesh edge: the
    /// mesh's replica-index space is fixed at boot from the declared `max`.
    ceiling: Option<usize>,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub(crate) struct ScalingSnapshot {
    pub min: usize,
    pub max: usize,
    pub queue_up: f64,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct ScalingUpdate {
    pub min: Option<usize>,
    pub max: Option<usize>,
    pub queue_up: Option<f64>,
}

impl ScalingParams {
    pub(crate) fn from_slo(slo: &StageSlo, ceiling: Option<usize>) -> Self {
        Self {
            state: Mutex::new(ScalingSnapshot {
                min: slo.min_replicas,
                max: slo.max_replicas,
                queue_up: slo.queue_up.unwrap_or(50.0),
            }),
            ceiling,
        }
    }

    pub(crate) fn snapshot(&self) -> ScalingSnapshot {
        *self.state.lock().expect("scaling params poisoned")
    }

    fn validate(cur: ScalingSnapshot, ceiling: Option<usize>, u: &ScalingUpdate) -> Result<ScalingSnapshot, String> {
        let next = ScalingSnapshot {
            min: u.min.unwrap_or(cur.min),
            max: u.max.unwrap_or(cur.max),
            queue_up: u.queue_up.unwrap_or(cur.queue_up),
        };
        if next.max == 0 {
            return Err("max must be >= 1".into());
        }
        if next.min > next.max {
            return Err(format!("min {} > max {}", next.min, next.max));
        }
        if !(next.queue_up.is_finite() && next.queue_up > 0.0) {
            return Err(format!("queue_up must be finite and > 0, got {}", next.queue_up));
        }
        if let Some(c) = ceiling {
            if next.max > c {
                return Err(format!(
                    "max {} exceeds mesh capacity {c} (spsc edges are sized at boot)",
                    next.max
                ));
            }
        }
        Ok(next)
    }

    pub(crate) fn preview(&self, u: &ScalingUpdate) -> Result<ScalingSnapshot, String> {
        let cur = *self.state.lock().expect("scaling params poisoned");
        Self::validate(cur, self.ceiling, u)
    }

    pub(crate) fn apply(&self, u: &ScalingUpdate) -> Result<ScalingSnapshot, String> {
        let mut cur = self.state.lock().expect("scaling params poisoned");
        let next = Self::validate(*cur, self.ceiling, u)?;
        *cur = next;
        Ok(next)
    }
}

/// Per-stage parameters keyed by physical stage name.
#[derive(Default)]
pub(crate) struct ScalingTable {
    by_stage: Mutex<HashMap<String, Arc<ScalingParams>>>,
}

impl ScalingTable {
    /// Replace or create a stage's scaling entry so `do_fuse`/`do_split`
    /// always installs fresh bounds rather than reusing stale cached entries.
    pub(crate) fn set(&self, stage: &PipelineStage, ceiling: Option<usize>) -> Arc<ScalingParams> {
        let params = Arc::new(ScalingParams::from_slo(&stage.slo, ceiling));
        self.by_stage
            .lock()
            .expect("scaling table poisoned")
            .insert(stage.name.clone(), params.clone());
        params
    }

    pub(crate) fn get(&self, stage: &str) -> Option<Arc<ScalingParams>> {
        self.by_stage
            .lock()
            .expect("scaling table poisoned")
            .get(stage)
            .cloned()
    }
}

/// Shared live replica budget across all autoscalers (`sum(live_replicas) <= limit`).
///
/// When `limit` is `None`, acquisition always succeeds so legacy configs without
/// `intents.budget.max_instances` behave identically to before.
pub(crate) struct ReplicaBudget {
    limit: Option<usize>,
    used: AtomicUsize,
    /// Active stages currently at 0 replicas (reserved for 0 -> 1 cold start).
    cold_stages: AtomicUsize,
    /// Stages currently wanting to scale up but blocked by `limit`.
    starved: AtomicUsize,
}

impl ReplicaBudget {
    pub(crate) fn new(limit: Option<usize>) -> Self {
        Self {
            limit,
            used: AtomicUsize::new(0),
            cold_stages: AtomicUsize::new(0),
            starved: AtomicUsize::new(0),
        }
    }

    /// Try to reserve one replica slot.
    /// `is_cold_start = true` bypasses the cold-stage reservation so 0 -> 1
    /// always succeeds while any slot remains in `limit`.
    pub(crate) fn try_acquire(&self, is_cold_start: bool) -> bool {
        let Some(limit) = self.limit else {
            self.used.fetch_add(1, Ordering::Relaxed);
            return true;
        };
        let mut cur = self.used.load(Ordering::Acquire);
        loop {
            let reserve = if is_cold_start {
                0
            } else {
                self.cold_stages.load(Ordering::Acquire)
            };
            if cur.saturating_add(reserve) >= limit {
                return false;
            }
            match self.used.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(next) => cur = next,
            }
        }
    }

    pub(crate) fn release(&self) {
        self.used.fetch_sub(1, Ordering::Release);
    }

    pub(crate) fn inc_cold(&self) {
        self.cold_stages.fetch_add(1, Ordering::Release);
    }

    pub(crate) fn dec_cold(&self) {
        self.cold_stages.fetch_sub(1, Ordering::Release);
    }

    pub(crate) fn add_starved(&self) {
        self.starved.fetch_add(1, Ordering::Release);
    }

    pub(crate) fn sub_starved(&self) {
        self.starved.fetch_sub(1, Ordering::Release);
    }

    pub(crate) fn is_starved(&self) -> bool {
        self.starved.load(Ordering::Acquire) > 0
    }

    pub(crate) fn limit(&self) -> Option<usize> {
        self.limit
    }

    pub(crate) fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }
}
