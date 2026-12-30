//! Live regulator parameters (`min`, `max`, `queue_up`).
//!
//! Stored behind a single `Mutex<ScalingSnapshot>` so `snapshot()` never
//! observes torn `min > max` pairs across concurrent updates.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use crate::config::{PipelineStage, StageSlo};

pub(crate) struct ScalingParams {
    state: Mutex<ScalingSnapshot>,
    /// Hard limit on `max`. Set when a stage sits on an SPSC mesh edge: the
    /// mesh's replica-index space is fixed at boot from the declared `max`.
    ceiling: Option<usize>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) struct ScalingSnapshot {
    pub min: usize,
    pub max: usize,
    pub queue_up: f64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct ScalingUpdate {
    pub min: Option<usize>,
    pub max: Option<usize>,
    pub queue_up: Option<f64>,
}

impl ScalingParams {
    pub(crate) fn from_slo(slo: &StageSlo, ceiling: Option<usize>) -> Self {
        Self::from_snapshot(
            ScalingSnapshot {
                min: slo.min_replicas,
                max: slo.max_replicas,
                queue_up: slo.queue_up.unwrap_or(50.0),
            },
            ceiling,
        )
    }

    pub(crate) fn from_snapshot(snap: ScalingSnapshot, ceiling: Option<usize>) -> Self {
        Self {
            state: Mutex::new(snap),
            ceiling,
        }
    }

    pub(crate) fn snapshot(&self) -> ScalingSnapshot {
        *self.state.lock().expect("scaling params poisoned")
    }

    pub(crate) fn ceiling(&self) -> Option<usize> {
        self.ceiling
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

    pub(crate) fn set_snapshot(
        &self,
        stage_name: &str,
        snap: ScalingSnapshot,
        ceiling: Option<usize>,
    ) -> Arc<ScalingParams> {
        let mut guard = self.by_stage.lock().expect("scaling table poisoned");
        let keep_ceiling = ceiling.or_else(|| guard.get(stage_name).and_then(|p| p.ceiling()));
        let params = Arc::new(ScalingParams::from_snapshot(snap, keep_ceiling));
        guard.insert(stage_name.to_owned(), params.clone());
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AcquireKind {
    /// 0 -> 1 cold start (bypasses cold-stage reservation and morph freeze).
    ColdStart,
    /// Startup or morph-replacement floor (`current < min.max(warmup_target)`).
    /// Allowed during a morph so replacement stages can reclaim the slots
    /// released by the retiring stage(s).
    Floor,
    /// Normal horizontal scale-up above floor. Deferred while a morph is in
    /// flight so unrelated stages cannot poach slots freed during teardown.
    ScaleUp,
    /// Temporary overlap during a zero-STW fluid cutover (pre-warming
    /// replacement workers while retiring workers finish their final shard wave;
    /// bounded by engine pool capacity and immediately reclaimed on retirement).
    FluidCutover,
}

/// RAII guard that pauses unrelated `ScaleUp` acquisitions while a topology
/// morph is retiring old stages and booting their replacements.
pub(crate) struct MorphBudgetGuard<'a> {
    budget: &'a ReplicaBudget,
}

impl Drop for MorphBudgetGuard<'_> {
    fn drop(&mut self) {
        self.budget.morph_in_flight.store(false, Ordering::Release);
    }
}

pub(crate) struct ReplicaBudget {
    limit: Option<usize>,
    used: AtomicUsize,
    /// Active stages currently at 0 replicas (reserved for 0 -> 1 cold start).
    cold_stages: AtomicUsize,
    /// Stages currently wanting to scale up but blocked by `limit`.
    starved: AtomicUsize,
    /// True while a topology morph is retiring/respawning stages.
    morph_in_flight: AtomicBool,
}

impl ReplicaBudget {
    pub(crate) fn new(limit: Option<usize>) -> Self {
        Self {
            limit,
            used: AtomicUsize::new(0),
            cold_stages: AtomicUsize::new(0),
            starved: AtomicUsize::new(0),
            morph_in_flight: AtomicBool::new(false),
        }
    }

    /// Defer normal `ScaleUp` acquisitions while a morph transaction retires
    /// old stages and boots their replacements.
    pub(crate) fn pause_scale_ups_for_morph(&self) -> MorphBudgetGuard<'_> {
        self.morph_in_flight.store(true, Ordering::SeqCst);
        MorphBudgetGuard { budget: self }
    }

    pub(crate) fn morph_in_flight(&self) -> bool {
        self.morph_in_flight.load(Ordering::Acquire)
    }

    /// Try to reserve one replica slot.
    /// `AcquireKind::ColdStart` bypasses the cold-stage reservation so 0 -> 1
    /// always succeeds while any slot remains in `limit`.
    pub(crate) fn try_acquire(&self, kind: AcquireKind) -> bool {
        if kind == AcquireKind::FluidCutover {
            self.used.fetch_add(1, Ordering::AcqRel);
            return true;
        }
        let Some(limit) = self.limit else {
            self.used.fetch_add(1, Ordering::Relaxed);
            return true;
        };
        if kind == AcquireKind::ScaleUp && self.morph_in_flight.load(Ordering::Acquire) {
            return false;
        }
        let mut cur = self.used.load(Ordering::Acquire);
        loop {
            let reserve = if kind == AcquireKind::ColdStart {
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

    /// Capacity for a new stage after reserving one slot per cold stage.
    pub(crate) fn available(&self) -> usize {
        self.limit.unwrap_or(usize::MAX)
            .saturating_sub(self.used())
            .saturating_sub(self.cold_stages.load(Ordering::Acquire))
    }

    pub(crate) fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn morph_freeze_blocks_scale_up_but_allows_replacement_floors() {
        let b = ReplicaBudget::new(Some(4));
        for _ in 0..4 {
            assert!(b.try_acquire(AcquireKind::ScaleUp));
        }
        assert_eq!(b.used(), 4);

        {
            let _guard = b.pause_scale_ups_for_morph();
            assert!(b.morph_in_flight());
            // Retiring stage releases 2 slots.
            b.release();
            b.release();
            // Unrelated stage must not steal freed slots via ScaleUp.
            assert!(!b.try_acquire(AcquireKind::ScaleUp));
            // Replacement stage(s) reclaim them via ColdStart + Floor.
            b.inc_cold();
            assert!(b.try_acquire(AcquireKind::ColdStart));
            b.dec_cold();
            assert!(b.try_acquire(AcquireKind::Floor));
            assert_eq!(b.used(), 4);
        }

        assert!(!b.morph_in_flight());
        b.release();
        assert!(b.try_acquire(AcquireKind::ScaleUp));
    }

    #[test]
    fn unbounded_budget_unaffected_by_morph_freeze() {
        let b = ReplicaBudget::new(None);
        let _guard = b.pause_scale_ups_for_morph();
        assert!(b.try_acquire(AcquireKind::ScaleUp));
        assert_eq!(b.used(), 1);
    }
}
