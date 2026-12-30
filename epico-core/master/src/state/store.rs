//! Host-owned keyed state store keyed by `(logical_stage_name, shard_id)`.
//!
//! State lives in the process runtime outside disposable worker threads and
//! autoscalers, so horizontal scaling (`0..max`) and `fuse`/`split` morphs
//! preserve per-key history with zero serialization or copying.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{bail, Result};
use epico_engine::spec::{PipelineStage, StageStateSpec};

struct ShardState {
    owner_epoch: AtomicU64,
    entries: Mutex<HashMap<Vec<u8>, Vec<u8>>>,
}

impl ShardState {
    fn new() -> Self {
        Self {
            owner_epoch: AtomicU64::new(0),
            entries: Mutex::new(HashMap::new()),
        }
    }
}

pub(crate) struct LogicalStageState {
    pub stage_name: String,
    #[allow(dead_code)]
    pub key_field: String,
    #[allow(dead_code)]
    pub num_shards: usize,
    shards: Vec<ShardState>,
    total_keys: AtomicUsize,
    total_bytes: AtomicUsize,
    max_keys: usize,
    max_bytes: usize,
    max_entry_bytes: usize,
}

impl LogicalStageState {
    pub(crate) fn new(stage_name: String, spec: &StageStateSpec) -> Self {
        let shards = (0..spec.shards).map(|_| ShardState::new()).collect();
        Self {
            stage_name,
            key_field: spec.key_field.clone(),
            num_shards: spec.shards,
            shards,
            total_keys: AtomicUsize::new(0),
            total_bytes: AtomicUsize::new(0),
            max_keys: spec.max_keys,
            max_bytes: spec.max_bytes,
            max_entry_bytes: spec.max_entry_bytes,
        }
    }

    /// Update the active writer epoch when shard ownership transfers.
    pub(crate) fn set_shard_epoch(&self, shard_id: usize, epoch: u64) {
        self.shards[shard_id]
            .owner_epoch
            .store(epoch, Ordering::Release);
    }

    /// Read a key's state bytes, verifying that the caller holds the current
    /// ownership epoch for `shard_id`.
    pub(crate) fn get(
        &self,
        shard_id: usize,
        expected_epoch: u64,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        let shard = self
            .shards
            .get(shard_id)
            .ok_or_else(|| anyhow::anyhow!("stage {}: shard {shard_id} out of bounds", self.stage_name))?;
        let actual = shard.owner_epoch.load(Ordering::Acquire);
        if actual != expected_epoch {
            bail!(
                "stale state read on {}[shard {}]: expected epoch {}, actual {}",
                self.stage_name,
                shard_id,
                expected_epoch,
                actual
            );
        }
        let guard = shard.entries.lock().expect("state shard mutex poisoned");
        Ok(guard.get(key).cloned())
    }

    fn validate_write(
        &self,
        shard_id: usize,
        expected_epoch: u64,
        key: &[u8],
        new_val: Option<&[u8]>,
    ) -> Result<(isize, isize)> {
        let shard = self
            .shards
            .get(shard_id)
            .ok_or_else(|| anyhow::anyhow!("stage {}: shard {shard_id} out of bounds", self.stage_name))?;
        let actual = shard.owner_epoch.load(Ordering::Acquire);
        if actual != expected_epoch {
            bail!(
                "stale state write on {}[shard {}]: expected epoch {}, actual {}",
                self.stage_name,
                shard_id,
                expected_epoch,
                actual
            );
        }
        if let Some(bytes) = new_val {
            if bytes.len() > self.max_entry_bytes {
                bail!(
                    "stage {}: state entry ({} bytes) exceeds max_entry_bytes ({})",
                    self.stage_name,
                    bytes.len(),
                    self.max_entry_bytes
                );
            }
        }
        let guard = shard.entries.lock().expect("state shard mutex poisoned");
        let old = guard.get(key);
        let (delta_keys, delta_bytes): (isize, isize) = match (old, new_val) {
            (None, None) => (0, 0),
            (None, Some(v)) => (1, (key.len() + v.len()) as isize),
            (Some(old_v), None) => (-1, -((key.len() + old_v.len()) as isize)),
            (Some(old_v), Some(v)) => (0, v.len() as isize - old_v.len() as isize),
        };
        let next_keys = (self.total_keys.load(Ordering::Relaxed) as isize + delta_keys).max(0) as usize;
        let next_bytes = (self.total_bytes.load(Ordering::Relaxed) as isize + delta_bytes).max(0) as usize;
        if delta_keys > 0 && next_keys > self.max_keys {
            bail!(
                "stage {}: state key limit exceeded ({} > {})",
                self.stage_name,
                next_keys,
                self.max_keys
            );
        }
        if delta_bytes > 0 && next_bytes > self.max_bytes {
            bail!(
                "stage {}: state byte limit exceeded ({} > {})",
                self.stage_name,
                next_bytes,
                self.max_bytes
            );
        }
        Ok((delta_keys, delta_bytes))
    }

    fn apply_write(&self, shard_id: usize, key: &[u8], new_val: Option<Vec<u8>>) {
        let shard = &self.shards[shard_id];
        let mut guard = shard.entries.lock().expect("state shard mutex poisoned");
        let old = match new_val {
            Some(v) => {
                let new_len = v.len();
                let prev = guard.insert(key.to_vec(), v);
                match prev {
                    None => {
                        self.total_keys.fetch_add(1, Ordering::Relaxed);
                        self.total_bytes
                            .fetch_add(key.len() + new_len, Ordering::Relaxed);
                    }
                    Some(old_v) => {
                        if new_len >= old_v.len() {
                            self.total_bytes
                                .fetch_add(new_len - old_v.len(), Ordering::Relaxed);
                        } else {
                            self.total_bytes
                                .fetch_sub(old_v.len() - new_len, Ordering::Relaxed);
                        }
                    }
                }
                return;
            }
            None => guard.remove(key),
        };
        if let Some(old_v) = old {
            self.total_keys.fetch_sub(1, Ordering::Relaxed);
            self.total_bytes
                .fetch_sub(key.len() + old_v.len(), Ordering::Relaxed);
        }
    }

    #[allow(dead_code)]
    pub(crate) fn stats(&self) -> (usize, usize) {
        (
            self.total_keys.load(Ordering::Relaxed),
            self.total_bytes.load(Ordering::Relaxed),
        )
    }
}

/// Process-wide host state registry shared by `Deployer`, autoscalers, and workers.
#[derive(Default)]
pub(crate) struct StateManager {
    by_stage: HashMap<String, Arc<LogicalStageState>>,
}

impl StateManager {
    pub(crate) fn from_pipeline(stages: &[PipelineStage]) -> Self {
        let mut by_stage = HashMap::new();
        for st in stages {
            if let Some(spec) = &st.state {
                by_stage.insert(
                    st.name.clone(),
                    Arc::new(LogicalStageState::new(st.name.clone(), spec)),
                );
            }
        }
        Self { by_stage }
    }

    #[allow(dead_code)]
    pub(crate) fn stage(&self, logical_name: &str) -> Option<&Arc<LogicalStageState>> {
        self.by_stage.get(logical_name)
    }

    /// Synchronize the active ownership epoch across all logical stateful stages
    /// belonging to a physical stage (1 stage when unfused; up to 2 when fused).
    pub(crate) fn sync_shard_epoch(&self, logical_names: &[String], shard_id: usize, epoch: u64) {
        for name in logical_names {
            if let Some(st) = self.by_stage.get(name) {
                st.set_shard_epoch(shard_id, epoch);
            }
        }
    }

    pub(crate) fn get(
        &self,
        logical_name: &str,
        shard_id: usize,
        expected_epoch: u64,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        let st = self
            .by_stage
            .get(logical_name)
            .ok_or_else(|| anyhow::anyhow!("logical stage {logical_name:?} has no state store"))?;
        st.get(shard_id, expected_epoch, key)
    }

    /// Atomically validate and commit one or more logical-stage state writes
    /// (supporting fused chains of two co-partitioned stateful halves).
    pub(crate) fn commit_batch(
        &self,
        shard_id: usize,
        expected_epoch: u64,
        writes: Vec<(String, Vec<u8>, Option<Vec<u8>>)>,
    ) -> Result<()> {
        // Phase 1: validate epochs and memory bounds across all halves first.
        for (stage_name, key, new_val) in &writes {
            let st = self
                .by_stage
                .get(stage_name.as_str())
                .ok_or_else(|| anyhow::anyhow!("logical stage {stage_name:?} has no state store"))?;
            st.validate_write(shard_id, expected_epoch, key, new_val.as_deref())?;
        }
        // Phase 2: apply all writes (infallible once validated under single-owner invariant).
        for (stage_name, key, new_val) in writes {
            let st = &self.by_stage[stage_name.as_str()];
            st.apply_write(shard_id, &key, new_val);
        }
        Ok(())
    }
}
