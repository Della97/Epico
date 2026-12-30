//! Per-stage shard ownership scheduler for stateful autoscaling.
//!
//! Coordinates zero-STW shard rebalancing across worker replicas (`0..max`),
//! synchronizes `owner_epoch` with [`StateManager`], and detects single-shard
//! hot-key skew so the autoscaler avoids futile scale-ups.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use crate::state::mailbox::{ShardedEdge, UNASSIGNED_OWNER};
use crate::state::store::StateManager;

const HANDOFF_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FluidMode {
    /// Normal autonomous autoscaler ownership.
    Normal,
    /// Pre-warmed replacement stage waiting to receive shards via fluid cutover
    /// (`assign_shards_external`); will not grab unowned shards on its own.
    Intake,
    /// Retiring stage donating shards via fluid cutover (`release_shards_external`);
    /// suppresses autonomous scaling/rebalancing until cutover finishes.
    Retiring,
}

pub(crate) struct ShardScheduler {
    edge: Arc<ShardedEdge>,
    state_mgr: Arc<StateManager>,
    /// Logical stage names belonging to this physical stage (1 when unfused,
    /// 2 when fused) whose `StateManager` shard epochs must stay in lockstep.
    logical_stages: Vec<String>,
    /// `consumer_id -> owned shard IDs`
    by_worker: HashMap<usize, Vec<usize>>,
    /// `replica_idx -> consumer_id` mapping for autoscaler callbacks.
    replica_to_consumer: HashMap<usize, usize>,
    fluid_mode: FluidMode,
}

impl ShardScheduler {
    pub(crate) fn new(
        edge: Arc<ShardedEdge>,
        state_mgr: Arc<StateManager>,
        logical_stages: Vec<String>,
        initial_mode: FluidMode,
    ) -> Self {
        Self {
            edge,
            state_mgr,
            logical_stages,
            by_worker: HashMap::new(),
            replica_to_consumer: HashMap::new(),
            fluid_mode: initial_mode,
        }
    }

    pub(crate) fn fluid_mode(&self) -> FluidMode {
        self.fluid_mode
    }

    pub(crate) fn set_fluid_mode(&mut self, mode: FluidMode) {
        self.fluid_mode = mode;
    }

    /// Release a specific batch of shards from whichever workers of this stage
    /// currently own them (used by zero-STW fluid cutover).
    pub(crate) fn release_shards_external(&mut self, shard_ids: &[usize]) -> bool {
        let mut owned_here: Vec<usize> = Vec::with_capacity(shard_ids.len());
        for &s in shard_ids {
            let mut found = false;
            for shards in self.by_worker.values_mut() {
                if let Some(pos) = shards.iter().position(|&id| id == s) {
                    shards.swap_remove(pos);
                    found = true;
                    break;
                }
            }
            if found {
                owned_here.push(s);
            }
        }
        if owned_here.is_empty() {
            return true;
        }
        self.edge.release_shards_batch(&owned_here, HANDOFF_TIMEOUT)
    }

    fn worker_load(&self, shards: &[usize]) -> u64 {
        shards.iter().map(|&s| self.edge.shard_weight(s)).sum()
    }

    /// Accept a batch of unowned shards into this pre-warmed stage, using
    /// longest-processing-time (LPT) traffic-weighted packing so every worker
    /// receives balanced actual event load, not just equal shard counts.
    pub(crate) fn assign_shards_external(&mut self, shard_ids: &[usize]) -> bool {
        let mut sorted: Vec<usize> = shard_ids.to_vec();
        sorted.sort_by_key(|&s| std::cmp::Reverse(self.edge.shard_weight(s)));
        for s in sorted {
            let dest = self
                .by_worker
                .iter()
                .filter(|(&cid, _)| self.edge.is_consumer_live(cid))
                .min_by_key(|(_, list)| (self.worker_load(list), list.len()))
                .map(|(&cid, _)| cid);
            let Some(dest_cid) = dest else {
                return false;
            };
            let Some(_epoch) = self.edge.assign_shard_with(s, dest_cid, |epoch| {
                self.state_mgr
                    .sync_shard_epoch(&self.logical_stages, s, epoch);
            }) else {
                return false;
            };
            self.by_worker.entry(dest_cid).or_default().push(s);
        }
        true
    }

    /// Complete fluid intake: transition to normal autonomous ownership and
    /// claim any remaining unassigned shards if any exist.
    pub(crate) fn finish_fluid_intake(&mut self) {
        self.fluid_mode = FluidMode::Normal;
        if let Some(&first_cid) = self.by_worker.keys().next() {
            self.assign_unowned(first_cid);
        }
    }

    /// Assign every currently unowned shard to `consumer_id` (boot / `0 -> 1`).
    pub(crate) fn assign_unowned(&mut self, consumer_id: usize) {
        let entry = self.by_worker.entry(consumer_id).or_default();
        for s in 0..self.edge.num_shards {
            if self.edge.shard_owner(s) == UNASSIGNED_OWNER {
                if self
                    .edge
                    .assign_shard_with(s, consumer_id, |epoch| {
                        self.state_mgr
                            .sync_shard_epoch(&self.logical_stages, s, epoch);
                    })
                    .is_some()
                {
                    if !entry.contains(&s) {
                        entry.push(s);
                    }
                }
            }
        }
    }

    /// Register a newly spawned worker (`replica_idx`, `consumer_id`).
    /// In `FluidMode::Normal`, claims unowned shards and rebalances hot shards
    /// onto the new worker. In `FluidMode::Intake`, registers the worker ready
    /// to receive shards externally without seizing shards from retiring stages.
    pub(crate) fn on_worker_spawned(&mut self, replica_idx: usize, consumer_id: usize) {
        self.replica_to_consumer.insert(replica_idx, consumer_id);
        self.by_worker.entry(consumer_id).or_default();
        if self.fluid_mode != FluidMode::Normal {
            return;
        }
        // First claim any unowned shards (handles cold start 0 -> 1 cleanly).
        self.assign_unowned(consumer_id);

        let n_workers = self.by_worker.len();
        if n_workers <= 1 {
            return;
        }
        let total_weight: u64 = self
            .by_worker
            .values()
            .map(|list| self.worker_load(list))
            .sum();
        let target_weight = (total_weight / n_workers as u64).max(1);
        let max_moves = (self.edge.num_shards / n_workers).max(1) * 2;
        let mut moves = 0usize;

        while moves < max_moves {
            let cur_load = self
                .by_worker
                .get(&consumer_id)
                .map(|list| self.worker_load(list))
                .unwrap_or(0);
            if cur_load >= target_weight {
                break;
            }
            // Pick the heaviest donor worker with >1 shard whose load exceeds
            // our current load.
            let donor = self
                .by_worker
                .iter()
                .filter(|(&w, shards)| w != consumer_id && shards.len() > 1)
                .map(|(&w, shards)| (w, self.worker_load(shards), shards.len()))
                .filter(|&(_, load, _)| load > cur_load)
                .max_by_key(|&(_, load, cnt)| (load, cnt))
                .map(|(w, load, _)| (w, load));
            let Some((donor_w, donor_load)) = donor else {
                break;
            };
            // Choose a shard from `donor_w` that strictly reduces the peak
            // load between donor and receiver, preferring high queue/weight.
            let shard_to_move = self.by_worker[&donor_w]
                .iter()
                .copied()
                .filter(|&s| {
                    let w = self.edge.shard_weight(s);
                    cur_load.saturating_add(w) < donor_load
                })
                .max_by_key(|&s| (self.edge.shard_len(s), self.edge.shard_weight(s)));
            let Some(s) = shard_to_move else {
                break;
            };
            if self.transfer_shard(s, donor_w, consumer_id) {
                moves += 1;
            } else {
                break;
            }
        }
    }

    /// Reassign all shards off `victim_replica` before draining it (`R -> R - 1`
    /// or `1 -> 0` scale-to-zero). Returns `true` if every shard released cleanly.
    pub(crate) fn on_worker_retiring(&mut self, victim_replica: usize) -> bool {
        let Some(cid) = self.replica_to_consumer.remove(&victim_replica) else {
            return true;
        };
        self.retire_consumer(cid, self.fluid_mode == FluidMode::Normal)
    }

    /// Clean up scheduler state after a worker thread has already exited and
    /// joined. When `reassign` is false (EOS finishing or stage stop), shards
    /// are simply released without redistributing them to sibling workers.
    pub(crate) fn on_worker_exited(&mut self, dead_replica: usize, reassign: bool) {
        let Some(cid) = self.replica_to_consumer.remove(&dead_replica) else {
            return;
        };
        let _ = self.retire_consumer(cid, reassign && self.fluid_mode == FluidMode::Normal);
    }

    fn retire_consumer(&mut self, victim_cid: usize, reassign: bool) -> bool {
        let shards = self.by_worker.remove(&victim_cid).unwrap_or_default();
        if shards.is_empty() {
            return true;
        }
        let mut all_ok = self.edge.release_shards_batch(&shards, HANDOFF_TIMEOUT);
        if !reassign {
            return all_ok;
        }
        let mut sorted = shards;
        sorted.sort_by_key(|&s| std::cmp::Reverse(self.edge.shard_weight(s)));
        for s in sorted {
            if self.edge.shard_owner(s) != UNASSIGNED_OWNER {
                all_ok = false;
                continue;
            }
            // Pick the remaining live worker with lowest traffic weight (tie-break by shard count).
            let dest = self
                .by_worker
                .iter()
                .filter(|(&w, _)| self.edge.is_consumer_live(w))
                .min_by_key(|(_, list)| (self.worker_load(list), list.len()))
                .map(|(&w, _)| w);
            if let Some(dest_w) = dest {
                if self
                    .edge
                    .assign_shard_with(s, dest_w, |epoch| {
                        self.state_mgr
                            .sync_shard_epoch(&self.logical_stages, s, epoch);
                    })
                    .is_some()
                {
                    self.by_worker.entry(dest_w).or_default().push(s);
                }
            }
            // If `dest` is None (1 -> 0 scale-to-zero), shard stays UNASSIGNED
            // while its mailbox and StateManager entries remain intact in RAM.
        }
        all_ok
    }

    /// Release all shards across all workers (used on full stage retirement / morph).
    pub(crate) fn release_all(&mut self) {
        self.replica_to_consumer.clear();
        let mut all_shards: Vec<usize> = Vec::new();
        for (_, shards) in self.by_worker.drain() {
            all_shards.extend(shards);
        }
        if !all_shards.is_empty() {
            let _ = self.edge.release_shards_batch(&all_shards, HANDOFF_TIMEOUT);
        }
    }

    /// True when the deepest-queue shard is already uncontested on its current
    /// worker (no other shard on that worker or on any other multi-shard worker
    /// has queued backlog), meaning adding more replicas cannot speed up that
    /// hot key.
    pub(crate) fn is_single_shard_bottleneck(&self) -> bool {
        if self.by_worker.is_empty() {
            return false;
        }
        let mut best_shard = None;
        let mut best_len = 0usize;
        for s in 0..self.edge.num_shards {
            let l = self.edge.shard_len(s);
            if l > best_len {
                best_len = l;
                best_shard = Some(s);
            }
        }
        let Some(hot_s) = best_shard else {
            return false;
        };
        if best_len == 0 {
            return false;
        }
        let owner = self.edge.shard_owner(hot_s);
        let Some(owner_shards) = self.by_worker.get(&owner) else {
            return false;
        };
        // If the hot shard is competing with other queued shards on the same
        // worker, spawning a new replica CAN help by isolating the hot shard.
        let owner_sibling_backlog: usize = owner_shards
            .iter()
            .filter(|&&id| id != hot_s)
            .map(|&id| self.edge.shard_len(id))
            .sum();
        if owner_sibling_backlog > 4 {
            return false;
        }
        // Only classify as single-shard bottleneck if no other worker has
        // non-trivial backlog that a new replica could absorb.
        let other_worker_pressure = self.by_worker.iter().any(|(&w, shards)| {
            w != owner
                && shards.len() > 1
                && shards.iter().any(|&id| self.edge.shard_len(id) > 16)
        });
        !other_worker_pressure
    }

    fn transfer_shard(&mut self, shard_id: usize, from_w: usize, to_w: usize) -> bool {
        if !self.edge.release_shard(shard_id, HANDOFF_TIMEOUT) {
            return false;
        }
        if let Some(list) = self.by_worker.get_mut(&from_w) {
            list.retain(|&id| id != shard_id);
        }
        if self
            .edge
            .assign_shard_with(shard_id, to_w, |epoch| {
                self.state_mgr
                    .sync_shard_epoch(&self.logical_stages, shard_id, epoch);
            })
            .is_some()
        {
            self.by_worker.entry(to_w).or_default().push(shard_id);
            true
        } else {
            false
        }
    }
}
