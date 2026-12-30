//! Key-partitioned sharded in-process transport (`ShardedEdge`).
//!
//! Producers hash each event's declared `key_field` onto a fixed virtual shard
//! `s = fnv1a64(key) % K` and push into shard `s`'s bounded FIFO mailbox.
//! Each shard is owned by at most one worker replica at any instant, ensuring
//! strict per-key FIFO ordering across horizontal scaling and morphing.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use crossbeam_queue::ArrayQueue;

use crate::inproc::Backoff;
use crate::state::{extract_key_bytes, shard_for_key};

pub(crate) const UNASSIGNED_OWNER: usize = usize::MAX;
const CONTROL_RING_CAP: usize = 64;
const BACKPRESSURE_NUM: usize = 3;
const BACKPRESSURE_DEN: usize = 4;

struct ShardMailbox {
    ring: ArrayQueue<Bytes>,
    len: AtomicUsize,
    /// Cumulative events routed to this shard; used as a cheap traffic weight
    /// so `ShardScheduler` balances workers by actual event load, not just
    /// raw shard count.
    pushed: AtomicU64,
    owner: AtomicUsize,
    owner_epoch: AtomicU64,
    release_req: AtomicBool,
    released_mu: Mutex<bool>,
    released_cv: Condvar,
}

impl ShardMailbox {
    fn new(cap: usize) -> Self {
        Self {
            ring: ArrayQueue::new(cap.max(1)),
            len: AtomicUsize::new(0),
            pushed: AtomicU64::new(0),
            owner: AtomicUsize::new(UNASSIGNED_OWNER),
            owner_epoch: AtomicU64::new(0),
            release_req: AtomicBool::new(false),
            released_mu: Mutex::new(true),
            released_cv: Condvar::new(),
        }
    }
}

/// Shared key-partitioned edge owning `K` bounded per-shard FIFO mailboxes.
pub(crate) struct ShardedEdge {
    pub key_field: String,
    pub num_shards: usize,
    shard_cap: usize,
    shards: Vec<ShardMailbox>,
    /// Separate ring for non-keyed transport control frames (EOS markers).
    control_ring: ArrayQueue<Bytes>,
    /// When true (during a fluid morph cutover), workers leave EOS control
    /// frames buffered in `control_ring` until cutover finishes.
    control_paused: AtomicBool,
    total_len: AtomicUsize,
    blocked_producers: AtomicUsize,
    /// Monotonic generator for globally unique consumer IDs so retiring and
    /// pre-warmed stages can coexist on the same `ShardedEdge` without colliding.
    next_consumer_id: AtomicUsize,
    /// Per-consumer assignment inbox keyed by `consumer_id`.
    inboxes: Mutex<HashMap<usize, Arc<Mutex<Vec<(usize, u64)>>>>>,
    /// Set of `consumer_id` with a currently live [`ShardedRx`]. Prevents
    /// assigning shards to (or waiting on release from) an already-dropped worker.
    live_consumers: Mutex<HashSet<usize>>,
}

impl ShardedEdge {
    pub(crate) fn new(key_field: String, num_shards: usize, shard_cap: usize) -> Arc<Self> {
        let k = num_shards.max(1);
        let cap = shard_cap.max(16);
        let shards = (0..k).map(|_| ShardMailbox::new(cap)).collect();
        Arc::new(Self {
            key_field,
            num_shards: k,
            shard_cap: cap,
            shards,
            control_ring: ArrayQueue::new(CONTROL_RING_CAP),
            control_paused: AtomicBool::new(false),
            total_len: AtomicUsize::new(0),
            blocked_producers: AtomicUsize::new(0),
            next_consumer_id: AtomicUsize::new(1),
            inboxes: Mutex::new(HashMap::new()),
            live_consumers: Mutex::new(HashSet::new()),
        })
    }

    pub(crate) fn set_control_paused(&self, paused: bool) {
        self.control_paused.store(paused, Ordering::SeqCst);
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.total_len.load(Ordering::Relaxed) + self.control_ring.len()
    }

    #[inline]
    pub(crate) fn shard_len(&self, shard_id: usize) -> usize {
        self.shards[shard_id].len.load(Ordering::Relaxed)
    }

    /// Observed traffic weight of `shard_id` (at least 1 so cold shards still
    /// distribute evenly by count before traffic arrives).
    #[inline]
    pub(crate) fn shard_weight(&self, shard_id: usize) -> u64 {
        self.shards[shard_id].pushed.load(Ordering::Relaxed).max(1)
    }

    pub(crate) fn max_shard_len(&self) -> usize {
        self.shards
            .iter()
            .map(|s| s.len.load(Ordering::Relaxed))
            .max()
            .unwrap_or(0)
    }

    pub(crate) fn is_backpressured(&self) -> bool {
        if self.blocked_producers.load(Ordering::Relaxed) > 0 {
            return true;
        }
        let max_len = self.max_shard_len();
        self.shard_cap > 0
            && max_len.saturating_mul(BACKPRESSURE_DEN)
                >= self.shard_cap.saturating_mul(BACKPRESSURE_NUM)
    }

    pub(crate) fn shard_owner(&self, shard_id: usize) -> usize {
        self.shards[shard_id].owner.load(Ordering::Acquire)
    }

    #[allow(dead_code)]
    pub(crate) fn shard_epoch(&self, shard_id: usize) -> u64 {
        self.shards[shard_id].owner_epoch.load(Ordering::Acquire)
    }

    /// Create a per-worker consumer handle with a globally unique `consumer_id`
    /// so multiple coexisting stages (fluid cutover) never collide on replica index.
    pub(crate) fn consumer(self: &Arc<Self>) -> ShardedRx {
        let consumer_id = self.next_consumer_id.fetch_add(1, Ordering::Relaxed);
        let inbox = {
            let mut map = self.inboxes.lock().expect("sharded inboxes poisoned");
            map.entry(consumer_id)
                .or_insert_with(|| Arc::new(Mutex::new(Vec::new())))
                .clone()
        };
        self.live_consumers
            .lock()
            .expect("live_consumers poisoned")
            .insert(consumer_id);
        ShardedRx {
            edge: self.clone(),
            consumer_id,
            inbox,
            owned: RefCell::new(Vec::new()),
            cursor: Cell::new(0),
        }
    }

    pub(crate) fn is_consumer_live(&self, consumer_id: usize) -> bool {
        self.live_consumers
            .lock()
            .expect("live_consumers poisoned")
            .contains(&consumer_id)
    }

    /// Request release on a batch of shards simultaneously so all owning workers
    /// drop them in parallel, then wait for every shard in the batch to release.
    pub(crate) fn release_shards_batch(&self, shard_ids: &[usize], timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        // Phase 1: raise `release_req` on every currently owned shard in the batch.
        for &s in shard_ids {
            let mb = &self.shards[s];
            let owner = mb.owner.load(Ordering::Acquire);
            if owner == UNASSIGNED_OWNER {
                mb.release_req.store(false, Ordering::Release);
            } else if !self.is_consumer_live(owner) {
                self.complete_release(s, owner);
            } else {
                mb.release_req.store(true, Ordering::SeqCst);
            }
        }
        // Phase 2: wait for every shard to become unassigned.
        for &s in shard_ids {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if !self.release_shard(s, remaining) {
                return false;
            }
        }
        true
    }

    /// Wait until every shard in `shard_ids` has zero buffered events.
    pub(crate) fn wait_shards_empty(&self, shard_ids: &[usize], timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut backoff = Backoff::new();
        loop {
            if shard_ids.iter().all(|&s| self.shard_len(s) == 0) {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            backoff.wait();
        }
    }

    pub(crate) fn producer(self: &Arc<Self>) -> ShardedTx {
        ShardedTx { edge: self.clone() }
    }

    /// Request the current owner of `shard_id` to release it after finishing
    /// its in-flight event, and wait until ownership is relinquished.
    pub(crate) fn release_shard(&self, shard_id: usize, timeout: Duration) -> bool {
        let mb = &self.shards[shard_id];
        let owner = mb.owner.load(Ordering::Acquire);
        if owner == UNASSIGNED_OWNER {
            mb.release_req.store(false, Ordering::Release);
            return true;
        }
        if !self.is_consumer_live(owner) {
            self.complete_release(shard_id, owner);
            return true;
        }
        mb.release_req.store(true, Ordering::SeqCst);
        let deadline = Instant::now() + timeout;
        let mut released = mb.released_mu.lock().expect("shard release mutex poisoned");
        while !*released {
            let cur_owner = mb.owner.load(Ordering::Acquire);
            if cur_owner == UNASSIGNED_OWNER {
                break;
            }
            if !self.is_consumer_live(cur_owner) {
                drop(released);
                self.complete_release(shard_id, cur_owner);
                return true;
            }
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let (guard, _) = mb
                .released_cv
                .wait_timeout(released, deadline.saturating_duration_since(now).min(Duration::from_millis(50)))
                .expect("shard release condvar poisoned");
            released = guard;
        }
        mb.release_req.store(false, Ordering::Release);
        true
    }

    /// Assign an unowned shard to `consumer_id`, advancing its ownership epoch,
    /// running `before_publish(new_epoch)` while the shard is still unowned
    /// (so `StateManager` epochs are published strictly *before* the worker can
    /// dequeue `(shard_id, new_epoch)`), and returning the new epoch (or `None`
    /// if `consumer_id` has already dropped).
    pub(crate) fn assign_shard_with<F>(
        &self,
        shard_id: usize,
        consumer_id: usize,
        before_publish: F,
    ) -> Option<u64>
    where
        F: FnOnce(u64),
    {
        let live = self.live_consumers.lock().expect("live_consumers poisoned");
        if !live.contains(&consumer_id) {
            return None;
        }
        let mb = &self.shards[shard_id];
        let new_epoch = mb.owner_epoch.fetch_add(1, Ordering::AcqRel) + 1;
        // Synchronize StateManager BEFORE making the assignment visible to the
        // worker's inbox, establishing a strict happens-before edge.
        before_publish(new_epoch);
        {
            let mut released = mb.released_mu.lock().expect("shard release mutex poisoned");
            *released = false;
        }
        mb.release_req.store(false, Ordering::Release);
        mb.owner.store(consumer_id, Ordering::Release);

        let inbox = {
            let mut map = self.inboxes.lock().expect("sharded inboxes poisoned");
            map.entry(consumer_id)
                .or_insert_with(|| Arc::new(Mutex::new(Vec::new())))
                .clone()
        };
        inbox
            .lock()
            .expect("worker shard inbox poisoned")
            .push((shard_id, new_epoch));
        drop(live);
        Some(new_epoch)
    }

    fn complete_release(&self, shard_id: usize, replica_idx: usize) {
        let mb = &self.shards[shard_id];
        let _ = mb.owner.compare_exchange(
            replica_idx,
            UNASSIGNED_OWNER,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        mb.release_req.store(false, Ordering::Release);
        let mut released = mb.released_mu.lock().expect("shard release mutex poisoned");
        *released = true;
        mb.released_cv.notify_all();
    }

    fn route_shard(&self, item: &Bytes) -> usize {
        match extract_key_bytes(item.as_ref(), &self.key_field) {
            Ok(key) => shard_for_key(&key, self.num_shards),
            // Fallback to shard 0 only if a malformed frame lacks the key;
            // downstream worker decoding will reject it loudly.
            Err(_) => 0,
        }
    }
}

#[derive(Clone)]
pub(crate) struct ShardedTx {
    edge: Arc<ShardedEdge>,
}

impl ShardedTx {
    #[inline]
    pub(crate) fn try_push(&self, item: Bytes) -> Result<(), Bytes> {
        if matches!(
            epico_wire::classify_control_frame(item.as_ref()),
            Ok(epico_wire::ControlFrame::Control(_))
        ) {
            return self.edge.control_ring.push(item);
        }
        let s = self.edge.route_shard(&item);
        let mb = &self.edge.shards[s];
        mb.ring.push(item)?;
        mb.pushed.fetch_add(1, Ordering::Relaxed);
        mb.len.fetch_add(1, Ordering::Relaxed);
        self.edge.total_len.fetch_add(1, Ordering::Release);
        Ok(())
    }

    #[inline]
    pub(crate) fn push(&self, item: Bytes, drain: &AtomicBool) -> bool {
        let is_ctrl = matches!(
            epico_wire::classify_control_frame(item.as_ref()),
            Ok(epico_wire::ControlFrame::Control(_))
        );
        if is_ctrl {
            let mut pending = match self.edge.control_ring.push(item) {
                Ok(()) => return true,
                Err(ret) => ret,
            };
            let mut backoff = Backoff::new();
            loop {
                if drain.load(Ordering::Relaxed) {
                    return false;
                }
                backoff.wait();
                match self.edge.control_ring.push(pending) {
                    Ok(()) => return true,
                    Err(ret) => pending = ret,
                }
            }
        }

        let s = self.edge.route_shard(&item);
        let mb = &self.edge.shards[s];
        let mut pending = match mb.ring.push(item) {
            Ok(()) => {
                mb.pushed.fetch_add(1, Ordering::Relaxed);
                mb.len.fetch_add(1, Ordering::Relaxed);
                self.edge.total_len.fetch_add(1, Ordering::Release);
                return true;
            }
            Err(ret) => ret,
        };
        self.edge.blocked_producers.fetch_add(1, Ordering::Relaxed);
        let mut backoff = Backoff::new();
        let ok = loop {
            if drain.load(Ordering::Relaxed) {
                break false;
            }
            backoff.wait();
            match mb.ring.push(pending) {
                Ok(()) => {
                    mb.pushed.fetch_add(1, Ordering::Relaxed);
                    mb.len.fetch_add(1, Ordering::Relaxed);
                    self.edge.total_len.fetch_add(1, Ordering::Release);
                    break true;
                }
                Err(ret) => pending = ret,
            }
        };
        self.edge.blocked_producers.fetch_sub(1, Ordering::Relaxed);
        ok
    }
}

/// Per-worker consumer handle over assigned shards of a [`ShardedEdge`].
pub(crate) struct ShardedRx {
    edge: Arc<ShardedEdge>,
    consumer_id: usize,
    inbox: Arc<Mutex<Vec<(usize, u64)>>>,
    owned: RefCell<Vec<(usize, u64)>>,
    cursor: Cell<usize>,
}

impl ShardedRx {
    #[inline]
    pub(crate) fn consumer_id(&self) -> usize {
        self.consumer_id
    }

    fn sync_ownership(&self) {
        // 1. Absorb newly assigned shards from coordinator.
        {
            let mut inc = self.inbox.lock().expect("worker shard inbox poisoned");
            if !inc.is_empty() {
                let mut owned = self.owned.borrow_mut();
                for (s, epoch) in inc.drain(..) {
                    if let Some(slot) = owned.iter_mut().find(|(id, _)| *id == s) {
                        slot.1 = epoch;
                    } else {
                        owned.push((s, epoch));
                    }
                }
            }
        }
        // 2. Relinquish any shard requested for handoff.
        let mut released_ids: Vec<usize> = Vec::new();
        {
            let mut owned = self.owned.borrow_mut();
            owned.retain(|(s, _)| {
                if self.edge.shards[*s].release_req.load(Ordering::Acquire) {
                    released_ids.push(*s);
                    false
                } else {
                    true
                }
            });
        }
        for s in released_ids {
            self.edge.complete_release(s, self.consumer_id);
        }
    }

    fn release_all_owned(&self) {
        // Drain any unabsorbed assignments first so none remain dangling.
        let mut to_release: Vec<usize> = Vec::new();
        {
            let mut inc = self.inbox.lock().expect("worker shard inbox poisoned");
            for (s, _) in inc.drain(..) {
                to_release.push(s);
            }
        }
        {
            let mut owned = self.owned.borrow_mut();
            for (s, _) in owned.drain(..) {
                if !to_release.contains(&s) {
                    to_release.push(s);
                }
            }
        }
        for s in to_release {
            self.edge.complete_release(s, self.consumer_id);
        }
    }

    fn try_pop_once(&self) -> Option<(Bytes, Option<(usize, u64)>)> {
        let owned = self.owned.borrow();
        let n = owned.len();
        if n > 0 {
            let start = self.cursor.get() % n;
            for offset in 0..n {
                let idx = (start + offset) % n;
                let (s, epoch) = owned[idx];
                let mb = &self.edge.shards[s];
                if let Some(item) = mb.ring.pop() {
                    mb.len.fetch_sub(1, Ordering::Relaxed);
                    self.edge.total_len.fetch_sub(1, Ordering::AcqRel);
                    self.cursor.set((idx + 1) % n);
                    return Some((item, Some((s, epoch))));
                }
            }
        }
        drop(owned);
        if !self.edge.control_paused.load(Ordering::Acquire)
            && (self.edge.total_len.load(Ordering::Acquire) == 0
                || self.edge.control_ring.len() >= CONTROL_RING_CAP / 2)
        {
            if let Some(ctrl) = self.edge.control_ring.pop() {
                return Some((ctrl, None));
            }
        }
        None
    }

    /// Blocking dequeue returning `(payload, Some((shard_id, owner_epoch)))`
    /// for data events and `(payload, None)` for transport control frames.
    pub(crate) fn pop(
        &self,
        drain: &AtomicBool,
        stop: &AtomicBool,
        drain_to_empty: bool,
    ) -> Option<(Bytes, Option<(usize, u64)>)> {
        let mut backoff = Backoff::new();
        loop {
            self.sync_ownership();

            if stop.load(Ordering::Relaxed) {
                self.release_all_owned();
                return None;
            }

            if drain.load(Ordering::Relaxed) {
                if drain_to_empty {
                    if let Some(ev) = self.try_pop_once() {
                        return Some(ev);
                    }
                    self.release_all_owned();
                    return None;
                } else {
                    self.release_all_owned();
                    return None;
                }
            }

            if let Some(ev) = self.try_pop_once() {
                return Some(ev);
            }

            backoff.wait();
        }
    }
}

impl Drop for ShardedRx {
    fn drop(&mut self) {
        // Remove from `live_consumers` first so no concurrent `assign_shard`
        // can enqueue new shards to this dying replica, then release all
        // currently owned/queued shards and wake any waiting `release_shard`.
        self.edge
            .live_consumers
            .lock()
            .expect("live_consumers poisoned")
            .remove(&self.consumer_id);
        self.release_all_owned();
        self.edge
            .inboxes
            .lock()
            .expect("sharded inboxes poisoned")
            .remove(&self.consumer_id);
    }
}
