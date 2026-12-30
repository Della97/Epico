//! FastFlow-style SPSC transport for Epico local edges.
//!
//! Two pieces:
//!   * `Swsr`     -- bounded, lock-free single-producer/single-consumer ring.
//!   * `SpscMesh` -- N-producer x M-consumer edge built from N*M `Swsr` rings.
//!
//! Single-writer/single-reader ownership is enforced at runtime by `MeshTx` and
//! `MeshRx` via atomic index reservation (`producer_owners` / `consumer_owners`).
//! Raw `Swsr` and `SpscMesh` push/pop methods are private/unsafe so safe callers
//! cannot violate the SPSC contract.

use std::cell::UnsafeCell;
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::Arc;

use bytes::Bytes;

use crate::inproc::{Backoff, Edge};
use crate::state::{ShardedEdge, ShardedRx, ShardedTx};

const EMPTY: u8 = 0;
const FULL: u8 = 1;

/// 128-byte cache-line padding (eliminates false sharing on both 64B x86_64
/// and 128B Apple Silicon / ARM64 cache lines).
#[repr(align(128))]
struct CachePad<T>(T);

struct Slot {
    state: AtomicU8,
    val: UnsafeCell<MaybeUninit<Bytes>>,
}

struct ProdSide {
    idx: UnsafeCell<usize>,
    count: AtomicUsize,
}

struct ConsSide {
    idx: UnsafeCell<usize>,
    count: AtomicUsize,
}

/// Bounded lock-free SPSC ring. One producer, one consumer.
pub(crate) struct Swsr {
    slots: Box<[Slot]>,
    size: usize,
    pwrite: CachePad<ProdSide>,
    pread: CachePad<ConsSide>,
    busy: CachePad<AtomicBool>,
}

// SAFETY: Cross-thread ordering is mediated by per-slot Acquire/Release state
// bytes; `push`/`pop` are `unsafe fn` requiring exclusive single-thread access
// to the producer/consumer sides (upheld by `MeshTx`/`MeshRx`).
unsafe impl Send for Swsr {}
unsafe impl Sync for Swsr {}

impl Swsr {
    fn new(size: usize) -> Self {
        assert!(size >= 1);
        let slots = (0..size)
            .map(|_| Slot {
                state: AtomicU8::new(EMPTY),
                val: UnsafeCell::new(MaybeUninit::uninit()),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Swsr {
            slots,
            size,
            pwrite: CachePad(ProdSide {
                idx: UnsafeCell::new(0),
                count: AtomicUsize::new(0),
            }),
            pread: CachePad(ConsSide {
                idx: UnsafeCell::new(0),
                count: AtomicUsize::new(0),
            }),
            busy: CachePad(AtomicBool::new(false)),
        }
    }

    #[inline]
    fn next(&self, i: usize) -> usize {
        let n = i + 1;
        if n >= self.size {
            0
        } else {
            n
        }
    }

    /// SAFETY: Must be called by at most one producer thread at a time.
    #[inline]
    unsafe fn push(&self, item: Bytes) -> Result<(), Bytes> {
        let w = *self.pwrite.0.idx.get();
        let slot = &self.slots[w];
        if slot.state.load(Ordering::Acquire) != EMPTY {
            return Err(item);
        }
        (*slot.val.get()).write(item);
        // Bump push count before Release store of FULL so any observer that
        // synchronizes with a pop's Release store sees `pushed >= popped`.
        self.pwrite.0.count.store(
            self.pwrite.0.count.load(Ordering::Relaxed).wrapping_add(1),
            Ordering::Release,
        );
        slot.state.store(FULL, Ordering::Release);
        *self.pwrite.0.idx.get() = self.next(w);
        Ok(())
    }

    /// SAFETY: Must be called by at most one consumer thread at a time.
    #[inline]
    unsafe fn pop(&self) -> Option<Bytes> {
        let r = *self.pread.0.idx.get();
        let slot = &self.slots[r];
        if slot.state.load(Ordering::Acquire) != FULL {
            return None;
        }
        let item = (*slot.val.get()).assume_init_read();
        // Release store so `approx_len` reading `popped` with Acquire is
        // ordered after the producer's prior Release of `pushed`.
        self.pread.0.count.store(
            self.pread.0.count.load(Ordering::Relaxed).wrapping_add(1),
            Ordering::Release,
        );
        slot.state.store(EMPTY, Ordering::Release);
        *self.pread.0.idx.get() = self.next(r);
        Some(item)
    }

    /// Approximate O(1) ring occupancy.
    #[inline]
    fn approx_len(&self) -> usize {
        let popped = self.pread.0.count.load(Ordering::Acquire);
        let pushed = self.pwrite.0.count.load(Ordering::Acquire);
        pushed.saturating_sub(popped).min(self.size)
    }
}

impl Drop for Swsr {
    fn drop(&mut self) {
        for slot in self.slots.iter() {
            if slot.state.load(Ordering::Acquire) == FULL {
                unsafe {
                    let _ = (*slot.val.get()).assume_init_read();
                }
            }
        }
    }
}

/// N-producer x M-consumer edge: a mesh of N*M `Swsr` rings.
pub struct SpscMesh {
    n_prod: usize,
    n_cons: usize,
    rings: Box<[Swsr]>,
    prod_cursor: Box<[CachePad<UnsafeCell<usize>>]>,
    cons_cursor: Box<[CachePad<UnsafeCell<usize>>]>,
    closed: Box<[CachePad<AtomicBool>]>,
    waiting: AtomicUsize,
    producer_owners: Box<[AtomicU64]>,
    consumer_owners: Box<[AtomicU64]>,
}

// SAFETY: Per-index cursors and ring ends are exclusively owned by `MeshTx` /
// `MeshRx` tokens reserved via `producer_owners` / `consumer_owners`.
unsafe impl Send for SpscMesh {}
unsafe impl Sync for SpscMesh {}

impl SpscMesh {
    pub fn new(n_prod: usize, n_cons: usize, per_ring_cap: usize) -> Self {
        assert!(n_prod >= 1 && n_cons >= 1);
        let rings = (0..n_prod * n_cons)
            .map(|_| Swsr::new(per_ring_cap))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let prod_cursor = (0..n_prod)
            .map(|_| CachePad(UnsafeCell::new(0)))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let cons_cursor = (0..n_cons)
            .map(|_| CachePad(UnsafeCell::new(0)))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let closed = (0..n_cons)
            .map(|_| CachePad(AtomicBool::new(true)))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let producer_owners = (0..n_prod)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let consumer_owners = (0..n_cons)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        SpscMesh {
            n_prod,
            n_cons,
            rings,
            prod_cursor,
            cons_cursor,
            closed,
            waiting: AtomicUsize::new(0),
            producer_owners,
            consumer_owners,
        }
    }

    /// SAFETY: Caller must hold exclusive producer ownership of index `pi`.
    #[inline]
    unsafe fn push_owned(&self, pi: usize, item: Bytes) -> Result<(), Bytes> {
        debug_assert!(pi < self.n_prod);
        let cur = &mut *self.prod_cursor[pi].0.get();
        let mut item = item;
        for k in 0..self.n_cons {
            let j = (*cur + k) % self.n_cons;
            // Fast path: skip unoccupied/closed columns with a plain Relaxed
            // load instead of executing two SeqCst full barriers per probe.
            if self.closed[j].0.load(Ordering::Relaxed) {
                continue;
            }
            let ring = &self.rings[pi * self.n_cons + j];
            // Dekker close handshake on open columns: declare busy before
            // re-checking closed (both SeqCst) so close_consumer either waits
            // us out or we observe closed and abort before writing.
            ring.busy.0.store(true, Ordering::SeqCst);
            if self.closed[j].0.load(Ordering::SeqCst) {
                ring.busy.0.store(false, Ordering::Release);
                continue;
            }
            let res = ring.push(item);
            ring.busy.0.store(false, Ordering::Release);
            match res {
                Ok(()) => {
                    *cur = if j + 1 >= self.n_cons { 0 } else { j + 1 };
                    return Ok(());
                }
                Err(returned) => item = returned,
            }
        }
        Err(item)
    }

    fn close_consumer(&self, ci: usize) {
        debug_assert!(ci < self.n_cons);
        if self.closed[ci].0.swap(true, Ordering::SeqCst) {
            return;
        }
        for i in 0..self.n_prod {
            let ring = &self.rings[i * self.n_cons + ci];
            while ring.busy.0.load(Ordering::SeqCst) {
                std::hint::spin_loop();
            }
        }
    }

    fn reopen_consumer(&self, ci: usize) {
        debug_assert!(ci < self.n_cons);
        self.closed[ci].0.store(false, Ordering::SeqCst);
    }

    /// SAFETY: Caller must hold exclusive consumer ownership of index `ci`.
    #[inline]
    unsafe fn pop_owned(&self, ci: usize) -> Option<Bytes> {
        debug_assert!(ci < self.n_cons);
        let cur = &mut *self.cons_cursor[ci].0.get();
        for k in 0..self.n_prod {
            let i = (*cur + k) % self.n_prod;
            if let Some(item) = self.rings[i * self.n_cons + ci].pop() {
                *cur = if i + 1 >= self.n_prod { 0 } else { i + 1 };
                return Some(item);
            }
        }
        None
    }

    pub fn len(&self) -> usize {
        let occupancy: usize = self.rings.iter().map(|r| r.approx_len()).sum();
        self.waiting.load(Ordering::Relaxed) + occupancy
    }

    #[inline]
    pub fn has_blocked_producer(&self) -> bool {
        self.waiting.load(Ordering::Relaxed) > 0
    }
}

// ──────────────────── blocking handles + transport abstraction ─────────────

pub struct MeshTx {
    mesh: Arc<SpscMesh>,
    pi: usize,
    owner_token: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnershipError {
    side: &'static str,
    index: usize,
    generation: u64,
}

impl std::fmt::Display for OwnershipError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "SPSC {} index {} is already owned; generation {} cannot acquire it",
            self.side, self.index, self.generation
        )
    }
}

impl std::error::Error for OwnershipError {}

impl MeshTx {
    pub fn try_new(
        mesh: Arc<SpscMesh>,
        pi: usize,
        generation: u64,
    ) -> Result<Self, OwnershipError> {
        let token = generation.saturating_add(1).max(1);
        let Some(owner) = mesh.producer_owners.get(pi) else {
            return Err(OwnershipError {
                side: "producer",
                index: pi,
                generation,
            });
        };
        owner
            .compare_exchange(0, token, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| OwnershipError {
                side: "producer",
                index: pi,
                generation,
            })?;
        Ok(MeshTx {
            mesh,
            pi,
            owner_token: token,
        })
    }

    #[inline]
    pub fn try_push(&self, item: Bytes) -> Result<(), Bytes> {
        unsafe { self.mesh.push_owned(self.pi, item) }
    }

    #[inline]
    pub fn push(&self, item: Bytes, drain: &AtomicBool) -> bool {
        let mut pending = match unsafe { self.mesh.push_owned(self.pi, item) } {
            Ok(()) => return true,
            Err(back) => back,
        };
        self.mesh.waiting.fetch_add(1, Ordering::SeqCst);
        let mut backoff = Backoff::new();
        let delivered = loop {
            if drain.load(Ordering::Relaxed) {
                break false;
            }
            backoff.wait();
            match unsafe { self.mesh.push_owned(self.pi, pending) } {
                Ok(()) => break true,
                Err(back) => pending = back,
            }
        };
        self.mesh.waiting.fetch_sub(1, Ordering::SeqCst);
        delivered
    }
}

impl Drop for MeshTx {
    fn drop(&mut self) {
        let released = self.mesh.producer_owners[self.pi].compare_exchange(
            self.owner_token,
            0,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        debug_assert!(released.is_ok(), "producer ownership token changed while live");
    }
}

pub struct MeshRx {
    mesh: Arc<SpscMesh>,
    ci: usize,
    owner_token: u64,
}

impl MeshRx {
    pub fn try_new(
        mesh: Arc<SpscMesh>,
        ci: usize,
        generation: u64,
    ) -> Result<Self, OwnershipError> {
        let token = generation.saturating_add(1).max(1);
        let Some(owner) = mesh.consumer_owners.get(ci) else {
            return Err(OwnershipError {
                side: "consumer",
                index: ci,
                generation,
            });
        };
        owner
            .compare_exchange(0, token, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| OwnershipError {
                side: "consumer",
                index: ci,
                generation,
            })?;
        mesh.reopen_consumer(ci);
        Ok(MeshRx {
            mesh,
            ci,
            owner_token: token,
        })
    }

    #[inline]
    pub fn pop(&self, drain: &AtomicBool) -> Option<Bytes> {
        if drain.load(Ordering::Relaxed) {
            self.mesh.close_consumer(self.ci);
            return unsafe { self.mesh.pop_owned(self.ci) };
        }
        if let Some(item) = unsafe { self.mesh.pop_owned(self.ci) } {
            return Some(item);
        }
        let mut backoff = Backoff::new();
        loop {
            if drain.load(Ordering::Relaxed) {
                self.mesh.close_consumer(self.ci);
                return unsafe { self.mesh.pop_owned(self.ci) };
            }
            backoff.wait();
            if let Some(item) = unsafe { self.mesh.pop_owned(self.ci) } {
                return Some(item);
            }
        }
    }
}

impl Drop for MeshRx {
    fn drop(&mut self) {
        self.mesh.close_consumer(self.ci);
        let released = self.mesh.consumer_owners[self.ci].compare_exchange(
            self.owner_token,
            0,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        debug_assert!(released.is_ok(), "consumer ownership token changed while live");
    }
}

/// Per-worker INPUT handle.
pub enum EdgeIn {
    Ring(Edge),
    Mesh(MeshRx),
    Sharded(ShardedRx),
}

impl EdgeIn {
    #[inline]
    pub fn pop_with_shard(
        &self,
        drain: &AtomicBool,
        stop: &AtomicBool,
        drain_to_empty: bool,
    ) -> Option<(Bytes, Option<(usize, u64)>)> {
        match self {
            EdgeIn::Ring(e) => {
                if stop.load(Ordering::Relaxed) {
                    return None;
                }
                e.pop(drain, drain_to_empty).map(|b| (b, None))
            }
            EdgeIn::Mesh(m) => m.pop(drain).map(|b| (b, None)),
            EdgeIn::Sharded(s) => s.pop(drain, stop, drain_to_empty),
        }
    }

    #[inline]
    pub fn sharded_consumer_id(&self) -> Option<usize> {
        match self {
            EdgeIn::Sharded(s) => Some(s.consumer_id()),
            _ => None,
        }
    }

    #[inline]
    #[allow(dead_code)]
    pub fn pop(&self, drain: &AtomicBool, stop: &AtomicBool, drain_to_empty: bool) -> Option<Bytes> {
        self.pop_with_shard(drain, stop, drain_to_empty).map(|(b, _)| b)
    }
}

/// Per-worker OUTPUT handle.
pub enum EdgeOut {
    Ring(Edge),
    Mesh(MeshTx),
    Sharded(ShardedTx),
}

impl EdgeOut {
    pub(crate) fn transport_name(&self) -> &'static str {
        match self {
            EdgeOut::Ring(_) => "mpmc",
            EdgeOut::Mesh(_) => "spsc",
            EdgeOut::Sharded(_) => "sharded",
        }
    }

    #[inline]
    pub fn try_push(&self, bytes: Bytes) -> Result<(), Bytes> {
        match self {
            EdgeOut::Ring(e) => e.try_push(bytes),
            EdgeOut::Mesh(m) => m.try_push(bytes),
            EdgeOut::Sharded(s) => s.try_push(bytes),
        }
    }

    #[inline]
    pub fn push(&self, bytes: Bytes, drain: &AtomicBool) -> bool {
        match self {
            EdgeOut::Ring(e) => e.push(bytes, drain),
            EdgeOut::Mesh(m) => m.push(bytes, drain),
            EdgeOut::Sharded(s) => s.push(bytes, drain),
        }
    }
}

#[derive(Clone)]
pub enum EdgeInSrc {
    None,
    Ring(Edge),
    Mesh(Arc<SpscMesh>),
    Sharded(Arc<ShardedEdge>),
}

impl EdgeInSrc {
    pub fn try_for_replica(
        &self,
        r: usize,
        generation: u64,
    ) -> Result<Option<EdgeIn>, OwnershipError> {
        match self {
            EdgeInSrc::None => Ok(None),
            EdgeInSrc::Ring(e) => Ok(Some(EdgeIn::Ring(e.clone()))),
            EdgeInSrc::Mesh(m) => MeshRx::try_new(m.clone(), r, generation)
                .map(EdgeIn::Mesh)
                .map(Some),
            EdgeInSrc::Sharded(se) => Ok(Some(EdgeIn::Sharded(se.consumer()))),
        }
    }

    pub fn len(&self) -> usize {
        match self {
            EdgeInSrc::None => 0,
            EdgeInSrc::Ring(e) => e.len(),
            EdgeInSrc::Mesh(m) => m.len(),
            EdgeInSrc::Sharded(se) => se.len(),
        }
    }

    pub fn is_some(&self) -> bool {
        !matches!(self, EdgeInSrc::None)
    }
}

#[derive(Clone)]
pub enum EdgeOutSrc {
    None,
    Ring(Edge),
    Mesh { mesh: Arc<SpscMesh>, base: usize },
    Sharded(Arc<ShardedEdge>),
}

/// High-water mark for MPMC ring backpressure (75% full). Using exact
/// `len >= capacity` flickers to `false` whenever a downstream worker pops a
/// single item, breaking sustained backpressure detection and budget yields.
const RING_BACKPRESSURE_NUM: usize = 3;
const RING_BACKPRESSURE_DEN: usize = 4;

impl EdgeOutSrc {
    pub fn is_some(&self) -> bool {
        !matches!(self, EdgeOutSrc::None)
    }

    pub fn is_backpressured(&self) -> bool {
        match self {
            EdgeOutSrc::None => false,
            EdgeOutSrc::Ring(edge) => {
                let cap = edge.capacity();
                cap > 0
                    && edge.len().saturating_mul(RING_BACKPRESSURE_DEN)
                        >= cap.saturating_mul(RING_BACKPRESSURE_NUM)
            }
            EdgeOutSrc::Mesh { mesh, .. } => mesh.has_blocked_producer(),
            EdgeOutSrc::Sharded(se) => se.is_backpressured(),
        }
    }

    pub fn try_for_replica(
        &self,
        r: usize,
        generation: u64,
    ) -> Result<Option<EdgeOut>, OwnershipError> {
        match self {
            EdgeOutSrc::None => Ok(None),
            EdgeOutSrc::Ring(e) => Ok(Some(EdgeOut::Ring(e.clone()))),
            EdgeOutSrc::Mesh { mesh, base } => {
                MeshTx::try_new(mesh.clone(), base + r, generation)
                    .map(EdgeOut::Mesh)
                    .map(Some)
            }
            EdgeOutSrc::Sharded(se) => Ok(Some(EdgeOut::Sharded(se.producer()))),
        }
    }
}

#[cfg(test)]
mod backpressure_tests {
    use super::*;

    #[test]
    fn ring_backpressure_triggers_at_75_percent_high_water() {
        let edge = Edge::new(8);
        let src = EdgeOutSrc::Ring(edge.clone());
        for i in 0..5 {
            edge.try_push(Bytes::from_static(b"x")).unwrap();
            assert!(!src.is_backpressured(), "len={} should not be backpressured", i + 1);
        }
        // 6 / 8 = 75% -> backpressured even when not strictly 8/8 full.
        edge.try_push(Bytes::from_static(b"x")).unwrap();
        assert!(src.is_backpressured());
        edge.try_push(Bytes::from_static(b"x")).unwrap();
        edge.try_push(Bytes::from_static(b"x")).unwrap();
        assert!(src.is_backpressured());
    }
}
