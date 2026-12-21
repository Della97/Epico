//! In-process pipeline edges (bounded lock-free MPMC ring) + shared backoff.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use crossbeam_queue::ArrayQueue;

/// A single in-process MPMC edge between two stages.
#[derive(Clone)]
pub(crate) struct Edge {
    ring: Arc<ArrayQueue<Bytes>>,
}

impl Edge {
    pub fn new(capacity: usize) -> Self {
        Edge {
            ring: Arc::new(ArrayQueue::new(capacity.max(1))),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.ring.len()
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.ring.capacity()
    }

    /// Non-blocking enqueue. Returns `Err(item)` immediately if the ring is full.
    #[inline]
    pub fn try_push(&self, item: Bytes) -> Result<(), Bytes> {
        self.ring.push(item)
    }

    /// Blocking enqueue with backpressure. Returns `false` if `drain` is raised
    /// while waiting.
    #[inline]
    pub fn push(&self, item: Bytes, drain: &AtomicBool) -> bool {
        let mut pending = match self.ring.push(item) {
            Ok(()) => return true,
            Err(returned) => returned,
        };
        let mut backoff = Backoff::new();
        loop {
            if drain.load(Ordering::Relaxed) {
                return false;
            }
            backoff.wait();
            match self.ring.push(pending) {
                Ok(()) => return true,
                Err(returned) => pending = returned,
            }
        }
    }

    /// Blocking dequeue.
    ///
    /// When `drain` is raised:
    /// - if `drain_to_empty` is `true` (stage is finishing EOS), returns any
    ///   remaining queued item until the ring is empty;
    /// - if `drain_to_empty` is `false` (scale-down / surplus replica drain),
    ///   returns `None` immediately so the worker can exit under sustained load
    ///   while sibling replicas keep draining the shared ring.
    #[inline]
    pub fn pop(&self, drain: &AtomicBool, drain_to_empty: bool) -> Option<Bytes> {
        if drain.load(Ordering::Relaxed) {
            return if drain_to_empty { self.ring.pop() } else { None };
        }
        if let Some(item) = self.ring.pop() {
            return Some(item);
        }
        let mut backoff = Backoff::new();
        loop {
            if drain.load(Ordering::Relaxed) {
                return if drain_to_empty { self.ring.pop() } else { None };
            }
            backoff.wait();
            if let Some(item) = self.ring.pop() {
                return Some(item);
            }
        }
    }

    /// Non-blocking dequeue.
    #[inline]
    pub fn try_pop(&self) -> Option<Bytes> {
        self.ring.pop()
    }
}

const SPIN_LIMIT: u32 = 6;
const YIELD_LIMIT: u32 = 16;
const SLEEP_US: u64 = 50;

/// Adaptive spin → yield → short-sleep backoff shared by MPMC and SPSC edges.
pub(crate) struct Backoff {
    step: u32,
}

impl Backoff {
    #[inline]
    pub(crate) fn new() -> Self {
        Backoff { step: 0 }
    }

    #[inline]
    pub(crate) fn wait(&mut self) {
        if self.step < SPIN_LIMIT {
            for _ in 0..(1u32 << self.step.min(6)) {
                std::hint::spin_loop();
            }
        } else if self.step < YIELD_LIMIT {
            std::thread::yield_now();
        } else {
            std::thread::sleep(Duration::from_micros(SLEEP_US));
        }
        self.step = self.step.saturating_add(1);
    }
}
