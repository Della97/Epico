//! Run-scoped physical-transfer counters. Tests define the boundary contract.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct EdgeKey {
    from: String,
    to: String,
    transport: String,
    generation: u64,
}

#[derive(Default)]
struct EdgeCounter {
    events: AtomicU64,
    encoded_bytes: AtomicU64,
    control_frames: AtomicU64,
    control_bytes: AtomicU64,
}

#[derive(Clone)]
pub(crate) struct PhysicalEdgeHandle {
    counter: Arc<EdgeCounter>,
}

impl PhysicalEdgeHandle {
    #[inline]
    pub(crate) fn record_success(&self, encoded_bytes: usize) {
        self.counter.events.fetch_add(1, Ordering::Relaxed);
        self.counter.encoded_bytes.fetch_add(
            u64::try_from(encoded_bytes).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    #[inline]
    pub(crate) fn record_control_success(&self, encoded_bytes: usize) {
        self.counter.control_frames.fetch_add(1, Ordering::Relaxed);
        self.counter.control_bytes.fetch_add(
            u64::try_from(encoded_bytes).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }
}

#[derive(Default)]
pub(crate) struct PhysicalTransferRegistry {
    edges: Mutex<BTreeMap<EdgeKey, Arc<EdgeCounter>>>,
}

impl PhysicalTransferRegistry {
    pub(crate) fn edge(
        &self,
        from: &str,
        to: &str,
        transport: &str,
        generation: u64,
    ) -> PhysicalEdgeHandle {
        let key = EdgeKey {
            from: from.to_string(),
            to: to.to_string(),
            transport: transport.to_string(),
            generation,
        };
        let counter = self.edges.lock().expect("physical metrics registry poisoned")
            .entry(key)
            .or_default()
            .clone();
        PhysicalEdgeHandle { counter }
    }

    pub(crate) fn snapshot(&self) -> Vec<PhysicalEdgeSample> {
        let edges = self.edges.lock().expect("physical metrics registry poisoned");
        edges.iter().map(|(key, counter)| PhysicalEdgeSample {
            from: key.from.clone(),
            to: key.to.clone(),
            transport: key.transport.clone(),
            generation: key.generation,
            events: counter.events.load(Ordering::Relaxed),
            encoded_bytes: counter.encoded_bytes.load(Ordering::Relaxed),
            control_frames: counter.control_frames.load(Ordering::Relaxed),
            control_bytes: counter.control_bytes.load(Ordering::Relaxed),
        }).collect()
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub(crate) struct PhysicalEdgeSample {
    pub(crate) from: String,
    pub(crate) to: String,
    pub(crate) transport: String,
    pub(crate) generation: u64,
    pub(crate) events: u64,
    pub(crate) encoded_bytes: u64,
    pub(crate) control_frames: u64,
    pub(crate) control_bytes: u64,
}
