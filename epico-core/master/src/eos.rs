//! Stage-level EOS barrier and generation-aware collector terminal quorum.
//!
//! All mutable barrier state lives under one Mutex (cold control-plane path) so
//! `report`, `begin_finishing`, `worker_started`, `worker_finished`, and
//! `drain_into` are atomic with respect to each other — eliminating the
//! last-worker-before-`begin_finishing` deadlock and morph `drain_into` races.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use anyhow::{bail, Context, Result};
use bytes::Bytes;

pub(crate) const CONTROL_FIELD: &str = "__epico_control";
const CONTROL_VERSION: u64 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EosMetadata {
    pub completed_stage: Option<String>,
    pub topology_generation: Option<u64>,
    pub loadgen_sent: Option<u64>,
    pub expected_count: Option<u64>,
}

pub(crate) fn classify(bytes: &[u8]) -> Result<Option<EosMetadata>> {
    let payload = match epico_wire::classify_control_frame(bytes)? {
        epico_wire::ControlFrame::Data => return Ok(None),
        epico_wire::ControlFrame::Control(payload) => payload,
    };
    let value: serde_json::Value =
        serde_json::from_slice(payload).context("control payload is not valid JSON")?;
    metadata_from_value(&value).map(Some)
}

pub(crate) fn metadata(bytes: &[u8]) -> Option<EosMetadata> {
    classify(bytes).ok().flatten()
}

fn metadata_from_value(value: &serde_json::Value) -> Result<EosMetadata> {
    let object = value
        .as_object()
        .context("control payload root must be an object")?;
    let control = object
        .get(CONTROL_FIELD)
        .and_then(serde_json::Value::as_object)
        .context("control payload is missing the control discriminator object")?;
    let version = control
        .get("version")
        .and_then(serde_json::Value::as_u64)
        .context("control version must be an unsigned integer")?;
    if version != CONTROL_VERSION {
        bail!("unsupported control version {version}; expected {CONTROL_VERSION}");
    }
    let kind = control
        .get("kind")
        .and_then(serde_json::Value::as_str)
        .context("control kind must be a string")?;
    if kind != "eos" {
        bail!("unsupported control kind {kind:?}");
    }
    let topology_generation = control
        .get("topology_generation")
        .and_then(serde_json::Value::as_u64)
        .context("EOS topology_generation must be an unsigned integer")?;
    let completed_stage = match control.get("completed_stage") {
        None => None,
        Some(value) => {
            let stage = value
                .as_str()
                .context("EOS completed_stage must be a string")?;
            if stage.is_empty() {
                bail!("EOS completed_stage must not be empty");
            }
            Some(stage.to_owned())
        }
    };
    let optional_u64 = |key: &'static str| -> Result<Option<u64>> {
        object
            .get(key)
            .map(|value| {
                value
                    .as_u64()
                    .with_context(|| format!("EOS {key} must be an unsigned integer"))
            })
            .transpose()
    };
    Ok(EosMetadata {
        completed_stage,
        topology_generation: Some(topology_generation),
        loadgen_sent: optional_u64("loadgen_sent")?,
        expected_count: optional_u64("expected_count")?,
    })
}

pub(crate) fn make_marker(
    loadgen_sent: u64,
    expected_count: u64,
    loadgen_done_ts: f64,
) -> Bytes {
    Bytes::from(
        epico_wire::encode_eos_frame(loadgen_sent, expected_count, loadgen_done_ts)
            .expect("the fixed EOS control payload is valid and below the framing limit"),
    )
}

pub(crate) fn stamp_completed_stage(marker: &[u8], stage: &str) -> Option<Bytes> {
    if stage.is_empty() {
        return None;
    }
    let payload = match epico_wire::classify_control_frame(marker).ok()? {
        epico_wire::ControlFrame::Control(payload) => payload,
        epico_wire::ControlFrame::Data => return None,
    };
    let mut value: serde_json::Value = serde_json::from_slice(payload).ok()?;
    metadata_from_value(&value).ok()?;
    let control = value.get_mut(CONTROL_FIELD)?.as_object_mut()?;
    control.insert(
        "completed_stage".to_string(),
        serde_json::Value::String(stage.to_string()),
    );
    let payload = serde_json::to_vec(&value).ok()?;
    epico_wire::encode_control_payload(&payload)
        .ok()
        .map(Bytes::from)
}

struct BarrierState {
    seen: usize,
    finishing: bool,
    forwarded: bool,
    live_workers: usize,
    marker: Option<Bytes>,
    sources: HashSet<String>,
    anonymous_seen: bool,
}

pub(crate) struct StageEosBarrier {
    expected_in: usize,
    /// Mirror of `state.finishing` for lock-free hot-path reads in workers.
    finishing_fast: AtomicBool,
    state: Mutex<BarrierState>,
}

impl StageEosBarrier {
    pub fn new(expected_in: usize) -> Self {
        StageEosBarrier {
            expected_in: expected_in.max(1),
            finishing_fast: AtomicBool::new(false),
            state: Mutex::new(BarrierState {
                seen: 0,
                finishing: false,
                forwarded: false,
                live_workers: 0,
                marker: None,
                sources: HashSet::new(),
                anonymous_seen: false,
            }),
        }
    }

    pub fn report(&self, marker: Bytes) {
        let source = metadata(&marker).and_then(|meta| meta.completed_stage);
        let Ok(mut st) = self.state.lock() else {
            return;
        };
        let accepted = match source {
            Some(src) => st.sources.insert(src),
            None if !st.anonymous_seen => {
                st.anonymous_seen = true;
                true
            }
            None => false,
        };
        if !accepted {
            return;
        }
        st.marker = Some(match st.marker.take() {
            None => marker,
            Some(existing) => merge_markers(&existing, &marker),
        });
        st.seen += 1;
    }

    pub fn all_markers_seen(&self) -> bool {
        self.state
            .lock()
            .map(|st| st.seen >= self.expected_in)
            .unwrap_or(false)
    }

    /// Transition to finishing. Returns `(won_transition, immediate_marker)`:
    /// if `live_workers == 0` already when finishing begins (e.g., last worker
    /// drained out on scale-to-zero before the autoscaler tick ran), returns
    /// the marker immediately so the caller can forward it instead of hanging.
    pub fn begin_finishing(&self) -> (bool, Option<Bytes>) {
        let Ok(mut st) = self.state.lock() else {
            return (false, None);
        };
        if st.finishing {
            return (false, None);
        }
        st.finishing = true;
        self.finishing_fast.store(true, Ordering::Release);
        let immediate = if st.live_workers == 0 && !st.forwarded {
            st.forwarded = true;
            st.seen = 0;
            st.sources.clear();
            st.anonymous_seen = false;
            st.marker.take()
        } else {
            None
        };
        (true, immediate)
    }

    #[inline]
    pub fn is_finishing(&self) -> bool {
        self.finishing_fast.load(Ordering::Acquire)
    }

    /// Move any unforwarded markers from this retired barrier into `other`.
    /// Never moves markers that were already forwarded downstream (prevents
    /// morph double-count or empty-marker poisoning).
    pub fn drain_into(&self, other: &StageEosBarrier) -> usize {
        let (moved_sources, moved_anon, moved_marker) = {
            let Ok(mut st) = self.state.lock() else {
                return 0;
            };
            if st.forwarded || st.marker.is_none() || st.seen == 0 {
                return 0;
            }
            st.seen = 0;
            let sources = std::mem::take(&mut st.sources);
            let anon = st.anonymous_seen;
            st.anonymous_seen = false;
            let marker = st.marker.take();
            (sources, anon, marker)
        };

        let Some(payload) = moved_marker else {
            return 0;
        };
        let Ok(mut target) = other.state.lock() else {
            return 0;
        };
        if target.forwarded {
            return 0;
        }
        let mut added = 0usize;
        for src in moved_sources {
            if target.sources.insert(src) {
                added += 1;
            }
        }
        if moved_anon && !target.anonymous_seen {
            target.anonymous_seen = true;
            added += 1;
        }
        if added == 0 {
            return 0;
        }
        target.marker = Some(match target.marker.take() {
            Some(existing) => merge_markers(&existing, &payload),
            None => payload,
        });
        target.seen += added;
        added
    }

    pub fn worker_started(&self) {
        if let Ok(mut st) = self.state.lock() {
            st.live_workers += 1;
        }
    }

    pub fn worker_finished(&self) -> Option<Bytes> {
        let Ok(mut st) = self.state.lock() else {
            return None;
        };
        st.live_workers = st.live_workers.saturating_sub(1);
        if st.live_workers == 0 && st.finishing && !st.forwarded {
            st.forwarded = true;
            st.seen = 0;
            st.sources.clear();
            st.anonymous_seen = false;
            st.marker.take()
        } else {
            None
        }
    }
}

/// Generation-aware collector quorum for logical terminal completions.
pub(crate) struct TerminalEosQuorum {
    expected: HashSet<String>,
    generation: u64,
    completed: HashSet<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TerminalCompletion {
    Accepted {
        completed: usize,
        required: usize,
        done: bool,
    },
    Duplicate {
        terminal: String,
    },
    Unknown {
        terminal: String,
    },
    Stale {
        terminal: String,
        got: u64,
        expected: u64,
    },
    MissingIdentity,
    MissingGeneration {
        terminal: String,
    },
}

impl TerminalEosQuorum {
    pub fn new(expected: impl IntoIterator<Item = String>, generation: u64) -> Self {
        Self {
            expected: expected.into_iter().collect(),
            generation,
            completed: HashSet::new(),
        }
    }

    pub fn record(&mut self, metadata: &EosMetadata) -> TerminalCompletion {
        let Some(terminal) = metadata.completed_stage.as_ref() else {
            return TerminalCompletion::MissingIdentity;
        };
        let Some(generation) = metadata.topology_generation else {
            return TerminalCompletion::MissingGeneration {
                terminal: terminal.clone(),
            };
        };
        if generation != self.generation {
            return TerminalCompletion::Stale {
                terminal: terminal.clone(),
                got: generation,
                expected: self.generation,
            };
        }
        if !self.expected.contains(terminal) {
            return TerminalCompletion::Unknown {
                terminal: terminal.clone(),
            };
        }
        if !self.completed.insert(terminal.clone()) {
            return TerminalCompletion::Duplicate {
                terminal: terminal.clone(),
            };
        }
        TerminalCompletion::Accepted {
            completed: self.completed.len(),
            required: self.expected.len(),
            done: !self.expected.is_empty() && self.completed.len() == self.expected.len(),
        }
    }
}

fn merge_markers(a: &[u8], b: &[u8]) -> Bytes {
    let control_payload = |bytes| match epico_wire::classify_control_frame(bytes) {
        Ok(epico_wire::ControlFrame::Control(payload)) => Some(payload),
        Ok(epico_wire::ControlFrame::Data) | Err(_) => None,
    };
    let (Some(a_payload), Some(b_payload)) = (control_payload(a), control_payload(b)) else {
        return Bytes::copy_from_slice(a);
    };
    let (Ok(mut va), Ok(vb)) = (
        serde_json::from_slice::<serde_json::Value>(a_payload),
        serde_json::from_slice::<serde_json::Value>(b_payload),
    ) else {
        return Bytes::copy_from_slice(a);
    };
    if metadata_from_value(&va).is_err() || metadata_from_value(&vb).is_err() {
        return Bytes::copy_from_slice(a);
    }
    let Some(obj) = va.as_object_mut() else {
        return Bytes::copy_from_slice(a);
    };

    for key in ["loadgen_sent", "expected_count"] {
        let sum = obj.get(key).and_then(|v| v.as_u64()).unwrap_or(0)
            + vb.get(key).and_then(|v| v.as_u64()).unwrap_or(0);
        if sum > 0 {
            obj.insert(key.to_string(), serde_json::json!(sum));
        }
    }
    let ts = f64::max(
        obj.get("loadgen_done_ts")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0),
        vb.get("loadgen_done_ts")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0),
    );
    if ts > 0.0 {
        obj.insert("loadgen_done_ts".to_string(), serde_json::json!(ts));
    }
    serde_json::to_vec(&va)
        .ok()
        .and_then(|payload| epico_wire::encode_control_payload(&payload).ok())
        .map(Bytes::from)
        .unwrap_or_else(|| Bytes::copy_from_slice(a))
}
