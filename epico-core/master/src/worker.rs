//! Worker thread — one per replica.
//!
//! Owns one Wasmtime Store + Instance and a pair of ZMQ sockets for its
//! entire life. Loops: recv event → call process-event → push output →
//! signal readiness back to dispatcher.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use wasmtime::component::types::ComponentItem;
use wasmtime::component::{Func, InstancePre, Type, Val};
use wasmtime::{Engine, Store};
use wasmtime_wasi::{ResourceTable, WasiCtxBuilder};
use wasmtime_wasi_http::WasiHttpCtx;

use epico_logger::Logger;
use epico_logger::{debug, error, info, warn};

use crate::config::PipelineStage;
use crate::eos::StageEosBarrier;
use crate::conversion::{extract_record_fields, extract_result_event_fields, RecordField};
use crate::envelope::{EnvelopeFormat, EventEnvelope};
use crate::host::HostState;
use crate::spsc::{EdgeIn, EdgeOut};
use crate::telemetry::live::{StageTiming, TimingAccum};

/// Upper bound on events buffered locally before flushing [`TimingAccum`] into
/// shared stage counters. Together with [`TIMING_FLUSH_INTERVAL`], bounds both
/// atomic traffic at high rate and staleness at low rate.
const TIMING_FLUSH_EVENTS_MAX: u64 = 4096;

/// Upper bound on how long a partial timing window may sit unpublished.
const TIMING_FLUSH_INTERVAL: std::time::Duration = std::time::Duration::from_millis(50);

/// One logical stage's live instance inside a worker: its own `Store`, its own
/// resolved `process-event`, its own cached field layout.
///
/// An ordinary worker holds exactly one of these. A FUSED worker holds several
/// and calls them back to back in the same thread with the intermediate value
/// never leaving the host — that is the whole mechanism behind stage fusion
/// (FUSION_SCISSION §2, Option A). Keeping one `Store` per half preserves the
/// sandbox boundary between halves exactly as it was before fusion, and lets
/// each half re-arm its own epoch budget so isolation semantics stay faithful
/// to the unfused pipeline.
struct StageInstance {
    logical_name:    String,
    state_key_field: Option<String>,
    is_stateful:     bool,
    store:           Store<HostState>,
    process_fn:      Func,
    param_types:     Vec<Type>,
    result_types:    Vec<Type>,
    in_fields:       Vec<RecordField>,
    out_fields:      Vec<RecordField>,
    /// Telemetry label `logical_stage#replica`. The collector strips `#r` for
    /// per-stage aggregation, so a fused worker's halves keep showing up under
    /// their ORIGINAL logical names — the morph is visible in the data without
    /// any collector or summary change.
    hop_label:       String,
    /// The hops one call of this instance emits, in order. `[hop_label]` for
    /// an ordinary half; one label per logical half for a composed fused
    /// component, whose single call runs them all.
    hop_labels:      Vec<String>,
    /// Reused across events so the hot loop allocates nothing for results.
    results:         Vec<Val>,
    typed:           Option<Box<dyn crate::typed::PreparedDispatch>>,
}

/// One call's post-call output: the lifted values. Its hop timestamps go
/// straight into the caller's reusable hop buffer.
struct HalfOutput {
    event_val: Val,
    bench_val: Val,
    wasm_ns: u64,
}

/// Split one host-timed call into one `(enter, exit)` window per hop label,
/// at the `fuse-trace.boundary` times the call recorded. An ordinary component
/// records no marks and yields exactly one window.
fn push_hop_windows(
    hops: &mut Vec<(f64, f64)>,
    labels: usize,
    enter: f64,
    exit: f64,
    marks: &[f64],
) -> anyhow::Result<()> {
    if marks.len() + 1 != labels {
        anyhow::bail!(
            "component reported {} half boundaries for {} logical stages",
            marks.len(),
            labels
        );
    }
    let mut start = enter;
    for &mark in marks {
        hops.push((start, mark));
        start = mark;
    }
    hops.push((start, exit));
    Ok(())
}

/// The benchmark context is an observation supplied and owned by the host.
/// Guests may inspect it, but their returned copy is ABI compatibility data,
/// not authority to rewrite timestamps, sequence identity, or hop history.
fn keep_host_benchmark_context(
    event_val: Val,
    _guest_bench_val: Val,
    host_bench_val: &Val,
) -> (Val, Val) {
    (event_val, host_bench_val.clone())
}

fn state_bytes_to_val(bytes: Option<Vec<u8>>) -> Val {
    match bytes {
        None => Val::Option(None),
        Some(v) => Val::Option(Some(Box::new(Val::List(
            v.into_iter().map(Val::U8).collect(),
        )))),
    }
}

fn val_to_state_bytes(v: &Val) -> anyhow::Result<Option<Vec<u8>>> {
    match v {
        Val::Option(None) => Ok(None),
        Val::Option(Some(inner)) => match inner.as_ref() {
            Val::List(items) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    match item {
                        Val::U8(b) => out.push(*b),
                        other => anyhow::bail!("expected u8 in state list, got {other:?}"),
                    }
                }
                Ok(Some(out))
            }
            other => anyhow::bail!("expected list<u8> inside state option, got {other:?}"),
        },
        other => anyhow::bail!("expected option<list<u8>> for state result, got {other:?}"),
    }
}

impl StageInstance {
    /// Invoke this half and lift its results into owned host-side values.
    ///
    /// Ordering is strictly `call → clone results → post_return`. The clone is
    /// what makes chaining sound: component-model `Val`s are lifted into owned
    /// Rust data, so the returned event does not borrow guest memory and stays
    /// valid as the NEXT half's parameter after this half's `post_return`.
    ///
    /// `post_return` is only legal after a SUCCESSFUL call, so the error path
    /// returns before it (calling it after a failed call panics inside
    /// wasmtime).
    fn call(
        &mut self,
        ev: Val,
        bench: Val,
        hops: &mut Vec<(f64, f64)>,
    ) -> anyhow::Result<HalfOutput> {
        // `Func::call` requires the result slice length to equal the function's
        // declared result count; earlier iterations may have grown it.
        self.results.truncate(self.result_types.len());
        // Fresh CPU budget per half: a runaway guest traps instead of pinning
        // this worker thread, and a fused chain of two halves gets two budgets
        // rather than one shared one.
        self.store.set_epoch_deadline(crate::host::max_call_epoch_ticks());

        self.store.data_mut().fuse_marks.clear();
        let enter = epico_logger::wall_now();
        let t0 = Instant::now();
        self.process_fn
            .call(&mut self.store, &[ev, bench], &mut self.results)?;
        let (event_val, bench_val) = match (self.results.first(), self.result_types.first()) {
            (Some(Val::Tuple(elems)), Some(Type::Tuple(_))) if elems.len() >= 2 => {
                (elems[0].clone(), elems[1].clone())
            }
            (Some(v), _) => (v.clone(), Val::Bool(false)),
            (None, _) => (Val::Bool(false), Val::Bool(false)),
        };

        self.process_fn.post_return(&mut self.store)?;
        let wasm_ns = t0.elapsed().as_nanos() as u64;
        let exit = epico_logger::wall_now();
        push_hop_windows(
            hops,
            self.hop_labels.len(),
            enter,
            exit,
            &self.store.data().fuse_marks,
        )?;
        Ok(HalfOutput {
            event_val,
            bench_val,
            wasm_ns,
        })
    }

    /// Invoke a stateful half (`process-stateful`) passing `option<list<u8>>`
    /// by value and lifting `(out_ev, out_bench, new_state)`.
    fn call_stateful(
        &mut self,
        ev: Val,
        bench: Val,
        state: Option<Vec<u8>>,
        hops: &mut Vec<(f64, f64)>,
    ) -> anyhow::Result<(HalfOutput, Option<Vec<u8>>)> {
        self.results.truncate(self.result_types.len());
        self.store.set_epoch_deadline(crate::host::max_call_epoch_ticks());
        self.store.data_mut().fuse_marks.clear();
        let state_val = state_bytes_to_val(state);
        let enter = epico_logger::wall_now();
        let t0 = Instant::now();
        self.process_fn
            .call(&mut self.store, &[ev, bench, state_val], &mut self.results)?;
        let (event_val, bench_val, new_state) =
            match (self.results.first(), self.result_types.first()) {
                (Some(Val::Tuple(elems)), Some(Type::Tuple(_))) if elems.len() >= 3 => {
                    let ns = val_to_state_bytes(&elems[2])?;
                    (elems[0].clone(), elems[1].clone(), ns)
                }
                other => anyhow::bail!(
                    "process-stateful returned unexpected result shape: {:?}",
                    other.0
                ),
            };
        self.process_fn.post_return(&mut self.store)?;
        let wasm_ns = t0.elapsed().as_nanos() as u64;
        let exit = epico_logger::wall_now();
        push_hop_windows(
            hops,
            self.hop_labels.len(),
            enter,
            exit,
            &self.store.data().fuse_marks,
        )?;
        Ok((
            HalfOutput {
                event_val,
                bench_val,
                wasm_ns,
            },
            new_state,
        ))
    }

    /// Output field layout for encoding. Some stages declare no distinct output
    /// record, in which case the input layout is the right one.
    fn encode_fields(&self) -> &[RecordField] {
        if self.out_fields.is_empty() { &self.in_fields } else { &self.out_fields }
    }
}

// ---------------------------------------------------------------------------
// Worker handle
// ---------------------------------------------------------------------------

pub(crate) const WORKER_STARTING: u8 = 0;
pub(crate) const WORKER_READY: u8 = 1;
pub(crate) const WORKER_START_FAILED: u8 = 2;

/// Fail-closed worker boot state. Any return or panic before `mark_ready`
/// changes STARTING to FAILED; after initialization succeeds, dropping the
/// guard leaves READY intact.
struct WorkerStartupGuard {
    state: Arc<AtomicU8>,
}

impl WorkerStartupGuard {
    fn new(state: Arc<AtomicU8>) -> Self {
        Self { state }
    }

    fn mark_ready(&mut self) {
        self.state.store(WORKER_READY, Ordering::Release);
    }
}

impl Drop for WorkerStartupGuard {
    fn drop(&mut self) {
        let _ = self.state.compare_exchange(
            WORKER_STARTING,
            WORKER_START_FAILED,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

pub(crate) struct WorkerHandle {
    handle:     Option<std::thread::JoinHandle<()>>,
    pub drain_flag: Arc<AtomicBool>,
    startup:    Arc<AtomicU8>,
    /// Mesh column / hop-label index owned by this worker for its whole life.
    /// The autoscaler reclaims it into its free-list only after `done` is set,
    /// so two live workers can never share an index — required by the SPSC
    /// mesh contract (one consumer per ring) and by per-replica telemetry.
    pub replica_idx: usize,
}

impl WorkerHandle {
    pub fn is_finished(&self) -> bool {
        self.handle.as_ref().map(|handle| handle.is_finished()).unwrap_or(true)
    }

    /// Join a worker only after `is_finished`; consuming the OS thread handle
    /// is the ownership-release point for its replica/mesh index.
    pub fn join_finished(&mut self) -> std::thread::Result<()> {
        self.handle.take().expect("worker joined exactly once").join()
    }

    pub fn is_ready(&self) -> bool {
        self.startup.load(Ordering::Acquire) == WORKER_READY
    }

    pub fn startup_failed(&self) -> bool {
        self.startup.load(Ordering::Acquire) == WORKER_START_FAILED
    }
}

// ---------------------------------------------------------------------------
// Spawn
// ---------------------------------------------------------------------------

/// The components a worker instantiates, in call order: `(logical stage name,
/// cached InstancePre)`. One entry for an ordinary stage; N for a fused one.
pub(crate) type WorkerChain = Vec<(String, Arc<InstancePre<HostState>>)>;

pub(crate) struct WorkerSpawnArgs<'a> {
    pub stage: &'a PipelineStage,
    pub replica_idx: usize,
    pub in_endpoint: &'a str,
    pub output_specs: Vec<OutputSpec>,
    pub input_edge: Option<EdgeIn>,
    pub credit_window: u32,
    pub engine: &'a Engine,
    pub chain: &'a WorkerChain,
    pub decision_ts: f64,
    pub worker_ctx: Option<zmq::Context>,
    pub event_format: String,
    pub barrier: Arc<StageEosBarrier>,
    pub stage_stop: Arc<AtomicBool>,
    pub timing: Arc<StageTiming>,
    pub telemetry: Arc<std::sync::Mutex<crate::telemetry::RunTelemetry>>,
    pub state_mgr: Arc<crate::state::StateManager>,
    pub log: Logger,
}

pub(crate) fn spawn_worker(args: WorkerSpawnArgs<'_>) -> WorkerHandle {
    let stage_clone = args.stage.clone();
    let replica_idx = args.replica_idx;
    let in_ep = args.in_endpoint.to_string();
    let engine_clone = args.engine.clone();
    let chain_clone = args.chain.clone();
    let drain_flag = Arc::new(AtomicBool::new(false));
    let drain_clone = drain_flag.clone();
    let startup = Arc::new(AtomicU8::new(WORKER_STARTING));
    let startup_clone = startup.clone();
    let output_specs = args.output_specs;
    let input_edge = args.input_edge;
    let credit_window = args.credit_window;
    let decision_ts = args.decision_ts;
    let worker_ctx = args.worker_ctx;
    let event_format = args.event_format;
    let barrier = args.barrier;
    let stage_stop = args.stage_stop;
    let timing = args.timing;
    let telemetry = args.telemetry;
    let state_mgr = args.state_mgr;
    let log = args.log;
    let handle = std::thread::spawn(move || {
        let mut startup_guard = WorkerStartupGuard::new(startup_clone);
        run_wasm_worker(
            stage_clone,
            replica_idx,
            in_ep,
            output_specs,
            input_edge,
            credit_window,
            engine_clone,
            chain_clone,
            drain_clone,
            stage_stop,
            decision_ts,
            worker_ctx,
            event_format,
            barrier,
            timing,
            telemetry,
            state_mgr,
            log,
            &mut startup_guard,
        );
    });

    WorkerHandle { handle: Some(handle), drain_flag, startup, replica_idx }
}

/// One of a stage's out-edges, resolved for a specific replica: either an
/// in-process queue handle or a zmq endpoint to connect a PUSH socket to.
/// The autoscaler builds one per successor, in `succs()` order.
pub(crate) enum OutputSpec {
    Queue {
        edge: EdgeOut,
        counter: crate::telemetry::physical::PhysicalEdgeHandle,
    },
    Zmq {
        addr: String,
        counter: crate::telemetry::physical::PhysicalEdgeHandle,
    },
}

// ---------------------------------------------------------------------------
// Worker transport
// ---------------------------------------------------------------------------

/// Where a worker reads its input events from.
///
/// `Zmq` is the existing path: a DEALER fed by this stage's dispatcher, with
/// the credit-window control protocol (hello / refill / per-drop credit return)
/// layered on top. `Queue` is an in-process edge shared with the upstream
/// stage's workers — no control protocol, because the bounded ring is itself
/// the flow control. Phase 2 only ever constructs `Zmq`; `Queue` is wired in
/// Phase 3.
enum WorkerInput {
    Zmq {
        dealer: zmq::Socket,
        /// Extra events from a batched ROUTER message, drained one per loop
        /// iteration before the socket is touched again.
        pending: VecDeque<Bytes>,
    },
    Queue(EdgeIn),
}

impl WorkerInput {
    fn unpack_frames(frames: Vec<Vec<u8>>, pending: &mut VecDeque<Bytes>) -> Option<Bytes> {
        let start = if !frames.is_empty() && frames[0].is_empty() {
            1
        } else {
            0
        };
        let mut iter = frames.into_iter().skip(start);
        let first = iter.next()?;
        for extra in iter {
            if !extra.is_empty() {
                pending.push_back(Bytes::from(extra));
            }
        }
        Some(Bytes::from(first))
    }

    fn next_event_with_shard(
        &mut self,
        drain: &AtomicBool,
        stop: &AtomicBool,
        drain_to_empty: bool,
    ) -> Option<(Bytes, Option<(usize, u64)>)> {
        match self {
            WorkerInput::Zmq { dealer, pending } => loop {
                if drain.load(Ordering::Relaxed) {
                    if let Some(ev) = pending.pop_front() {
                        return Some((ev, None));
                    }
                    match dealer.recv_multipart(zmq::DONTWAIT) {
                        Ok(frames) => {
                            if let Some(first) = Self::unpack_frames(frames, pending) {
                                return Some((first, None));
                            }
                            continue;
                        }
                        Err(_) => return None,
                    }
                }
                if let Some(ev) = pending.pop_front() {
                    return Some((ev, None));
                }
                match dealer.recv_multipart(0) {
                    Ok(frames) => {
                        if let Some(first) = Self::unpack_frames(frames, pending) {
                            return Some((first, None));
                        }
                        continue;
                    }
                    Err(zmq::Error::EAGAIN) => continue,
                    Err(_) => return None,
                }
            },
            WorkerInput::Queue(edge) => edge.pop_with_shard(drain, stop, drain_to_empty),
        }
    }

    /// True if this input runs the credit-window control protocol. The queue
    /// path returns false: the bounded ring is its flow control, so hello /
    /// refill / credit-return are skipped (and their payloads not even built).
    fn wants_credits(&self) -> bool {
        matches!(self, WorkerInput::Zmq { .. })
    }

    /// Send a control frame on the input channel (hello, credit refill, or an
    /// empty credit-return). No-op on the queue path.
    fn send_control(&self, bytes: &[u8]) {
        if let WorkerInput::Zmq { dealer, .. } = self {
            let _ = dealer.send(bytes, 0);
        }
    }
}

/// Where a worker sends its output events.
enum WorkerOutput {
    Zmq {
        pusher: zmq::Socket,
        counter: crate::telemetry::physical::PhysicalEdgeHandle,
    },
    Queue {
        edge: EdgeOut,
        counter: crate::telemetry::physical::PhysicalEdgeHandle,
    },
}

/// Forward an EOS marker directly from the autoscaler when a finishing stage
/// has 0 live workers left (scale-to-zero drain race).
pub(crate) fn forward_eos_direct(
    output_specs: Vec<OutputSpec>,
    worker_ctx: Option<zmq::Context>,
    marker: Bytes,
) -> bool {
    let mut outputs = Vec::with_capacity(output_specs.len());
    for spec in output_specs {
        match spec {
            OutputSpec::Queue { edge, counter } => {
                outputs.push(WorkerOutput::Queue { edge, counter });
            }
            OutputSpec::Zmq { addr, counter } => {
                let Some(ctx) = worker_ctx.as_ref() else {
                    return false;
                };
                let Ok(pusher) = ctx.socket(zmq::PUSH) else {
                    return false;
                };
                pusher.set_sndhwm(1000).ok();
                if pusher.connect(&addr).is_err() {
                    return false;
                }
                outputs.push(WorkerOutput::Zmq { pusher, counter });
            }
        }
    }
    send_all_control(&outputs, marker, &crate::supervisor::SHUTDOWN)
}

impl WorkerOutput {
    /// Forward one event downstream. On the zmq path this is a PUSH; on the
    /// queue path it's a bounded enqueue that applies backpressure (and returns
    /// early if `drain` is raised mid-wait).
    fn send(&self, bytes: Bytes, drain: &AtomicBool) -> bool {
        match self {
            WorkerOutput::Zmq { pusher, counter } => {
                let len = bytes.len();
                let sent = pusher.send(bytes.as_ref(), 0).is_ok();
                if sent { counter.record_success(len); }
                sent
            }
            WorkerOutput::Queue { edge, counter } => {
                let len = bytes.len();
                let sent = edge.push(bytes, drain);
                if sent { counter.record_success(len); }
                sent
            }
        }
    }

    fn send_control(&self, bytes: Bytes, drain: &AtomicBool) -> bool {
        let len = bytes.len();
        let sent = match self {
            WorkerOutput::Zmq { pusher, .. } => pusher.send(bytes.as_ref(), 0).is_ok(),
            WorkerOutput::Queue { edge, .. } => edge.push(bytes, drain),
        };
        if sent {
            match self {
                WorkerOutput::Zmq { counter, .. }
                | WorkerOutput::Queue { counter, .. } => counter.record_control_success(len),
            }
        }
        sent
    }
}

/// Forward one event to EVERY out-edge (broadcast fan-out).
///
/// `Bytes::clone` is an atomic refcount bump on a shared buffer — the payload
/// is never copied, so a K-way fan-out costs K sends, not K serializations.
/// The last output takes the original handle so a linear stage (K = 1) does
/// exactly one send with no clone at all.
fn send_all(outs: &[WorkerOutput], bytes: Bytes, drain: &AtomicBool) -> bool {
    match outs.split_last() {
        None => false,
        Some((last, rest)) => {
            for o in rest {
                if !o.send(bytes.clone(), drain) {
                    return false;
                }
            }
            last.send(bytes, drain)
        }
    }
}

fn send_all_control(outs: &[WorkerOutput], bytes: Bytes, drain: &AtomicBool) -> bool {
    match outs.split_last() {
        None => false,
        Some((last, rest)) => {
            for output in rest {
                if !output.send_control(bytes.clone(), drain) {
                    return false;
                }
            }
            last.send_control(bytes, drain)
        }
    }
}

// ---------------------------------------------------------------------------
// Event loop
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
fn run_wasm_worker(
    stage: PipelineStage,
    replica_idx: usize,
    in_endpoint: String,
    output_specs: Vec<OutputSpec>,
    input_edge: Option<EdgeIn>,
    credit_window: u32,
    engine: Engine,
    chain_pres: WorkerChain,
    drain_flag: Arc<AtomicBool>,
    stage_stop: Arc<AtomicBool>,
    decision_ts: f64,
    worker_ctx: Option<zmq::Context>,
    event_format: String,
    barrier: Arc<StageEosBarrier>,
    timing: Arc<StageTiming>,
    telemetry: Arc<std::sync::Mutex<crate::telemetry::RunTelemetry>>,
    state_mgr: Arc<crate::state::StateManager>,
    log: Logger,
    startup: &mut WorkerStartupGuard,
) {
    let fail = |phase: &str, message: String| {
        crate::telemetry::fail_run(&telemetry, &stage.name, phase, message);
    };
    let spawn_ts   = decision_ts;
    // Physical-stage label, for logs and refill payloads. Per-EVENT telemetry
    // labels are per-half and live on each `StageInstance` — a fused worker
    // emits one hop per logical stage, under the logical stage's own name.
    let hop_label = format!("{}#{}", stage.name, replica_idx);
    // Host-chained fusion: N components called back to back by this worker.
    // Composed fusion: one build-time composed component that runs every half
    // itself and reports the half boundaries through `fuse-trace`.
    let chained   = chain_pres.len() > 1;
    let composed  = stage.is_fused() && !chained;

    // Output sends block under ordinary backpressure. Hard stage retirement
    // may cancel a blocked enqueue so topology shutdown stays bounded, but
    // that cancellation is an explicit delivery failure: every call site
    // records `send`/`send.control`, fails the run, and forbids the morph from
    // committing a replacement generation.
    // Native-bypass experiment mode (`EPICO_NATIVE_STAGE`):
    //   "passthrough" — forward the input bytes untouched: no JSON parse, no
    //                   hop append. Measures transport + recv/push plumbing
    //                   only. Per-stage telemetry is empty (no hops); e2e and
    //                   throughput remain valid since bench_ts_wall rides
    //                   through unchanged.
    //   "serde"       — full envelope path (parse + hop append + serialize)
    //                   but no Val construction and no wasm call.
    // Together with the normal wasm path these decompose the stage service
    // time into transport/plumbing, serde, and wasm+dynamic-dispatch shares.
    // Identity pipelines only — user code is NOT executed in either mode.
    let native_mode: Option<&'static str> =
        match std::env::var("EPICO_NATIVE_STAGE").ok().as_deref() {
            Some("passthrough") => Some("passthrough"),
            Some("serde")       => Some("serde"),
            Some(other) => {
                warn!(log, "unknown EPICO_NATIVE_STAGE value; running normal wasm path",
                      value = other);
                None
            }
            None => None,
        };
    if let Some(m) = native_mode {
        info!(log, "NATIVE BYPASS ACTIVE — wasm is not being called", mode = m);
    }

    let thread_entry_ts = epico_logger::wall_now();
    let spawn_to_thread_ms = (thread_entry_ts - spawn_ts) * 1000.0;
    let start_time = Instant::now();
    let rid: u64 = rand::random();
    let rid_str = format!("{:016x}", rid);

    let t_before_ctx_ms = start_time.elapsed().as_secs_f64() * 1000.0;
    let ctx = worker_ctx;
    let t_ctx_ready_ms = start_time.elapsed().as_secs_f64() * 1000.0;

    let mut worker_outputs: Vec<WorkerOutput> = Vec::with_capacity(output_specs.len());
    for spec in output_specs {
        match spec {
            OutputSpec::Queue { edge, counter } => {
                worker_outputs.push(WorkerOutput::Queue { edge, counter });
            }
            OutputSpec::Zmq { addr, counter } => {
                let Some(zctx) = ctx.as_ref() else {
                    fail("startup.output_connect", "missing zmq context".to_string());
                    return;
                };
                let pusher = zctx.socket(zmq::PUSH).expect("push socket");
                pusher.set_sndhwm(1000).ok();
                if let Err(e) = pusher.connect(&addr) {
                    error!(log, "PUSH connect failed", addr = addr, err = e);
                    fail("startup.output_connect", e.to_string());
                    return;
                }
                worker_outputs.push(WorkerOutput::Zmq { pusher, counter });
            }
        }
    }
    let t_outputs_ready_ms = start_time.elapsed().as_secs_f64() * 1000.0;

    let (dealer_opt, t_dealer_socket_ms, t_sockets_created_ms, t_dealer_connect_ms) =
        if input_edge.is_none() {
            let Some(zctx) = ctx.as_ref() else {
                fail("startup.input_connect", "missing zmq context".to_string());
                return;
            };
            let dealer = zctx.socket(zmq::DEALER).expect("dealer socket");
            let t_sock = start_time.elapsed().as_secs_f64() * 1000.0;
            dealer.set_identity(rid_str.as_bytes()).ok();
            dealer.set_rcvtimeo(50).ok();
            let t_opt = start_time.elapsed().as_secs_f64() * 1000.0;
            if let Err(e) = dealer.connect(&in_endpoint) {
                error!(log, "DEALER connect failed", addr = in_endpoint, err = e);
                fail("startup.input_connect", e.to_string());
                return;
            }
            let t_conn = start_time.elapsed().as_secs_f64() * 1000.0;
            (Some(dealer), t_sock, t_opt, t_conn)
        } else {
            let now_ms = start_time.elapsed().as_secs_f64() * 1000.0;
            (None, now_ms, now_ms, now_ms)
        };

    let envelope_format = match EnvelopeFormat::parse(&event_format) {
        Ok(f) => f,
        Err(e) => {
            error!(log, "bad event_format", err = e);
            fail("startup.event_format", e.to_string());
            return;
        }
    };
    let out_format = envelope_format;
    if out_format == crate::envelope::EnvelopeFormat::Binary {
        info!(log, "binary edges active: stage output uses binary envelope");
    }

    // ── Component instantiation (one per fused half) ──────────────────────────
    // Nothing is compiled here: every half comes from an already-cached
    // `InstancePre`, so a fused replica's cold start is exactly N instantiates —
    // the same cost as spawning one replica of each half today.
    let t_before_instantiate_ms = start_time.elapsed().as_secs_f64() * 1000.0;
    let mut instantiate_acc_ms  = 0.0_f64;
    let mut chain: Vec<StageInstance> = Vec::with_capacity(chain_pres.len());

    for (half_idx, (logical_name, instance_pre)) in chain_pres.iter().enumerate() {
        let half_state_spec = if stage.fused_from.is_empty() {
            stage.state.as_ref()
        } else {
            stage.fused_from.get(half_idx).and_then(|h| h.state.as_ref())
        };
        let expect_stateful = half_state_spec.is_some();

        let host_state = HostState {
            table: ResourceTable::new(),
            wasi:  WasiCtxBuilder::new().build(),
            http:  WasiHttpCtx::new(),
            limits: crate::host::default_store_limits(),
            fuse_marks: Vec::new(),
        };
        let mut store = Store::new(&engine, host_state);
        // Bound this instance's resource growth and make it interruptible: a
        // guest that exceeds its memory ceiling gets a graceful error, and one
        // that runs past its per-call epoch deadline (armed before each call)
        // traps instead of pinning this worker thread. Per-half, so fusing two
        // stages does not weaken either one's sandbox.
        store.limiter(|s| &mut s.limits);
        store.epoch_deadline_trap();
        // Component initializers execute inside `instantiate`, so the deadline
        // must be armed before this call. Arming only in `StageInstance::call`
        // either traps immediately at the default deadline or lets startup run
        // without the intended initialization budget.
        store.set_epoch_deadline(crate::host::init_epoch_ticks());

        let t_inst0 = start_time.elapsed().as_secs_f64() * 1000.0;
        let instance = match instance_pre.instantiate(&mut store) {
            Ok(i)  => i,
            Err(e) => {
                error!(log, "component instantiation failed",
                       stage = logical_name,
                       phase = "initialization",
                       budget_ms = crate::host::init_budget_ms(),
                       err = e);
                fail("startup.initialization", e.to_string());
                return;
            }
        };
        instantiate_acc_ms += start_time.elapsed().as_secs_f64() * 1000.0 - t_inst0;

        // ── Locate process-stateful / process-event ──────────────────────────
        let component_ref = instance_pre.component();
        let mut func_ty_opt = None;
        let mut process_fn_opt: Option<Func> = None;
        let mut exported_stateful = false;

        for iface_name in &[
            "epico:pipeline/process@0.1.0",
            "epico:pipeline/process",
        ] {
            if let Some((_iface_item, iface_idx)) = component_ref.export_index(None, iface_name) {
                if let Some((ComponentItem::ComponentFunc(ft), fn_idx)) =
                    component_ref.export_index(Some(&iface_idx), "process-stateful")
                {
                    process_fn_opt = instance.get_func(&mut store, &fn_idx);
                    func_ty_opt = Some(ft);
                    exported_stateful = true;
                    break;
                }
                if let Some((ComponentItem::ComponentFunc(ft), fn_idx)) =
                    component_ref.export_index(Some(&iface_idx), "process-event")
                {
                    process_fn_opt = instance.get_func(&mut store, &fn_idx);
                    func_ty_opt = Some(ft);
                    exported_stateful = false;
                    break;
                }
            }
        }

        let process_fn = match process_fn_opt {
            Some(f) => f,
            None    => {
                error!(log, "no process-event or process-stateful export found", stage = logical_name);
                fail("startup.export", format!("{logical_name}: no process export"));
                return;
            }
        };
        let func_ty = match func_ty_opt {
            Some(t) => t,
            None    => {
                error!(log, "could not introspect process export type", stage = logical_name);
                fail("startup.signature", format!("{logical_name}: missing process export type"));
                return;
            }
        };

        if expect_stateful != exported_stateful {
            let msg = if expect_stateful {
                format!("{logical_name}: YAML declares `state:` but component exports stateless `process-event`")
            } else {
                format!("{logical_name}: component exports `process-stateful` but YAML has no `state:` block")
            };
            error!(log, "statefulness mismatch between config and component",
                   stage = logical_name, err = msg.as_str());
            fail("startup.signature", msg);
            return;
        }

        let param_types:  Vec<Type> = func_ty.params().collect();
        let result_types: Vec<Type> = func_ty.results().collect();

        let expected_params = if exported_stateful { 3 } else { 2 };
        if param_types.len() < expected_params {
            error!(log, "process export has wrong param count",
                  stage = logical_name,
                  expected = expected_params,
                  got = param_types.len());
            fail(
                "startup.signature",
                format!("{logical_name}: expected {expected_params} parameters, got {}", param_types.len()),
            );
            return;
        }

        let in_fields  = extract_record_fields(&param_types[0]);
        let out_fields = result_types
            .first()
            .map(extract_result_event_fields)
            .unwrap_or_default();

        // Typed fast path: if the generated agent registered concrete types for
        // this stage (and EPICO_DYNAMIC_DISPATCH != 1), type the resolved Func
        // once and skip the per-event Val layer entirely. A registered typed
        // ABI is mandatory: failure to prepare it is a startup error, not a
        // reason to silently run through a different conversion path.
        //
        // A host-CHAINED fused stage or stateful stage always runs dynamic.
        let typed: Option<Box<dyn crate::typed::PreparedDispatch>> = if chained || exported_stateful {
            None
        } else {
            let candidate = crate::typed::lookup(logical_name)
                .map(|dispatch| dispatch.prepare(&mut store, process_fn));
            match crate::typed::require_registered_prepare(candidate) {
                Ok(Some(prepared)) => {
                    info!(log, "TYPED DISPATCH ACTIVE — Val layer bypassed",
                          stage = logical_name);
                    Some(prepared)
                }
                Ok(None) => None,
                Err(error) => {
                    error!(log, "registered typed dispatch failed to prepare",
                           stage = logical_name, err = error);
                    fail(
                        "startup.typed_prepare",
                        format!("{logical_name}: typed dispatch ABI mismatch: {error}"),
                    );
                    return;
                }
            }
        };

        let results = vec![Val::Bool(false); result_types.len()];
        chain.push(StageInstance {
            logical_name: logical_name.clone(),
            state_key_field: half_state_spec.map(|s| s.key_field.clone()),
            is_stateful: exported_stateful,
            store,
            process_fn,
            param_types,
            result_types,
            in_fields,
            out_fields,
            hop_label: format!("{}#{}", logical_name, replica_idx),
            hop_labels: if composed {
                stage.fused_from.iter()
                    .map(|half| format!("{}#{}", half.name, replica_idx))
                    .collect()
            } else {
                vec![format!("{}#{}", logical_name, replica_idx)]
            },
            results,
            typed,
        });
    }

    if chain.is_empty() {
        error!(log, "worker has no components to run", stage = stage.name);
        fail("startup.components", "worker has no components".to_string());
        return;
    }
    if chained || composed {
        info!(log, "FUSED WORKER — halves run back to back, edge deleted",
              stage = stage.name,
              fuse_impl = if composed { "composed" } else { "chain" },
              typed = chain[0].typed.is_some(),
              halves = chain.iter().flat_map(|c| c.hop_labels.iter().cloned())
                            .collect::<Vec<_>>().join(" -> "));
    }

    let t_instantiate_ms   = t_before_instantiate_ms + instantiate_acc_ms;
    let t_export_lookup_ms = start_time.elapsed().as_secs_f64() * 1000.0;

    let boot_ms     = start_time.elapsed().as_secs_f64() * 1000.0;
    let now_ts      = epico_logger::wall_now();
    let cold_start_ms = (now_ts - spawn_ts) * 1000.0;

    // Per-phase deltas. Each is the time spent IN that phase, not the
    // cumulative checkpoint.
    let phase_ctx_ms             = t_ctx_ready_ms          - t_before_ctx_ms;
    // All output handles (sockets created + set + connected) in one phase now
    // that a stage can have several out-edges.
    let phase_outputs_ms         = t_outputs_ready_ms      - t_ctx_ready_ms;
    let phase_dealer_socket_ms   = t_dealer_socket_ms      - t_outputs_ready_ms;
    let phase_dealer_setopt_ms   = t_sockets_created_ms    - t_dealer_socket_ms;
    let phase_dealer_connect_ms  = t_dealer_connect_ms     - t_sockets_created_ms;
    let phase_pre_inst_ms        = t_before_instantiate_ms - t_dealer_connect_ms;
    let phase_instantiate_ms     = t_instantiate_ms        - t_before_instantiate_ms;
    let phase_export_ms          = t_export_lookup_ms      - t_instantiate_ms;
    let phase_tail_ms            = boot_ms                 - t_export_lookup_ms;

    // Human view: one readable line with the cold-start decomposition grouped
    // into its four meaningful phases. Full ph_* granularity goes to a debug
    // record below — hidden from stderr by default (EPICO_LOG=debug shows it)
    // but ALWAYS present in the JSONL, so nothing is lost for analysis.
    info!(log, "worker booted",
          replica = replica_idx,
          rid = &rid_str[..8],
          cold_start_ms = format!("{:.3}", cold_start_ms),
          spawn_ms = format!("{:.3}", spawn_to_thread_ms),
          sockets_ms = format!("{:.3}",
              phase_ctx_ms + phase_outputs_ms
              + phase_dealer_socket_ms + phase_dealer_setopt_ms
              + phase_dealer_connect_ms),
          instantiate_ms = format!("{:.3}", phase_pre_inst_ms + phase_instantiate_ms),
          export_ms = format!("{:.3}", phase_export_ms + phase_tail_ms),
          credit_window = credit_window);
    debug!(log, "worker boot phases",
          rid = &rid_str[..8],
          boot_ms = format!("{:.3}", boot_ms),
          cold_start_ms = format!("{:.3}", cold_start_ms),
          spawn_to_thread_ms = format!("{:.3}", spawn_to_thread_ms),
          ph_ctx_ms = format!("{:.3}", phase_ctx_ms),
          ph_outputs_ms = format!("{:.3}", phase_outputs_ms),
          ph_dealer_socket_ms = format!("{:.3}", phase_dealer_socket_ms),
          ph_dealer_setopt_ms = format!("{:.3}", phase_dealer_setopt_ms),
          ph_dealer_connect_ms = format!("{:.3}", phase_dealer_connect_ms),
          ph_pre_inst_ms = format!("{:.3}", phase_pre_inst_ms),
          ph_instantiate_ms = format!("{:.3}", phase_instantiate_ms),
          ph_export_ms = format!("{:.3}", phase_export_ms),
          ph_tail_ms = format!("{:.3}", phase_tail_ms));

    // Initial credit grant. The dispatcher reads `n_credits` and
    // populates this worker's credit balance accordingly.
    let hello = format!(
        "{{\"_ctrl\":\"hello\",\"rid\":\"{}\",\"fn\":\"{}\",\"n_credits\":{}}}",
        rid_str, stage.name, credit_window,
    );
    let mut worker_input = match input_edge {
        Some(edge) => WorkerInput::Queue(edge),
        None => {
            let dealer = dealer_opt.expect("dealer socket created for zmq input");
            let _ = dealer.send(hello.as_bytes(), 0);
            WorkerInput::Zmq {
                dealer,
                pending: VecDeque::new(),
            }
        }
    };

    let mut invocation_count: u64 = 0;
    let refill_threshold: u32 = (credit_window / 2).max(1);
    let mut processed_since_refill: u32 = 0;
    let mut timing_acc = TimingAccum::default();
    let mut last_timing_flush = Instant::now();
    let mut hop_times: Vec<(f64, f64)> = Vec::with_capacity(chain.len());
    let mut sent_boot_refill = false;

    startup.mark_ready();
    barrier.worker_started();

    macro_rules! record_timing {
        ($total_t0:expr, $serde_ns:expr, $wasm_ns:expr, $input_wait_ns:expr, $output_ns:expr $(,)?) => {{
            timing_acc.observe(
                $total_t0.elapsed().as_nanos() as u64,
                $serde_ns,
                $wasm_ns,
                $input_wait_ns,
                $output_ns,
            );
            if timing_acc.events >= TIMING_FLUSH_EVENTS_MAX
                || $total_t0.saturating_duration_since(last_timing_flush) >= TIMING_FLUSH_INTERVAL
            {
                timing_acc.flush_into(&timing);
                last_timing_flush = $total_t0;
            }
        }};
    }

    macro_rules! maybe_send_refill {
        ($total_ns:expr, $serde_ns:expr, $latency_ms:expr) => {{
            if worker_input.wants_credits() && processed_since_refill >= refill_threshold {
                let refill_payload = if !sent_boot_refill {
                    sent_boot_refill = true;
                    format!(
                        "{{\"_ctrl\":\"refill\",\"rid\":\"{}\",\"fn\":\"{}\",\
                         \"cold_start_ms\":{:.5},\"spawn_ts\":{:.6},\
                         \"spawn_to_thread_ms\":{:.5},\
                         \"ph_ctx_ms\":{:.5},\"ph_outputs_ms\":{:.5},\
                         \"ph_dealer_socket_ms\":{:.5},\"ph_dealer_setopt_ms\":{:.5},\
                         \"ph_dealer_connect_ms\":{:.5},\"ph_pre_inst_ms\":{:.5},\
                         \"ph_instantiate_ms\":{:.5},\"ph_export_ms\":{:.5},\
                         \"ph_tail_ms\":{:.5},\"is_leader\":false,\"p99_latency_ms\":{},\
                         \"total_ns\":{},\"serde_ns\":{},\"n_credits\":{}}}",
                        rid_str,
                        stage.name,
                        cold_start_ms,
                        spawn_ts,
                        spawn_to_thread_ms,
                        phase_ctx_ms,
                        phase_outputs_ms,
                        phase_dealer_socket_ms,
                        phase_dealer_setopt_ms,
                        phase_dealer_connect_ms,
                        phase_pre_inst_ms,
                        phase_instantiate_ms,
                        phase_export_ms,
                        phase_tail_ms,
                        $latency_ms,
                        $total_ns,
                        $serde_ns,
                        processed_since_refill,
                    )
                } else {
                    format!(
                        "{{\"_ctrl\":\"refill\",\"rid\":\"{}\",\"fn\":\"{}\",\
                         \"is_leader\":false,\"p99_latency_ms\":{},\
                         \"total_ns\":{},\"serde_ns\":{},\"n_credits\":{}}}",
                        rid_str,
                        stage.name,
                        $latency_ms,
                        $total_ns,
                        $serde_ns,
                        processed_since_refill,
                    )
                };
                worker_input.send_control(refill_payload.as_bytes());
                processed_since_refill = 0;
            }
        }};
    }

    'events: loop {
        let input_wait_t0 = Instant::now();
        let (event_owned, shard_ctx) = match worker_input.next_event_with_shard(
            &drain_flag,
            &stage_stop,
            barrier.is_finishing(),
        ) {
            Some(ev) => ev,
            None => break,
        };
        let input_wait_ns = input_wait_t0.elapsed().as_nanos() as u64;
        let event_bytes: &[u8] = event_owned.as_ref();

        if event_bytes.is_empty() {
            continue;
        }

        match crate::eos::classify(event_bytes) {
            Ok(Some(_)) => {
                info!(
                    log,
                    "EOS marker received; reported to stage barrier",
                    stage = stage.name
                );
                barrier.report(event_owned.clone());
                worker_input.send_control(b"");
                continue;
            }
            Ok(None) => {}
            Err(error) => {
                warn!(log, "invalid control frame from dispatcher", err = error);
                worker_input.send_control(b"");
                fail("decode.control", error.to_string());
                break 'events;
            }
        }

        let total_t0 = Instant::now();

        if native_mode == Some("passthrough") {
            let output_t0 = Instant::now();
            if !send_all(
                &worker_outputs,
                event_owned.clone(),
                &crate::supervisor::SHUTDOWN,
            ) {
                fail("send", "passthrough output was not delivered".to_string());
                break 'events;
            }
            let output_ns = output_t0.elapsed().as_nanos() as u64;
            invocation_count += 1;
            processed_since_refill += 1;
            record_timing!(total_t0, 0, 0, input_wait_ns, output_ns);
            let total_ns = total_t0.elapsed().as_nanos() as u64;
            maybe_send_refill!(total_ns, 0u64, 0u64);
            continue;
        }

        let mut serde_ns: u64 = 0;

        let parse_t0 = Instant::now();
        let envelope = match EventEnvelope::decode(envelope_format, event_owned.clone()) {
            Ok(v) => v,
            Err(e) => {
                warn!(log, "bad event envelope from dispatcher", err = e);
                worker_input.send_control(b"");
                fail("decode.envelope", e.to_string());
                break 'events;
            }
        };
        serde_ns += parse_t0.elapsed().as_nanos() as u64;

        if native_mode == Some("serde") {
            let enter_ts = epico_logger::wall_now();
            let exit_ts = enter_ts;
            let ser_t0 = Instant::now();
            let out = match envelope.encode_identity(&hop_label, enter_ts, exit_ts) {
                Ok(b) => b,
                Err(e) => {
                    error!(log, "identity encode failed", err = e);
                    worker_input.send_control(b"");
                    fail("encode.identity", e.to_string());
                    break 'events;
                }
            };
            serde_ns += ser_t0.elapsed().as_nanos() as u64;
            let output_t0 = Instant::now();
            if !send_all(&worker_outputs, out, &crate::supervisor::SHUTDOWN) {
                fail("send", "identity output was not delivered".to_string());
                break 'events;
            }
            let output_ns = output_t0.elapsed().as_nanos() as u64;
            invocation_count += 1;
            processed_since_refill += 1;
            record_timing!(total_t0, serde_ns, 0, input_wait_ns, output_ns);
            let total_ns = total_t0.elapsed().as_nanos() as u64;
            maybe_send_refill!(total_ns, serde_ns, 0u64);
            continue;
        }

        // ── Typed fast path ───────────────────────────────────────────────
        if let Some((tp, st_store, st_hops)) = chain.first_mut().and_then(|c| {
            let StageInstance {
                typed,
                store,
                hop_labels,
                ..
            } = c;
            typed.as_mut().map(|t| (t, store, &*hop_labels))
        }) {
            let mut call_timing = crate::typed::TypedCallTiming::default();
            match tp.call(st_store, &envelope, st_hops, out_format, &mut call_timing) {
                Ok(out_bytes) => {
                    serde_ns = serde_ns.saturating_add(call_timing.serde_ns);
                    let output_t0 = Instant::now();
                    if !send_all(
                        &worker_outputs,
                        out_bytes,
                        &crate::supervisor::SHUTDOWN,
                    ) {
                        fail("send", "typed output was not delivered".to_string());
                        break 'events;
                    }
                    let output_ns = output_t0.elapsed().as_nanos() as u64;
                    invocation_count += 1;
                    processed_since_refill += 1;
                    record_timing!(
                        total_t0,
                        serde_ns,
                        call_timing.wasm_ns,
                        input_wait_ns,
                        output_ns,
                    );
                    let total_ns = total_t0.elapsed().as_nanos() as u64;
                    maybe_send_refill!(total_ns, serde_ns, call_timing.wasm_ns / 1_000_000);
                }
                Err(e) => {
                    error!(log, "typed call failed", err = e);
                    worker_input.send_control(b"");
                    fail("guest.typed", e.to_string());
                    break 'events;
                }
            }
            continue;
        }

        // ── Dynamic path — and the ONLY path for a host-chained fused stage ─
        //
        //   recv → decode ONCE → A.call → post_return(A)
        //                      → B.call → post_return(B)
        //        → encode ONCE, appending one hop per half → send
        //
        // The intermediate value never leaves the host: `A`'s result `Val` is
        // handed straight to `B` as its parameter. Per-edge WIT compatibility
        // (`A.out == B.in`) is validated at CLI parse time, so the structure is
        // acceptable by construction. Nothing is serialized, no queue is
        // touched, no thread is handed off — which is exactly the cost fusion
        // deletes.
        let ev_val = match envelope.input_val(&chain[0].in_fields, &chain[0].param_types[0]) {
            Ok(v) => v,
            Err(e) => {
                error!(log, "event decode failed", err = e);
                worker_input.send_control(b"");
                fail("decode.event", e.to_string());
                break 'events;
            }
        };
        let bench_val = match envelope.bench_val(&chain[0].param_types[1]) {
            Ok(v) => v,
            Err(e) => {
                error!(log, "bench decode failed", err = e);
                worker_input.send_control(b"");
                fail("decode.bench", e.to_string());
                break 'events;
            }
        };

        hop_times.clear();
        let mut wasm_ns: u64 = 0;
        let host_bench_val = bench_val;
        let mut carry: Option<(Val, Val)> = Some((ev_val, host_bench_val.clone()));
        let mut pending_writes: Vec<(String, Vec<u8>, Option<Vec<u8>>)> = Vec::new();
        for half in chain.iter_mut() {
            let Some((ev, bench)) = carry.take() else { break };
            if half.is_stateful {
                let Some((shard_id, owner_epoch)) = shard_ctx else {
                    error!(log, "stateful stage invoked without sharded edge ownership",
                           stage = half.hop_label.as_str());
                    fail("state.ownership", format!("{}: missing shard ownership context", half.hop_label));
                    break;
                };
                let key_field = half.state_key_field.as_deref().unwrap_or_default();
                let key_bytes = match crate::state::extract_key_from_val(&ev, key_field) {
                    Ok(k) => k,
                    Err(e) => {
                        error!(log, "stateful key extraction failed",
                               stage = half.hop_label.as_str(), err = e);
                        fail("state.key", format!("{}: {e}", half.hop_label));
                        break;
                    }
                };
                let old_state = match state_mgr.get(&half.logical_name, shard_id, owner_epoch, &key_bytes) {
                    Ok(s) => s,
                    Err(e) => {
                        error!(log, "stateful read failed",
                               stage = half.hop_label.as_str(), err = e);
                        fail("state.read", format!("{}: {e}", half.hop_label));
                        break;
                    }
                };
                match half.call_stateful(ev, bench, old_state, &mut hop_times) {
                    Ok((out, new_state)) => {
                        wasm_ns = wasm_ns.saturating_add(out.wasm_ns);
                        pending_writes.push((half.logical_name.clone(), key_bytes, new_state));
                        carry = Some(keep_host_benchmark_context(
                            out.event_val,
                            out.bench_val,
                            &host_bench_val,
                        ));
                    }
                    Err(e) => {
                        error!(log, "process-stateful call error",
                               stage = half.hop_label.as_str(), err = e);
                        fail("guest.stateful", format!("{}: {e}", half.hop_label));
                        break;
                    }
                }
            } else {
                match half.call(ev, bench, &mut hop_times) {
                    Ok(out) => {
                        wasm_ns = wasm_ns.saturating_add(out.wasm_ns);
                        carry = Some(keep_host_benchmark_context(
                            out.event_val,
                            out.bench_val,
                            &host_bench_val,
                        ));
                    }
                    Err(e) => {
                        error!(log, "process-event call error",
                               stage = half.hop_label.as_str(), err = e);
                        fail("guest.dynamic", format!("{}: {e}", half.hop_label));
                        break;
                    }
                }
            }
        }
        let Some((ev_val, _returned_bench_val)) = carry else {
            worker_input.send_control(b"");
            break 'events;
        };
        if !pending_writes.is_empty() {
            let Some((shard_id, owner_epoch)) = shard_ctx else {
                fail("state.ownership", "missing shard ownership context on commit".to_string());
                worker_input.send_control(b"");
                break 'events;
            };
            if let Err(e) = state_mgr.commit_batch(shard_id, owner_epoch, pending_writes) {
                error!(log, "stateful commit failed", stage = stage.name, err = e);
                fail("state.commit", e.to_string());
                worker_input.send_control(b"");
                break 'events;
            }
        }

        // Serialization timing starts BEFORE the encode, so the reported
        // serde_us covers parse AND serialize rather than parse alone.
        let serialize_t0 = Instant::now();
        // The LAST half's output layout is what leaves this physical stage.
        let last = chain.last().expect("chain is non-empty");
        let encoded = if hop_times.len() == 1 {
            let (enter_ts, exit_ts) = hop_times[0];
            envelope.encode_output(
                &ev_val, last.encode_fields(), &host_bench_val,
                &last.hop_label, enter_ts, exit_ts, out_format,
            )
        } else {
            // One hop per half, adjacent in time: the contracted edge's
            // `inter_stage` gap collapses to ~0 in the existing summary while
            // `per_stage_latency_ms` still attributes time to each half.
            let hops: Vec<(&str, f64, f64)> = chain.iter()
                .flat_map(|h| h.hop_labels.iter())
                .zip(hop_times.iter())
                .map(|(label, (e, x))| (label.as_str(), *e, *x))
                .collect();
            envelope.encode_output_hops(
                &ev_val, last.encode_fields(), &host_bench_val, &hops, out_format,
            )
        };
        let final_bytes = match encoded {
            Ok(bytes) => bytes,
            Err(e) => {
                error!(log, "event encode failed", err = e);
                worker_input.send_control(b"");
                fail("encode.event", e.to_string());
                break 'events;
            }
        };

        serde_ns += serialize_t0.elapsed().as_nanos() as u64;

        let output_t0 = Instant::now();
        if !final_bytes.is_empty() {
            if !send_all(
                &worker_outputs,
                final_bytes,
                &crate::supervisor::SHUTDOWN,
            ) {
                fail("send", "event output was not delivered".to_string());
                break 'events;
            }
        }
        let output_ns = output_t0.elapsed().as_nanos() as u64;

        let total_ns = total_t0.elapsed().as_nanos() as u64;
        invocation_count += 1;
        processed_since_refill += 1;
        record_timing!(total_t0, serde_ns, wasm_ns, input_wait_ns, output_ns);
        maybe_send_refill!(total_ns, serde_ns, wasm_ns / 1_000_000);
    }

    timing_acc.flush_into(&timing);

    // EOS barrier: stamp the last logical half's name so fused terminal stages
    // satisfy `TerminalEosQuorum`.
    if let Some(marker) = barrier.worker_finished() {
        info!(log, "stage drained; forwarding EOS downstream", stage = stage.name);
        let marker =
            crate::eos::stamp_completed_stage(&marker, stage.terminal_logical_name())
                .unwrap_or(marker);
        if !send_all_control(
            &worker_outputs,
            marker,
            &crate::supervisor::SHUTDOWN,
        ) {
            fail("send.control", "EOS marker was not delivered".to_string());
        }
        worker_input.send_control(b"");
    }

    info!(log, "worker drained", rid = &rid_str[..8], invocations = invocation_count);
}
