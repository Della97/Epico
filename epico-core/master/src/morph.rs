//! Runtime topology morphing — stage fusion and scission (roadmap M2).
//!
//! The *logical* DAG never changes. What changes is the *physical* topology:
//! an edge `a -> b` is contracted so one worker runs both halves back to back
//! with no serialization, no queue, and no thread hand-off between them — or
//! the contraction is undone so the halves scale independently again.
//!
//! # Fusion is edge contraction, so no edge is rewired
//!
//! The fused stage's input **is** `a`'s existing input edge and its output
//! **is** `b`'s existing out-edges. The `a -> b` edge is not moved anywhere: it
//! is drained and abandoned. That is why this milestone needs no runtime mesh
//! swap. What it does need is index-space *width* — a fused replica must be a
//! valid consumer index on `a`'s in-mesh and a valid producer index on `b`'s
//! out-mesh — and that is a boot-time sizing decision driven by the `fusible:`
//! declaration (see [`crate::config::Config::max_consumers`]).
//!
//! # Protocol #1: stop-the-world
//!
//! ```text
//!   drain a  →  wait a→b empty  →  drain b  →  deploy fused  →  resume
//! ```
//!
//! This is deliberately the WORST of the three switch protocols in the M2
//! break-even table, and the point of implementing it first: it is trivial, it
//! is obviously correct, and it is the baseline the cheaper protocols
//! (shadow+cutover, in-place surgical rewiring) have to beat. Because the old
//! path is fully quiesced before the new one starts, there is no overlap
//! window at all — so this protocol conserves events across the switch
//! boundary AND preserves whatever per-key ordering the replica set already
//! provided. The protocols that overlap the two topologies will have to give
//! up the second of those; this one does not.
//!
//! Upstream is not dropped during the stall, it is BACKPRESSURED: producers
//! block on the bounded input edge exactly as they do under any slow consumer.
//! The stall is therefore the honest switch cost *S* rather than a hole in the
//! event stream.
//!
//! # Morph × EOS are mutually exclusive
//!
//! Barriers are per-stage with `expected_in` fixed at boot, so after a
//! contraction `b`'s barrier could never receive its marker. A morph is refused
//! outright once any barrier has seen all its markers, and a marker that lands
//! inside the teardown window is moved onto the replacement stage's barrier
//! ([`StageEosBarrier::drain_into`]). Lifting the restriction — a genuinely
//! mid-stream EOS — needs the transition epoch marker, which belongs to the
//! in-place-rewiring protocol.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use epico_logger::Logger;
use epico_logger::{error, info, warn};
use wasmtime::Engine;

use crate::config::{fused_stage_name, Config, FusedHalf, PipelineStage};
use crate::eos::StageEosBarrier;
use crate::spsc::{EdgeInSrc, EdgeOutSrc};
use crate::telemetry::live::TimingRegistry;
use crate::telemetry::{record_event, RunTelemetry};
use crate::worker::WorkerChain;

/// How long the actuator waits for the eliminated edge to empty before giving
/// up. Generous: at any sane event rate a quiesced edge empties in
/// milliseconds, so hitting this means something is genuinely wedged and the
/// operator needs to see it rather than have the run hang.
pub(crate) const DEFAULT_TRANSITION_TIMEOUT: Duration = Duration::from_secs(30);
const POLL_INTERVAL: Duration = Duration::from_millis(1);

// ---------------------------------------------------------------------------
// Requests
// ---------------------------------------------------------------------------

/// What the actuator is asked to do.
///
/// These are deliberately the first verbs of the action grammar a proposer will
/// later emit, so a cost-model controller and an LLM proposer are swappable
/// behind one interface — which is the property that keeps a later head-to-head
/// comparison honest. Today the only producer is the scripted schedule.
#[derive(Debug, Clone)]
pub(crate) enum MorphRequest {
    /// Contract the edge `a -> b` into one fused physical stage.
    Fuse { a: String, b: String },
    /// Undo a contraction, restoring both halves as independent stages.
    Split { fused: String },
    /// Redeploy a stage unchanged. Zero expected steady-state delta BY
    /// CONSTRUCTION, which is exactly what isolates switch mechanism cost from
    /// any workload effect. A surprising number here means the harness is
    /// wrong, not the intuition.
    Identity { stage: String },
    /// Retune a live stage's regulator (`min`, `max`, `queue_up`). A deployment
    /// action, not a topology one: it is admitted against the generation like
    /// the others but never advances it. Produced by the control socket.
    SetScaling { stage: String, update: crate::scaling::ScalingUpdate },
}

#[derive(Debug, Clone)]
pub(crate) struct MorphCommand {
    pub action_id: u64,
    pub expected_generation: u64,
    pub request: MorphRequest,
}

impl MorphCommand {
    fn new(action_id: u64, expected_generation: u64, request: MorphRequest) -> Self {
        Self { action_id, expected_generation, request }
    }
}

fn admit_generation(expected: u64, current: u64) -> Result<(), String> {
    if expected == current {
        Ok(())
    } else {
        Err(format!(
            "stale topology generation: expected {expected}, current {current}"
        ))
    }
}

impl MorphRequest {
    fn describe(&self) -> String {
        match self {
            Self::Fuse { a, b }      => format!("fuse {a} -> {b}"),
            Self::Split { fused }    => format!("split {fused}"),
            Self::Identity { stage } => format!("identity {stage}"),
            Self::SetScaling { stage, .. } => format!("set-scaling {stage}"),
        }
    }

    /// The stage this transition's telemetry is filed under: the one that
    /// EXISTS after it. The summary's scaling block only keeps events whose
    /// stage is in the run's declared stage list, so filing a morph under a
    /// free-text description would drop it from the very summary the
    /// break-even analysis reads.
    fn subject(&self) -> String {
        match self {
            Self::Fuse { a, b }      => fused_stage_name(a, b),
            Self::Split { fused }    => fused.clone(),
            Self::Identity { stage } => stage.clone(),
            Self::SetScaling { stage, .. } => stage.clone(),
        }
    }

    fn verb(&self) -> &'static str {
        match self {
            Self::Fuse { .. }     => "fuse",
            Self::Split { .. }    => "split",
            Self::Identity { .. } => "identity",
            Self::SetScaling { .. } => "set-scaling",
        }
    }
}

// ---------------------------------------------------------------------------
// Deployment templates + registry
// ---------------------------------------------------------------------------

/// Everything needed to start one stage's autoscaler. Built once per stage at
/// boot and kept, so a stage can be torn down and brought back later (a split
/// restores exactly the halves' original wiring).
#[derive(Clone)]
pub(crate) struct StageDeployment {
    pub stage:         PipelineStage,
    pub in_edge:       EdgeInSrc,
    pub out_edges:     Vec<EdgeOutSrc>,
    pub output_targets: Vec<String>,
    pub ctrl_port:     u16,
    pub credit_window: u32,
    /// The EOS barrier's `expected_in`: this stage's in-degree in the LOGICAL
    /// DAG, so a fan-in stage only finishes once every upstream branch has
    /// delivered its marker.
    pub expected_in:   usize,
    pub generation:    u64,
    /// Prepared component/linker state for a topology transaction. This owns
    /// no Store and no queue endpoint, so it cannot overlap active owners.
    pub prepared_chain: Option<WorkerChain>,
}

/// A live stage: its control-loop thread and the handles needed to retire it.
pub(crate) struct StageRuntime {
    stop:          Arc<AtomicBool>,
    handle:        Option<std::thread::JoinHandle<()>>,
    barrier:       Arc<StageEosBarrier>,
    live_replicas: Arc<AtomicUsize>,
    /// True only after component loading, control setup, and every required
    /// initial worker have completed their initialization path.
    ready:         Arc<AtomicBool>,
    /// Backlog on this stage's input, republished every autoscaler tick. The
    /// controller's pressure test reads the same signal the autoscaler scales
    /// on, rather than inventing a second notion of "busy".
    queue_depth:   Arc<std::sync::atomic::AtomicU64>,
    /// The deployment this stage was started from — a split reads the fused
    /// stage's halves back out of here.
    deployment:    StageDeployment,
    /// True while `stop_stage` is waiting for this stage's control thread to
    /// drain and join. Keeping it in `stages` during drain ensures
    /// `shutdown_all()` and `live_instance_total()` stay accurate.
    retiring:      bool,
}

#[derive(Debug, PartialEq, Eq)]
enum StageReadiness {
    Ready,
    Waiting(Vec<String>),
    Failed(Vec<String>),
}

fn aggregate_readiness<'a>(
    stages: impl IntoIterator<Item = (&'a str, bool, bool)>,
) -> StageReadiness {
    let mut waiting = Vec::new();
    let mut failed = Vec::new();
    for (name, ready, finished) in stages {
        if finished && !ready {
            failed.push(name.to_string());
        } else if !ready {
            waiting.push(name.to_string());
        }
    }
    waiting.sort();
    failed.sort();
    if !failed.is_empty() {
        StageReadiness::Failed(failed)
    } else if !waiting.is_empty() {
        StageReadiness::Waiting(waiting)
    } else {
        StageReadiness::Ready
    }
}

fn admit_replacement_capacity(
    pool_capacity: Option<u32>,
    live_remaining: usize,
    replacement_demands: &[usize],
) -> Result<(), String> {
    let Some(capacity) = pool_capacity.map(|value| value as usize) else {
        return Ok(());
    };
    let required = replacement_demands.iter().try_fold(live_remaining, |total, demand| {
        total.checked_add(*demand)
            .ok_or_else(|| "replacement component-instance demand overflowed usize".to_string())
    })?;
    if required > capacity {
        Err(format!(
            "replacement topology requires {required} component instances, but engine pool capacity is {capacity}"
        ))
    } else {
        Ok(())
    }
}

pub(crate) struct RetiredStage {
    barrier: Arc<StageEosBarrier>,
}

#[derive(Debug)]
enum RetirementError {
    Missing(String),
    TimedOut(String),
    ControlPanicked(String),
}

impl StageRuntime {
    pub(crate) fn live(&self) -> usize {
        self.live_replicas.load(Ordering::Relaxed)
    }
}

/// The mutable stage set. Replaces the boot-time `Vec<JoinHandle>`: stages can
/// now be started and stopped while the pipeline runs, which is the one real
/// structural change M2 needs from the pre-existing runtime.
pub(crate) struct Deployer {
    pub engine:       Engine,
    pub engine_settings: epico_engine::EngineSettings,
    pub telemetry:    Arc<Mutex<RunTelemetry>>,
    pub test_start:   Instant,
    pub compile_mode: String,
    pub event_format: String,
    pub fuse_impl:    crate::config::FuseImpl,
    pub log:          Logger,
    pub config:       Config,
    /// Immutable after boot: one entry per stage declared in the pipeline.
    pub templates:    HashMap<String, StageDeployment>,
    /// Per-stage worker timing, keyed by physical stage name. It lives here
    /// rather than in `templates` because a morph *creates* physical stages:
    /// `fn-a+fn-b` has no template and no counters until the fusion that makes
    /// it. Registered on the way up by `spawn_stage`; read by the collector for
    /// the live stats and by each stage's own autoscaler for the summary.
    pub timings:      Arc<TimingRegistry>,
    pub physical_transfers: Arc<crate::telemetry::physical::PhysicalTransferRegistry>,
    /// Live regulator parameters, keyed by physical stage name. Read by each
    /// autoscaler every tick; written by `set-scaling`.
    pub scaling:      Arc<crate::scaling::ScalingTable>,
    /// Shared live replica budget (`intents.budget.max_instances`), enforced
    /// across all autoscalers.
    pub budget:       Arc<crate::scaling::ReplicaBudget>,
    stages:           Mutex<HashMap<String, StageRuntime>>,
    /// True while a transition is in flight. Read by the supervisor loop, which
    /// must not mistake a transient empty/quiescing stage set for a crash, and
    /// by the EOS finishing gate.
    morph_in_flight:  Arc<AtomicBool>,
    topology_generation: Arc<AtomicU64>,
    next_action_id: AtomicU64,
    /// One budget for each bounded prepare/retire/drain/startup wait in a
    /// topology transaction. Injected so failure fixtures exercise the real
    /// state machine without waiting for the production deadline.
    transition_timeout: Duration,
}

impl Deployer {
    pub(crate) fn new(
        engine:       Engine,
        engine_settings: epico_engine::EngineSettings,
        telemetry:    Arc<Mutex<RunTelemetry>>,
        test_start:   Instant,
        compile_mode: String,
        event_format: String,
        fuse_impl:    crate::config::FuseImpl,
        log:          Logger,
        config:       Config,
        templates:    HashMap<String, StageDeployment>,
        timings:      Arc<TimingRegistry>,
        physical_transfers: Arc<crate::telemetry::physical::PhysicalTransferRegistry>,
        transition_timeout: Duration,
    ) -> Self {
        let budget_limit = config
            .intents
            .as_ref()
            .and_then(|i| i.budget.as_ref())
            .and_then(|b| b.max_instances);
        Deployer {
            engine, engine_settings, telemetry, test_start, compile_mode, event_format, fuse_impl,
            log, config, templates, timings, physical_transfers,
            scaling: Arc::new(crate::scaling::ScalingTable::default()),
            budget: Arc::new(crate::scaling::ReplicaBudget::new(budget_limit)),
            stages: Mutex::new(HashMap::new()),
            morph_in_flight: Arc::new(AtomicBool::new(false)),
            topology_generation: Arc::new(AtomicU64::new(0)),
            next_action_id: AtomicU64::new(1),
            transition_timeout,
        }
    }

    pub(crate) fn morph_in_flight(&self) -> Arc<AtomicBool> {
        self.morph_in_flight.clone()
    }

    pub(crate) fn current_generation(&self) -> u64 {
        self.topology_generation.load(Ordering::Acquire)
    }

    /// Like [`Deployer::command`], but admitted against the generation the
    /// caller observed rather than the current one (the control socket).
    pub(crate) fn command_at(&self, request: MorphRequest, expected_generation: u64) -> MorphCommand {
        MorphCommand::new(
            self.next_action_id.fetch_add(1, Ordering::Relaxed),
            expected_generation,
            request,
        )
    }

    pub(crate) fn command(&self, request: MorphRequest) -> MorphCommand {
        MorphCommand::new(
            self.next_action_id.fetch_add(1, Ordering::Relaxed),
            self.current_generation(),
            request,
        )
    }

    /// True when every live stage's control thread has exited. Pre-M2 this
    /// meant "everything crashed"; with a mutable stage set it is also the
    /// transient state in the middle of a morph, so the supervisor has to
    /// consult `morph_in_flight` before treating it as fatal.
    pub(crate) fn all_stages_finished(&self) -> bool {
        let stages = self.stages.lock().expect("stage registry poisoned");
        !stages.is_empty()
            && stages.values().all(|stage| {
                stage.handle.as_ref().map(|handle| handle.is_finished()).unwrap_or(true)
            })
    }

    /// Control threads that exited without a requested retirement and before
    /// their EOS barrier entered the finishing state. A single failed stage is
    /// fatal even while siblings remain live.
    pub(crate) fn unexpectedly_finished_stages(&self) -> Vec<String> {
        let stages = self.stages.lock().expect("stage registry poisoned");
        let mut names = stages
            .iter()
            .filter(|(_, runtime)| {
                runtime.handle.as_ref().is_some_and(|handle| handle.is_finished())
                    && !runtime.stop.load(Ordering::Acquire)
                    && !runtime.barrier.is_finishing()
            })
            .map(|(name, _)| name.clone())
            .collect::<Vec<_>>();
        names.sort();
        names
    }

    /// Wait until every initially deployed stage proves its startup contract.
    /// A stage that exits before publishing readiness fails immediately; a
    /// stage that remains stuck is bounded by the caller's deadline.
    pub(crate) fn wait_initial_readiness(&self, timeout: Duration) -> Result<(), String> {
        let deadline = Instant::now() + timeout;
        loop {
            let state = {
                let stages = self.stages.lock().expect("stage registry poisoned");
                aggregate_readiness(stages.iter().map(|(name, runtime)| {
                    let finished = runtime
                        .handle
                        .as_ref()
                        .map(|handle| handle.is_finished())
                        .unwrap_or(true);
                    (
                        name.as_str(),
                        runtime.ready.load(Ordering::Acquire),
                        finished,
                    )
                }))
            };
            match state {
                StageReadiness::Ready => return Ok(()),
                StageReadiness::Failed(names) => {
                    return Err(format!(
                        "stage control thread(s) exited before readiness: {}",
                        names.join(",")
                    ));
                }
                StageReadiness::Waiting(names) if Instant::now() >= deadline => {
                    return Err(format!(
                        "stage readiness timed out after {} ms: {}",
                        timeout.as_millis(),
                        names.join(",")
                    ));
                }
                StageReadiness::Waiting(_) => {}
            }
            if crate::supervisor::SHUTDOWN.load(Ordering::Acquire) {
                return Err("run failed while waiting for stage readiness".to_string());
            }
            std::thread::sleep(POLL_INTERVAL);
        }
    }

    /// Prepare a complete replacement set without mutating live topology.
    /// Compilation/deserialization and import linking happen here; queue
    /// handles and Wasm Stores remain unacquired until commit-time spawn.
    fn prepare_replacements(
        &self,
        replacements: &mut [(StageDeployment, usize)],
        superseded: &[&str],
    ) -> Result<(), String> {
        let superseded: std::collections::HashSet<&str> = superseded.iter().copied().collect();
        let stages = self.stages.lock().expect("stage registry poisoned");
        let live_remaining = stages
            .iter()
            .filter(|(name, rt)| !rt.retiring && !superseded.contains(name.as_str()))
            .map(|(name, runtime)| {
                let live_max = self
                    .scaling
                    .get(name)
                    .map(|p| p.snapshot().max)
                    .unwrap_or(runtime.deployment.stage.slo.max_replicas);
                live_max.saturating_mul(runtime.deployment.stage.instance_slots())
            })
            .sum::<usize>();
        let mut replacement_names = std::collections::HashSet::new();
        let mut demands = Vec::with_capacity(replacements.len());
        for (deployment, initial) in replacements.iter() {
            if !replacement_names.insert(deployment.stage.name.as_str()) {
                return Err(format!(
                    "replacement set contains duplicate stage identity {:?}",
                    deployment.stage.name
                ));
            }
            if stages.contains_key(&deployment.stage.name)
                && !superseded.contains(deployment.stage.name.as_str())
            {
                return Err(format!(
                    "replacement stage identity {:?} is already active",
                    deployment.stage.name
                ));
            }
            if *initial > deployment.stage.slo.max_replicas {
                return Err(format!(
                    "replacement {:?} requests {initial} initial replicas above its maximum {}",
                    deployment.stage.name,
                    deployment.stage.slo.max_replicas,
                ));
            }
            demands.push(
                deployment
                    .stage
                    .slo
                    .max_replicas
                    .saturating_mul(deployment.stage.instance_slots()),
            );
        }
        drop(stages);
        admit_replacement_capacity(
            self.engine_settings.pool_component_instances,
            live_remaining,
            &demands,
        )?;

        for (deployment, _) in replacements.iter_mut() {
            let halves = deployment.stage.components();
            let prepared = crate::autoscaler::prepare_worker_chain(
                &self.engine,
                &self.engine_settings,
                &halves,
                &self.compile_mode,
                &self.log.with_component(&format!(
                    "morph/prepare/{}",
                    deployment.stage.name
                )),
            )
            .map_err(|error| {
                format!(
                    "replacement {:?} failed component preparation: {error:#}",
                    deployment.stage.name
                )
            })?;
            deployment.prepared_chain = Some(prepared);
        }
        Ok(())
    }

    fn wait_replacement_readiness(&self, names: &[&str], timeout: Duration) -> Result<(), String> {
        let deadline = Instant::now() + timeout;
        loop {
            let state = {
                let stages = self.stages.lock().expect("stage registry poisoned");
                let mut entries = Vec::with_capacity(names.len());
                for name in names {
                    let runtime = stages
                        .get(*name)
                        .ok_or_else(|| format!("replacement stage {name:?} is not registered"))?;
                    let finished = runtime
                        .handle
                        .as_ref()
                        .map(|handle| handle.is_finished())
                        .unwrap_or(true);
                    entries.push((*name, runtime.ready.load(Ordering::Acquire), finished));
                }
                aggregate_readiness(entries)
            };
            match state {
                StageReadiness::Ready => return Ok(()),
                StageReadiness::Failed(failed) => {
                    return Err(format!(
                        "replacement stage(s) exited before readiness: {}",
                        failed.join(",")
                    ));
                }
                StageReadiness::Waiting(waiting) if Instant::now() >= deadline => {
                    return Err(format!(
                        "replacement readiness timed out after {} ms: {}",
                        timeout.as_millis(),
                        waiting.join(",")
                    ));
                }
                StageReadiness::Waiting(_) => {}
            }
            if crate::supervisor::SHUTDOWN.load(Ordering::Acquire) {
                return Err("run failed while waiting for replacement readiness".to_string());
            }
            std::thread::sleep(POLL_INTERVAL);
        }
    }

    pub(crate) fn live_stage_names(&self) -> Vec<String> {
        let stages = self.stages.lock().expect("stage registry poisoned");
        let mut names: Vec<String> = stages
            .iter()
            .filter(|(_, rt)| !rt.retiring)
            .map(|(k, _)| k.clone())
            .collect();
        names.sort();
        names
    }

    /// Stop and join every stage control thread. The stage registry remains the
    /// ownership ledger until each join succeeds; timed-out entries are not
    /// removed and therefore cannot have their identities or indices reused.
    pub(crate) fn shutdown_all(&self, timeout: Duration) -> bool {
        {
            let stages = self.stages.lock().expect("stage registry poisoned");
            for runtime in stages.values() {
                runtime.stop.store(true, Ordering::SeqCst);
            }
        }
        let deadline = Instant::now() + timeout;
        let mut ok = true;
        loop {
            let finished: Vec<String> = {
                let stages = self.stages.lock().expect("stage registry poisoned");
                stages
                    .iter()
                    .filter(|(_, runtime)| {
                        runtime
                            .handle
                            .as_ref()
                            .map(|handle| handle.is_finished())
                            .unwrap_or(true)
                    })
                    .map(|(name, _)| name.clone())
                    .collect()
            };
            for name in finished {
                let mut runtime = self
                    .stages
                    .lock()
                    .expect("stage registry poisoned")
                    .remove(&name)
                    .expect("finished stage still registered");
                if let Some(handle) = runtime.handle.take() {
                    if handle.join().is_err() {
                        error!(self.log, "stage control thread panicked during shutdown", stage = name);
                        ok = false;
                    }
                }
            }
            if self.stages.lock().expect("stage registry poisoned").is_empty() {
                return ok;
            }
            if Instant::now() >= deadline {
                let remaining = self.live_stage_names().join(",");
                error!(self.log, "stage shutdown timed out", stages = remaining);
                return false;
            }
            std::thread::sleep(POLL_INTERVAL);
        }
    }

    /// Start one stage. `initial_replicas` is a transient spawn floor above
    /// `min_replicas`, used to bring a morphed stage up at the right size
    /// immediately instead of waiting for the queue to build.
    pub(crate) fn spawn_stage(&self, dep: StageDeployment, initial_replicas: usize) -> bool {
        let name          = dep.stage.name.clone();
        let stop          = Arc::new(AtomicBool::new(false));
        let barrier       = Arc::new(StageEosBarrier::new(dep.expected_in.max(1)));
        let live_replicas = Arc::new(AtomicUsize::new(0));
        let ready         = Arc::new(AtomicBool::new(false));
        let queue_depth   = Arc::new(std::sync::atomic::AtomicU64::new(0));

        let stage_c   = dep.stage.clone();
        let in_edge   = dep.in_edge.clone();
        let out_edges = dep.out_edges.clone();
        let output_targets = dep.output_targets.clone();
        let ctrl_port = dep.ctrl_port;
        let cw        = dep.credit_window;
        let engine_c  = self.engine.clone();
        let engine_settings_c = self.engine_settings.clone();
        let tel_c     = self.telemetry.clone();
        let stage_log = self.log.with_component(&format!("autoscaler/{name}"));
        let compile_c = self.compile_mode.clone();
        let format_c  = self.event_format.clone();
        let prepared_c = dep.prepared_chain.clone();
        let test_start = self.test_start;
        let barrier_c = barrier.clone();
        let stop_c    = stop.clone();
        let live_c    = live_replicas.clone();
        let ready_c   = ready.clone();
        let qd_c      = queue_depth.clone();
        // Registered before the thread starts, so a controller that samples
        // between spawn and the stage's first tick sees an idle stage rather
        // than a missing one.
        let timing_c  = self.timings.get_or_insert(&name);
        let on_mesh = matches!(dep.in_edge, crate::spsc::EdgeInSrc::Mesh(_))
            || dep.out_edges.iter().any(|e| matches!(e, crate::spsc::EdgeOutSrc::Mesh { .. }));
        let scaling_c = self
            .scaling
            .set(&dep.stage, on_mesh.then_some(dep.stage.slo.max_replicas));
        let budget_c = self.budget.clone();
        let physical_c = self.physical_transfers.clone();
        let generation = dep.generation;

        let mut stages = self.stages.lock().expect("stage registry poisoned");
        if stages.contains_key(&name) {
            error!(self.log, "stage ownership reservation already exists", stage = name);
            return false;
        }

        let handle = std::thread::spawn(move || {
            crate::autoscaler::run_autoscaler_loop(
                stage_c, ctrl_port, cw, in_edge, out_edges, output_targets, physical_c,
                generation, engine_c, engine_settings_c, stage_log, tel_c,
                test_start, compile_c, format_c, prepared_c, barrier_c, stop_c, initial_replicas, live_c,
                ready_c, timing_c, qd_c, scaling_c, budget_c,
            );
        });

        stages.insert(name, StageRuntime {
            stop, handle: Some(handle), barrier, live_replicas, ready, queue_depth,
            deployment: dep, retiring: false,
        });
        true
    }

    pub(crate) fn stage_signals(&self) -> HashMap<String, crate::controller::StageSignal> {
        let stages = self.stages.lock().expect("stage registry poisoned");
        stages
            .iter()
            .filter(|(_, rt)| !rt.retiring)
            .map(|(name, rt)| {
                let slo = &rt.deployment.stage.slo;
                let live = self.scaling.get(name).map(|p| p.snapshot());
                (
                    name.clone(),
                    crate::controller::StageSignal {
                        live: rt.live(),
                        max: live.map_or(slo.max_replicas, |p| p.max),
                        queue_depth: rt.queue_depth.load(Ordering::Relaxed),
                        queue_depth_prev: 0,
                        queue_up: live.map_or(slo.queue_up.unwrap_or(50.0), |p| p.queue_up),
                    },
                )
            })
            .collect()
    }

    pub(crate) fn live_fusions(&self) -> Vec<(String, Vec<String>)> {
        let stages = self.stages.lock().expect("stage registry poisoned");
        let mut out: Vec<(String, Vec<String>)> = stages
            .iter()
            .filter(|(_, rt)| !rt.retiring && !rt.deployment.stage.fused_from.is_empty())
            .map(|(name, rt)| {
                let halves = rt.deployment.stage.fused_from.iter().map(|h| h.name.clone()).collect();
                (name.clone(), halves)
            })
            .collect();
        out.sort();
        out
    }

    /// Instance-pool slots currently committed to live (and retiring) replicas.
    pub(crate) fn live_instance_total(&self) -> usize {
        let stages = self.stages.lock().expect("stage registry poisoned");
        stages
            .values()
            .map(|stage| stage.live().saturating_mul(stage.deployment.stage.instance_slots()))
            .sum()
    }

    /// Retire a stage while keeping it registered in `self.stages` (`retiring =
    /// true`) until its control thread has actually joined, so `shutdown_all`
    /// and `live_instance_total` remain accurate throughout the drain window.
    fn stop_stage(&self, name: &str) -> Result<RetiredStage, RetirementError> {
        let stop_flag = {
            let mut stages = self.stages.lock().expect("stage registry poisoned");
            let rt = stages
                .get_mut(name)
                .ok_or_else(|| RetirementError::Missing(name.to_string()))?;
            rt.retiring = true;
            rt.stop.clone()
        };
        stop_flag.store(true, Ordering::SeqCst);
        let t0 = Instant::now();
        loop {
            let finished = {
                let stages = self.stages.lock().expect("stage registry poisoned");
                stages
                    .get(name)
                    .map(|rt| {
                        rt.handle
                            .as_ref()
                            .map(|h| h.is_finished())
                            .unwrap_or(true)
                    })
                    .unwrap_or(true)
            };
            if finished {
                break;
            }
            if t0.elapsed() > self.transition_timeout {
                error!(
                    self.log,
                    "stage did not stop within the drain timeout",
                    stage = name,
                    waited_s = format!("{:.1}", t0.elapsed().as_secs_f64())
                );
                return Err(RetirementError::TimedOut(name.to_string()));
            }
            std::thread::sleep(POLL_INTERVAL);
        }
        let handle = {
            let mut stages = self.stages.lock().expect("stage registry poisoned");
            stages.get_mut(name).and_then(|rt| rt.handle.take())
        };
        let joined = handle.map(|h| h.join().is_ok()).unwrap_or(true);
        if !joined {
            error!(
                self.log,
                "stage control thread panicked during retirement",
                stage = name
            );
            return Err(RetirementError::ControlPanicked(name.to_string()));
        }
        let runtime = {
            let mut stages = self.stages.lock().expect("stage registry poisoned");
            stages
                .remove(name)
                .ok_or_else(|| RetirementError::Missing(name.to_string()))?
        };
        info!(
            self.log,
            "stage retired",
            stage = name,
            drain_ms = format!("{:.3}", t0.elapsed().as_secs_f64() * 1000.0)
        );
        Ok(RetiredStage {
            barrier: runtime.barrier,
        })
    }

    fn barrier_of(&self, name: &str) -> Option<Arc<StageEosBarrier>> {
        let stages = self.stages.lock().expect("stage registry poisoned");
        stages.get(name).map(|s| s.barrier.clone())
    }

    fn live_of(&self, name: &str) -> usize {
        let stages = self.stages.lock().expect("stage registry poisoned");
        stages.get(name).map(|s| s.live()).unwrap_or(0)
    }

    fn deployment_of(&self, name: &str) -> Option<StageDeployment> {
        let stages = self.stages.lock().expect("stage registry poisoned");
        stages.get(name).map(|s| s.deployment.clone())
    }

    /// True if ANY live stage has already seen every EOS marker it expects.
    /// Once that is true the run is finishing and a morph must be refused: the
    /// stage set is about to change shape underneath a barrier that can no
    /// longer be satisfied.
    fn eos_in_progress(&self) -> bool {
        let stages = self.stages.lock().expect("stage registry poisoned");
        stages.values().any(|s| s.barrier.all_markers_seen() || s.barrier.is_finishing())
    }

    fn record(&self, stage: &str, action: &str, new_count: usize) {
        record_event(&self.telemetry, self.test_start, stage, action,
                     new_count, None, None, None);
    }

    fn record_action(
        &self,
        command: &MorphCommand,
        status: &str,
        resulting_generation: u64,
        reason: impl Into<String>,
    ) {
        if let Ok(mut telemetry) = self.telemetry.lock() {
            telemetry.push_action_event(crate::telemetry::ActionEvent {
                t_s: self.test_start.elapsed().as_secs_f64(),
                action_id: command.action_id,
                action: command.request.describe(),
                status: status.to_owned(),
                expected_generation: command.expected_generation,
                resulting_generation,
                reason: reason.into(),
            });
        }
    }

    /// Block until `edge` reports zero occupancy, or the timeout expires.
    /// Returns false on timeout — which means events are stranded in an edge
    /// that is about to be abandoned, and the conservation test will say so.
    fn wait_edge_empty(&self, label: &str, edge: &EdgeInSrc) -> bool {
        let t0 = Instant::now();
        loop {
            if edge.len() == 0 {
                return true;
            }
            if t0.elapsed() > self.transition_timeout {
                error!(self.log, "eliminated edge did not drain; events may be stranded",
                       edge = label, depth = edge.len());
                return false;
            }
            std::thread::sleep(POLL_INTERVAL);
        }
    }
}

// ---------------------------------------------------------------------------
// The actuator
// ---------------------------------------------------------------------------

/// Consume morph requests, one at a time, forever.
///
/// Serialization is deliberate and global: morphs consume shared resources
/// (instance-pool slots, cores) and adjacent morphs conflict, so exactly one
/// transition is in flight at any moment.
pub(crate) fn run_actuator(
    rx:  std::sync::mpsc::Receiver<MorphCommand>,
    dep: Arc<Deployer>,
) {
    while let Ok(req) = rx.recv() {
        if crate::supervisor::SHUTDOWN.load(Ordering::Relaxed) {
            break;
        }
        apply(&dep, req);
    }
    info!(dep.log, "morph actuator stopped");
}

fn apply(dep: &Deployer, command: MorphCommand) {
    let current_generation = dep.current_generation();
    if let Err(reason) = admit_generation(command.expected_generation, current_generation) {
        warn!(dep.log, "morph rejected before actuation",
              action_id = command.action_id, reason = reason.as_str());
        dep.record_action(&command, "rejected", current_generation, reason);
        return;
    }

    let req = &command.request;
    let what    = req.describe();
    let subject = req.subject();

    if let MorphRequest::SetScaling { stage, update } = req {
        match admit_set_scaling(dep, stage, update) {
            Ok(snap) => {
                info!(dep.log, "set-scaling committed", stage = stage.as_str(),
                      action_id = command.action_id, min = snap.min, max = snap.max,
                      queue_up = format!("{}", snap.queue_up));
                dep.record_action(&command, "committed", current_generation,
                    format!("min {} max {} queue_up {}", snap.min, snap.max, snap.queue_up));
            }
            Err(reason) => {
                warn!(dep.log, "set-scaling rejected", stage = stage.as_str(),
                      action_id = command.action_id, reason = reason.as_str());
                dep.record_action(&command, "rejected", current_generation, reason);
            }
        }
        return;
    }

    // ── D5: morph × EOS are mutually exclusive ───────────────────────────────
    if dep.eos_in_progress() {
        warn!(dep.log, "morph refused: the run is finishing (EOS barrier armed)",
              request = what.as_str());
        dep.record_action(
            &command,
            "rejected",
            current_generation,
            "run is finishing and its EOS barrier is armed",
        );
        return;
    }

    let t0 = Instant::now();
    dep.morph_in_flight.store(true, Ordering::SeqCst);
    info!(dep.log, "morph begin", request = what.as_str(), action_id = command.action_id);
    dep.record_action(&command, "accepted", current_generation, "generation admitted");
    // `morph_begin` and `morph_end` BRACKET the transition on the subject
    // stage's timeline, with the verb event in between. That is what lets an
    // offline analysis line the switch window up against the per-event log
    // without any new telemetry.
    dep.record(&subject, "morph_begin", 0);

    let ok = match &req {
        MorphRequest::Fuse { a, b }      => do_fuse(dep, a, b),
        MorphRequest::Split { fused }    => do_split(dep, fused),
        MorphRequest::Identity { stage } => do_identity(dep, stage),
        MorphRequest::SetScaling { .. }  => unreachable!("handled before actuation"),
    };

    let switch_ms = t0.elapsed().as_secs_f64() * 1000.0;
    dep.morph_in_flight.store(false, Ordering::SeqCst);
    if ok {
        let resulting_generation = dep
            .topology_generation
            .fetch_add(1, Ordering::AcqRel)
            .saturating_add(1);
        info!(dep.log, "morph end", request = what.as_str(),
              verb = req.verb(),
              action_id = command.action_id,
              topology_generation = resulting_generation,
              switch_ms = format!("{:.3}", switch_ms));
        dep.record_action(
            &command,
            "committed",
            resulting_generation,
            "retirement and drain completed; replacement deployed",
        );
    } else {
        warn!(dep.log, "morph aborted", request = what.as_str(),
              switch_ms = format!("{:.3}", switch_ms));
        let failed = crate::supervisor::SHUTDOWN.load(Ordering::SeqCst);
        dep.record_action(
            &command,
            if failed { "failed" } else { "rejected" },
            current_generation,
            if failed {
                "topology transaction failed; run termination requested"
            } else {
                "action preconditions were not satisfied"
            },
        );
    }
    // The CONTROL-PLANE switch window: teardown + deploy, as the actuator sees
    // it. The headline S is measured on the DATA plane instead — the arrival
    // gap and e2e spike around the morph, read off the per-event log — because
    // that is what the events actually experienced. The two should bracket each
    // other, and a large divergence means the stall is somewhere this timer
    // does not cover.
    dep.record(&subject, if ok { "morph_end" } else { "morph_failed" }, 0);
}

fn admit_set_scaling(
    dep: &Deployer,
    stage: &str,
    update: &crate::scaling::ScalingUpdate,
) -> Result<crate::scaling::ScalingSnapshot, String> {
    let live_info: Vec<(String, usize)> = {
        let stages = dep.stages.lock().expect("stage registry poisoned");
        stages
            .iter()
            .filter(|(_, rt)| !rt.retiring)
            .map(|(n, rt)| (n.clone(), rt.deployment.stage.instance_slots()))
            .collect()
    };
    if !live_info.iter().any(|(s, _)| s == stage) {
        return Err(format!("unknown stage {stage}"));
    }
    let params = dep
        .scaling
        .get(stage)
        .ok_or_else(|| format!("unknown stage {stage}"))?;
    let cur = params.snapshot();
    let next = params.preview(update)?;

    // Check replica-count budget (Σ max <= max_instances).
    let declared = dep
        .config
        .intents
        .as_ref()
        .and_then(|i| i.budget.as_ref())
        .and_then(|b| b.max_instances);
    let (cap, what) = match declared {
        Some(m) => (m, "max_instances"),
        None => (
            dep.config.pipeline.iter().map(|s| s.slo.max_replicas).sum(),
            "boot sum of max (no budget declared)",
        ),
    };
    let sum_replicas = |with: usize| -> usize {
        live_info
            .iter()
            .map(|(s, _)| {
                if s == stage {
                    with
                } else {
                    dep.scaling.get(s).map_or(0, |p| p.snapshot().max)
                }
            })
            .sum()
    };
    let sum = sum_replicas(next.max);
    if sum > cap && sum > sum_replicas(cur.max) {
        return Err(format!("over budget: {sum} > {what} {cap}"));
    }

    // Check engine component-instance pool capacity (Σ max * instance_slots()).
    let slot_sum = |with: usize| -> usize {
        live_info
            .iter()
            .map(|(s, slots)| {
                let m = if s == stage {
                    with
                } else {
                    dep.scaling.get(s).map_or(0, |p| p.snapshot().max)
                };
                m.saturating_mul(*slots)
            })
            .sum()
    };
    let next_slots = slot_sum(next.max);
    if next_slots > slot_sum(cur.max) {
        admit_replacement_capacity(
            dep.engine_settings.pool_component_instances,
            0,
            &[next_slots],
        )?;
    }
    params.apply(update)
}

fn retire_for_transaction(dep: &Deployer, stage: &str) -> Option<RetiredStage> {
    match dep.stop_stage(stage) {
        Ok(retired) => {
            // A worker may have terminated cleanly *as a thread* only because
            // retirement cancelled a blocked output send. That path records
            // undelivered work and fails the run. Joined ownership is
            // necessary, but it is not sufficient permission to deploy a new
            // generation through a failed delivery boundary.
            if crate::supervisor::SHUTDOWN.load(Ordering::SeqCst) {
                error!(dep.log, "topology transaction stopped after retirement because the run failed",
                       stage = stage);
                None
            } else {
                Some(retired)
            }
        }
        Err(error) => {
            let (kind, failed_stage) = match error {
                RetirementError::Missing(stage) => ("missing", stage),
                RetirementError::TimedOut(stage) => ("timeout", stage),
                RetirementError::ControlPanicked(stage) => ("control_panic", stage),
            };
            error!(dep.log, "topology transaction retirement failed",
                   stage = failed_stage, failure = kind);
            // A partial or unconfirmed retirement is irreversible under the
            // current ownership model. Fail the run; never commit through it.
            crate::telemetry::fail_run(
                &dep.telemetry,
                &failed_stage,
                "morph.retirement",
                format!("stage retirement failed: {kind}"),
            );
            None
        }
    }
}

/// Contract `a -> b`. See the module docs for the protocol and why it stalls.
fn do_fuse(dep: &Deployer, a: &str, b: &str) -> bool {
    use crate::config::FuseImpl;
    if let Some(reason) = dep.config.fusion_illegal_reason(a, b) {
        warn!(dep.log, "fuse refused: illegal edge contraction",
              a = a, b = b, reason = reason.as_str());
        return false;
    }
    let (Some(a_dep), Some(b_dep)) = (dep.deployment_of(a), dep.deployment_of(b)) else {
        warn!(dep.log, "fuse refused: a half is not currently live", a = a, b = b);
        return false;
    };
    let fuse_impl = dep.fuse_impl;
    let composed_wasm = match fuse_impl {
        FuseImpl::Chain => None,
        FuseImpl::Composed => match dep.config.composed_wasm(a, b) {
            Some(wasm) => Some(wasm),
            None => {
                warn!(dep.log, "fuse refused: no composed component for this pair; rebuild with `epico build`",
                      a = a, b = b, fuse_impl = fuse_impl.as_str());
                return false;
            }
        },
    };

    // Respect live `ScalingTable` overrides when computing fused ceilings.
    let a_sc = dep.scaling.get(a).map(|p| p.snapshot());
    let b_sc = dep.scaling.get(b).map(|p| p.snapshot());
    let max_a = a_sc.map_or(a_dep.stage.slo.max_replicas, |s| s.max);
    let max_b = b_sc.map_or(b_dep.stage.slo.max_replicas, |s| s.max);
    let min_a = a_sc.map_or(a_dep.stage.slo.min_replicas, |s| s.min);
    let min_b = b_sc.map_or(b_dep.stage.slo.min_replicas, |s| s.min);
    let max_ab = max_a.saturating_add(max_b).max(1);
    let r_ab = (dep.live_of(a) + dep.live_of(b)).clamp(1, max_ab);

    let name = fused_stage_name(a, b);
    let mut stage = a_dep.stage.clone();
    stage.name = name.clone();
    stage.outputs = b_dep.stage.outputs.clone();
    stage.output = b_dep.stage.output.clone();
    stage.slo = a_dep.stage.slo.clone();
    stage.slo.max_replicas = max_ab;
    stage.slo.min_replicas = (min_a + min_b).min(max_ab);
    if let Some(sc) = a_sc {
        stage.slo.queue_up = Some(sc.queue_up);
    }
    stage.fused_from = vec![
        FusedHalf { name: a_dep.stage.name.clone(), wasm: a_dep.stage.wasm.clone() },
        FusedHalf { name: b_dep.stage.name.clone(), wasm: b_dep.stage.wasm.clone() },
    ];
    stage.composed_wasm = composed_wasm;

    let fused_dep = StageDeployment {
        stage,
        in_edge: a_dep.in_edge.clone(),
        out_edges: b_dep.out_edges.clone(),
        output_targets: b_dep.output_targets.clone(),
        ctrl_port: a_dep.ctrl_port,
        credit_window: a_dep.credit_window,
        expected_in: a_dep.expected_in,
        generation: dep.current_generation().saturating_add(1),
        prepared_chain: None,
    };
    let mut replacements = vec![(fused_dep, r_ab)];
    if let Err(reason) = dep.prepare_replacements(&mut replacements, &[a, b]) {
        warn!(dep.log, "fuse preparation rejected", a = a, b = b, reason = reason.as_str());
        return false;
    }
    let (fused_dep, _) = replacements.pop().expect("one prepared fusion replacement");

    // ── Step 1: quiesce `a`. ─────────────────────────────────────────────────
    let Some(a_rt) = retire_for_transaction(dep, a) else { return false };

    // ── Step 2: let `b` finish everything `a` left in the edge being deleted.
    if !dep.wait_edge_empty(&format!("{a} -> {b}"), &b_dep.in_edge) {
        error!(dep.log, "fuse transaction aborted after irreversible retirement",
               a = a, b = b, reason = "eliminated edge did not drain");
        crate::telemetry::fail_run(
            &dep.telemetry,
            &name,
            "morph.edge_drain",
            format!("eliminated edge {a} -> {b} did not drain"),
        );
        return false;
    }

    // ── Step 3: quiesce `b`. ─────────────────────────────────────────────────
    let Some(b_rt) = retire_for_transaction(dep, b) else { return false };

    // ── Step 4: deploy and initialize the prepared fused stage. ──────────────
    // Input IS `a`'s in-edge; output IS `b`'s out-edges. Nothing is rewired.
    if !dep.spawn_stage(fused_dep, r_ab) {
        error!(dep.log, "fuse transaction could not reserve replacement identity", stage = name);
        crate::telemetry::fail_run(
            &dep.telemetry,
            &name,
            "morph.replacement_reservation",
            "fused replacement identity could not be reserved",
        );
        return false;
    }
    if let Err(reason) = dep.wait_replacement_readiness(&[&name], dep.transition_timeout) {
        crate::telemetry::fail_run(
            &dep.telemetry,
            &name,
            "morph.replacement_startup",
            reason,
        );
        return false;
    }
    carry_eos_forward(dep, &name, [Some(a_rt), Some(b_rt)]);

    info!(dep.log, "fused", a = a, b = b, stage = name.as_str(), r_ab = r_ab, max_ab = max_ab,
          fuse_impl = fuse_impl.as_str());
    dep.record(&name, "fuse", r_ab);
    true
}

/// Undo a contraction. The mirror of `do_fuse`: quiesce the fused stage, then
/// restore both halves from the templates captured at boot — the `a -> b` edge
/// they used still exists, it was only left idle.
fn do_split(dep: &Deployer, fused: &str) -> bool {
    let Some(fused_dep) = dep.deployment_of(fused) else {
        warn!(dep.log, "split refused: no such live stage", stage = fused);
        return false;
    };
    if !fused_dep.stage.is_fused() {
        warn!(dep.log, "split refused: stage is not fused", stage = fused);
        return false;
    }
    let halves: Vec<String> = fused_dep.stage.fused_from.iter()
        .map(|h| h.name.clone()).collect();
    let missing: Vec<&String> = halves.iter()
        .filter(|h| !dep.templates.contains_key(*h)).collect();
    if !missing.is_empty() {
        warn!(dep.log, "split refused: no boot deployment for a half",
              stage = fused, missing = format!("{missing:?}"));
        return false;
    }

    // Split sizes need no guessing in the general case — the fused worker's
    // hops still time each half separately, so the observed tA:tB share is
    // available offline. Live per-half timing is a later enabler, so until it
    // exists the split allocates by the halves' declared ceilings, which is the
    // same information the pipeline author used to size them.
    let weights: Vec<usize> = halves.iter()
        .map(|h| dep.templates[h].stage.slo.max_replicas.max(1))
        .collect();
    let total_w: usize = weights.iter().sum();

    let r_ab = dep.live_of(fused);
    let mut allocated = 0usize;
    let mut replacements: Vec<(StageDeployment, usize)> = Vec::with_capacity(halves.len());
    for (i, half) in halves.iter().enumerate() {
        let mut template = dep.templates[half].clone();
        template.generation = dep.current_generation().saturating_add(1);
        let want = if i + 1 == halves.len() {
            r_ab.saturating_sub(allocated)
        } else {
            (r_ab * weights[i]) / total_w.max(1)
        };
        allocated += want;
        let initial = want
            .max(template.stage.slo.min_replicas)
            .min(template.stage.slo.max_replicas);
        replacements.push((template, initial));
    }

    // Prepare the whole set as one admission decision. If either half cannot
    // compile/link or their combined instance demand does not fit, the fused
    // generation stays untouched and continues serving.
    if let Err(reason) = dep.prepare_replacements(&mut replacements, &[fused]) {
        warn!(dep.log, "split preparation rejected",
              stage = fused, reason = reason.as_str());
        return false;
    }

    let Some(fused_rt) = retire_for_transaction(dep, fused) else { return false };

    for (template, initial) in replacements {
        let half = template.stage.name.clone();
        if !dep.spawn_stage(template, initial) {
            error!(dep.log, "split transaction could not reserve restored half", stage = half.as_str());
            crate::telemetry::fail_run(
                &dep.telemetry,
                &half,
                "morph.replacement_reservation",
                "split replacement identity could not be reserved",
            );
            return false;
        }
        info!(dep.log, "split half restored", stage = half.as_str(), initial_replicas = initial);
    }
    let replacement_names: Vec<&str> = halves.iter().map(String::as_str).collect();
    if let Err(reason) = dep.wait_replacement_readiness(&replacement_names, dep.transition_timeout) {
        crate::telemetry::fail_run(
            &dep.telemetry,
            fused,
            "morph.replacement_startup",
            reason,
        );
        return false;
    }

    // The fused barrier's markers belong to the FIRST half — it inherited the
    // fused stage's input edge, so that is where an upstream marker lands now.
    carry_eos_forward(dep, &halves[0], [Some(fused_rt), None]);

    dep.record(fused, "split", r_ab);
    true
}

/// Redeploy a stage unchanged. Same teardown and same deploy as a real morph,
/// with no topology change at all, so what it measures is purely the switch
/// mechanism — the control condition for the break-even numbers.
fn do_identity(dep: &Deployer, name: &str) -> bool {
    let Some(mut current) = dep.deployment_of(name) else {
        warn!(dep.log, "identity refused: no such live stage", stage = name);
        return false;
    };
    let live = dep.live_of(name);
    if let Some(sc) = dep.scaling.get(name).map(|p| p.snapshot()) {
        current.stage.slo.min_replicas = sc.min;
        current.stage.slo.max_replicas = sc.max;
        current.stage.slo.queue_up = Some(sc.queue_up);
    }
    current.generation = dep.current_generation().saturating_add(1);
    let initial = live.max(1).min(current.stage.slo.max_replicas);
    let mut replacements = vec![(current, initial)];
    if let Err(reason) = dep.prepare_replacements(&mut replacements, &[name]) {
        warn!(dep.log, "identity preparation rejected",
              stage = name, reason = reason.as_str());
        return false;
    }
    let (current, _) = replacements.pop().expect("one prepared identity replacement");

    let Some(old) = retire_for_transaction(dep, name) else { return false };
    if !dep.spawn_stage(current, initial) {
        error!(dep.log, "identity transaction could not reserve replacement", stage = name);
        crate::telemetry::fail_run(
            &dep.telemetry,
            name,
            "morph.replacement_reservation",
            "identity replacement could not be reserved",
        );
        return false;
    }
    if let Err(reason) = dep.wait_replacement_readiness(&[name], dep.transition_timeout) {
        crate::telemetry::fail_run(
            &dep.telemetry,
            name,
            "morph.replacement_startup",
            reason,
        );
        return false;
    }
    carry_eos_forward(dep, name, [Some(old), None]);
    dep.record(name, "identity", live);
    true
}

/// Move any EOS markers the retired stages accumulated onto the replacement's
/// barrier. See the module docs — this is what closes the race between the
/// mutual-exclusion check and the teardown.
fn carry_eos_forward(
    dep:         &Deployer,
    replacement: &str,
    retired:     [Option<RetiredStage>; 2],
) {
    let Some(new_barrier) = dep.barrier_of(replacement) else { return };
    for rt in retired.into_iter().flatten() {
        let moved = rt.barrier.drain_into(&new_barrier);
        if moved > 0 {
            warn!(dep.log, "EOS marker arrived during the morph; moved to the new stage",
                  stage = replacement, markers = moved);
        }
    }
}

// ---------------------------------------------------------------------------
// Scripted schedule
// ---------------------------------------------------------------------------

/// Drive the actuator from the YAML `morphs:` block.
///
/// Break-even needs morphs at KNOWN instants, repeated: a controller deciding
/// for itself actively obstructs that measurement. A cost-model controller is a
/// later *producer* of these same requests and changes nothing downstream of
/// this channel.
pub(crate) fn run_schedule(
    specs: Vec<crate::config::MorphSpec>,
    tx:    std::sync::mpsc::Sender<MorphCommand>,
    dep:   Arc<Deployer>,
    start: Instant,
    log:   Logger,
) {
    let mut plan: Vec<(f64, MorphRequest)> = Vec::new();
    for spec in specs {
        let req = match (&spec.fuse, &spec.split, &spec.identity) {
            (Some(pair), None, None) if pair.len() == 2 =>
                MorphRequest::Fuse { a: pair[0].clone(), b: pair[1].clone() },
            (None, Some(f), None)  => MorphRequest::Split { fused: f.clone() },
            (None, None, Some(s))  => MorphRequest::Identity { stage: s.clone() },
            _ => {
                warn!(log, "ignoring malformed morph entry: need exactly one of \
                            fuse: [a, b] / split: name / identity: name",
                      at_s = spec.at_s);
                continue;
            }
        };
        plan.push((spec.at_s, req));
    }
    plan.sort_by(|x, y| x.0.partial_cmp(&y.0).unwrap_or(std::cmp::Ordering::Equal));
    if plan.is_empty() {
        return;
    }
    info!(log, "morph schedule armed", entries = plan.len());

    for (at_s, req) in plan {
        loop {
            if crate::supervisor::SHUTDOWN.load(Ordering::Relaxed) {
                return;
            }
            let elapsed = start.elapsed().as_secs_f64();
            if elapsed >= at_s {
                break;
            }
            let remaining = Duration::from_secs_f64(at_s - elapsed);
            std::thread::sleep(remaining.min(Duration::from_millis(20)));
        }
        info!(log, "scheduled morph due",
              at_s = format!("{:.3}", at_s),
              request = req.describe().as_str());
        if tx.send(dep.command(req)).is_err() {
            return; // actuator gone
        }
    }
}
