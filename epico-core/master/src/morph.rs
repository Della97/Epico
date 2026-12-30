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
    /// Move a live stage (or fused stage) to another cluster host. Advances
    /// `topology_generation` and increments the stage's `placement_version`.
    Move { stage: String, target_host: String },
    /// Retune a live stage's regulator (`min`, `max`, `queue_up`). A deployment
    /// action, not a topology one: it is admitted against the generation like
    /// the others but never advances it. Produced by the control socket.
    SetScaling {
        stage: String,
        update: crate::scaling::ScalingUpdate,
        expect_placement_version: Option<u64>,
    },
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
            Self::Move { stage, target_host } => format!("move {stage} -> {target_host}"),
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
            Self::Move { stage, .. } => stage.clone(),
            Self::SetScaling { stage, .. } => stage.clone(),
        }
    }

    fn verb(&self) -> &'static str {
        match self {
            Self::Fuse { .. }     => "fuse",
            Self::Split { .. }    => "split",
            Self::Identity { .. } => "identity",
            Self::Move { .. }     => "move",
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
    /// Shared shard ownership scheduler for `EdgeInSrc::Sharded` stages, used
    /// by zero-STW per-shard fluid cutover (`do_fuse` / `do_split`).
    shard_sched:   Option<Arc<Mutex<crate::state::ShardScheduler>>>,
}

struct ControlPauseGuard {
    edges: Vec<Arc<crate::state::ShardedEdge>>,
}

impl ControlPauseGuard {
    fn new(edges: Vec<Arc<crate::state::ShardedEdge>>) -> Self {
        for e in &edges {
            e.set_control_paused(true);
        }
        Self { edges }
    }
}

impl Drop for ControlPauseGuard {
    fn drop(&mut self) {
        for e in &self.edges {
            e.set_control_paused(false);
        }
    }
}

fn fluid_cutover_enabled() -> bool {
    std::env::var("EPICO_FLUID_CUTOVER")
        .map(|v| !matches!(v.trim().to_ascii_lowercase().as_str(), "0" | "false" | "off" | "no"))
        .unwrap_or(true)
}

fn fluid_wave_size() -> usize {
    std::env::var("EPICO_FLUID_WAVE")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&n| n >= 1)
        .unwrap_or(8)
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
#[derive(Debug, Clone)]
pub(crate) struct PlacementEntry {
    pub host: String,
    pub version: u64,
}

#[derive(Debug)]
struct PlacementTable {
    hosts: Vec<String>,
    by_stage: HashMap<String, PlacementEntry>,
}

impl PlacementTable {
    fn from_config(config: &Config) -> Self {
        let mut by_stage: HashMap<String, PlacementEntry> = config
            .pipeline
            .iter()
            .map(|s| {
                (
                    s.name.clone(),
                    PlacementEntry {
                        host: s.placement.clone(),
                        version: 0,
                    },
                )
            })
            .collect();
        if let Ok(raw) = std::env::var("EPICO_INITIAL_PLACEMENTS") {
            for pair in raw.split(',') {
                if let Some((stage, host)) = pair.split_once('=') {
                    let stage = stage.trim();
                    let host = host.trim();
                    if !stage.is_empty() && !host.is_empty() {
                        if let Some(entry) = by_stage.get_mut(stage) {
                            entry.host = host.to_owned();
                        }
                    }
                }
            }
        }
        let mut hosts: Vec<String> = Vec::new();
        let mut push_host = |h: &str| {
            let trimmed = h.trim();
            if !trimmed.is_empty() && !hosts.iter().any(|x| x == trimmed) {
                hosts.push(trimmed.to_owned());
            }
        };
        push_host(&config.this_host);
        for entry in by_stage.values() {
            push_host(&entry.host);
        }
        if let Ok(raw) = std::env::var("EPICO_VIRTUAL_HOSTS") {
            for h in raw.split(',') {
                push_host(h);
            }
        }
        Self { hosts, by_stage }
    }
}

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
    /// Process-wide host state manager for stateful stages.
    pub state_mgr:    Arc<crate::state::StateManager>,
    advertise_host:   String,
    local_egress:     Mutex<Option<crate::inproc::Edge>>,
    pumps:            Mutex<HashMap<String, crate::cluster::StageIngressPump>>,
    route_overrides:  Mutex<HashMap<String, Vec<crate::cluster::OutRoute>>>,
    cluster:          Mutex<Option<Arc<crate::cluster::ClusterCoordinator>>>,
    placements:       Mutex<PlacementTable>,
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
        state_mgr:    Arc<crate::state::StateManager>,
        transition_timeout: Duration,
    ) -> Self {
        let host_budget_override = std::env::var("EPICO_HOST_MAX_INSTANCES")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|&n| n > 0);
        let budget_limit = host_budget_override.or_else(|| {
            config
                .intents
                .as_ref()
                .and_then(|i| i.budget.as_ref())
                .and_then(|b| b.max_instances)
        });
        let advertise_host = std::env::var("EPICO_ADVERTISE_HOST")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .or_else(|| {
                config
                    .nodes
                    .iter()
                    .find(|n| n.name == config.this_host)
                    .map(|n| n.host.clone())
                    .filter(|h| !h.is_empty() && h != "0.0.0.0")
            })
            .unwrap_or_else(|| "127.0.0.1".to_owned());
        let placements = Mutex::new(PlacementTable::from_config(&config));
        Deployer {
            engine, engine_settings, telemetry, test_start, compile_mode, event_format, fuse_impl,
            log, config, templates, timings, physical_transfers,
            scaling: Arc::new(crate::scaling::ScalingTable::default()),
            budget: Arc::new(crate::scaling::ReplicaBudget::new(budget_limit)),
            state_mgr,
            advertise_host,
            local_egress: Mutex::new(None),
            pumps: Mutex::new(HashMap::new()),
            route_overrides: Mutex::new(HashMap::new()),
            cluster: Mutex::new(None),
            placements,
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

    pub(crate) fn advertise_host(&self) -> &str {
        &self.advertise_host
    }

    pub(crate) fn set_local_egress(&self, edge: crate::inproc::Edge) {
        *self.local_egress.lock().expect("local_egress poisoned") = Some(edge);
    }

    pub(crate) fn set_cluster(&self, coord: Arc<crate::cluster::ClusterCoordinator>) {
        *self.cluster.lock().expect("cluster mutex poisoned") = Some(coord);
    }

    pub(crate) fn cluster(&self) -> Option<Arc<crate::cluster::ClusterCoordinator>> {
        self.cluster.lock().expect("cluster mutex poisoned").clone()
    }

    pub(crate) fn set_authoritative_hosts(&self, hosts: &[String]) {
        let mut tbl = self.placements.lock().expect("placement table poisoned");
        let mut clean = Vec::with_capacity(hosts.len());
        for h in hosts {
            let trimmed = h.trim();
            if !trimmed.is_empty() && !clean.iter().any(|x| x == trimmed) {
                clean.push(trimmed.to_owned());
            }
        }
        if !clean.is_empty() {
            tbl.hosts = clean;
        }
    }

    pub(crate) fn sync_shadow_scaling(
        &self,
        stage_name: &str,
        snap: crate::scaling::ScalingSnapshot,
        ceiling: Option<usize>,
    ) {
        self.scaling.set_snapshot(stage_name, snap, ceiling);
    }

    pub(crate) fn commit_placement_move(&self, stage: &str, halves: &[String], target_host: &str) {
        let mut tbl = self.placements.lock().expect("placement table poisoned");
        let next_ver = tbl
            .by_stage
            .get(stage)
            .map_or(0, |e| e.version)
            .saturating_add(1);
        tbl.by_stage.insert(
            stage.to_owned(),
            PlacementEntry {
                host: target_host.to_owned(),
                version: next_ver,
            },
        );
        for h in halves {
            let h_ver = tbl
                .by_stage
                .get(h)
                .map_or(0, |e| e.version)
                .saturating_add(1);
            tbl.by_stage.insert(
                h.clone(),
                PlacementEntry {
                    host: target_host.to_owned(),
                    version: h_ver,
                },
            );
        }
    }

    pub(crate) fn register_fused_placement(&self, fused_name: &str, a: &str, b: &str, host: &str) {
        let pa = self.placement_of(a);
        let pb = self.placement_of(b);
        let mut tbl = self.placements.lock().expect("placement table poisoned");
        tbl.by_stage.insert(
            fused_name.to_owned(),
            PlacementEntry {
                host: host.to_owned(),
                version: pa.version.max(pb.version),
            },
        );
    }

    pub(crate) fn known_hosts(&self) -> Vec<String> {
        self.placements
            .lock()
            .expect("placement table poisoned")
            .hosts
            .clone()
    }

    pub(crate) fn placement_of(&self, stage: &str) -> PlacementEntry {
        let tbl = self.placements.lock().expect("placement table poisoned");
        if let Some(e) = tbl.by_stage.get(stage) {
            return e.clone();
        }
        drop(tbl);
        if let Some(dep) = self.deployment_of(stage) {
            if let Some(first_half) = dep.stage.fused_from.first() {
                let tbl = self.placements.lock().expect("placement table poisoned");
                if let Some(e) = tbl.by_stage.get(&first_half.name) {
                    return e.clone();
                }
            }
            return PlacementEntry {
                host: dep.stage.placement,
                version: 0,
            };
        }
        PlacementEntry {
            host: self.config.this_host.clone(),
            version: 0,
        }
    }

    pub(crate) fn live_fusion_illegal_reason(&self, a: &str, b: &str) -> Option<String> {
        let pa = self.placement_of(a);
        let pb = self.placement_of(b);
        if pa.host != pb.host {
            return Some(format!(
                "{a} is placed on {:?} but {b} on {:?}; fusion requires co-location",
                pa.host, pb.host
            ));
        }
        self.config.fusion_illegal_reason(a, b)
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
                    && !stage.barrier.is_finishing()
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
        if let Some(coord) = self.cluster() {
            return coord.live_stage_names();
        }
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
            let mut pumps = self.pumps.lock().expect("pumps mutex poisoned");
            for (_, p) in pumps.drain() {
                p.drain_and_stop();
            }
        }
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
        self.spawn_stage_with_mode(dep, initial_replicas, crate::state::FluidMode::Normal)
    }

    pub(crate) fn spawn_stage_with_mode(
        &self,
        dep: StageDeployment,
        initial_replicas: usize,
        fluid_mode: crate::state::FluidMode,
    ) -> bool {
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
        let out_on_mesh = dep
            .out_edges
            .iter()
            .any(|e| matches!(e, crate::spsc::EdgeOutSrc::Mesh { .. }));
        let hard_cap = match (&dep.in_edge, out_on_mesh) {
            (crate::spsc::EdgeInSrc::Mesh(_), _) | (_, true) => Some(dep.stage.slo.max_replicas),
            (crate::spsc::EdgeInSrc::Sharded(se), false) => Some(se.num_shards),
            _ => None,
        };
        let scaling_c = self.scaling.set(&dep.stage, hard_cap);
        let budget_c = self.budget.clone();
        let state_mgr_c = self.state_mgr.clone();
        let shard_sched = if let crate::spsc::EdgeInSrc::Sharded(ref se) = dep.in_edge {
            let logical_stages: Vec<String> = if dep.stage.fused_from.is_empty() {
                vec![dep.stage.name.clone()]
            } else {
                dep.stage.fused_from.iter().map(|h| h.name.clone()).collect()
            };
            Some(Arc::new(Mutex::new(crate::state::ShardScheduler::new(
                se.clone(),
                self.state_mgr.clone(),
                logical_stages,
                fluid_mode,
            ))))
        } else {
            None
        };
        let shard_sched_c = shard_sched.clone();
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
                ready_c, timing_c, qd_c, scaling_c, budget_c, state_mgr_c, shard_sched_c,
            );
        });

        stages.insert(name, StageRuntime {
            stop, handle: Some(handle), barrier, live_replicas, ready, queue_depth,
            deployment: dep, retiring: false, shard_sched,
        });
        true
    }

    fn shard_scheduler_of(&self, name: &str) -> Option<Arc<Mutex<crate::state::ShardScheduler>>> {
        let stages = self.stages.lock().expect("stage registry poisoned");
        stages.get(name).and_then(|rt| rt.shard_sched.clone())
    }

    fn has_fluid_pool_headroom(&self, replacement_slots: usize) -> bool {
        match self.engine_settings.pool_component_instances {
            Some(cap) => self.live_instance_total().saturating_add(replacement_slots) <= cap as usize,
            None => true,
        }
    }

    pub(crate) fn stage_signals(&self) -> HashMap<String, crate::controller::StageSignal> {
        if let Some(coord) = self.cluster() {
            return coord.merged_stage_signals(self);
        }
        self.local_stage_signals()
    }

    pub(crate) fn local_stage_signals(&self) -> HashMap<String, crate::controller::StageSignal> {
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
        if let Some(coord) = self.cluster() {
            return coord.live_fusions();
        }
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
        if let Some(coord) = self.cluster() {
            return coord.total_live_instances(self);
        }
        self.local_live_instance_total()
    }

    pub(crate) fn local_live_instance_total(&self) -> usize {
        let stages = self.stages.lock().expect("stage registry poisoned");
        stages
            .values()
            .map(|stage| stage.live().saturating_mul(stage.deployment.stage.instance_slots()))
            .sum()
    }

    pub(crate) fn local_live_of(&self, name: &str) -> usize {
        self.live_of(name)
    }

    pub(crate) fn host_resources(&self, host: &str) -> Option<(f32, f64)> {
        if host == self.config.this_host {
            return self.telemetry.lock().ok().and_then(|tel| {
                tel.resource_samples
                    .last()
                    .map(|s| (s.cpu_pct, s.rss_bytes as f64 / (1024.0 * 1024.0)))
            });
        }
        self.cluster().and_then(|c| c.host_resources(host))
    }

    pub(crate) fn remote_backpressure(&self) -> HashMap<String, Option<bool>> {
        self.cluster()
            .map(|c| c.remote_backpressure())
            .unwrap_or_default()
    }

    pub(crate) fn local_node_status(&self) -> crate::cluster::NodeStatusSnapshot {
        let (pressure, cpu_pct, rss_bytes) = self
            .telemetry
            .lock()
            .map(|tel| {
                let p: HashMap<String, Option<bool>> = tel
                    .output_backpressure_samples
                    .iter()
                    .map(|(k, v)| (k.clone(), v.last().and_then(|(_, p)| *p)))
                    .collect();
                let res = tel.resource_samples.last().map(|s| (s.cpu_pct, s.rss_bytes));
                (p, res.map(|r| r.0), res.map(|r| r.1))
            })
            .unwrap_or_default();

        let stages_guard = self.stages.lock().expect("stage registry poisoned");
        let mut stages = Vec::new();
        for (name, rt) in stages_guard.iter().filter(|(_, rt)| !rt.retiring) {
            let params = self.scaling.get(name);
            let snap = params.as_ref().map(|p| p.snapshot());
            let slo = &rt.deployment.stage.slo;
            let timing = self.timings.get_or_insert(name);
            stages.push(crate::cluster::RemoteStageStatus {
                name: name.clone(),
                fused_from: rt
                    .deployment
                    .stage
                    .fused_from
                    .iter()
                    .map(|h| h.name.clone())
                    .collect(),
                live: rt.live(),
                min: snap.map_or(slo.min_replicas, |s| s.min),
                max: snap.map_or(slo.max_replicas, |s| s.max),
                queue_up: snap.map_or(slo.queue_up.unwrap_or(50.0), |s| s.queue_up),
                ceiling: params.as_ref().and_then(|p| p.ceiling()),
                queue_depth: rt.queue_depth.load(Ordering::Relaxed),
                backpressured: pressure.get(name).copied().flatten(),
                events: timing.events.load(Ordering::Relaxed),
                total_ns: timing.total_ns.load(Ordering::Relaxed),
                serde_ns: timing.serde_ns.load(Ordering::Relaxed),
                input_wait_ns: timing.input_wait_ns.load(Ordering::Relaxed),
                output_blocked_ns: timing.output_blocked_ns.load(Ordering::Relaxed),
            });
        }
        drop(stages_guard);

        crate::cluster::NodeStatusSnapshot {
            host: self.config.this_host.clone(),
            live_instances: self.local_live_instance_total(),
            cpu_pct,
            rss_bytes,
            stages,
        }
    }

    // ── Local hosted-stage primitives (used by Coordinator & Worker RPC) ─────

    fn in_edge_for_stage(&self, stage: &str) -> Result<EdgeInSrc, String> {
        if let Some(dep) = self.deployment_of(stage) {
            return Ok(dep.in_edge);
        }
        if let Some(tmpl) = self.templates.get(stage) {
            return Ok(tmpl.in_edge.clone());
        }
        // Fused `a_b` before spawn shares `a`'s input edge.
        for (a, b) in self.config.fusible_pairs() {
            if fused_stage_name(&a, &b) == stage {
                if let Some(tmpl_a) = self.templates.get(&a) {
                    return Ok(tmpl_a.in_edge.clone());
                }
            }
        }
        Err(format!("no input edge template for stage {stage:?}"))
    }

    pub(crate) fn ensure_local_pump(&self, stage: &str) -> Result<String, String> {
        let mut pumps = self.pumps.lock().expect("pumps mutex poisoned");
        if let Some(p) = pumps.get(stage) {
            return Ok(p.uri().to_owned());
        }
        let in_src = self.in_edge_for_stage(stage)?;
        let edge_out = match in_src {
            EdgeInSrc::Ring(e) => crate::spsc::EdgeOut::Ring(e),
            EdgeInSrc::Sharded(se) => crate::spsc::EdgeOut::Sharded(se.producer()),
            _ => {
                return Err(format!(
                    "stage {stage:?} input edge does not support dynamic ZMQ ingress pump"
                ))
            }
        };
        let pump = crate::cluster::StageIngressPump::bind(
            "0.0.0.0",
            &self.advertise_host,
            0,
            edge_out,
            stage,
            self.log.with_component(&format!("cluster/pump/{stage}")),
        )?;
        let uri = pump.uri().to_owned();
        pumps.insert(stage.to_owned(), pump);
        Ok(uri)
    }

    pub(crate) fn stop_local_pump(&self, stage: &str) {
        let removed = self.pumps.lock().expect("pumps mutex poisoned").remove(stage);
        if let Some(p) = removed {
            p.drain_and_stop();
        }
    }

    fn rename_local_pump(&self, from: &str, to: &str) {
        let mut pumps = self.pumps.lock().expect("pumps mutex poisoned");
        if let Some(p) = pumps.remove(from) {
            pumps.insert(to.to_owned(), p);
        }
    }

    pub(crate) fn resolve_local_out_routes(
        &self,
        routes: &[crate::cluster::OutRoute],
    ) -> Result<(Vec<EdgeOutSrc>, Vec<String>), String> {
        let mut edges = Vec::with_capacity(routes.len());
        let mut addrs = Vec::with_capacity(routes.len());
        for route in routes {
            match route {
                crate::cluster::OutRoute::LocalStage(target) => {
                    let in_src = self.in_edge_for_stage(target)?;
                    match in_src {
                        EdgeInSrc::Ring(e) => {
                            edges.push(EdgeOutSrc::Ring(e));
                            addrs.push(String::new());
                        }
                        EdgeInSrc::Sharded(se) => {
                            edges.push(EdgeOutSrc::Sharded(se));
                            addrs.push(String::new());
                        }
                        _ => {
                            return Err(format!(
                                "local target {target:?} has incompatible input edge"
                            ))
                        }
                    }
                }
                crate::cluster::OutRoute::LocalEgress => {
                    let eg = self
                        .local_egress
                        .lock()
                        .expect("local_egress poisoned")
                        .clone()
                        .ok_or_else(|| "node has no local collector egress edge".to_owned())?;
                    edges.push(EdgeOutSrc::Ring(eg));
                    addrs.push(String::new());
                }
                crate::cluster::OutRoute::Zmq(uri) => {
                    edges.push(EdgeOutSrc::None);
                    addrs.push(uri.clone());
                }
            }
        }
        Ok((edges, addrs))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn hosted_spawn_stage(
        &self,
        stage: &str,
        halves: Option<Vec<String>>,
        initial_replicas: usize,
        scaling: crate::scaling::ScalingSnapshot,
        out_routes: Vec<crate::cluster::OutRoute>,
        need_pump: bool,
        generation: u64,
    ) -> Result<(Option<String>, usize), String> {
        let (out_edges, out_addrs) = self.resolve_local_out_routes(&out_routes)?;
        let mut dep = if let Some(ref hs) = halves.filter(|v| v.len() == 2) {
            let (a, b) = (&hs[0], &hs[1]);
            let a_tmpl = self
                .templates
                .get(a)
                .ok_or_else(|| format!("missing template for half {a}"))?;
            let b_tmpl = self
                .templates
                .get(b)
                .ok_or_else(|| format!("missing template for half {b}"))?;
            let any_stateful = a_tmpl.stage.is_stateful() || b_tmpl.stage.is_stateful();
            let composed_wasm = if any_stateful {
                None
            } else {
                match self.fuse_impl {
                    crate::config::FuseImpl::Chain => None,
                    crate::config::FuseImpl::Composed => self.config.composed_wasm(a, b),
                }
            };
            let mut st = a_tmpl.stage.clone();
            st.name = stage.to_owned();
            st.placement = self.config.this_host.clone();
            st.fused_from = vec![
                FusedHalf {
                    name: a_tmpl.stage.name.clone(),
                    wasm: a_tmpl.stage.wasm.clone(),
                    state: a_tmpl.stage.state.clone(),
                },
                FusedHalf {
                    name: b_tmpl.stage.name.clone(),
                    wasm: b_tmpl.stage.wasm.clone(),
                    state: b_tmpl.stage.state.clone(),
                },
            ];
            st.state = a_tmpl.stage.state.clone().or_else(|| b_tmpl.stage.state.clone());
            st.composed_wasm = composed_wasm;
            StageDeployment {
                stage: st,
                in_edge: a_tmpl.in_edge.clone(),
                out_edges: Vec::new(),
                output_targets: b_tmpl.output_targets.clone(),
                ctrl_port: a_tmpl.ctrl_port,
                credit_window: a_tmpl.credit_window,
                expected_in: a_tmpl.expected_in,
                generation,
                prepared_chain: None,
            }
        } else {
            self.templates
                .get(stage)
                .cloned()
                .ok_or_else(|| format!("unknown stage template {stage:?}"))?
        };

        dep.stage.placement = self.config.this_host.clone();
        dep.stage.slo.min_replicas = scaling.min;
        dep.stage.slo.max_replicas = scaling.max;
        dep.stage.slo.queue_up = Some(scaling.queue_up);
        dep.stage.outputs = out_addrs.clone();
        dep.stage.output = out_addrs.first().cloned();
        dep.out_edges = out_edges;
        dep.generation = generation;

        // A move asks for the source's live count. Boot only what fits
        // locally, keeping the configured floor and any cold-stage reserves.
        let mut init = initial_replicas.min(scaling.max);
        if let Some(limit) = self.budget.limit() {
            let free = self.budget.available();
            let floor = scaling.min.max(1);
            if free < floor {
                return Err(format!(
                    "host_full: {} has {free} free replica slot(s) of {limit}; {stage:?} needs at least {floor}",
                    self.config.this_host
                ));
            }
            init = init.min(free);
        }

        // Reject duplicate identities and invalid components before touching
        // any existing pump or route belonging to a live stage.
        let mut replacements = vec![(dep, init.max(scaling.min))];
        self.prepare_replacements(&mut replacements, &[])?;
        let (prepared_dep, _) = replacements.pop().expect("prepared stage");
        let pump_uri = if need_pump {
            Some(self.ensure_local_pump(stage)?)
        } else {
            None
        };

        if !self.spawn_stage(prepared_dep, init) {
            if need_pump {
                self.stop_local_pump(stage);
            }
            return Err(format!("could not spawn stage {stage:?} on {}", self.config.this_host));
        }
        if let Err(e) = self.wait_replacement_readiness(&[stage], self.transition_timeout) {
            // No upstream has been rewired yet. Only this host knows that a
            // replacement was registered and needs retirement.
            let _ = retire_for_transaction(self, stage);
            if need_pump {
                self.stop_local_pump(stage);
            }
            return Err(e);
        }
        self.route_overrides
            .lock()
            .expect("route_overrides poisoned")
            .insert(stage.to_owned(), out_routes);
        Ok((pump_uri, init.max(scaling.min)))
    }

    pub(crate) fn hosted_rewire_stage(
        &self,
        stage: &str,
        out_routes: Vec<crate::cluster::OutRoute>,
        generation: u64,
    ) -> Result<(), String> {
        let mut current = self
            .deployment_of(stage)
            .ok_or_else(|| format!("cannot rewire non-live stage {stage:?}"))?;
        let live = self.live_of(stage);
        if let Some(sc) = self.scaling.get(stage).map(|p| p.snapshot()) {
            current.stage.slo.min_replicas = sc.min;
            current.stage.slo.max_replicas = sc.max;
            current.stage.slo.queue_up = Some(sc.queue_up);
        }
        let (out_edges, out_addrs) = self.resolve_local_out_routes(&out_routes)?;
        current.out_edges = out_edges;
        current.stage.outputs = out_addrs.clone();
        current.stage.output = out_addrs.first().cloned();
        current.generation = generation;

        let initial = live.max(1).min(current.stage.slo.max_replicas.max(1));
        let mut replacements = vec![(current, initial)];
        self.prepare_replacements(&mut replacements, &[stage])?;
        let (prepared, _) = replacements.pop().expect("prepared rewire replacement");

        let old = retire_for_transaction(self, stage)
            .ok_or_else(|| format!("retiring {stage:?} for rewire failed"))?;
        self.route_overrides
            .lock()
            .expect("route_overrides poisoned")
            .insert(stage.to_owned(), out_routes);
        if !self.spawn_stage(prepared, initial) {
            return Err(format!("respawning {stage:?} after rewire failed"));
        }
        self.wait_replacement_readiness(&[stage], self.transition_timeout)?;
        carry_eos_forward(self, stage, [Some(old), None]);
        Ok(())
    }

    pub(crate) fn hosted_drain_and_retire(&self, stage: &str) -> Result<(), String> {
        // 1. Drain any remaining remote ZMQ frames into `stage.in_edge` and close pump.
        self.stop_local_pump(stage);
        // 2. Let live workers finish draining `stage.in_edge` before stopping them.
        if let Some(dep) = self.deployment_of(stage) {
            if !self.wait_edge_empty(stage, &dep.in_edge) {
                return Err(format!("stage {stage:?} input queue did not drain within timeout"));
            }
        }
        // 3. Retire workers (flushing outbound ZMQ PUSH sockets via `zmq_ctx_term`).
        let _retired = retire_for_transaction(self, stage)
            .ok_or_else(|| format!("retiring {stage:?} on {} failed", self.config.this_host))?;
        Ok(())
    }

    pub(crate) fn hosted_set_scaling(
        &self,
        stage: &str,
        update: &crate::scaling::ScalingUpdate,
    ) -> Result<crate::scaling::ScalingSnapshot, String> {
        let params = self
            .scaling
            .get(stage)
            .ok_or_else(|| format!("unknown stage {stage}"))?;
        params.apply(update)
    }

    pub(crate) fn sync_worker_generation(&self, generation: u64) {
        self.topology_generation.store(generation, Ordering::Release);
    }

    pub(crate) fn hosted_fuse(&self, a: &str, b: &str) -> Result<(), String> {
        self.commit_placement_move(a, &[], &self.config.this_host);
        self.commit_placement_move(b, &[], &self.config.this_host);
        if !do_fuse(self, a, b) {
            return Err(format!("fuse {a} -> {b} failed on {}", self.config.this_host));
        }
        let fused_name = fused_stage_name(a, b);
        self.rename_local_pump(a, &fused_name);
        Ok(())
    }

    pub(crate) fn hosted_split(
        &self,
        fused: &str,
        b_out_routes: Vec<crate::cluster::OutRoute>,
    ) -> Result<(), String> {
        let dep = self
            .deployment_of(fused)
            .ok_or_else(|| format!("{fused} is not live on {}", self.config.this_host))?;
        if dep.stage.fused_from.len() != 2 {
            return Err(format!("{fused} is not a binary fused stage"));
        }
        let a = dep.stage.fused_from[0].name.clone();
        let b = dep.stage.fused_from[1].name.clone();
        {
            let mut ov = self.route_overrides.lock().expect("route_overrides poisoned");
            ov.insert(a.clone(), vec![crate::cluster::OutRoute::LocalStage(b.clone())]);
            ov.insert(b, b_out_routes);
        }
        if !do_split(self, fused) {
            return Err(format!("split {fused} failed on {}", self.config.this_host));
        }
        self.rename_local_pump(fused, &a);
        Ok(())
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
    pub(crate) fn eos_in_progress(&self) -> bool {
        let stages = self.stages.lock().expect("stage registry poisoned");
        stages.values().any(|s| s.barrier.all_markers_seen() || s.barrier.is_finishing())
    }

    fn record(&self, stage: &str, action: &str, new_count: usize) {
        record_event(&self.telemetry, self.test_start, stage, action,
                     new_count, None, None, None);
    }

    pub(crate) fn record_action(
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

    if let MorphRequest::SetScaling {
        stage,
        update,
        expect_placement_version,
    } = req
    {
        match admit_set_scaling(dep, stage, update, *expect_placement_version) {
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
    let _morph_budget = dep.budget.pause_scale_ups_for_morph();
    info!(dep.log, "morph begin", request = what.as_str(), action_id = command.action_id);
    dep.record_action(&command, "accepted", current_generation, "generation admitted");
    // `morph_begin` and `morph_end` BRACKET the transition on the subject
    // stage's timeline, with the verb event in between. That is what lets an
    // offline analysis line the switch window up against the per-event log
    // without any new telemetry.
    dep.record(&subject, "morph_begin", 0);

    let mut rejection_reason = None;
    let ok = if let Some(coord) = dep.cluster() {
        let next_gen = current_generation.saturating_add(1);
        match &req {
            MorphRequest::Fuse { a, b } => match coord.apply_fuse(dep, a, b, next_gen) {
                Ok(()) => {
                    dep.record(&subject, "fuse", 0);
                    true
                }
                Err(reason) => {
                    warn!(dep.log, "cluster fuse refused", a = a, b = b, reason = reason.as_str());
                    false
                }
            },
            MorphRequest::Split { fused } => match coord.apply_split(dep, fused, next_gen) {
                Ok(()) => {
                    dep.record(&subject, "split", 0);
                    true
                }
                Err(reason) => {
                    warn!(dep.log, "cluster split refused", stage = fused, reason = reason.as_str());
                    false
                }
            },
            MorphRequest::Move { stage, target_host } => {
                match coord.apply_move(dep, stage, target_host, next_gen) {
                    Ok(reps) => {
                        dep.record(&subject, "move", reps);
                        true
                    }
                    Err(reason) => {
                        warn!(
                            dep.log,
                            "cluster move refused",
                            stage = stage,
                            target_host = target_host,
                            reason = reason.as_str()
                        );
                        rejection_reason = Some(reason);
                        false
                    }
                }
            }
            MorphRequest::Identity { stage } => do_identity(dep, stage),
            MorphRequest::SetScaling { .. } => unreachable!("handled before actuation"),
        }
    } else {
        match &req {
            MorphRequest::Fuse { a, b }      => do_fuse(dep, a, b),
            MorphRequest::Split { fused }    => do_split(dep, fused),
            MorphRequest::Identity { stage } => do_identity(dep, stage),
            MorphRequest::Move { stage, target_host } => do_move(dep, stage, target_host),
            MorphRequest::SetScaling { .. }  => unreachable!("handled before actuation"),
        }
    };

    let switch_ms = t0.elapsed().as_secs_f64() * 1000.0;
    drop(_morph_budget);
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
                rejection_reason.as_deref().unwrap_or("action preconditions were not satisfied")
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
    expect_placement_version: Option<u64>,
) -> Result<crate::scaling::ScalingSnapshot, String> {
    let params = validate_set_scaling(dep, stage, update, expect_placement_version)
        .map_err(|(_, msg)| msg)?;
    if let Some(coord) = dep.cluster() {
        return coord.apply_set_scaling(dep, stage, update);
    }
    params.apply(update)
}

pub(crate) fn validate_set_scaling(
    dep: &Deployer,
    stage: &str,
    update: &crate::scaling::ScalingUpdate,
    expect_placement_version: Option<u64>,
) -> Result<Arc<crate::scaling::ScalingParams>, (&'static str, String)> {
    let live_info: Vec<(String, usize)> = if let Some(coord) = dep.cluster() {
        coord.live_stage_slots(dep)
    } else {
        let stages = dep.stages.lock().expect("stage registry poisoned");
        stages
            .iter()
            .filter(|(_, rt)| !rt.retiring)
            .map(|(n, rt)| (n.clone(), rt.deployment.stage.instance_slots()))
            .collect()
    };
    if !live_info.iter().any(|(s, _)| s == stage) {
        return Err(("not_live", format!("unknown stage {stage}")));
    }
    if let Some(exp_pv) = expect_placement_version {
        let cur_pv = dep.placement_of(stage).version;
        if exp_pv != cur_pv {
            return Err((
                "stale_placement_version",
                format!(
                    "stale placement_version for {stage}: expected {exp_pv}, current {cur_pv}"
                ),
            ));
        }
    }
    let params = dep
        .scaling
        .get(stage)
        .ok_or_else(|| ("not_live", format!("unknown stage {stage}")))?;
    let cur = params.snapshot();
    let next = params.preview(update).map_err(|msg| {
        let code = if msg.contains("exceeds mesh capacity") {
            "ceiling_exceeded"
        } else {
            "invalid_request"
        };
        (code, msg)
    })?;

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
        return Err(("over_budget", format!("over budget: {sum} > {what} {cap}")));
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
        )
        .map_err(|msg| ("over_budget", msg))?;
    }
    Ok(params)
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

/// Move a live stage (or fused stage and its constituent halves) to `target_host`.
fn do_move(dep: &Deployer, stage: &str, target_host: &str) -> bool {
    let Some(cur_dep) = dep.deployment_of(stage) else {
        warn!(dep.log, "move refused: stage is not currently live", stage = stage);
        return false;
    };
    let halves: Vec<String> = cur_dep
        .stage
        .fused_from
        .iter()
        .map(|h| h.name.clone())
        .collect();
    {
        let mut tbl = dep.placements.lock().expect("placement table poisoned");
        if !tbl.hosts.iter().any(|h| h == target_host) {
            warn!(dep.log, "move refused: unknown target host",
                  stage = stage, target_host = target_host);
            return false;
        }
        let cur_host = tbl
            .by_stage
            .get(stage)
            .map(|e| e.host.clone())
            .or_else(|| {
                halves
                    .first()
                    .and_then(|h| tbl.by_stage.get(h).map(|e| e.host.clone()))
            })
            .unwrap_or_else(|| cur_dep.stage.placement.clone());
        if cur_host == target_host {
            warn!(dep.log, "move refused: stage already on target host",
                  stage = stage, target_host = target_host);
            return false;
        }
        let next_ver = tbl
            .by_stage
            .get(stage)
            .map_or(0, |e| e.version)
            .saturating_add(1);
        tbl.by_stage.insert(
            stage.to_owned(),
            PlacementEntry {
                host: target_host.to_owned(),
                version: next_ver,
            },
        );
        for h in &halves {
            let h_ver = tbl
                .by_stage
                .get(h)
                .map_or(0, |e| e.version)
                .saturating_add(1);
            tbl.by_stage.insert(
                h.clone(),
                PlacementEntry {
                    host: target_host.to_owned(),
                    version: h_ver,
                },
            );
        }
    }
    {
        let mut stages = dep.stages.lock().expect("stage registry poisoned");
        if let Some(rt) = stages.get_mut(stage) {
            rt.deployment.stage.placement = target_host.to_owned();
        }
    }
    let live = dep.live_of(stage);
    info!(dep.log, "moved", stage = stage, target_host = target_host, replicas = live);
    dep.record(stage, "move", live);
    true
}

/// Contract `a -> b`. See the module docs for the protocol and why it stalls.
fn do_fuse(dep: &Deployer, a: &str, b: &str) -> bool {
    use crate::config::FuseImpl;
    if let Some(reason) = dep.live_fusion_illegal_reason(a, b) {
        warn!(dep.log, "fuse refused: illegal edge contraction",
              a = a, b = b, reason = reason.as_str());
        return false;
    }
    let (Some(a_dep), Some(b_dep)) = (dep.deployment_of(a), dep.deployment_of(b)) else {
        warn!(dep.log, "fuse refused: a half is not currently live", a = a, b = b);
        return false;
    };
    let fuse_impl = dep.fuse_impl;
    let any_stateful = a_dep.stage.is_stateful() || b_dep.stage.is_stateful();
    let composed_wasm = if any_stateful {
        // Stateful fusion always runs host-chained so the runtime mediates
        // `StateManager` reads/commits between halves with zero guest copying.
        None
    } else {
        match fuse_impl {
            FuseImpl::Chain => None,
            FuseImpl::Composed => match dep.config.composed_wasm(a, b) {
                Some(wasm) => Some(wasm),
                None => {
                    warn!(dep.log, "fuse refused: no composed component for this pair; rebuild with `epico build`",
                          a = a, b = b, fuse_impl = fuse_impl.as_str());
                    return false;
                }
            },
        }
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
    let pa = dep.placement_of(a);
    let pb = dep.placement_of(b);
    let mut stage = a_dep.stage.clone();
    stage.name = name.clone();
    stage.placement = pa.host.clone();
    stage.outputs = b_dep.stage.outputs.clone();
    stage.output = b_dep.stage.output.clone();
    stage.slo = a_dep.stage.slo.clone();
    stage.slo.max_replicas = max_ab;
    stage.slo.min_replicas = (min_a + min_b).min(max_ab);
    if let Some(sc) = a_sc {
        stage.slo.queue_up = Some(sc.queue_up);
    }
    stage.fused_from = vec![
        FusedHalf {
            name: a_dep.stage.name.clone(),
            wasm: a_dep.stage.wasm.clone(),
            state: a_dep.stage.state.clone(),
        },
        FusedHalf {
            name: b_dep.stage.name.clone(),
            wasm: b_dep.stage.wasm.clone(),
            state: b_dep.stage.state.clone(),
        },
    ];
    stage.state = a_dep.stage.state.clone().or_else(|| b_dep.stage.state.clone());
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

    // ── Zero-STW Per-Shard Fluid Cutover (when both halves share ShardedEdge) ─
    let out_allows_overlap = !b_dep
        .out_edges
        .iter()
        .any(|e| matches!(e, EdgeOutSrc::Mesh { .. }));
    if fluid_cutover_enabled()
        && out_allows_overlap
        && dep.live_of(a) > 0
        && dep.live_of(b) > 0
        && dep.has_fluid_pool_headroom(r_ab.saturating_mul(fused_dep.stage.instance_slots()))
    {
        if let (
            EdgeInSrc::Sharded(edge_a),
            EdgeInSrc::Sharded(edge_b),
            Some(a_sched),
            Some(b_sched),
        ) = (
            &a_dep.in_edge,
            &b_dep.in_edge,
            dep.shard_scheduler_of(a),
            dep.shard_scheduler_of(b),
        ) {
            if edge_a.num_shards == edge_b.num_shards && edge_a.key_field == edge_b.key_field {
                return do_fuse_fluid(
                    dep,
                    a,
                    b,
                    &name,
                    fused_dep,
                    r_ab,
                    max_ab,
                    fuse_impl,
                    edge_a.clone(),
                    edge_b.clone(),
                    a_sched,
                    b_sched,
                );
            }
        }
    }

    // ── STW Protocol #1 fallback (stateless SPSC/MPMC or EPICO_FLUID_CUTOVER=0)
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
    {
        let mut tbl = dep.placements.lock().expect("placement table poisoned");
        tbl.by_stage.insert(
            name.clone(),
            PlacementEntry {
                host: pa.host,
                version: pa.version.max(pb.version),
            },
        );
    }
    dep.record(&name, "fuse", r_ab);
    true
}

/// Zero-STW per-shard fluid fusion (`a -> b` => `a_b`).
///
/// Pre-warms `a_b` workers while `a` and `b` keep serving at full speed, then
/// migrates shards `0..K-1` in small parallel waves:
///   1. Release wave from `a` (waits 1 in-flight event on `a`)
///   2. Drain ONLY that wave on `edge_b` (while `b` is still running)
///   3. Release wave from `b` (proves `b` committed & sent its last event)
///   4. Assign wave to pre-warmed `a_b` (syncing both logical `StateManager` epochs)
/// Finally retires the now-0-shard `a` and `b` stages cleanly.
#[allow(clippy::too_many_arguments)]
fn do_fuse_fluid(
    dep: &Deployer,
    a: &str,
    b: &str,
    name: &str,
    fused_dep: StageDeployment,
    r_ab: usize,
    max_ab: usize,
    fuse_impl: crate::config::FuseImpl,
    edge_a: Arc<crate::state::ShardedEdge>,
    edge_b: Arc<crate::state::ShardedEdge>,
    a_sched: Arc<Mutex<crate::state::ShardScheduler>>,
    b_sched: Arc<Mutex<crate::state::ShardScheduler>>,
) -> bool {
    let _ctrl_guard = ControlPauseGuard::new(vec![edge_a.clone(), edge_b.clone()]);

    // 1. Pre-warm replacement `a_b` workers in `FluidMode::Intake` while `a` & `b` keep running.
    let t_warm = Instant::now();
    if !dep.spawn_stage_with_mode(fused_dep, r_ab, crate::state::FluidMode::Intake) {
        error!(dep.log, "fluid fuse could not reserve replacement identity", stage = name);
        crate::telemetry::fail_run(
            &dep.telemetry,
            name,
            "morph.replacement_reservation",
            "fluid fused replacement identity could not be reserved",
        );
        return false;
    }
    if let Err(reason) = dep.wait_replacement_readiness(&[name], dep.transition_timeout) {
        crate::telemetry::fail_run(&dep.telemetry, name, "morph.replacement_startup", reason);
        return false;
    }
    let warm_ms = t_warm.elapsed().as_secs_f64() * 1000.0;
    let Some(ab_sched) = dep.shard_scheduler_of(name) else {
        crate::telemetry::fail_run(
            &dep.telemetry,
            name,
            "morph.fluid_scheduler",
            "fused stage missing shard scheduler",
        );
        return false;
    };

    // 2. Freeze autonomous scaling on retiring halves during wave migration.
    a_sched
        .lock()
        .expect("a shard scheduler poisoned")
        .set_fluid_mode(crate::state::FluidMode::Retiring);
    b_sched
        .lock()
        .expect("b shard scheduler poisoned")
        .set_fluid_mode(crate::state::FluidMode::Retiring);

    // 3. Progressive per-shard wave cutover (all non-wave shards keep flowing at 100%).
    let k = edge_a.num_shards;
    let wave_sz = fluid_wave_size().min(k);
    let all_shards: Vec<usize> = (0..k).collect();
    let t_cut = Instant::now();
    for wave in all_shards.chunks(wave_sz) {
        if !a_sched
            .lock()
            .expect("a shard scheduler poisoned")
            .release_shards_external(wave)
        {
            crate::telemetry::fail_run(
                &dep.telemetry,
                name,
                "morph.fluid_release_a",
                format!("timed out releasing shard wave from {a}"),
            );
            return false;
        }
        if !edge_b.wait_shards_empty(wave, dep.transition_timeout) {
            crate::telemetry::fail_run(
                &dep.telemetry,
                name,
                "morph.fluid_drain_b",
                format!("timed out draining shard wave on {a} -> {b}"),
            );
            return false;
        }
        if !b_sched
            .lock()
            .expect("b shard scheduler poisoned")
            .release_shards_external(wave)
        {
            crate::telemetry::fail_run(
                &dep.telemetry,
                name,
                "morph.fluid_release_b",
                format!("timed out releasing shard wave from {b}"),
            );
            return false;
        }
        if !ab_sched
            .lock()
            .expect("ab shard scheduler poisoned")
            .assign_shards_external(wave)
        {
            crate::telemetry::fail_run(
                &dep.telemetry,
                name,
                "morph.fluid_assign_ab",
                format!("failed assigning shard wave to {name}"),
            );
            return false;
        }
    }
    let cutover_ms = t_cut.elapsed().as_secs_f64() * 1000.0;

    // 4. Promote `a_b` to normal autonomous scaling and retire the now-0-shard halves.
    ab_sched
        .lock()
        .expect("ab shard scheduler poisoned")
        .finish_fluid_intake();

    let Some(a_rt) = retire_for_transaction(dep, a) else { return false };
    let Some(b_rt) = retire_for_transaction(dep, b) else { return false };
    carry_eos_forward(dep, name, [Some(a_rt), Some(b_rt)]);

    info!(
        dep.log,
        "fused (fluid zero-STW)",
        a = a,
        b = b,
        stage = name,
        r_ab = r_ab,
        max_ab = max_ab,
        fuse_impl = fuse_impl.as_str(),
        wave_size = wave_sz,
        warm_ms = format!("{:.3}", warm_ms),
        cutover_ms = format!("{:.3}", cutover_ms),
    );
    {
        let pa = dep.placement_of(a);
        let pb = dep.placement_of(b);
        let mut tbl = dep.placements.lock().expect("placement table poisoned");
        tbl.by_stage.insert(
            name.to_owned(),
            PlacementEntry {
                host: pa.host,
                version: pa.version.max(pb.version),
            },
        );
    }
    dep.record(name, "fuse", r_ab);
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

    // Prefer observed per-half service time (`total_ns / events`) from
    // `TimingRegistry` when every half has prior samples, so splitting a fused
    // stage gives the heavy half the bulk of the replicas instead of splitting
    // 50/50 when halves share a uniform `max_replicas` ceiling. Fall back to
    // declared `max_replicas` when any half has never run unfused.
    let observed_weights: Option<Vec<u64>> = halves
        .iter()
        .map(|h| dep.timings.mean_total_ns(h))
        .collect();
    let weights: Vec<u64> = observed_weights.unwrap_or_else(|| {
        halves
            .iter()
            .map(|h| dep.templates[h].stage.slo.max_replicas.max(1) as u64)
            .collect()
    });

    let r_ab = dep.live_of(fused);
    let bounds: Vec<(usize, usize)> = halves
        .iter()
        .map(|h| {
            let slo = &dep.templates[h].stage.slo;
            (slo.min_replicas, slo.max_replicas)
        })
        .collect();
    let initial_counts = allocate_split_replicas(r_ab, &weights, &bounds);
    let mut replacements: Vec<(StageDeployment, usize)> = Vec::with_capacity(halves.len());
    for (half, initial) in halves.iter().zip(initial_counts) {
        let mut template = dep.templates[half].clone();
        template.stage.placement = dep.placement_of(half).host;
        template.generation = dep.current_generation().saturating_add(1);
        let maybe_routes = dep
            .route_overrides
            .lock()
            .expect("route_overrides poisoned")
            .get(half)
            .cloned();
        if let Some(routes) = maybe_routes {
            match dep.resolve_local_out_routes(&routes) {
                Ok((out_edges, out_addrs)) => {
                    template.out_edges = out_edges;
                    template.stage.outputs = out_addrs.clone();
                    template.stage.output = out_addrs.first().cloned();
                }
                Err(e) => {
                    warn!(dep.log, "split route override failed", half = half, err = e);
                    return false;
                }
            }
        }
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

    // ── Zero-STW Per-Shard Fluid Split (when halves share ShardedEdge) ───────
    let out_allows_overlap = !fused_dep
        .out_edges
        .iter()
        .any(|e| matches!(e, EdgeOutSrc::Mesh { .. }));
    let total_rep_slots: usize = replacements
        .iter()
        .map(|(d, init)| init.max(&1).saturating_mul(d.stage.instance_slots()))
        .sum();
    if fluid_cutover_enabled()
        && out_allows_overlap
        && replacements.len() == 2
        && dep.live_of(fused) > 0
        && dep.has_fluid_pool_headroom(total_rep_slots)
    {
        if let (
            EdgeInSrc::Sharded(edge_a),
            EdgeInSrc::Sharded(edge_b),
            Some(ab_sched),
        ) = (
            &replacements[0].0.in_edge,
            &replacements[1].0.in_edge,
            dep.shard_scheduler_of(fused),
        ) {
            if edge_a.num_shards == edge_b.num_shards && edge_a.key_field == edge_b.key_field {
                let ea = edge_a.clone();
                let eb = edge_b.clone();
                return do_split_fluid(dep, fused, r_ab, replacements, ea, eb, ab_sched);
            }
        }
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

/// Zero-STW per-shard fluid split (`a_b` => `a` + `b`).
///
/// Pre-warms both `a` and `b` in `FluidMode::Intake` while `a_b` keeps serving
/// at full speed, then transfers shards `0..K-1` in small waves:
///   1. Release wave from `a_b` (proves `a_b` finished, committed both halves, & sent downstream)
///   2. Assign wave to `b` on `edge_b` first, then `a` on `edge_a`
/// Finally promotes `a` and `b` to `FluidMode::Normal` and retires 0-shard `a_b`.
fn do_split_fluid(
    dep: &Deployer,
    fused: &str,
    r_ab: usize,
    replacements: Vec<(StageDeployment, usize)>,
    edge_a: Arc<crate::state::ShardedEdge>,
    edge_b: Arc<crate::state::ShardedEdge>,
    ab_sched: Arc<Mutex<crate::state::ShardScheduler>>,
) -> bool {
    let _ctrl_guard = ControlPauseGuard::new(vec![edge_a.clone(), edge_b.clone()]);
    let mut half_names: Vec<String> = Vec::with_capacity(replacements.len());

    // 1. Pre-warm both halves in `FluidMode::Intake` (at least 1 worker each).
    let t_warm = Instant::now();
    for (template, initial) in replacements {
        let half = template.stage.name.clone();
        let warm_n = initial.max(1).min(template.stage.slo.max_replicas.max(1));
        if !dep.spawn_stage_with_mode(template, warm_n, crate::state::FluidMode::Intake) {
            error!(dep.log, "fluid split could not reserve restored half", stage = half.as_str());
            crate::telemetry::fail_run(
                &dep.telemetry,
                &half,
                "morph.replacement_reservation",
                "fluid split replacement identity could not be reserved",
            );
            return false;
        }
        info!(dep.log, "split half pre-warmed (fluid)", stage = half.as_str(), initial_replicas = warm_n);
        half_names.push(half);
    }
    let name_refs: Vec<&str> = half_names.iter().map(String::as_str).collect();
    if let Err(reason) = dep.wait_replacement_readiness(&name_refs, dep.transition_timeout) {
        crate::telemetry::fail_run(&dep.telemetry, fused, "morph.replacement_startup", reason);
        return false;
    }
    let warm_ms = t_warm.elapsed().as_secs_f64() * 1000.0;

    let (Some(a_sched), Some(b_sched)) = (
        dep.shard_scheduler_of(&half_names[0]),
        dep.shard_scheduler_of(&half_names[1]),
    ) else {
        crate::telemetry::fail_run(
            &dep.telemetry,
            fused,
            "morph.fluid_scheduler",
            "split halves missing shard schedulers",
        );
        return false;
    };

    // 2. Freeze autonomous scaling on retiring fused stage.
    ab_sched
        .lock()
        .expect("ab shard scheduler poisoned")
        .set_fluid_mode(crate::state::FluidMode::Retiring);

    // 3. Progressive per-shard wave cutover.
    let k = edge_a.num_shards;
    let wave_sz = fluid_wave_size().min(k);
    let all_shards: Vec<usize> = (0..k).collect();
    let t_cut = Instant::now();
    for wave in all_shards.chunks(wave_sz) {
        if !ab_sched
            .lock()
            .expect("ab shard scheduler poisoned")
            .release_shards_external(wave)
        {
            crate::telemetry::fail_run(
                &dep.telemetry,
                fused,
                "morph.fluid_release_ab",
                format!("timed out releasing shard wave from {fused}"),
            );
            return false;
        }
        if !b_sched
            .lock()
            .expect("b shard scheduler poisoned")
            .assign_shards_external(wave)
        {
            crate::telemetry::fail_run(
                &dep.telemetry,
                fused,
                "morph.fluid_assign_b",
                format!("failed assigning shard wave to {}", half_names[1]),
            );
            return false;
        }
        if !a_sched
            .lock()
            .expect("a shard scheduler poisoned")
            .assign_shards_external(wave)
        {
            crate::telemetry::fail_run(
                &dep.telemetry,
                fused,
                "morph.fluid_assign_a",
                format!("failed assigning shard wave to {}", half_names[0]),
            );
            return false;
        }
    }
    let cutover_ms = t_cut.elapsed().as_secs_f64() * 1000.0;

    // 4. Promote both halves to normal autonomous mode and retire 0-shard `fused`.
    a_sched
        .lock()
        .expect("a shard scheduler poisoned")
        .finish_fluid_intake();
    b_sched
        .lock()
        .expect("b shard scheduler poisoned")
        .finish_fluid_intake();

    let Some(fused_rt) = retire_for_transaction(dep, fused) else { return false };
    carry_eos_forward(dep, &half_names[0], [Some(fused_rt), None]);

    info!(
        dep.log,
        "split (fluid zero-STW)",
        fused = fused,
        a = half_names[0].as_str(),
        b = half_names[1].as_str(),
        wave_size = wave_sz,
        warm_ms = format!("{:.3}", warm_ms),
        cutover_ms = format!("{:.3}", cutover_ms),
    );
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

/// Partition `total` replicas across split halves proportionally to `weights`
/// while respecting each half's `(min, max)` bounds and giving every half at
/// least 1 replica whenever `total >= weights.len()` and `max >= 1`.
fn allocate_split_replicas(
    total: usize,
    weights: &[u64],
    bounds: &[(usize, usize)],
) -> Vec<usize> {
    let n = weights.len();
    if n == 0 {
        return Vec::new();
    }
    let mut alloc: Vec<usize> = bounds
        .iter()
        .map(|&(min_r, max_r)| {
            let floor = if total >= n { min_r.max(1) } else { min_r };
            floor.min(max_r)
        })
        .collect();
    let used: usize = alloc.iter().sum();
    let rem = total.saturating_sub(used);
    let w_sum: f64 = weights.iter().map(|&w| w.max(1) as f64).sum();
    let ideals: Vec<f64> = weights
        .iter()
        .map(|&w| (total as f64) * (w.max(1) as f64) / w_sum.max(1.0))
        .collect();
    for _ in 0..rem {
        let best = (0..n)
            .filter(|&i| alloc[i] < bounds[i].1)
            .max_by(|&a, &b| {
                let da = ideals[a] - alloc[a] as f64;
                let db = ideals[b] - alloc[b] as f64;
                da.total_cmp(&db).then_with(|| weights[a].cmp(&weights[b]))
            });
        let Some(idx) = best else { break };
        alloc[idx] += 1;
    }
    alloc
}

#[cfg(test)]
mod split_alloc_tests {
    use super::allocate_split_replicas;

    #[test]
    fn proportional_by_work_time_gives_heavy_half_bulk_of_replicas() {
        // parse ~10 us, calibrate ~215 us, both max=32, total=24 -> [1, 23]
        assert_eq!(
            allocate_split_replicas(24, &[10_000, 215_000], &[(0, 32), (0, 32)]),
            vec![1, 23]
        );
    }

    #[test]
    fn equal_weights_split_evenly() {
        assert_eq!(
            allocate_split_replicas(24, &[32, 32], &[(0, 32), (0, 32)]),
            vec![12, 12]
        );
    }

    #[test]
    fn respects_max_cap_and_redistributes_remainder() {
        assert_eq!(
            allocate_split_replicas(6, &[10_000, 215_000], &[(1, 8), (1, 4)]),
            vec![2, 4]
        );
    }

    #[test]
    fn zero_total_respects_min() {
        assert_eq!(
            allocate_split_replicas(0, &[10_000, 215_000], &[(0, 32), (0, 32)]),
            vec![0, 0]
        );
    }
}
