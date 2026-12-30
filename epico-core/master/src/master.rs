//! epico node master — autoscaler + wasm worker host.
//!
//! On shutdown, writes master_*_summary.json with full runtime statistics:
//! e2e latency (from the collector thread), cold-start times, scaling
//! events, and queue-depth history — everything load.py needs.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::collections::{HashMap, HashSet};

use bytes::Bytes;
use clap::Parser;
use epico_logger::Logger;
use epico_logger::{error, info, warn};

mod autoscaler;
mod cluster;
mod config;
mod control;
mod controller;
mod conversion;
mod dataset_source;
pub mod envelope;
mod eos;
mod host;
mod intents;
mod inproc;
mod morph;
mod scaling;
mod spsc;
mod state;
mod supervisor;
mod telemetry;
pub mod typed;
mod worker;

// Re-exported so `typed`'s public trait signatures don't leak private paths.
pub use host::HostState;

// Re-exported so native source/sink crates (compiled into the per-pipeline
// agent) can build the binary envelope without declaring their own dependency:
// `epico_master::wire::EventBuilder`.
pub use epico_wire as wire;

use crate::config::{stage_owned_by, Config};
use epico_engine::spec::default_wasm_path;
use crate::inproc::Edge;
use crate::spsc::{SpscMesh, EdgeInSrc, EdgeOut, EdgeOutSrc};
use crate::state::ShardedEdge;
use crate::telemetry::{collector::CollectorStats, summary::build_summary, RunTelemetry};

const TASK_STARTING: u8 = 0;
const TASK_READY: u8 = 1;
const TASK_START_FAILED: u8 = 2;

/// Readiness is fail-closed even when a task unwinds through a library call.
/// A task explicitly publishes READY only after acquiring its startup
/// resources; returning before that point or panicking at any point publishes
/// FAILED for the owning agent to observe.
struct OwnedTaskStartupGuard {
    state: Arc<AtomicU8>,
}

impl OwnedTaskStartupGuard {
    fn new(state: Arc<AtomicU8>) -> Self {
        Self { state }
    }

    fn mark_ready(&mut self) {
        self.state.store(TASK_READY, Ordering::Release);
    }

    fn mark_failed(&mut self) {
        self.state.store(TASK_START_FAILED, Ordering::Release);
    }
}

impl Drop for OwnedTaskStartupGuard {
    fn drop(&mut self) {
        if std::thread::panicking() || self.state.load(Ordering::Acquire) == TASK_STARTING {
            self.mark_failed();
        }
    }
}

struct OwnedSourceTask {
    name: &'static str,
    handle: std::thread::JoinHandle<()>,
    startup: Arc<AtomicU8>,
    /// Socket ingress is a service and must remain live until shutdown. A
    /// finite native/generated source is allowed to finish after emitting EOS.
    must_stay_live: bool,
}

/// Determine whether `stage_name`'s input edge must be key-partitioned
/// (`ShardedEdge`). True when:
///   1. `stage_name` itself is stateful, OR
///   2. `stage_name` is the first half `a` of a declared `fusible: [a, b]`
///      pair where `b` is stateful (so fusing `a -> b` reuses `a`'s input edge), OR
///   3. `stage_name` is the second half `b` of a declared `fusible: [a, b]`
///      pair where `a` is stateful (so `a -> b` supports zero-STW fluid per-shard
///      cutover and preserves per-key FIFO downstream of `a`).
fn required_input_sharding<'a>(
    config: &'a Config,
    stage_name: &str,
) -> Option<&'a epico_engine::spec::StageStateSpec> {
    if let Some(st) = config.pipeline.iter().find(|s| s.name == stage_name) {
        if let Some(spec) = st.state.as_ref() {
            return Some(spec);
        }
    }
    for (a, b) in config.fusible_pairs() {
        if a == stage_name {
            if let Some(st_b) = config.pipeline.iter().find(|s| s.name == b) {
                if let Some(spec) = st_b.state.as_ref() {
                    return Some(spec);
                }
            }
        }
        if b == stage_name {
            if let Some(st_a) = config.pipeline.iter().find(|s| s.name == a) {
                if let Some(spec) = st_a.state.as_ref() {
                    return Some(spec);
                }
            }
        }
    }
    None
}

fn owned_task_exit_is_unexpected(
    startup_state: u8,
    is_finished: bool,
    must_stay_live: bool,
    shutdown: bool,
) -> bool {
    !shutdown
        && (startup_state == TASK_START_FAILED || (must_stay_live && is_finished))
}

fn wait_owned_task_readiness(
    name: &str,
    startup: &AtomicU8,
    handle: &std::thread::JoinHandle<()>,
    timeout: Duration,
) -> Result<(), String> {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        match startup.load(Ordering::Acquire) {
            TASK_READY => return Ok(()),
            TASK_START_FAILED => {
                return Err(format!("owned task {name:?} failed during startup"));
            }
            _ if handle.is_finished() => {
                return Err(format!("owned task {name:?} exited before readiness"));
            }
            _ => {}
        }
        if std::time::Instant::now() >= deadline {
            return Err(format!(
                "owned task {name:?} readiness timed out after {} ms",
                timeout.as_millis(),
            ));
        }
        if supervisor::SHUTDOWN.load(Ordering::Acquire) {
            return Err(format!(
                "run failed while waiting for owned task {name:?} readiness",
            ));
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn compile_mode_allows_component_warmup(mode: &str) -> bool {
    // Only warm Cranelift at startup in `"startup"` mode — `"aot"` uses
    // precompiled `.cwasm` and `"jit"` deliberately defers compilation to
    // cold-start measurement.
    mode == "startup"
}

fn effective_compile_mode(requested: &str) -> &'static str {
    if requested == "aot" { "aot" } else { "jit" }
}

fn wait_source_readiness(tasks: &[OwnedSourceTask], timeout: Duration) -> Result<(), String> {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let mut waiting = Vec::new();
        for task in tasks {
            match task.startup.load(Ordering::Acquire) {
                TASK_READY => {}
                TASK_START_FAILED => {
                    return Err(format!("owned source task {:?} failed during startup", task.name));
                }
                _ if task.handle.is_finished() => {
                    return Err(format!(
                        "owned source task {:?} exited before readiness",
                        task.name,
                    ));
                }
                _ => waiting.push(task.name),
            }
        }
        if waiting.is_empty() {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            return Err(format!(
                "owned source readiness timed out after {} ms: {}",
                timeout.as_millis(),
                waiting.join(","),
            ));
        }
        if supervisor::SHUTDOWN.load(Ordering::Acquire) {
            return Err(format!(
                "run failed while waiting for owned source readiness: {}",
                waiting.join(","),
            ));
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

// ── CLI ──────────────────────────────────────────────────────────────────────

#[derive(Parser, Debug)]
#[command(name = "epico-master")]
#[command(about = "Epico node master — autoscaler + wasm worker host")]
pub struct Args {
    config: PathBuf,

    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    launch_dispatchers: bool,

    #[arg(long)]
    dispatcher_bin: Option<PathBuf>,

    /// Directory for JSONL log files and summary JSON.
    #[arg(long, default_value = "logs")]
    log_dir: PathBuf,

    /// If set, create this file (empty) once all dispatchers are bound and
    /// every stage has completed component/control setup plus its required
    /// initial worker initialization. A client orchestrator (e.g. the `epico`
    /// CLI when launching loadgen alongside the master) polls for this file
    /// before sending traffic, so early events aren't lost to cold sockets.
    #[arg(long)]
    ready_file: Option<PathBuf>,
}

// ── Main ─────────────────────────────────────────────────────────────────────

/// Parse the agent CLI args. Exposed so a generated per-pipeline binary can
/// build `Args` without depending on `clap` directly.
pub fn parse_args() -> Args {
    use clap::Parser;
    Args::parse()
}

// ── Entry ──────────────────────────────────────────────────────────────────

/// Run the agent. The binary calls this with `None, None` (built-in source via
/// `EPICO_SOURCE_GEN`, or the PULL ingress); a generated per-pipeline binary
/// passes a user-compiled `EventSource`/`EventSink` so source and sink logic is
/// native code linked into the agent rather than a separate process or wasm.
///
/// # Process scope
///
/// This is currently a one-agent-per-process entry point, not a repeatable
/// embedded-runtime API. It installs process-global signal handlers, reads and
/// writes process-global environment variables, owns process-wide child
/// supervision state, and terminates the process on fatal outcomes. Do not call
/// it more than once or concurrently from a host application. Repeated embedded
/// use remains unsupported until those responsibilities move behind an
/// instance-scoped API that returns a structured result instead of exiting.
pub fn run_agent(
    args: Args,
    custom_source: Option<SourceFactory>,
    custom_sink:   Option<Box<dyn EventSink>>,
) {
    let log = Logger::new("master", &args.log_dir)
        .unwrap_or_else(|e| { eprintln!("[master] log open failed: {e}"); std::process::exit(1); });

    // Compile-time features, into the record. `cold-start-opt` changes the
    // wasmtime config (pooling allocator, CoW init) and so changes what the
    // cold-start numbers in this run mean — but it is baked in at bootstrap
    // and was previously only announced on stderr, which no log file keeps.
    info!(log, "epico",
          version = option_env!("EPICO_VERSION").unwrap_or("unknown"),
          git_tag = option_env!("EPICO_GIT_TAG").unwrap_or("unknown"),
          cold_start_opt = cfg!(feature = "cold-start-opt"));

    // Publish the run directory so the dispatcher children spawned later join
    // this run's folder rather than each minting their own. A no-op when the
    // CLI launched us (it already set this); it is the directly-launched agent
    // that needs it. Safe here: still single-threaded, before any spawn.
    std::env::set_var(epico_logger::RUN_DIR_ENV, &log.run_dir);

    // ── CPU sampling profiler (feature-gated) ─────────────────────────────────
    // Enable with: cargo build --release -p master --features profile
    // On shutdown, writes flamegraph.svg into the log directory. pprof samples
    // from inside the process via SIGPROF, so no kernel perf_event privileges
    // are needed.
    #[cfg(feature = "profile")]
    let profiler_guard = {
        info!(log, "profiler enabled at 99 Hz");
        Some(
            pprof::ProfilerGuardBuilder::default()
                .frequency(99)
                .blocklist(&["libc", "libgcc", "pthread", "vdso"])
                .build()
                .expect("failed to start pprof profiler"),
        )
    };

    info!(log, "starting", config = args.config.display(), log_dir = args.log_dir.display());

    let mut config = load_config(&args.config, &log);
    let overrides = crate::config::RuntimeOverrides::from_env().unwrap_or_else(|error| {
        error!(log, "invalid runtime environment override", err = error);
        std::process::exit(1);
    });
    if let Some(value) = overrides.init_budget_ms {
        config.init_budget_ms = value;
    }
    if let Some(value) = overrides.event_budget_ms {
        config.event_budget_ms = value;
    }
    if let Some(value) = overrides.epoch_tick_ms {
        config.epoch_tick_ms = value;
    }
    if let Some(ref value) = overrides.edge_impl {
        config.edge_impl = value.clone();
    }
    if let Some(value) = overrides.edge_cap {
        config.edge_cap = value;
    }
    if let Some(value) = overrides.spsc_ring_cap {
        config.spsc_ring_cap = value;
    }
    if let Some(ref value) = overrides.source_format {
        config.source_format = value.clone();
    }
    // Bridge `source_format: binary` into `EPICO_SOURCE_FORMAT` for native
    // `source.rs` crates HERE — while still single-threaded, before any
    // background threads spawn (avoids POSIX UB from concurrent set_var/getenv).
    if matches!(config.source_format.as_str(), "binary" | "epico-binary")
        && std::env::var_os("EPICO_SOURCE_FORMAT").is_none()
    {
        std::env::set_var("EPICO_SOURCE_FORMAT", "binary");
    }
    if let Err(error) = config.validate_effective() {
        error!(log, "invalid effective runtime configuration after environment overrides", err = error);
        std::process::exit(1);
    }
    host::configure_guest_budgets(host::GuestBudgets {
        init_ms: config.init_budget_ms,
        event_ms: config.event_budget_ms,
        epoch_tick_ms: config.epoch_tick_ms,
    })
    .unwrap_or_else(|error| {
        error!(log, "failed to configure guest execution budgets", err = error);
        std::process::exit(1);
    });
    if let Some(ref host_override) = overrides.this_host {
        config.this_host = host_override.clone();
    }
    let worker_rpc_bind = std::env::var("EPICO_WORKER_RPC_BIND")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    let cluster_workers = std::env::var("EPICO_CLUSTER_WORKERS")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    let is_worker_node = worker_rpc_bind.is_some();
    let is_cluster_mode = is_worker_node || cluster_workers.is_some();

    for diagnostic in config.effective_diagnostics() {
        warn!(log, "effective configuration diagnostic", detail = diagnostic);
    }
    validate_pipeline(&config, &log);
    if !is_cluster_mode {
        apply_placement_filter(&mut config, &log);
    }

    // ── In-process edges + ingress/egress (prototype) ─────────────────────────
    // EPICO_INPROC_EDGES=1 collapses every consecutive stage→stage hop onto a
    // shared bounded queue, skipping the consumer-side dispatcher for that hop.
    // EPICO_INPROC_INGRESS=1 additionally replaces the ingress dispatcher with a
    // single source pump (PULL → first stage's Edge) and the egress collector
    // PULL with the collector draining the last stage's Edge in-process — so on
    // one host there are zero dispatchers and the only socket left is the
    // source's ingestion from the external producer. Ingress implies edges.
    // Single-host assumption: all stages are co-located. In-process stages keep
    // min_replicas > 0 (workers spawn via the min-replica path).
    let source_gen = overrides.source_gen.unwrap_or(false);
    let has_inproc_source_node =
        custom_source.is_some() || config.dataset_source.is_some() || source_gen;
    let entry_requires_sharding = config
        .sources()
        .first()
        .is_some_and(|s| required_input_sharding(&config, &s.name).is_some());
    let inproc_ingress = has_inproc_source_node
        || entry_requires_sharding
        || overrides.inproc_ingress.unwrap_or(false)
        || matches!(config.ingress_mode.as_str(), "inprocess" | "inproc");
    let inproc_edges = inproc_ingress
        || overrides.inproc_edges.unwrap_or(false)
        || matches!(config.edge_impl.as_str(), "mpmc" | "spsc");
    let mut input_edges:  HashMap<String, EdgeInSrc>  = HashMap::new();
    // Per stage: one handle per out-edge, index-aligned with `config.succs()`
    // (and therefore with the stage's `outputs:` endpoints).
    let mut output_edges: HashMap<String, Vec<EdgeOutSrc>> = HashMap::new();
    let mut skip_dispatchers: HashSet<String> = HashSet::new();
    let mut ingress_source_edge: Option<EdgeOutSrc> = None;
    let mut egress_sink_edge:    Option<Edge> = None;
    let source_threads_cfg = overrides
        .source_threads
        .or(config.source_threads)
        .unwrap_or(1usize)
        .max(1);
    // Env var overrides the config value for ad-hoc experiments; config drives
    // the default so the YAML is the single source of truth for reproducible runs.
    let edge_cap = overrides.edge_cap.unwrap_or(config.edge_cap);
    // Transport: env var overrides config; config drives the default.
    // "" / "zmq" / anything unknown → MPMC (crossbeam ring) for backward compat.
    // In multi-host cluster mode, intra-node stages always use dynamic MPMC
    // rings (or ShardedEdge for stateful stages) so stages and ingress pumps
    // can attach/detach dynamically on any host without fixed SPSC boot columns.
    let edge_impl = if is_cluster_mode {
        "mpmc".to_owned()
    } else {
        overrides
            .edge_impl
            .clone()
            .unwrap_or_else(|| config.edge_impl.clone())
    };
    let spsc_ring_cap = overrides.spsc_ring_cap.unwrap_or(config.spsc_ring_cap);
    let inproc_ingress = is_cluster_mode || inproc_ingress;
    let inproc_edges = is_cluster_mode || inproc_edges;
    if is_cluster_mode {
        // Every stage gets a ready local input queue (`Ring` or `Sharded`) so
        // any stage can be hosted or moved onto this node at runtime; actual
        // stage-to-stage routes (`LocalStage` vs `Zmq`) are wired dynamically.
        for stage in config.pipeline.iter() {
            if let Some(state_spec) = required_input_sharding(&config, &stage.name) {
                let shard_cap = (edge_cap / state_spec.shards.max(1)).max(256);
                let sharded = ShardedEdge::new(
                    state_spec.key_field.clone(),
                    state_spec.shards,
                    shard_cap,
                );
                input_edges.insert(stage.name.clone(), EdgeInSrc::Sharded(sharded));
            } else {
                input_edges.insert(stage.name.clone(), EdgeInSrc::Ring(Edge::new(edge_cap)));
            }
            let bare = stage.name.strip_prefix("fn-").unwrap_or(&stage.name);
            skip_dispatchers.insert(format!("dispatch-{}", bare));
        }
        if !is_worker_node {
            if let Some(first) = config.sources().first().map(|s| s.name.clone()) {
                ingress_source_edge = match input_edges.get(&first) {
                    Some(EdgeInSrc::Ring(e)) => Some(EdgeOutSrc::Ring(e.clone())),
                    Some(EdgeInSrc::Sharded(se)) => Some(EdgeOutSrc::Sharded(se.clone())),
                    _ => None,
                };
            }
            egress_sink_edge = Some(Edge::new(edge_cap));
        }
    } else if inproc_edges {
        // One input queue per CONSUMER stage, shared by every upstream stage
        // that feeds it (M1 design D1) — that is what makes fan-in native:
        // the mpmc ring is already multi-producer, and the spsc mesh gives
        // each upstream stage a disjoint range of producer columns.
        //
        // Producers append their handle to `output_edges[producer]`, so a stage
        // feeding K consumers ends up with K handles in `succs()` order —
        // that is fan-out.
        for stage in config.pipeline.iter() {
            let preds = config.preds(&stage.name);
            if preds.is_empty() { continue; }
            let pred_stages: Vec<&crate::config::PipelineStage> = preds.iter()
                .filter_map(|n| config.pipeline.iter().find(|s| &s.name == n))
                .collect();
            if pred_stages.is_empty() { continue; }

            if let Some(state_spec) = required_input_sharding(&config, &stage.name) {
                let shard_cap = (edge_cap / state_spec.shards.max(1)).max(256);
                let sharded = ShardedEdge::new(
                    state_spec.key_field.clone(),
                    state_spec.shards,
                    shard_cap,
                );
                for p in &pred_stages {
                    output_edges.entry(p.name.clone()).or_default()
                        .push(EdgeOutSrc::Sharded(sharded.clone()));
                    info!(log, "in-process edge (sharded)",
                          from = p.name, to = stage.name,
                          key_field = state_spec.key_field.as_str(),
                          shards = state_spec.shards,
                          shard_cap = shard_cap);
                }
                input_edges.insert(stage.name.clone(), EdgeInSrc::Sharded(sharded));
            } else if edge_impl == "spsc" {
                // Global producer index space: upstream u owns
                // [base(u), base(u) + width(u)).
                //
                // M2 (D1): `width` is NOT simply `u.max_replicas`. A declared
                // fusible pair `(x, u)` means a fused stage may one day produce
                // on this very edge with up to `max_x + max_u` replicas, and
                // the mesh is dimension-fixed once built. Reserving the wider
                // range here — a startup sizing decision — is what lets fusion
                // avoid a runtime mesh swap entirely. Symmetrically,
                // `max_consumers` widens the consumer dimension for a pair
                // `(stage, y)`, whose fused stage would consume on this edge.
                //
                // Cost is `(max_ab - max) × n_prod × ring_cap` extra slots on
                // the affected edges, bounded and paid once.
                let n_prod: usize = pred_stages.iter()
                    .map(|p| config.max_producers(&p.name)).sum();
                let n_cons = config.max_consumers(&stage.name);
                let mesh = Arc::new(SpscMesh::new(
                    n_prod.max(1), n_cons.max(1), spsc_ring_cap));
                let mut base = 0usize;
                for p in &pred_stages {
                    let width = config.max_producers(&p.name);
                    output_edges.entry(p.name.clone()).or_default()
                        .push(EdgeOutSrc::Mesh { mesh: mesh.clone(), base });
                    info!(log, "in-process edge (spsc)",
                          from = p.name, to = stage.name, base = base,
                          producer_width = width, producers = n_prod,
                          consumers = n_cons, cap = spsc_ring_cap);
                    base += width;
                }
                input_edges.insert(stage.name.clone(), EdgeInSrc::Mesh(mesh));
            } else {
                let edge = Edge::new(edge_cap);
                for p in &pred_stages {
                    output_edges.entry(p.name.clone()).or_default()
                        .push(EdgeOutSrc::Ring(edge.clone()));
                    info!(log, "in-process edge (mpmc)",
                          from = p.name, to = stage.name, cap = edge_cap);
                }
                input_edges.insert(stage.name.clone(), EdgeInSrc::Ring(edge));
            }
            let bare = stage.name.strip_prefix("fn-").unwrap_or(&stage.name);
            skip_dispatchers.insert(format!("dispatch-{}", bare));
        }
    }
    if !is_cluster_mode && inproc_ingress {
        // Source → entry stage: replace the ingress dispatcher with a single
        // PULL pump feeding the entry stage's Edge. Skip that dispatcher.
        // M1 supports exactly one source stage (in-degree 0).
        let source_name = config.sources().first().map(|s| s.name.clone());
        if let Some(first) = source_name {
            if let Some(state_spec) = required_input_sharding(&config, &first) {
                let shard_cap = (edge_cap / state_spec.shards.max(1)).max(256);
                let sharded = ShardedEdge::new(
                    state_spec.key_field.clone(),
                    state_spec.shards,
                    shard_cap,
                );
                input_edges.insert(first.clone(), EdgeInSrc::Sharded(sharded.clone()));
                ingress_source_edge = Some(EdgeOutSrc::Sharded(sharded));
                info!(
                    log,
                    "in-process ingress (sharded)",
                    to = first,
                    key_field = state_spec.key_field.as_str(),
                    shards = state_spec.shards,
                    shard_cap = shard_cap
                );
            } else if has_inproc_source_node && edge_impl == "spsc" {
                let n_prod = source_threads_cfg.max(1);
                let n_cons = config.max_consumers(&first).max(1);
                let mesh = Arc::new(SpscMesh::new(n_prod, n_cons, spsc_ring_cap));
                input_edges.insert(first.clone(), EdgeInSrc::Mesh(mesh.clone()));
                ingress_source_edge = Some(EdgeOutSrc::Mesh { mesh, base: 0 });
                info!(
                    log,
                    "in-process ingress (spsc)",
                    to = first,
                    producers = n_prod,
                    consumers = n_cons,
                    cap = spsc_ring_cap
                );
            } else {
                let edge = Edge::new(edge_cap);
                input_edges.insert(first.clone(), EdgeInSrc::Ring(edge.clone()));
                ingress_source_edge = Some(EdgeOutSrc::Ring(edge));
                info!(log, "in-process ingress (source pump)", to = first, cap = edge_cap);
            }
            let bare = first.strip_prefix("fn-").unwrap_or(&first);
            skip_dispatchers.insert(format!("dispatch-{}", bare));
        }
        // Sink stages → collector: the collector drains their Edge in process
        // instead of binding a PULL socket. No egress socket on a host. Every
        // sink shares ONE egress edge (the mpmc ring is multi-producer), which
        // is what lets a DAG have several terminal stages.
        let sink_names: Vec<String> = config.sinks().iter().map(|s| s.name.clone()).collect();
        if !sink_names.is_empty() {
            let edge = Edge::new(edge_cap);
            for sink in &sink_names {
                output_edges.entry(sink.clone()).or_default()
                    .push(EdgeOutSrc::Ring(edge.clone()));
                info!(log, "in-process egress (sink drain)", from = sink, cap = edge_cap);
            }
            egress_sink_edge = Some(edge);
        }
    }

    supervisor::install_shutdown_handler();

    if args.launch_dispatchers {
        let dispatchers_to_spawn: Vec<_> = config.dispatchers.iter()
            .filter(|d| !skip_dispatchers.contains(&d.name))
            .cloned()
            .collect();
        if !dispatchers_to_spawn.is_empty() {
            let bin = supervisor::resolve_dispatcher_binary(args.dispatcher_bin.as_deref())
                .unwrap_or_else(|e| {
                    error!(log, "dispatcher binary not found", err = e);
                    std::process::exit(1);
                });
            if let Err(e) = supervisor::spawn_dispatchers(&dispatchers_to_spawn, &bin, &log) {
                error!(log, "dispatcher launch failed", err = format!("{e:#}"));
                std::process::exit(1);
            }
        }
    }

    // ── Instance-pool sizing, with fusion headroom ────────────────────────────
    // A FUSED replica instantiates BOTH halves' components, so a pool sized for
    // the unfused pipeline would fail fused spawns at exactly the moment the
    // system is under pressure. Reserve `2 × max_ab` slots per declared fusible
    // pair up front. The reservation is generous (protocol #1 fully retires
    // both halves before the fused pool starts, so the two never coexist), but
    // it is bounded, paid once at boot, and turns a runtime failure into a
    // startup number the operator can see.
    let fusible = config.fusible_pairs();
    for entry in config.fusible.iter().filter(|p| p.len() != 2) {
        warn!(log, "ignoring malformed `fusible:` entry (expected [a, b])",
              entry = format!("{entry:?}"));
    }
    for (a, b) in &fusible {
        match config.fusion_illegal_reason(a, b) {
            None => info!(log, "fusible pair declared", a = a, b = b,
                          max_ab = config.fused_max_replicas(a, b).unwrap_or(0)),
            // Refused by NAME at validation time, not discovered during a run.
            Some(reason) => warn!(log, "declared fusible pair can never be fused",
                                  a = a, b = b, reason = reason.as_str()),
        }
    }
    let fuse_impl = overrides.effective_fuse_impl();
    let slots_per_fused = match fuse_impl {
        crate::config::FuseImpl::Composed => 3,
        crate::config::FuseImpl::Chain => 2,
    };
    let stage_max_sum: usize = config.pipeline.iter().map(|s| s.slo.max_replicas).sum();
    let budget_max = config
        .intents
        .as_ref()
        .and_then(|i| i.budget.as_ref())
        .and_then(|b| b.max_instances);
    let total_max = epico_engine::compute_pool_slots(
        stage_max_sum,
        fusible.iter().filter_map(|(a, b)| config.fused_max_replicas(a, b)),
        budget_max,
        slots_per_fused,
    );
    let base_max = stage_max_sum.max(budget_max.unwrap_or(0));
    let fusion_headroom = total_max.saturating_sub(base_max);
    let allow_component_warmup = compile_mode_allows_component_warmup(&config.compile_mode);
    let mut engine_runtime = host::build_engine(total_max, allow_component_warmup);
    let engine = engine_runtime.engine().clone();
    let engine_settings = engine_runtime.settings().clone();
    info!(log, "engine ready",
          max_replicas_total = total_max,
          stage_replicas = base_max,
          fusion_headroom = fusion_headroom);

    // ── Stage-shaped Cranelift warmup ────────────────────────────────────────
    // The microscopic WAT compile inside `build_engine` warms most of
    // Cranelift's lazy state, but real stage components exercise additional
    // code paths (WIT bindings, WASI imports, multiple inner modules) that
    // a hello-world doesn't touch. To shift *all* one-time compile cost
    // out of the user-visible cold-start window, we eagerly compile the
    // first stage's actual .wasm here, drop the result, and let the per-
    // stage autoscaler's later `Component::from_file` benefit from a fully
    // warm Cranelift.
    //
    // The cost is a single extra ~10 ms compile at master startup. The
    // benefit is that the per-stage `compile_ms` numbers are uniform
    // (no first-stage outlier), which makes the cold-start decomposition
    // figures tell a clean story rather than burying ~5-15 ms of first-
    // compile overhead in whichever stage's autoscaler ran first.
    //
    // Skipped silently if the first stage's wasm path can't be resolved
    // or the compile fails — non-fatal, the autoscaler will surface any
    // real error when it tries the same compile.
    if allow_component_warmup {
    if let Some(first_stage) = config.sources().first().copied().or_else(|| config.pipeline.first()) {
        if let Some(wasm_path) = first_stage.wasm.as_ref() {
            let t_warm = std::time::Instant::now();
            match wasmtime::component::Component::from_file(&engine, wasm_path) {
                Ok(_throwaway) => {
                    info!(log, "cranelift stage warmup complete",
                          stage = first_stage.name,
                          wasm = wasm_path,
                          warmup_ms = format!(
                            "{:.2}",
                            t_warm.elapsed().as_secs_f64() * 1000.0
                        ));
                }
                Err(e) => {
                    warn!(log, "cranelift stage warmup failed (continuing)",
                          stage = first_stage.name,
                          err = e);
                }
            }
        }
    }
    }

    // ── Collector thread ──────────────────────────────────────────────────────
    // Binds a ZMQ PULL socket on the last stage's output endpoint.
    // Receives every event that exits the pipeline, measures e2e latency.
    let telemetry = Arc::new(Mutex::new(RunTelemetry::default()));
    let physical_transfers = Arc::new(
        crate::telemetry::physical::PhysicalTransferRegistry::default(),
    );
    let test_start = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    // Monotonic clock anchor for relative-time series (resource samples,
    // scaling events). SystemTime is used for wall-clock fields that
    // correlate with external producers (loadgen, collector); Instant is
    // used for everything that's only meaningful within this run.
    let test_start_instant = std::time::Instant::now();

    // Terminal sink URI. `normalize_topology` already backfilled this from the
    // last stage's legacy `output` for pre-DAG configs, so this is the same
    // address as before for linear pipelines.
    let collector_uri = config.collector.clone()
        .unwrap_or_else(|| "tcp://0.0.0.0:9999".to_string());

    // ── Live statistics (M2 phase 5) ─────────────────────────────────────────
    // Created HERE, before the collector thread, because both of its writers
    // start earlier than the `Deployer` that logically owns the stage set: the
    // collector folds per-edge gaps from the moment the first event lands, and
    // it pulls per-stage compute through the timing registry, which the
    // Deployer then shares rather than creates. The controller (spawned below,
    // once the morph channel exists) is the only reader.
    let timings = Arc::new(crate::telemetry::live::TimingRegistry::default());
    let live_stats = Arc::new(crate::telemetry::live::LiveStatsHandle::default());

    let col_telemetry = telemetry.clone();
    let col_running   = Arc::new(AtomicBool::new(true));
    let col_running2  = col_running.clone();
    let col_log       = log.with_component("master/collector");
    let col_egress    = egress_sink_edge.clone();
    let col_timings   = timings.clone();
    let col_live      = live_stats.clone();
    let terminal_complete = Arc::new(AtomicBool::new(false));
    let col_terminal_complete = terminal_complete.clone();
    let terminal_stages: Vec<String> = config
        .sinks()
        .into_iter()
        .map(|stage| stage.name.clone())
        .collect();

    // Intent attainment: reads lock-free LiveStatsHandle (no per-event mutex).
    let mut bg_handles: Vec<std::thread::JoinHandle<()>> = Vec::new();
    let intent_state = config.intents.as_ref().map(|spec| {
        let state = Arc::new(crate::intents::IntentState::default());
        let (spec, live_c, tel, st, running) = (
            spec.clone(),
            live_stats.clone(),
            telemetry.clone(),
            state.clone(),
            col_running.clone(),
        );
        bg_handles.push(std::thread::spawn(move || {
            crate::intents::run_evaluator(spec, live_c, tel, st, test_start_instant, running)
        }));
        state
    });

    // Worker nodes do not run the terminal collector or source tasks; only the
    // Coordinator (or single-host agent) runs them.
    let collector_startup = Arc::new(AtomicU8::new(if is_worker_node {
        TASK_READY
    } else {
        TASK_STARTING
    }));
    let col_startup = collector_startup.clone();
    let collector_handle = if is_worker_node {
        None
    } else {
        Some(std::thread::spawn(move || {
            let mut startup = OwnedTaskStartupGuard::new(col_startup);
            run_collector(
                &collector_uri,
                col_telemetry,
                col_running2,
                col_log,
                test_start,
                test_start_instant,
                col_egress,
                custom_sink,
                col_timings,
                col_live,
                terminal_stages,
                col_terminal_complete,
                &mut startup,
            );
        }))
    };

    // ── Source (in-process ingress) ───────────────────────────────────────────
    // EPICO_SOURCE_GEN=1: the source generates events in-process (no socket, no
    // loadgen) for a pure pipeline-ceiling measurement. Otherwise it owns a PULL
    // where an external producer pushes. Either way it feeds the first Edge with
    // no credits — the Edge capacity is the flow control.
    let pipeline_ready_gate = Arc::new(AtomicBool::new(false));
    let mut source_tasks: Vec<OwnedSourceTask> = Vec::new();
    if !is_worker_node {
    if let Some(edge_src) = ingress_source_edge {
        let src_log = log.with_component("master/source");
        // Fan the source out across K threads on the ingress edge. One thread
        // by default. Precedence: EPICO_SOURCE_THREADS env override >
        // `source_threads:` from runtime.yaml > 1.
        let threads = source_threads_cfg;
        let source_binary =
            matches!(config.source_format.as_str(), "binary" | "epico-binary");
        if let Some(factory) = custom_source {
            // Native source logic linked into the agent (option A).
            let source_telemetry = telemetry.clone();
            let startup = Arc::new(AtomicU8::new(TASK_STARTING));
            let task_startup = startup.clone();
            let ready_gate = pipeline_ready_gate.clone();
            let handle = std::thread::spawn(move || {
                let mut startup = OwnedTaskStartupGuard::new(task_startup);
                run_source_native(
                    edge_src,
                    factory,
                    threads,
                    ready_gate,
                    source_telemetry,
                    src_log,
                    &mut startup,
                );
            });
            source_tasks.push(OwnedSourceTask {
                name: "native-source",
                handle,
                startup,
                must_stay_live: false,
            });
        } else if let Some(ds_spec) = config.dataset_source.clone() {
            let source_telemetry = telemetry.clone();
            let startup = Arc::new(AtomicU8::new(TASK_STARTING));
            let task_startup = startup.clone();
            let ready_gate = pipeline_ready_gate.clone();
            let handle = std::thread::spawn(move || {
                let mut startup = OwnedTaskStartupGuard::new(task_startup);
                dataset_source::run_source_dataset(
                    edge_src,
                    ds_spec,
                    threads,
                    source_binary,
                    ready_gate,
                    source_telemetry,
                    src_log,
                    &mut startup,
                );
            });
            source_tasks.push(OwnedSourceTask {
                name: "dataset-source",
                handle,
                startup,
                must_stay_live: false,
            });
        } else if source_gen {
            let count = std::env::var("EPICO_SOURCE_COUNT")
                .ok().and_then(|v| v.parse().ok()).unwrap_or(5_000_000u64);
            let sensors = std::env::var("EPICO_SOURCE_SENSORS")
                .ok().and_then(|v| v.parse().ok()).unwrap_or(100usize);
            let source_telemetry = telemetry.clone();
            let startup = Arc::new(AtomicU8::new(TASK_STARTING));
            let task_startup = startup.clone();
            let ready_gate = pipeline_ready_gate.clone();
            let handle = std::thread::spawn(move || {
                let mut startup = OwnedTaskStartupGuard::new(task_startup);
                run_source_gen(
                    edge_src,
                    count,
                    sensors,
                    threads,
                    source_binary,
                    ready_gate,
                    source_telemetry,
                    src_log,
                    &mut startup,
                );
            });
            source_tasks.push(OwnedSourceTask {
                name: "generated-source",
                handle,
                startup,
                must_stay_live: false,
            });
        } else {
            let edge = match edge_src.try_for_replica(0, 0) {
                Ok(Some(tx)) => tx,
                Ok(None) => unreachable!("socket ingress edge must exist"),
                Err(e) => {
                    error!(log, "socket ingress edge ownership failed", err = e);
                    std::process::exit(1);
                }
            };
            let ingress_uri = config.dispatchers.iter()
                .find_map(|d| d.push_uri.clone())
                .unwrap_or_else(|| "ipc:///tmp/epico-ingress".to_string());
            let source_telemetry = telemetry.clone();
            let startup = Arc::new(AtomicU8::new(TASK_STARTING));
            let task_startup = startup.clone();
            let handle = std::thread::spawn(move || {
                let mut startup = OwnedTaskStartupGuard::new(task_startup);
                run_source(
                    ingress_uri,
                    edge,
                    source_telemetry,
                    src_log,
                    &mut startup,
                );
            });
            source_tasks.push(OwnedSourceTask {
                name: "socket-ingress",
                handle,
                startup,
                must_stay_live: true,
            });
        }
    } else if custom_source.is_some() || config.dataset_source.is_some() {
        warn!(log, "in-process source ignored: no in-process ingress edge");
    }
    }

    // ── Resource sampler thread ───────────────────────────────────────────────
    // Samples the master process's CPU and RSS. Cadence is configurable via
    // `resource_sample_interval_ms` in pipeline.yaml (default 1000 ms);
    // a value of 0 skips the spawn entirely. Skipping is what the user
    // wants when chasing the cleanest possible tail-latency numbers —
    // `sysinfo`'s Mach refresh path on macOS is a known source of
    // periodic multi-millisecond jitter that propagates into the master's
    // event-handling threads.
    let mut resource_sampler = if config.resource_sample_interval_ms > 0 {
        Some(telemetry::resources::spawn(
            telemetry.clone(),
            col_running.clone(),
            test_start_instant,
            config.resource_sample_interval_ms,
            log.with_component("master/resources"),
        ))
    } else {
        info!(log, "resource sampler disabled (interval=0)");
        None
    };

    // ── libzmq PUSH-init warm-up ──────────────────────────────────────────────
    // The first PUSH socket allocation in a libzmq-using process pays a
    // ~10 ms one-time initialization cost (vtable setup for the lb_t
    // socket type, and, on builds linked against libsodium for CurveZMQ,
    // libsodium's `sodium_init` randomness gathering). Without this
    // warm-up, that cost lands on whichever worker is the first to call
    // `ctx.socket(zmq::PUSH)` — almost always the ingress stage's
    // worker, because the ingress stage's queue depth fills first. That
    // showed up as a ~10 ms per-run inflation on the ingress stage's
    // AOT cold_start_ms, with the cost localized to `ph_pusher_socket_ms`
    // in the worker-side breakdown.
    //
    // Pre-allocating and immediately dropping a PUSH socket on the main
    // thread, before any autoscaler thread is spawned, absorbs the cost
    // here (where it does not contaminate cold-start measurement) and
    // leaves every subsequent PUSH socket creation in the process at its
    // steady-state cost (~25 µs).
    // Only warm libzmq if this run actually has any ZMQ edge or socket ingress.
    let any_zmq = is_cluster_mode || !inproc_ingress || !inproc_edges;
    if any_zmq {
        let warm_ctx = zmq::Context::new();
        let _warm_push = warm_ctx
            .socket(zmq::PUSH)
            .expect("warm-up PUSH socket creation failed");
    }

    // ── Stage registry (M2: the stage set is mutable at runtime) ──────────────
    // Every stage's wiring is captured as a reusable deployment template rather
    // than being consumed by a one-shot spawn, so a stage can be retired and
    // brought back — which is what a split does when it restores the halves a
    // fusion contracted.
    let mut templates: HashMap<String, morph::StageDeployment> = HashMap::new();
    for stage in config.pipeline.iter() {
        let bare = stage.name.strip_prefix("fn-").unwrap_or(&stage.name);
        let dispatch_name = format!("dispatch-{}", bare);
        let dispatcher = config.dispatchers.iter()
            .find(|d| d.name == dispatch_name)
            .unwrap_or_else(|| {
                error!(log, "no dispatcher for stage", stage = stage.name);
                std::process::exit(1);
            });

        templates.insert(stage.name.clone(), morph::StageDeployment {
            stage:         stage.clone(),
            in_edge:       input_edges.get(&stage.name).cloned().unwrap_or(EdgeInSrc::None),
            out_edges:     output_edges.get(&stage.name).cloned().unwrap_or_default(),
            output_targets: {
                let mut targets: Vec<String> = config.succs(&stage.name)
                    .into_iter().map(str::to_string).collect();
                if targets.is_empty() && !stage.outputs.is_empty() {
                    targets.resize(stage.outputs.len(), "collector".to_string());
                }
                targets
            },
            ctrl_port:     dispatcher.ctrl_port,
            credit_window: dispatcher.credit_window,
            // The EOS barrier's `expected_in`: a fan-in stage only finishes
            // once EVERY upstream branch has delivered its marker. The entry
            // stage has in-degree 0 in the DAG but receives one marker from the
            // source, hence the max(1) applied when the barrier is built.
            expected_in:   config.in_degree(&stage.name).max(1),
            generation:    0,
            prepared_chain: None,
        });
    }

    // Summary stage list. It must ALSO name the stages a scheduled morph can
    // bring into existence, or their scaling blocks would be missing from the
    // very summary the break-even analysis reads.
    let mut stage_names: Vec<String> = config.pipeline.iter().map(|s| s.name.clone()).collect();
    for (a, b) in &fusible {
        stage_names.push(crate::config::fused_stage_name(a, b));
    }

    let state_mgr = Arc::new(state::StateManager::from_pipeline(&config.pipeline));
    let deployer = Arc::new(morph::Deployer::new(
        engine.clone(),
        engine_settings.clone(),
        telemetry.clone(),
        test_start_instant,
        config.compile_mode.clone(),
        config.event_format.clone(),
        fuse_impl,
        log.clone(),
        config.clone(),
        templates.clone(),
        timings.clone(),
        physical_transfers.clone(),
        state_mgr,
        morph::DEFAULT_TRANSITION_TIMEOUT,
    ));

    if let Some(ref eg) = egress_sink_edge {
        deployer.set_local_egress(eg.clone());
    }

    // ── Worker Node Mode: serve Coordinator RPCs and return cleanly ───────────
    if let Some(ref bind_addr) = worker_rpc_bind {
        if let Err(reason) = cluster::run_worker_rpc_server(
            deployer.clone(),
            bind_addr,
            &log.run_dir,
            args.ready_file.as_deref(),
            log.with_component("master/worker-rpc"),
        ) {
            error!(log, "worker RPC server failed", reason = reason.as_str());
            crate::telemetry::fail_run(&telemetry, "worker_rpc", "startup", reason);
        }
        info!(log, "worker node shutting down", host = config.this_host.as_str());
        for h in bg_handles {
            let _ = h.join();
        }
        let _ = deployer.shutdown_all(Duration::from_secs(5));
        col_running.store(false, Ordering::Relaxed);
        if let Some(mut sampler) = resource_sampler {
            let _ = sampler.shutdown();
        }
        supervisor::kill_children(&log);
        return;
    }

    let mut cluster_boot_ok = true;
    if let Some(ref workers_spec) = cluster_workers {
        let eg = egress_sink_edge
            .clone()
            .expect("cluster coordinator has egress_sink_edge");
        let entry_in = config
            .sources()
            .first()
            .and_then(|s| input_edges.get(&s.name).cloned());
        match cluster::ClusterCoordinator::bootstrap(
            &deployer,
            workers_spec,
            eg,
            entry_in,
            log.with_component("master/cluster"),
        ) {
            Ok(coord) => {
                deployer.set_cluster(coord);
            }
            Err(reason) => {
                error!(log, "cluster bootstrap failed", reason = reason.as_str());
                crate::telemetry::fail_run(&telemetry, "cluster", "startup.bootstrap", reason);
                cluster_boot_ok = false;
            }
        }
    } else {
        for stage in config.pipeline.iter() {
            let dep = templates.get(&stage.name).cloned().expect("template per stage");
            // 0: no warm-up floor at boot — `min_replicas` and the queue-depth
            // signal drive the initial ramp exactly as they always have.
            let _ = deployer.spawn_stage(dep, 0);
        }
    }

    let startup_timeout = Duration::from_secs(30);
    let startup_ready = if !cluster_boot_ok {
        false
    } else if let Some(ref col_h) = collector_handle {
        match wait_owned_task_readiness(
            "collector",
            &collector_startup,
            col_h,
            startup_timeout,
        ) {
            Ok(()) => true,
            Err(reason) => {
                error!(log, "collector readiness failed", reason = reason.as_str());
                crate::telemetry::fail_run(
                    &telemetry,
                    "collector",
                    "startup.readiness",
                    reason,
                );
                false
            }
        }
    } else {
        true
    };
    let startup_ready = if startup_ready {
    match deployer.wait_initial_readiness(startup_timeout) {
        Ok(()) => true,
        Err(reason) => {
            error!(log, "agent readiness failed", reason = reason.as_str());
            crate::telemetry::fail_run(
                &telemetry,
                "runtime",
                "startup.readiness",
                reason,
            );
            false
        }
    }
    } else {
        false
    };
    let startup_ready = if startup_ready {
        match wait_source_readiness(&source_tasks, startup_timeout) {
            Ok(()) => true,
            Err(reason) => {
                error!(log, "owned source readiness failed", reason = reason.as_str());
                crate::telemetry::fail_run(
                    &telemetry,
                    "source",
                    "startup.readiness",
                    reason,
                );
                false
            }
        }
    } else {
        false
    };

    // ── Morph channel ─────────────────────────────────────────────────────────
    // Mechanism and policy are separated here: everything downstream of this
    // channel is the actuator, everything upstream is a policy that decides
    // WHEN. Today the only producer is the deterministic YAML schedule.
    let (morph_tx, morph_rx) = std::sync::mpsc::channel::<morph::MorphCommand>();
    let morph_in_flight = deployer.morph_in_flight();
    let actuator_handle = {
        let dep_c = deployer.clone();
        std::thread::spawn(move || morph::run_actuator(morph_rx, dep_c))
    };
    let controller_cfg = controller::ControllerCfg::from_spec(
        config.controller.as_ref().unwrap_or(&Default::default()),
    );
    if startup_ready {
        let topology_owner = if !config.morphs.is_empty() {
            Some("the `morphs:` schedule")
        } else if controller_cfg.enabled {
            Some("the cost-model `controller:`")
        } else {
            None
        };
        if let Some(h) = control::spawn(
            &log.run_dir,
            morph_tx.clone(),
            deployer.clone(),
            config.intents.clone(),
            intent_state.clone(),
            control::TopologyAccess {
                live_stats: live_stats.clone(),
                total_pool: total_max,
                owner: topology_owner,
            },
            log.with_component("master/control"),
        ) {
            bg_handles.push(h);
        }
    }

    if startup_ready && !config.morphs.is_empty() {
        let specs = config.morphs.clone();
        let sched_log = log.with_component("morph/schedule");
        let dep_c = deployer.clone();
        let tx_c = morph_tx.clone();
        bg_handles.push(std::thread::spawn(move || {
            morph::run_schedule(specs, tx_c, dep_c, test_start_instant, sched_log);
        }));
    } else if startup_ready && controller_cfg.enabled {
        let dep_c = deployer.clone();
        let live_c = live_stats.clone();
        let ctl_log = log.with_component("morph/controller");
        let tx_c = morph_tx.clone();
        bg_handles.push(std::thread::spawn(move || {
            controller::run_controller(
                controller_cfg, dep_c, live_c, tx_c, total_max, test_start_instant, ctl_log,
            );
        }));
    }
    drop(morph_tx);

    if startup_ready {
        info!(log, "running", stages = deployer.live_stage_names().join(","));
        pipeline_ready_gate.store(true, Ordering::Release);
    }

    // Signal readiness to any orchestrator (e.g. the `epico` CLI when it
    // is also launching loadgen). Written *after* autoscalers are live and
    // dispatchers have been spawned, so a waiting client is guaranteed that
    // the first dispatcher will accept connections immediately.
    if startup_ready {
    if let Some(ref rf) = args.ready_file {
        match std::fs::File::create(rf) {
            Ok(_)  => info!(log, "ready file written", path = rf.display()),
            Err(e) => {
                error!(log, "ready file write failed", path = rf.display(), err = e);
                crate::telemetry::fail_run(
                    &telemetry,
                    "runtime",
                    "startup.ready_file",
                    format!("failed to create {}: {e}", rf.display()),
                );
            }
        }
    }
    }

    // ── Supervisor loop ───────────────────────────────────────────────────────
    // "Every stage's thread has exited" used to mean the agent had crashed. It
    // still does — EXCEPT in the middle of a morph, where a stage is legitimately
    // retired before its replacement is deployed. Consulting `morph_in_flight`
    // is what keeps a transition from being mistaken for a crash.
    while !supervisor::SHUTDOWN.load(Ordering::Relaxed) {
        let failed_stages = deployer.unexpectedly_finished_stages();
        if !morph_in_flight.load(Ordering::Relaxed) && !failed_stages.is_empty() {
            let names = failed_stages.join(",");
            error!(log, "autoscaler thread exited unexpectedly", stages = names.as_str());
            crate::telemetry::fail_run(
                &telemetry,
                "runtime",
                "supervision.autoscaler",
                format!("autoscaler thread(s) exited unexpectedly: {names}"),
            );
            break;
        }
        let failed_dispatchers = supervisor::failed_dispatchers();
        if !failed_dispatchers.is_empty() {
            let detail = failed_dispatchers.join(", ");
            error!(log, "dispatcher child exited unexpectedly", detail = detail.as_str());
            crate::telemetry::fail_run(
                &telemetry,
                "runtime",
                "supervision.dispatcher",
                format!("dispatcher child exit: {detail}"),
            );
            break;
        }
        let failed_sources = source_tasks
            .iter()
            .filter(|task| {
                owned_task_exit_is_unexpected(
                    task.startup.load(Ordering::Acquire),
                    task.handle.is_finished(),
                    task.must_stay_live,
                    false,
                )
            })
            .map(|task| task.name)
            .collect::<Vec<_>>();
        if !failed_sources.is_empty() {
            let detail = failed_sources.join(",");
            error!(log, "owned source task exited unexpectedly", tasks = detail.as_str());
            crate::telemetry::fail_run(
                &telemetry,
                "source",
                "supervision.source",
                format!("owned source task failure: {detail}"),
            );
            break;
        }
        if let Some(ref col_h) = collector_handle {
        if owned_task_exit_is_unexpected(
            collector_startup.load(Ordering::Acquire),
            col_h.is_finished(),
            true,
            false,
        ) {
            error!(log, "collector task exited unexpectedly");
            crate::telemetry::fail_run(
                &telemetry,
                "collector",
                "supervision.collector",
                "collector task exited unexpectedly",
            );
            break;
        }
        }
        if !morph_in_flight.load(Ordering::Relaxed) && deployer.all_stages_finished() {
            error!(log, "all autoscaler threads exited unexpectedly");
            crate::telemetry::fail_run(
                &telemetry,
                "runtime",
                "supervision",
                "all autoscaler threads exited unexpectedly",
            );
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }

    // ── Shutdown ──────────────────────────────────────────────────────────────
    info!(log, "shutting down");

    let mut source_joined = true;
    for task in source_tasks {
        if task.handle.join().is_err() {
            source_joined = false;
            crate::telemetry::fail_run(
                &telemetry,
                "source",
                "join",
                format!("owned source task {:?} panicked", task.name),
            );
        }
    }

    // Join background policy/control/intent threads BEFORE retiring stages so
    // the actuator cannot race with `deployer.shutdown_all()`.
    for h in bg_handles {
        let _ = h.join();
    }
    let _ = actuator_handle.join();

    if let Some(coord) = deployer.cluster() {
        coord.shutdown();
    }

    let stages_joined = deployer.shutdown_all(Duration::from_secs(5));
    if !stages_joined {
        crate::telemetry::fail_run(
            &telemetry,
            "runtime",
            "shutdown",
            "one or more stage control threads did not join",
        );
    }

    // Keep the collector alive until admission has stopped and all stage work
    // has either drained or produced a named failure.
    col_running.store(false, Ordering::Relaxed);

    let resource_sampler_joined = resource_sampler
        .as_mut()
        .is_none_or(|sampler| sampler.shutdown().is_ok());
    if !resource_sampler_joined {
        error!(log, "resource sampler thread panicked during shutdown");
        crate::telemetry::fail_run(
            &telemetry,
            "resources",
            "join",
            "resource sampler thread panicked",
        );
    }

    supervisor::kill_children(&log);

    // The collector accumulates its stats thread-locally and merges them into
    // the shared telemetry once, on exit — the summary must not be built
    // before that merge. Join is bounded: with col_running now false the
    // collector exits within one recv timeout (200 ms).
    let collector_joined = if let Some(col_h) = collector_handle {
        let joined = col_h.join().is_ok();
        if !joined {
            error!(log, "collector thread panicked; summary will be incomplete");
            crate::telemetry::fail_run(&telemetry, "collector", "join", "collector thread panicked");
        }
        joined
    } else {
        true
    };

    // ── Build and write summary ───────────────────────────────────────────────
    let test_end = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    let test_duration = test_end - test_start;

    // Run configuration snapshot so post-hoc comparison scripts can group
    // and label runs (credit-window sweeps, replica caps, transport). Each
    // stage's credit_window lives on its matching DispatcherConfig; the
    // replica caps live on the stage SLO. A top-level `credit_window`
    // scalar is emitted only when uniform across stages (the common sweep
    // case); otherwise it's null and callers read the per-stage list.
    let run_config = {
        let mut stages: Vec<serde_json::Value> = Vec::new();
        let mut cws: std::collections::BTreeSet<u32> = std::collections::BTreeSet::new();
        for st in &config.pipeline {
            // Dispatchers are named `dispatch-<bare>` where bare is the stage
            // name with any `fn-` prefix stripped — mirror the lookup the
            // autoscaler setup uses, otherwise the match silently fails and
            // every stage reports the default window of 1.
            let bare = st.name.strip_prefix("fn-").unwrap_or(&st.name);
            let dispatch_name = format!("dispatch-{}", bare);
            let disp = config.dispatchers.iter().find(|d| d.name == dispatch_name);
            let cw = disp.map(|d| d.credit_window).unwrap_or(1);
            let batch = disp.map(|d| d.batch_events).unwrap_or(1);
            let transport = disp.and_then(|d| d.push_uri.clone());
            cws.insert(cw);
            stages.push(serde_json::json!({
                "stage":         st.name,
                "credit_window": cw,
                "batch_events":  batch,
                "min_replicas":  st.slo.min_replicas,
                "max_replicas":  st.slo.max_replicas,
                "queue_up_events": st.slo.queue_up.unwrap_or(50.0),
                "queue_down_events": st.slo.queue_down.unwrap_or(0.0),
                "cooldown_up_ms": st.slo.cooldown_up_s.unwrap_or(0.1) * 1000.0,
                "cooldown_down_ms": st.slo.cooldown_down_s.unwrap_or(5.0) * 1000.0,
                "push_uri":      transport,
            }));
        }
        serde_json::json!({
            "credit_window": if cws.len() == 1 {
                serde_json::json!(*cws.iter().next().unwrap())
            } else {
                serde_json::Value::Null
            },
            "stages": stages,
            "transport": {
                "edge_impl": config.edge_impl,
                "mpmc_edge_capacity_events": config.edge_cap,
                "spsc_per_ring_capacity_events": config.spsc_ring_cap,
            },
            "regulator": {
                "name": "queue_threshold_v2_backpressure_guard",
                "sampling": "adaptive_1_to_20_ms_control_tick; 50_ms_summary_series",
                "input": "stage input queue depth in waiting events",
                "hysteresis": "elapsed-time queue_up/queue_down cooldown votes",
                "scale_to_zero_activation": "input queue depth greater than zero",
                "output_guard": "suppress scale-up while an observable in-process output is full",
                "external_output_pressure": "unavailable; queue-threshold fallback",
                "structural_reset": "new physical autoscaler starts with empty vote state",
            },
            "guest_budgets": {
                "initialization_ms": config.init_budget_ms,
                "event_call_ms": config.event_budget_ms,
                "epoch_tick_ms": config.epoch_tick_ms,
            },
            "compile": {
                "requested": config.compile_mode,
                "effective": effective_compile_mode(&config.compile_mode),
                "aot_fallback_allowed": false,
                "engine_settings": engine_settings,
            },
            "dispatch": {
                "requested": if std::env::var("EPICO_DYNAMIC_DISPATCH")
                    .is_ok_and(|value| value == "1")
                {
                    "all_dynamic"
                } else {
                    "typed_preferred"
                },
                "unfused_effective": if std::env::var("EPICO_DYNAMIC_DISPATCH")
                    .is_ok_and(|value| value == "1")
                {
                    "dynamic"
                } else {
                    "generated_typed_when_registered"
                },
                "fused_effective": match fuse_impl {
                    crate::config::FuseImpl::Chain => "dynamic_component_chain",
                    crate::config::FuseImpl::Composed => "composed_component",
                },
                "benchmark_metadata": "host_owned",
            },
        })
    };

    if engine_runtime.shutdown().is_err() {
        error!(log, "epoch ticker thread panicked during shutdown");
        crate::telemetry::fail_run(
            &telemetry,
            "runtime",
            "epoch_ticker_join",
            "epoch ticker thread panicked",
        );
    }
    if let Ok(mut tel) = telemetry.lock() {
        tel.physical_transfers = physical_transfers.snapshot();
    }
    let has_failures = telemetry
        .lock()
        .map(|telemetry| !telemetry.failures.is_empty())
        .unwrap_or(true);
    let outcome = if terminal_complete.load(Ordering::SeqCst)
        && source_joined
        && stages_joined
        && collector_joined
        && resource_sampler_joined
        && !has_failures
    {
        "finished"
    } else if has_failures
        || !source_joined
        || !stages_joined
        || !collector_joined
        || !resource_sampler_joined
    {
        "failed"
    } else {
        "cancelled"
    };
    if let (Some(spec), Some(state)) = (config.intents.as_ref(), intent_state.as_ref()) {
        if let Ok(mut tel) = telemetry.lock() {
            tel.intents = Some(serde_json::json!({ "spec": spec, "history": state.history() }));
        }
    }
    let summary = build_summary(
        &log,
        telemetry,
        test_start,
        test_duration,
        &stage_names,
        run_config,
        outcome,
        terminal_complete.load(Ordering::SeqCst),
    );
    let finalized = if let Err(e) = log.finalize(summary) {
        error!(log, "failed to write summary", err = e);
        false
    } else { true };

    // ── Write flamegraph if profiler was enabled ──────────────────────────────
    #[cfg(feature = "profile")]
    if let Some(guard) = profiler_guard {
        match guard.report().build() {
            Ok(report) => {
                let path = log.run_dir.join("flamegraph.svg");
                match std::fs::File::create(&path) {
                    Ok(file) => {
                        if let Err(e) = report.flamegraph(file) {
                            error!(log, "flamegraph write failed", err = e);
                        } else {
                            info!(log, "flamegraph written", path = path.display());
                        }
                    }
                    Err(e) => error!(log, "flamegraph file create failed", err = e),
                }
            }
            Err(e) => error!(log, "pprof report build failed", err = e),
        }
    }

    if outcome != "finished" || !finalized {
        std::process::exit(if outcome == "cancelled" { 130 } else { 1 });
    }
}

// ── Collector thread ──────────────────────────────────────────────────────────

/// Given the collector's bind address, derive the address for the tee
/// PUB socket. This needs to be deterministic so external consumers
/// can compute it without an out-of-band lookup.
///
/// Convention:
///   tcp://0.0.0.0:9999  → tcp://0.0.0.0:10000
///   ipc:///tmp/foo      → ipc:///tmp/foo-pub
///
/// The "+1 port" rule has the obvious failure mode of port collision
/// if a stage happens to use port_base = collector_port + 1. We don't
/// guard against that because the default port_base is 9100, which is
/// 900 below the default collector port of 9999. If you reconfigure
/// to push them adjacent you'll discover the collision quickly.
fn derive_pub_addr(bind_addr: &str) -> String {
    if let Some(rest) = bind_addr.strip_prefix("tcp://") {
        if let Some((host, port)) = rest.rsplit_once(':') {
            if let Ok(p) = port.parse::<u16>() {
                return format!("tcp://{}:{}", host, p + 1);
            }
        }
        // Fallback: just append -pub if the parse failed
        format!("{}-pub", bind_addr)
    } else if bind_addr.starts_with("ipc://") {
        format!("{}-pub", bind_addr)
    } else {
        format!("{}-pub", bind_addr)
    }
}

// ---------------------------------------------------------------------------
// Native source / sink contract (option A)
// ---------------------------------------------------------------------------

/// A native event source linked into the agent. The runtime calls `next_event`
/// on a dedicated thread and pushes each result into the first stage's Edge.
/// Returning `None` ends the stream; the runtime then emits the EOS marker so
/// the collector finalizes the run. Bytes must be a serialized event carrying
/// `bench_ts_wall` (use [`wall_now`]) for e2e accounting.
pub trait EventSource: Send {
    fn next_event(&mut self) -> Option<Vec<u8>>;

    /// Called once on each replica before generation when the source is fanned
    /// out across `total` threads (`EPICO_SOURCE_THREADS`). A partition-aware
    /// source should emit a disjoint slice — e.g. only sequence numbers where
    /// `seq % total == index`. The default is a no-op, in which case every
    /// replica emits the same stream: fine for a throughput-ceiling measurement
    /// (the pipeline still drains K× the events), but it duplicates logical
    /// events, so override this when per-event identity matters.
    fn set_partition(&mut self, _index: usize, _total: usize) {}
}

/// Builds a fresh [`EventSource`]. The agent calls it once per source thread so
/// a native source can be fanned out across `EPICO_SOURCE_THREADS` replicas on
/// the shared (MPMC) ingress edge. The generated per-pipeline `main.rs` passes
/// `Some(Box::new(|| Box::new(source::Source::new())))`.
pub type SourceFactory = Box<dyn FnMut() -> Box<dyn EventSource> + Send>;

/// A native sink linked into the agent. `consume` is called for every finished
/// event (after the EOS marker is filtered out, before host-side e2e
/// accounting). Side-effects only — the runtime keeps doing the telemetry.
pub trait EventSink: Send {
    fn consume(&mut self, event: &[u8]);

    /// Fallible lifecycle hook. Existing sinks can keep implementing
    /// `consume`; I/O-backed sinks should override this so rejection is
    /// reflected in the summary and process status.
    fn try_consume(&mut self, event: &[u8]) -> anyhow::Result<()> {
        self.consume(event);
        Ok(())
    }

    /// Finalize the sink after admission has stopped and the collector loop
    /// has drained. Exactness-checking and buffered/I/O sinks should report
    /// missing identities or flush failures here so they affect the recorded
    /// lifecycle and process status. The default keeps existing sinks source
    /// compatible.
    fn finish(&mut self) -> Result<(), String> {
        Ok(())
    }
}

/// Drive a native [`EventSource`] across `threads` replicas on the shared
/// ingress Edge (MPMC, so multiple producers are safe), then emit a single EOS
/// marker once all replicas drain so the collector finalizes the run exactly as
/// for any source. Each replica gets its own instance from the factory and is
/// told its `(index, total)` via [`EventSource::set_partition`].
fn run_source_native(
    out_src: EdgeOutSrc,
    mut factory: SourceFactory,
    threads: usize,
    pipeline_ready: Arc<AtomicBool>,
    telemetry: Arc<Mutex<RunTelemetry>>,
    log: Logger,
    startup: &mut OwnedTaskStartupGuard,
) {
    let k = threads.max(1);
    let mut txs = Vec::with_capacity(k);
    for i in 0..k {
        match out_src.try_for_replica(i, 0) {
            Ok(Some(tx)) => txs.push(tx),
            Ok(None) => {
                startup.mark_failed();
                crate::telemetry::fail_run(
                    &telemetry,
                    "source",
                    "native.edge",
                    "native source received an empty ingress edge".to_string(),
                );
                return;
            }
            Err(e) => {
                startup.mark_failed();
                crate::telemetry::fail_run(&telemetry, "source", "native.edge_ownership", e.to_string());
                return;
            }
        }
    }
    info!(log, "source driver started (native, in-process)",
          threads = k,
          transport = txs[0].transport_name(),
          seconds = std::env::var("EPICO_SOURCE_SECONDS").unwrap_or_else(|_| "∞".into()));
    startup.mark_ready();

    while !pipeline_ready.load(Ordering::Acquire) {
        if supervisor::SHUTDOWN.load(Ordering::Relaxed) {
            return;
        }
        std::thread::sleep(Duration::from_micros(250));
    }
    let deadline = source_deadline();

    let total = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut handles = Vec::with_capacity(k);
    for (i, tx) in txs.into_iter().enumerate() {
        let mut source = factory();
        source.set_partition(i, k);
        let total = total.clone();
        handles.push(std::thread::spawn(move || {
            let mut n: u64 = 0;
            loop {
                if supervisor::SHUTDOWN.load(Ordering::Relaxed) { break; }
                if let Some(dl) = deadline { if std::time::Instant::now() >= dl { break; } }
                match source.next_event() {
                    Some(bytes) => {
                        if !tx.push(Bytes::from(bytes), &supervisor::SHUTDOWN) { break; }
                        n += 1;
                    }
                    None => break,
                }
            }
            total.fetch_add(n, Ordering::Relaxed);
        }));
    }
    let mut joined = true;
    for handle in handles {
        if handle.join().is_err() {
            joined = false;
        }
    }
    if !joined {
        startup.mark_failed();
        crate::telemetry::fail_run(
            &telemetry,
            "source",
            "native.join",
            "one or more native source partitions panicked",
        );
        return;
    }

    let n = total.load(Ordering::Relaxed);
    if let Ok(mut telemetry) = telemetry.lock() {
        telemetry.source_admitted = telemetry.source_admitted.saturating_add(n);
    }
    let eos = crate::eos::make_marker(n, n, wall_now());
    if let Ok(Some(eos_tx)) = out_src.try_for_replica(0, 0) {
        let _ = eos_tx.push(eos, &supervisor::SHUTDOWN);
    }
    info!(log, "source driver done", count = n, threads = k);
}

/// Generating source. Produces events in-process — no socket, no loadgen — and
/// pushes them into the first stage's Edge as fast as the pipeline drains, so
/// the only thing in the path is the in-process fabric. This measures the
/// pipeline's intrinsic ceiling. Events match the loadgen's schema so the stages
/// parse them unchanged, and an EOS marker follows the last event so the
/// collector finalizes the run exactly as in the socket-fed case.
///
/// `bench_ts_wall` is stamped per event at emission, so e2e latency stays
/// meaningful. If generation itself ever becomes the limit (source thread pegged,
/// throughput flat, util still low), the next step is a pre-serialized event
/// pool or sharding the source — but per-event serde is typically well above the
/// stage ceiling, so the workers should bind first.
#[allow(clippy::too_many_arguments)]
fn run_source_gen(
    out_src: EdgeOutSrc,
    count: u64,
    sensors: usize,
    threads: usize,
    binary: bool,
    pipeline_ready: Arc<AtomicBool>,
    telemetry: Arc<Mutex<RunTelemetry>>,
    log: Logger,
    startup: &mut OwnedTaskStartupGuard,
) {
    let k = threads.max(1);
    let mut txs = Vec::with_capacity(k);
    for i in 0..k {
        match out_src.try_for_replica(i, 0) {
            Ok(Some(tx)) => txs.push(tx),
            Ok(None) => {
                startup.mark_failed();
                crate::telemetry::fail_run(
                    &telemetry,
                    "source",
                    "generated.edge",
                    "generated source received an empty ingress edge".to_string(),
                );
                return;
            }
            Err(e) => {
                startup.mark_failed();
                crate::telemetry::fail_run(&telemetry, "source", "generated.edge_ownership", e.to_string());
                return;
            }
        }
    }
    info!(log, "source generating (in-process, no socket)",
          count = count,
          sensors = sensors.max(1),
          threads = k,
          transport = txs[0].transport_name(),
          format = if binary { "binary" } else { "json" },
          seconds = std::env::var("EPICO_SOURCE_SECONDS").unwrap_or_else(|_| "∞".into()));
    startup.mark_ready();

    while !pipeline_ready.load(Ordering::Acquire) {
        if supervisor::SHUTDOWN.load(Ordering::Relaxed) {
            return;
        }
        std::thread::sleep(Duration::from_micros(250));
    }
    let deadline = source_deadline();

    let total = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut handles = Vec::with_capacity(k);
    for (i, tx) in txs.into_iter().enumerate() {
        let total = total.clone();
        handles.push(std::thread::spawn(move || {
            let n = gen_partition(&tx, count, sensors, i, k, binary, deadline);
            total.fetch_add(n, Ordering::Relaxed);
        }));
    }
    let mut joined = true;
    for handle in handles {
        if handle.join().is_err() {
            joined = false;
        }
    }
    if !joined {
        startup.mark_failed();
        crate::telemetry::fail_run(
            &telemetry,
            "source",
            "generated.join",
            "one or more generated source partitions panicked",
        );
        return;
    }
    let sent = total.load(Ordering::Relaxed);
    if let Ok(mut telemetry) = telemetry.lock() {
        telemetry.source_admitted = telemetry.source_admitted.saturating_add(sent);
    }

    // EOS marker — same shape the collector keys on to finalize the run.
    let eos = crate::eos::make_marker(sent, sent, wall_now());
    if let Ok(Some(eos_tx)) = out_src.try_for_replica(0, 0) {
        let _ = eos_tx.push(eos, &supervisor::SHUTDOWN);
    }
    info!(log, "source done (generated)", count = sent, threads = k);
}

/// Optional wall-clock cap shared by both source paths. When
/// `EPICO_SOURCE_SECONDS` is set the source stops after that long and emits EOS,
/// so a run terminates on its own regardless of whether the source would ever
/// return `None` (an unbounded generator, or a very large count). Unset = run
/// until the source is exhausted or shutdown is raised.
fn source_deadline() -> Option<std::time::Instant> {
    std::env::var("EPICO_SOURCE_SECONDS").ok()
        .and_then(|v| v.parse::<f64>().ok())
        .filter(|&s| s > 0.0)
        .map(|s| std::time::Instant::now() + std::time::Duration::from_secs_f64(s))
}

/// One generator replica. Produces the events assigned to partition `index` of
/// `stride` (sequence numbers `index, index+stride, index+2*stride, …` below
/// `count`) and pushes them into the shared ingress Edge. No EOS — the
/// coordinator emits one after all replicas join. Returns the count pushed.
fn gen_partition(out_edge: & crate::spsc::EdgeOut, count: u64, sensors: usize, index: usize, stride: usize,
                 binary: bool, deadline: Option<std::time::Instant>) -> u64 {
    // (type_name, unit, base_value) — mirrors the loadgen's sensor table.
    const TYPES: &[(&str, &str, f64)] = &[
        ("temperature", "\u{00b0}C", 22.0),
        ("vibration",   "mm/s",       1.2),
        ("pressure",    "kPa",      101.3),
        ("humidity",    "%",         45.0),
        ("current",     "A",          3.5),
    ];
    const LOCATIONS: &[&str] = &["zone-A", "zone-B", "zone-C", "zone-D"];

    let n = sensors.max(1);
    // Pre-build static per-sensor descriptors so the hot loop allocates only the
    // serialized event itself (no per-event id formatting).
    let descriptors: Vec<(String, &'static str, &'static str, &'static str, f64)> =
        (0..n).map(|idx| {
            let (tn, unit, base) = TYPES[idx % TYPES.len()];
            (format!("sensor-{:04}", idx), tn, unit, LOCATIONS[idx % LOCATIONS.len()], base)
        }).collect();

    let stride = stride.max(1) as u64;
    let mut seq: u64 = index as u64;
    let mut pushed: u64 = 0;
    while seq < count {
        if supervisor::SHUTDOWN.load(Ordering::Relaxed) { break; }
        if let Some(dl) = deadline { if std::time::Instant::now() >= dl { break; } }
        let (id, type_name, unit, location, base) = &descriptors[(seq as usize) % n];
        let value      = base + ((seq % 211) as f64) * 0.01;
        let value      = (value * 10_000.0).round() / 10_000.0;
        let is_anomaly = seq % 500 == 0;
        let now_wall   = wall_now();

        // Same fields and values either way — only the encoding differs, so a
        // binary-vs-JSON ingest run is a clean A/B (roadmap item 2).
        let bytes = if binary {
            epico_wire::EventBuilder::new()
                .ts_wall(now_wall)
                .ts(now_wall)
                .seq(seq)
                .key_hash(epico_wire::fnv1a64(id.as_bytes()))
                .str_field("sensor_id", id.as_str())
                .str_field("sensor_type", *type_name)
                .str_field("location", *location)
                .str_field("unit", *unit)
                .f64_field("value", value)
                .bool_field("is_anomaly", is_anomaly)
                .finish()
                .expect("built-in source event must fit the Epico wire limits")
        } else {
            serde_json::to_vec(&serde_json::json!({
                "bench_ts":      now_wall,
                "bench_ts_wall": now_wall,
                "bench_seq":     seq,
                "sensor_id":     id.as_str(),
                "sensor_type":   *type_name,
                "location":      *location,
                "unit":          *unit,
                "value":         value,
                "is_anomaly":    is_anomaly,
            })).unwrap_or_default()
        };

        if !out_edge.push(Bytes::from(bytes), &supervisor::SHUTDOWN) { break; }
        pushed += 1;
        seq    += stride;
    }
    pushed
}

pub fn wall_now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

/// Admission accounting is data-plane accounting. A valid EOS and any frame
/// in the reserved-but-malformed control namespace are forwarded so the stage
/// can complete or fail them respectively, but neither is a source event.
fn source_frame_is_data(bytes: &[u8]) -> bool {
    matches!(crate::eos::classify(bytes), Ok(None))
}

/// Single-owner ingress pump (the "source"). Binds a PULL where the external
/// producer pushes (loadgen now, an upstream node's egress later) and forwards
/// each event into the first stage's in-process Edge. There is no credit
/// protocol: the Edge's bounded capacity is the flow control, and when it fills
/// this loop blocks on `push`, which stops draining the socket and backpressures
/// the producer. On one host this is the only socket left in the data path.
fn run_source(
    ingress_uri: String,
    out_edge: EdgeOut,
    telemetry: Arc<Mutex<RunTelemetry>>,
    log: Logger,
    startup: &mut OwnedTaskStartupGuard,
) {
    let ctx  = zmq::Context::new();
    let pull = match ctx.socket(zmq::PULL) {
        Ok(s)  => s,
        Err(e) => {
            error!(log, "source socket failed", err = e);
            crate::telemetry::fail_run(&telemetry, "source", "startup.socket", e.to_string());
            return;
        }
    };
    // Short timeout so the loop can observe shutdown; large recv HWM so the
    // socket can buffer ahead of the Edge without stalling the producer early.
    pull.set_rcvtimeo(100).ok();
    pull.set_rcvhwm(100_000).ok();
    if let Err(e) = pull.bind(&ingress_uri) {
        error!(log, "source bind failed", addr = ingress_uri, err = e);
        crate::telemetry::fail_run(&telemetry, "source", "startup.bind", e.to_string());
        return;
    }
    info!(log, "source bound (in-process ingress)", addr = ingress_uri);
    startup.mark_ready();

    let mut admitted = 0u64;
    loop {
        if supervisor::SHUTDOWN.load(Ordering::Relaxed) { break; }
        match pull.recv_bytes(0) {
            Ok(b) => {
                let is_data = source_frame_is_data(&b);
                // push() blocks under backpressure and returns false only if
                // shutdown was raised while waiting.
	                if !out_edge.push(Bytes::from(b), &supervisor::SHUTDOWN) { break; }
                if is_data {
                    admitted = admitted.saturating_add(1);
                }
            }
            Err(zmq::Error::EAGAIN) => continue,
            Err(error) => {
                if !supervisor::SHUTDOWN.load(Ordering::Acquire) {
                    startup.mark_failed();
                    crate::telemetry::fail_run(
                        &telemetry,
                        "source",
                        "receive",
                        error.to_string(),
                    );
                }
                break;
            }
        }
    }
    if let Ok(mut telemetry) = telemetry.lock() {
        telemetry.source_admitted = telemetry.source_admitted.saturating_add(admitted);
    }
    info!(log, "source stopped");
}

#[allow(clippy::too_many_arguments)]
fn run_collector(
    output_endpoint: &str,
    telemetry: Arc<Mutex<RunTelemetry>>,
    running: Arc<AtomicBool>,
    log: Logger,
    _test_start: f64,
    test_start_instant: std::time::Instant,
    egress_edge: Option<Edge>,
    mut sink: Option<Box<dyn EventSink>>,
    timings: Arc<crate::telemetry::live::TimingRegistry>,
    live_handle: Arc<crate::telemetry::live::LiveStatsHandle>,
    terminal_stages: Vec<String>,
    terminal_complete: Arc<AtomicBool>,
    startup: &mut OwnedTaskStartupGuard,
) {
    // The output endpoint from config is what workers connect to as PUSH.
    // We bind a PULL socket at the same address to receive those events.
    // Strip ipc:// prefix if present — convert to TCP bind on 9999.
    let bind_addr = if output_endpoint.starts_with("tcp://") {
        // Replace host with 0.0.0.0 so we bind rather than connect
        let port = output_endpoint.rsplit(':').next().unwrap_or("9999");
        format!("tcp://0.0.0.0:{}", port)
    } else if output_endpoint.starts_with("ipc://") {
        output_endpoint.to_string()
    } else {
        format!("tcp://0.0.0.0:{}", output_endpoint)
    };

    // Socket-backed egress binds a PULL (and a PUB tee). In-process egress
    // (sink) skips both — the collector drains the Edge directly.
    let (pull, pub_socket): (Option<zmq::Socket>, Option<zmq::Socket>) = if egress_edge.is_some() {
        info!(log, "collector draining in-process egress edge (no socket)");
        (None, None)
    } else {
        let ctx  = zmq::Context::new();
        let pull = match ctx.socket(zmq::PULL) {
            Ok(s) => s,
            Err(e) => {
                error!(log, "collector socket failed", err = e);
                crate::telemetry::fail_run(
                    &telemetry,
                    "collector",
                    "startup.socket",
                    e.to_string(),
                );
                return;
            }
        };
        if let Err(error) = pull.set_rcvtimeo(200).and_then(|_| pull.set_rcvhwm(100_000)) {
            error!(log, "collector socket configuration failed", err = error);
            crate::telemetry::fail_run(
                &telemetry,
                "collector",
                "startup.socket_options",
                error.to_string(),
            );
            return;
        }

        if let Err(e) = pull.bind(&bind_addr) {
            error!(log, "collector bind failed", addr = bind_addr, err = e);
            crate::telemetry::fail_run(
                &telemetry,
                "collector",
                "startup.bind",
                e.to_string(),
            );
            return;
        }

        info!(log, "collector bound", addr = bind_addr);

        // Also bind a PUB socket on collector_port + 1 so external consumers
        // (dashboards, recorders, anything wanting a copy of finished events)
        // can SUB to it without competing with the master for the PULL socket.
        let pub_addr = derive_pub_addr(&bind_addr);
        let pub_socket = match ctx.socket(zmq::PUB) {
            Ok(s) => Some(s),
            Err(e) => {
                warn!(log, "collector pub socket failed (continuing without tee)", err = e);
                None
            }
        };
        // Don't block the collector if no subscriber is keeping up. Drop
        // events instead — telemetry is the primary purpose; the tee is a
        // best-effort copy.
        let pub_socket = pub_socket.and_then(|socket| {
            if let Err(error) = socket
                .set_sndhwm(1000)
                .and_then(|_| socket.set_sndtimeo(0))
                .and_then(|_| socket.bind(&pub_addr))
            {
                warn!(log, "collector pub setup failed (continuing without tee)",
                      addr = pub_addr,
                      err = error);
                None
            } else {
                info!(log, "collector pub bound", addr = pub_addr);
                Some(socket)
            }
        });
        (Some(pull), pub_socket)
    };

    let mut recv_count: u64 = 0;
    let mut sink_accepted: u64 = 0;
    let mut terminal_quorum = crate::eos::TerminalEosQuorum::new(terminal_stages, 0);

    // Collector-owned stats: accumulated lock-free per event, merged into the
    // shared telemetry once at loop exit (see telemetry::collector docs).
    let mut stats = CollectorStats::new();
    // The live per-edge windows. Same ownership story as `stats` — this thread
    // is the sole writer — but published continuously rather than at exit,
    // because its consumer is a controller running inside the same run.
    let mut live = crate::telemetry::live::LiveCollector::new(timings, live_handle);
    let mut raw_capture = match crate::telemetry::raw::RawCapture::from_env(&log.run_dir) {
        Ok(capture) => capture,
        Err(error) => {
            crate::telemetry::fail_run(
                &telemetry,
                "collector",
                "raw_capture_open",
                error.to_string(),
            );
            stats.merge_into(&telemetry, &log);
            return;
        }
    };
    if let Some(capture) = raw_capture.as_ref() {
        if let Ok(mut tel) = telemetry.lock() {
            tel.raw_capture_path = Some(capture.path.to_string_lossy().into_owned());
            tel.raw_capture_queue_capacity = Some(capture.queue_capacity);
            tel.raw_capture_max_bytes = Some(capture.max_bytes);
        }
        info!(log, "raw telemetry capture enabled",
              path = capture.path.display(),
              queue_capacity = capture.queue_capacity,
              max_bytes = capture.max_bytes);
    }

    startup.mark_ready();

    while running.load(Ordering::Acquire) {
        let bytes = match &egress_edge {
            Some(edge) => match edge.try_pop() {
                Some(b) => b,
                None => {
                    live.seal_if_due(test_start_instant.elapsed().as_secs_f64());
                    std::thread::sleep(Duration::from_micros(200));
                    continue;
                }
            },
            None => match pull.as_ref().unwrap().recv_bytes(0) {
                Ok(b) => Bytes::from(b),
                Err(zmq::Error::EAGAIN) => {
                    live.seal_if_due(test_start_instant.elapsed().as_secs_f64());
                    continue;
                }
                Err(error) => {
                    if running.load(Ordering::Acquire)
                        && !supervisor::SHUTDOWN.load(Ordering::Acquire)
                    {
                        crate::telemetry::fail_run(
                            &telemetry,
                            "collector",
                            "receive",
                            error.to_string(),
                        );
                    }
                    break;
                }
            },
        };

        // Forward a copy to any external subscriber (socket mode only).
        if let Some(ps) = pub_socket.as_ref() {
            let _ = ps.send(bytes.as_ref(), zmq::DONTWAIT);
        }

        // ── EOS detection ────────────────────────────────────────────────
        // The source emits a versioned marker after the last event. Each stage
        // drains before stamping its logical identity and forwarding it. The
        // collector completes only after the distinct expected terminal set
        // for this logical topology generation has arrived. We do it by setting
        // supervisor::SHUTDOWN — the main thread's supervisor loop polls
        // this and falls through to the shutdown/summary path.
        //
        let control = match crate::eos::classify(bytes.as_ref()) {
            Ok(control) => control,
            Err(error) => {
                error!(log, "invalid control frame at collector", err = error);
                crate::telemetry::fail_run(
                    &telemetry,
                    "collector",
                    "decode.control",
                    error.to_string(),
                );
                break;
            }
        };
        if let Some(metadata) = control {
            let completion = terminal_quorum.record(&metadata);
            match completion {
                crate::eos::TerminalCompletion::Accepted { completed, required, done } => {
                    info!(log, "terminal EOS received at collector",
                          terminal = metadata.completed_stage.as_deref().unwrap_or(""),
                          completed = completed,
                          required = required,
                          recv_count = recv_count,
                          loadgen_sent = metadata.loadgen_sent.unwrap_or(0),
                          expected = metadata.expected_count.unwrap_or(0));
                    if done {
                        info!(log, "all terminal stages drained", completed = completed);
                        terminal_complete.store(true, Ordering::SeqCst);
                        supervisor::SHUTDOWN.store(true, Ordering::SeqCst);
                    }
                }
                crate::eos::TerminalCompletion::Duplicate { terminal } => {
                    warn!(log, "duplicate terminal EOS; ignoring", terminal = terminal);
                }
                crate::eos::TerminalCompletion::Unknown { terminal } => {
                    warn!(log, "EOS names unknown terminal; ignoring completion", terminal = terminal);
                }
                crate::eos::TerminalCompletion::Stale { terminal, got, expected } => {
                    warn!(log, "stale terminal EOS; ignoring completion",
                          terminal = terminal, generation = got, expected_generation = expected);
                }
                crate::eos::TerminalCompletion::MissingIdentity => {
                    warn!(log, "EOS has no completed_stage; ignoring completion");
                }
                crate::eos::TerminalCompletion::MissingGeneration { terminal } => {
                    warn!(log, "EOS has no topology generation; ignoring completion",
                          terminal = terminal);
                }
            }
            // Skip telemetry accounting for the EOS marker itself — it
            // isn't a real event and shouldn't bias e2e_ms or recv_count.
            continue;
        }

        // Native sink logic (option A): user-supplied side-effect per finished
        // event, before host-side e2e accounting.
        if let Some(s) = sink.as_mut() {
            if let Err(error) = s.try_consume(&bytes) {
                crate::telemetry::fail_run(
                    &telemetry,
                    "sink",
                    "consume",
                    error.to_string(),
                );
                break;
            }
        }
        sink_accepted = sink_accepted.saturating_add(1);

        let recv_ts = epico_logger::wall_now();
        let mono_t_s = test_start_instant.elapsed().as_secs_f64();

        let ev_parsed = crate::envelope::decode_telemetry_event(bytes.as_ref());
        if let Some(capture) = raw_capture.as_mut() {
            let ev_json = ev_parsed.as_ref().map(|e| {
                serde_json::json!({
                    "bench_ts_wall": e.ts_wall,
                    "bench_seq": e.seq,
                    "bench_hops": e.hops,
                })
            });
            let record = serde_json::to_vec(&serde_json::json!({
                "recv_ts_wall": recv_ts,
                "frame_bytes": bytes.len(),
                "parseable": ev_parsed.is_some(),
                "event": ev_json,
            }))
            .expect("serializing serde_json::Value cannot fail");
            if let Err(error) = capture.try_record(record) {
                crate::telemetry::fail_run(
                    &telemetry,
                    "collector",
                    "raw_capture_enqueue",
                    error.to_string(),
                );
                break;
            }
        }
        stats.observe(recv_ts, mono_t_s, ev_parsed, &mut live);

        recv_count += 1;
    }

    if let Some(sink) = sink.as_mut() {
        if let Err(error) = sink.finish() {
            crate::telemetry::fail_run(&telemetry, "sink", "finalize", error);
        }
    }

    if let Some(capture) = raw_capture.as_mut() {
        if let Err(error) = capture.finish() {
            crate::telemetry::fail_run(
                &telemetry,
                "collector",
                "raw_capture_finalize",
                error.to_string(),
            );
        }
    }
    stats.merge_into(&telemetry, &log);
    if let Ok(mut telemetry) = telemetry.lock() {
        telemetry.sink_accepted = telemetry.sink_accepted.saturating_add(sink_accepted);
    }

    info!(log, "collector stopped", total_received = recv_count);
}

// ── Startup helpers ───────────────────────────────────────────────────────────

fn load_config(path: &std::path::Path, log: &Logger) -> Config {
    let yaml_path = path.to_string_lossy().to_string();
    let yaml_content = std::fs::read_to_string(&yaml_path)
        .unwrap_or_else(|e| {
            error!(log, "failed to read config", path = yaml_path, err = e);
            std::process::exit(1);
        });
    let mut config: Config = serde_yaml::from_str(&yaml_content)
        .unwrap_or_else(|e| {
            error!(log, "failed to parse YAML", path = yaml_path, err = e);
            std::process::exit(1);
        });
    let yaml_dir = std::path::Path::new(&yaml_path)
        .parent().unwrap_or_else(|| std::path::Path::new("."));
    let resolve = |wasm: &str| -> Option<String> {
        let resolved = yaml_dir.join(wasm);
        resolved.exists().then(|| resolved.to_string_lossy().to_string())
    };
    for stage in config.pipeline.iter_mut() {
        if let Some(ref wasm) = stage.wasm {
            if let Some(r) = resolve(wasm) { stage.wasm = Some(r); }
        }
        if stage.wasm.is_none() { stage.wasm = Some(default_wasm_path(&stage.name)); }
        for half in stage.fused_from.iter_mut() {
            match half.wasm.as_deref() {
                Some(w) => { if let Some(r) = resolve(w) { half.wasm = Some(r); } }
                None => {
                    let d = default_wasm_path(&half.name);
                    half.wasm = Some(resolve(&d).unwrap_or(d));
                }
            }
        }
    }
    for comp in config.fused_components.iter_mut() {
        if let Some(r) = resolve(&comp.wasm) {
            comp.wasm = r;
        }
    }
    config.normalize_topology();
    config
}

fn validate_pipeline(config: &Config, log: &Logger) {
    let mut stages: Vec<(String, Vec<(String, String)>)> = Vec::new();
    for s in config.pipeline.iter() {
        stages.push((s.name.clone(), s.halves()));
    }
    let edges: Vec<(String, String)> = config
        .edges
        .iter()
        .map(|e| (e.from.clone(), e.to.clone()))
        .collect();
    match epico_engine::validator::validate_pipeline_component_chains(&stages, &edges) {
        Ok(report) => {
            info!(log, "pipeline validated", stages = config.pipeline.len());
            for line in &report { info!(log, "validator", detail = line); }
        }
        Err(e) => {
            error!(log, "pipeline validation failed", err = format!("{:#}", e));
            std::process::exit(1);
        }
    }
}

fn apply_placement_filter(config: &mut Config, log: &Logger) {
    let total = config.pipeline.len();
    config.pipeline.retain(|s| stage_owned_by(s, &config.this_host));
    config.dispatchers.retain(|d| d.placement == config.this_host);
    let owned: HashSet<String> = config.pipeline.iter().map(|s| s.name.clone()).collect();
    config.edges.retain(|e| owned.contains(&e.from) && owned.contains(&e.to));
    let kept = config.pipeline.len();
    info!(log, "placement filter",
          this_host = config.this_host,
          owning = format!("{}/{}", kept, total));
    if kept == 0 {
        error!(log, "no stages placed on this host", this_host = config.this_host);
        std::process::exit(1);
    }
}
