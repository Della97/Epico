//! Per-stage autoscaler — one thread per stage, on an adaptive tick.
//!
//! The tick used to be a flat 1 ms (IMPROVEMENTS.md 1.1): 1000 wakeups/s per
//! stage for the life of the process, each one taking the queue-depth reading
//! and, on the zmq path, hammering a `try_lock` on the shared telemetry mutex.
//! At 20 stages that is 20k wakeups/s, and the overwhelming majority of them
//! find nothing to do.
//!
//! Now the loop runs fast (1 ms) only while a scaling decision could actually
//! fire, and backs off to `idle` (20 ms) otherwise. "Could actually fire" is
//! the precise condition, not a proxy for it: a stage pinned at `max_replicas`
//! with a deep queue has nothing to decide, so polling it at 1 kHz buys
//! nothing but CPU. See `next_tick_period` below.
//!
//! ## Time, not ticks
//!
//! Everything the loop measures in the time domain — the cooldown vote
//! thresholds, the post-spawn settle window, the queue-depth sample cadence —
//! is accumulated in **milliseconds actually elapsed**, not in tick counts.
//! Under a fixed 1 ms tick the two are interchangeable and the original code
//! used counts; under a variable tick they are not, and a count would silently
//! stretch every cooldown by the idle factor. The elapsed-time form is
//! invariant under any tick period, including the old fixed one.

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use wasmtime::component::{Component, Linker as ComponentLinker};
use wasmtime::Engine;

use epico_logger::Logger;
use epico_logger::{error, info, warn};

use crate::config::PipelineStage;
use crate::eos::StageEosBarrier;
use crate::host::HostState;
use crate::spsc::{EdgeInSrc, EdgeOutSrc};
use crate::telemetry::live::{StageTiming, TimingCursor};
use crate::telemetry::{
    push_bounded, record_event, stats::round3, RunTelemetry, ScalingEvent, SERIES_SAMPLE_CAP,
};
use crate::worker::{
    forward_eos_direct, spawn_worker, OutputSpec, WorkerChain, WorkerHandle, WorkerSpawnArgs,
};

/// Fast yield cooldown used when the global `ReplicaBudget` is saturated and
/// another stage is waiting for a slot while this stage is downstream-blocked
/// or quiet with spare replicas.
const YIELD_COOLDOWN_MS: u64 = 1_000;

/// Per-autoscaler RAII guard that tracks this stage's `cold_stages` and
/// `starved` contributions on [`crate::scaling::ReplicaBudget`] and clears
/// them on any exit path (normal drain, EOS, or error).
struct BudgetGuard<'a> {
    budget: &'a crate::scaling::ReplicaBudget,
    is_cold: bool,
    is_starved: bool,
}

impl<'a> BudgetGuard<'a> {
    fn new(budget: &'a crate::scaling::ReplicaBudget) -> Self {
        budget.inc_cold();
        Self {
            budget,
            is_cold: true,
            is_starved: false,
        }
    }

    fn set_cold(&mut self, cold: bool) {
        if cold == self.is_cold {
            return;
        }
        if cold {
            self.budget.inc_cold();
        } else {
            self.budget.dec_cold();
        }
        self.is_cold = cold;
    }

    fn set_starved(&mut self, starved: bool) {
        if starved == self.is_starved {
            return;
        }
        if starved {
            self.budget.add_starved();
        } else {
            self.budget.sub_starved();
        }
        self.is_starved = starved;
    }
}

impl Drop for BudgetGuard<'_> {
    fn drop(&mut self) {
        if self.is_cold {
            self.budget.dec_cold();
        }
        if self.is_starved {
            self.budget.sub_starved();
        }
    }
}

/// Queue-threshold regulator decision for one observation window. Downstream
/// blockage suppresses horizontal scale-up once a stage is live: adding more
/// producers to a full boundary can only amplify pressure. A zero-replica
/// stage is exempt so its first worker can reopen the flow path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RegulatorSignal {
    ScaleUp,
    ScaleDown,
    Hold,
    OutputBlocked,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct RegulatorVotes {
    up_ms: u64,
    down_ms: u64,
    output_suppression_active: bool,
}

impl RegulatorVotes {
    /// Apply the exact state transition used by the live regulator. Returns
    /// true only on entry into an output-blocked episode, allowing telemetry
    /// to count episodes without recording every control-loop tick.
    fn observe(&mut self, signal: RegulatorSignal, elapsed_ms: u64) -> bool {
        let entered_suppression = signal == RegulatorSignal::OutputBlocked
            && !self.output_suppression_active;
        match signal {
            RegulatorSignal::ScaleUp => {
                self.up_ms = self.up_ms.saturating_add(elapsed_ms);
                self.down_ms = 0;
                self.output_suppression_active = false;
            }
            RegulatorSignal::ScaleDown => {
                self.down_ms = self.down_ms.saturating_add(elapsed_ms);
                self.up_ms = 0;
                self.output_suppression_active = false;
            }
            RegulatorSignal::Hold => {
                self.up_ms = self.up_ms.saturating_sub(elapsed_ms);
                self.down_ms = self.down_ms.saturating_sub(elapsed_ms);
                self.output_suppression_active = false;
            }
            RegulatorSignal::OutputBlocked => {
                self.up_ms = 0;
                self.down_ms = 0;
                self.output_suppression_active = true;
            }
        }
        entered_suppression
    }
}

/// Advance one autoscaler-owned timing cursor and append the resulting window
/// to the run summary. Keeping this operation in one place is important at
/// shutdown: workers publish their residual local window immediately before
/// exiting, after the last periodic sample may already have run.
fn append_stage_timing(
    cursor: &mut TimingCursor,
    timing: &StageTiming,
    telemetry: &mut RunTelemetry,
    stage: &str,
    include_service_samples: bool,
) -> bool {
    let Some(delta) = cursor.advance(timing) else {
        return false;
    };

    if include_service_samples {
        push_bounded(
            telemetry.total_us_samples.entry(stage.to_owned()).or_default(),
            SERIES_SAMPLE_CAP,
            delta.total_ns_per_event,
        );
        push_bounded(
            telemetry.serde_us_samples.entry(stage.to_owned()).or_default(),
            SERIES_SAMPLE_CAP,
            delta.serde_ns_per_event,
        );
    }
    push_bounded(
        telemetry.input_wait_ns_samples.entry(stage.to_owned()).or_default(),
        SERIES_SAMPLE_CAP,
        delta.input_wait_ns_per_event,
    );
    push_bounded(
        telemetry.output_blocked_ns_samples.entry(stage.to_owned()).or_default(),
        SERIES_SAMPLE_CAP,
        delta.output_blocked_ns_per_event,
    );
    true
}

fn regulator_signal(
    queue_depth: f64,
    queue_up: f64,
    queue_down: f64,
    current_replicas: usize,
    output_backpressured: bool,
) -> RegulatorSignal {
    if queue_depth > queue_up {
        if current_replicas > 0 && output_backpressured {
            RegulatorSignal::OutputBlocked
        } else {
            RegulatorSignal::ScaleUp
        }
    } else if queue_depth <= queue_down {
        RegulatorSignal::ScaleDown
    } else {
        RegulatorSignal::Hold
    }
}

/// Aggregate the stage's physical output boundaries. `Some(true)` is safe as
/// soon as any observable boundary is blocked. `Some(false)` requires every
/// expected boundary to be observable and clear; external ZMQ edges remain
/// explicitly `None` because their producer wait state lives elsewhere.
fn output_backpressure(output_edges: &[EdgeOutSrc], expected_outputs: usize) -> Option<bool> {
    if output_edges.iter().any(EdgeOutSrc::is_backpressured) {
        return Some(true);
    }
    if expected_outputs == 0
        || (output_edges.len() == expected_outputs && output_edges.iter().all(EdgeOutSrc::is_some))
    {
        Some(false)
    } else {
        None
    }
}

/// Tick period while a scaling decision is live.
const DEFAULT_TICK_MS: u64 = 1;

/// Tick period while the stage is stable and no decision can fire.
const DEFAULT_IDLE_TICK_MS: u64 = 20;

/// Quiet window after a spawn before another scaling decision may fire, so a
/// freshly-spawned replica gets a chance to start draining the queue before
/// its absence is voted on again.
const SPAWN_SETTLE_MS: u64 = 3;

/// Readings the loop aims to take across whichever cooldown window is live.
/// Ten is comfortably enough to resolve the moment a vote threshold is
/// crossed: the votes themselves are accumulated in elapsed milliseconds, so
/// the tick controls only how promptly the crossing is *noticed*, and the
/// worst-case lateness is one tick.
const COOLDOWN_SAMPLES: u64 = 10;

/// Cadence of the queue-depth / worker-timing time series.
const SAMPLE_INTERVAL: Duration = Duration::from_millis(50);

/// Rate limit on the "queue depth at max replicas" warning. Previously this
/// was throttled by testing the vote counter against an exact tick value,
/// which only worked because every tick was 1 ms; an explicit interval says
/// the same thing and survives a variable tick.
const SLO_WARN_INTERVAL: Duration = Duration::from_secs(1);

/// A transient control timeout is recoverable (the REQ socket is rebuilt),
/// but a missing dispatcher cannot leave the run alive forever with no
/// workers being spawned. Five seconds is long relative to the 10 ms request
/// timeout and short relative to benchmark runs.
const DISPATCHER_CONTROL_FAILURE_LIMIT: Duration = Duration::from_secs(5);

/// Resolve the (fast, idle) tick periods.
///
/// `EPICO_AUTOSCALER_IDLE_TICK_MS=1` collapses the two, restoring the old
/// flat-1 ms behaviour from the same binary — which is how the A/B harness in
/// `examples/three-stage-real/bench` measures this change. The idle period is
/// never allowed below the fast one; inverting them would be silently absurd.
fn tick_periods() -> (Duration, Duration) {
    fn env_ms(key: &str, default: u64) -> u64 {
        std::env::var(key)
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|v| *v > 0)
            .unwrap_or(default)
            .clamp(1, 1000)
    }
    let fast = env_ms("EPICO_AUTOSCALER_TICK_MS", DEFAULT_TICK_MS);
    let idle = env_ms("EPICO_AUTOSCALER_IDLE_TICK_MS", DEFAULT_IDLE_TICK_MS).max(fast);
    (Duration::from_millis(fast), Duration::from_millis(idle))
}

#[inline]
fn shutdown_requires_drain(stage_stop: bool, global_shutdown: bool) -> bool {
    stage_stop || global_shutdown
}

/// Load a stage's Wasm component, preferring an AOT .cwasm artifact next
/// to the .wasm if it exists. Returns the loaded component, the wall-clock
/// time spent loading, and the mode label ("aot" or "jit") for telemetry.
fn load_component(
    engine: &Engine,
    wasm_path: &str,
    requested_mode: &str,
    engine_settings: &epico_engine::EngineSettings,
    log: &Logger,
) -> anyhow::Result<(Component, f64, &'static str)> {
    let cwasm_path = Path::new(wasm_path).with_extension("cwasm");
    let t_load = Instant::now();

    if requested_mode == "aot" {
        if !cwasm_path.exists() {
            anyhow::bail!(
                "AOT was requested for {wasm_path}, but {} is missing",
                cwasm_path.display()
            );
        }
        let wasm_bytes = std::fs::read(wasm_path)
            .map_err(|error| anyhow::anyhow!("failed to read source component {wasm_path}: {error}"))?;
        let metadata_path = epico_engine::metadata_path(&cwasm_path);
        let metadata_bytes = std::fs::read(&metadata_path).map_err(|error| anyhow::anyhow!(
            "AOT metadata {} is missing or unreadable: {error}",
            metadata_path.display()
        ))?;
        let metadata: epico_engine::ArtifactMetadata = serde_json::from_slice(&metadata_bytes)
            .map_err(|error| anyhow::anyhow!(
                "AOT metadata {} is invalid: {error}",
                metadata_path.display()
            ))?;
        metadata.validate(engine_settings, &wasm_bytes).map_err(|error| anyhow::anyhow!(
            "AOT artifact {} failed compatibility validation: {error}",
            cwasm_path.display()
        ))?;
        // SAFETY: AOT artifacts are only accepted in explicit AOT mode. The
        // CLI writes them locally and the sidecar above binds the source hash,
        // target/CPU and every shared compile-relevant setting. Wasmtime still
        // performs its own compatibility checks. This metadata is not a trust
        // boundary: operators must not point Epico at an untrusted artifact.
        let component = unsafe { Component::deserialize_file(engine, &cwasm_path) }
            .map_err(|error| anyhow::anyhow!(
                "requested AOT artifact {} is incompatible or invalid: {error}",
                cwasm_path.display()
            ))?;
        let load_ms = t_load.elapsed().as_secs_f64() * 1000.0;
        info!(log, "AOT component loaded",
              path = cwasm_path.display(),
              load_ms = format!("{:.3}", load_ms));
        return Ok((component, load_ms, "aot"));
    }

    let t_jit = Instant::now();
    let component = Component::from_file(engine, wasm_path)
        .map_err(|error| anyhow::anyhow!("failed to load wasm component {wasm_path}: {error}"))?;
    let compile_ms = t_jit.elapsed().as_secs_f64() * 1000.0;
    info!(log, "JIT component compiled",
          path = wasm_path,
          compile_ms = format!("{:.3}", compile_ms));
    Ok((component, compile_ms, "jit"))
}

/// A component linker with WASI (and wasi:http when available) wired in.
/// One per component: a host-chained fused stage builds several, one per half,
/// so each half's imports resolve exactly as they did before fusion.
///
/// It also provides `epico:pipeline/fuse-trace`, which only a build-time
/// composed fused component imports: the glue calls `boundary` between halves
/// and the host stamps the time, so the worker can still emit one hop per
/// logical stage. Ordinary stages never import it, so defining it is inert.
fn new_linker(engine: &Engine, log: &Logger) -> ComponentLinker<HostState> {
    let mut linker: ComponentLinker<HostState> = ComponentLinker::new(engine);
    wasmtime_wasi::add_to_linker_sync(&mut linker)
        .expect("Failed to add wasi to component linker");
    if let Err(e) = wasmtime_wasi_http::add_only_http_to_linker_sync(&mut linker) {
        warn!(log, "wasi:http not wired", err = e);
    }
    linker
        .instance(FUSE_TRACE_IFACE)
        .and_then(|mut trace| {
            trace.func_wrap(
                "boundary",
                |mut cx: wasmtime::StoreContextMut<'_, HostState>, (_half,): (u32,)| {
                    cx.data_mut().fuse_marks.push(epico_logger::wall_now());
                    Ok(())
                },
            )
        })
        .expect("Failed to add fuse-trace to component linker");
    linker
}

/// The host interface a composed fused component imports. Must match the
/// glue WIT that epico-cli generates.
const FUSE_TRACE_IFACE: &str = "epico:pipeline/fuse-trace@0.1.0";

/// Compile/load and link every component in a prospective physical stage
/// without instantiating guest code or acquiring queue ownership. Morph
/// transactions use this as their prepare phase before retiring old owners.
pub(crate) fn prepare_worker_chain(
    engine: &Engine,
    engine_settings: &epico_engine::EngineSettings,
    halves: &[(String, String)],
    compile_mode: &str,
    log: &Logger,
) -> anyhow::Result<WorkerChain> {
    let mut chain = Vec::with_capacity(halves.len());
    for (logical_name, wasm_path) in halves {
        let (component, _, _) = load_component(
            engine,
            wasm_path,
            compile_mode,
            engine_settings,
            log,
        )?;
        let linker = new_linker(engine, log);
        let instance_pre = linker.instantiate_pre(&component).map_err(|error| {
            anyhow::anyhow!("{logical_name}: replacement component link failed: {error}")
        })?;
        chain.push((logical_name.clone(), Arc::new(instance_pre)));
    }
    if chain.is_empty() {
        anyhow::bail!("replacement physical stage has no component halves");
    }
    Ok(chain)
}

/// Compile `.wasm` in memory at cold-start time and create an `InstancePre`.
/// Avoids racy in-place `.cwasm` disk writes when multiple stages share a `.wasm`.
fn jit_compile_and_instantiate(
    engine: &Engine,
    wasm_path: &str,
    linker: ComponentLinker<HostState>,
    log: &Logger,
) -> anyhow::Result<(wasmtime::component::InstancePre<HostState>, f64, f64)> {
    let t_jit = Instant::now();
    let wasm_bytes = std::fs::read(wasm_path)
        .map_err(|error| anyhow::anyhow!("JIT failed to read {wasm_path}: {error}"))?;
    let component = Component::new(engine, &wasm_bytes)
        .map_err(|error| anyhow::anyhow!("JIT compile failed for {wasm_path}: {error}"))?;
    let compile_ms = t_jit.elapsed().as_secs_f64() * 1000.0;
    let t_pre = Instant::now();
    let instance_pre = linker
        .instantiate_pre(&component)
        .map_err(|error| anyhow::anyhow!("JIT failed to create InstancePre: {error}"))?;
    let instantiate_pre_ms = t_pre.elapsed().as_secs_f64() * 1000.0;
    info!(
        log,
        "JIT: compiled at cold-start",
        wasm = wasm_path,
        compile_ms = format!("{:.3}", compile_ms),
        instantiate_pre_ms = format!("{:.3}", instantiate_pre_ms)
    );
    Ok((instance_pre, compile_ms, instantiate_pre_ms))
}

/// One stage's control loop.
///
/// M2 adds two parameters that make the stage set MUTABLE at runtime:
///
/// * `stop` — raised by the morph actuator to retire this stage. The loop
///   drains every replica, waits for each to confirm exit, then returns. Drain
///   is the same mechanism scale-down already uses, so the residue path that
///   conserves events under scale-down conserves them across a morph too.
///   Never raised for a pipeline that does not morph.
/// * `initial_replicas` — a replica count to bring up immediately, ABOVE
///   `min_replicas`, before normal scaling rules take over. A freshly fused
///   stage starts at `R_ab = Ra + Rb`, not `max(Ra, Rb)`: replica counts encode
///   service times (Little: Ra ≈ λ·tA) and a fused worker holds its thread for
///   `tA + tB` per event. Undershooting at the moment the SLO was already under
///   pressure is the wrong direction to be wrong in; the autoscaler trims down
///   from here as the deleted edge overhead shows up. 0 for an ordinary boot.
/// * `live_replicas` — published every tick so the morph actuator can read
///   `Ra` and `Rb` without racing this loop's private worker list.
#[allow(clippy::too_many_arguments)]
pub(crate) fn run_autoscaler_loop(
    stage:         PipelineStage,
    ctrl_port:     u16,
    credit_window: u32,
    input_edge:    EdgeInSrc,
    output_edges:  Vec<EdgeOutSrc>,
    output_targets: Vec<String>,
    physical_transfers: Arc<crate::telemetry::physical::PhysicalTransferRegistry>,
    topology_generation: u64,
    engine:        Engine,
    engine_settings: epico_engine::EngineSettings,
    log:           Logger,
    telemetry:     Arc<Mutex<RunTelemetry>>,
    test_start:    Instant,
    compile_mode:  String,
    event_format:  String,
    prepared_chain: Option<WorkerChain>,
    barrier:       Arc<StageEosBarrier>,
    stop:          Arc<AtomicBool>,
    initial_replicas: usize,
    live_replicas: Arc<std::sync::atomic::AtomicUsize>,
    stage_ready: Arc<AtomicBool>,
    // Shared with every replica of this stage; sampled below on the same
    // decimated tick as `queue_depth_samples`. See `telemetry::live`.
    timing: Arc<StageTiming>,
    // Published every tick alongside `live_replicas`, for the same reason: the
    // controller needs this stage's backlog without racing this loop's private
    // state, and `queue_depth_samples` is decimated for the summary and lives
    // behind the telemetry mutex.
    live_queue_depth: Arc<AtomicU64>,
    // `min`, `max` and `queue_up`, read every tick so `set-scaling` can retune
    // a running stage. See `scaling.rs`.
    scaling: Arc<crate::scaling::ScalingParams>,
    // Shared live replica budget (`sum(live_replicas) <= limit`).
    budget: Arc<crate::scaling::ReplicaBudget>,
    // Process-wide host state manager for stateful stages.
    state_mgr: Arc<crate::state::StateManager>,
    // Shared per-stage shard scheduler when `input_edge` is `Sharded`.
    shard_sched: Option<Arc<Mutex<crate::state::ShardScheduler>>>,
) {
    let boot = scaling.snapshot();
    let startup_target = boot.min.max(initial_replicas.min(boot.max));
    let queue_down = stage.slo.queue_down.unwrap_or(0.0);
    // Cooldowns in milliseconds. Previously divided by the tick period to get
    // a tick count, which made the configured `cooldown_up_s` mean what it
    // says only for as long as the tick stayed 1 ms.
    let cooldown_up_ms   = ((stage.slo.cooldown_up_s.unwrap_or(0.1) * 1000.0) as u64).max(1);
    let cooldown_down_ms = ((stage.slo.cooldown_down_s.unwrap_or(5.0) * 1000.0) as u64).max(1);
    let (fast_tick, idle_tick) = tick_periods();

    let in_endpoint = stage.input.clone();
    let out_endpoints: Vec<String> = stage.outputs.clone();
    let n_outputs = out_endpoints.len().max(output_edges.len());

    // Resolve this stage's out-edges for one replica: in-proc queue handle
    // where we have one, zmq endpoint otherwise.
    let build_output_specs = |replica_idx: usize| -> Result<Vec<OutputSpec>, crate::spsc::OwnershipError> {
        (0..n_outputs)
            .map(|i| {
                let target = output_targets.get(i)
                    .cloned()
                    .unwrap_or_else(|| format!("output-{i}"));
                match output_edges.get(i) {
                Some(source) => match source.try_for_replica(replica_idx, topology_generation)? {
                Some(edge) => Ok({
                    let counter = physical_transfers.edge(
                        &stage.name, &target, edge.transport_name(), topology_generation,
                    );
                    OutputSpec::Queue { edge, counter }
                }),
                None => Ok(OutputSpec::Zmq {
                    addr: out_endpoints.get(i).cloned().unwrap_or_default(),
                    counter: physical_transfers.edge(
                        &stage.name,
                        &target,
                        "zmq",
                        topology_generation,
                    ),
                }),
                },
                None => Ok(OutputSpec::Zmq {
                    addr: out_endpoints.get(i).cloned().unwrap_or_default(),
                    counter: physical_transfers.edge(
                        &stage.name,
                        &target,
                        "zmq",
                        topology_generation,
                    ),
                }),
                }
            })
            .collect::<Result<Vec<_>, _>>()
    };
    let acquire_worker_io = |replica_idx: usize| {
        let outputs = build_output_specs(replica_idx)?;
        let input = input_edge.try_for_replica(replica_idx, topology_generation)?;
        Ok::<_, crate::spsc::OwnershipError>((outputs, input))
    };

    // The components this physical stage loads: one for an ordinary stage, N
    // for a host-chained fused one, one for a composed fused one. Everything
    // below is per-component, so fusion adds no special case to the scaling
    // logic — only to how many components a replica instantiates.
    let halves = stage.components();
    info!(log, "loading components",
          stage = stage.name,
          halves = halves.iter().map(|(n, _)| n.clone()).collect::<Vec<_>>().join(" -> "),
          compile_mode = compile_mode);

    // ── Component loading: AOT/startup-JIT at startup; deferred-JIT at cold-start ──
    //
    // `jit_deferred`: in JIT mode the .wasm is not touched until the first
    //   spawn, so cold-start measurement includes Cranelift compile time.
    // `worker_chain`: the (logical name, InstancePre) list every worker
    //   instantiates from. Empty until the deferred JIT compile happens.
    let mut worker_chain: WorkerChain = prepared_chain.unwrap_or_default();
    let jit_deferred = compile_mode == "jit" && worker_chain.is_empty();

    if jit_deferred {
        info!(log, "autoscaler ready (JIT: compilation deferred to cold-start)",
              stage = stage.name,
              max_rep = boot.max,
              min_rep = boot.min);
    } else {
        // AOT or startup-JIT: compile/load now, before the loop.
        if worker_chain.is_empty() {
        for (logical_name, wasm_path) in halves.iter() {
            let (component, compile_ms, mode) = match load_component(
                &engine,
                wasm_path,
                &compile_mode,
                &engine_settings,
                &log,
            ) {
                Ok(loaded) => loaded,
                Err(error) => {
                    error!(log, "component load failed", stage = logical_name, err = error);
                    crate::telemetry::fail_run(
                        &telemetry,
                        logical_name,
                        "component.load",
                        error.to_string(),
                    );
                    return;
                }
            };
            let linker = new_linker(&engine, &log);

            let t_pre = Instant::now();
            let instance_pre = match linker.instantiate_pre(&component) {
                Ok(instance) => instance,
                Err(error) => {
                    crate::telemetry::fail_run(
                        &telemetry,
                        logical_name,
                        "component.link",
                        error.to_string(),
                    );
                    return;
                }
            };
            let instantiate_pre_ms = t_pre.elapsed().as_secs_f64() * 1000.0;
            info!(log, "instance_pre ready",
                  stage = logical_name,
                  mode = mode,
                  instantiate_pre_ms = format!("{:.3}", instantiate_pre_ms));

            let init_action = if mode == "aot" { "init_aot" } else { "init_jit" };
            record_event(
                &telemetry, test_start, &stage.name, init_action,
                0, None, Some(compile_ms), Some(instantiate_pre_ms),
            );
            worker_chain.push((logical_name.clone(), Arc::new(instance_pre)));
        }
        } else {
            info!(log, "using transaction-prepared component chain",
                  stage = stage.name, halves = worker_chain.len());
        }

        info!(log, "autoscaler ready",
              stage = stage.name,
              max_rep = boot.max,
              min_rep = boot.min,
              queue_up = boot.queue_up,
              queue_down = stage.slo.queue_down.unwrap_or(0.0));
    }

    // Deferred-JIT compile of every half. Called from the spawn paths so the
    // cost lands inside the measured cold-start window, exactly as before.
    let compile_chain_now = |chain: &mut WorkerChain| -> anyhow::Result<()> {
        for (logical_name, wasm_path) in halves.iter() {
            let linker = new_linker(&engine, &log);
            let (ip, cm, ipm) =
                jit_compile_and_instantiate(&engine, wasm_path, linker, &log)?;
            record_event(&telemetry, test_start, &stage.name, "init_jit",
                         0, None, Some(cm), Some(ipm));
            chain.push((logical_name.clone(), Arc::new(ip)));
        }
        Ok(())
    };

    let needs_zmq_ctrl = !input_edge.is_some();
    let needs_zmq_worker = !input_edge.is_some()
        || output_edges.len() < n_outputs
        || output_edges.iter().any(|e| !e.is_some());

    let mut ctrl_client = if needs_zmq_ctrl {
        let zmq_ctx = zmq::Context::new();
        let ctrl_endpoint = format!("tcp://127.0.0.1:{}", ctrl_port);
        match CtrlClient::new(&zmq_ctx, &ctrl_endpoint, 10) {
            Ok(client) => Some(client),
            Err(error) => {
                crate::telemetry::fail_run(
                    &telemetry,
                    &stage.name,
                    "dispatcher.control.connect",
                    error.to_string(),
                );
                return;
            }
        }
    } else {
        None
    };

    // Only allocate and warm a libzmq context when this stage actually touches
    // at least one ZMQ input or output edge. Pure in-process runs spawn zero
    // libzmq I/O threads.
    let worker_ctx = if needs_zmq_worker {
        let ctx = zmq::Context::new();
        let _warm = ctx
            .socket(zmq::PUSH)
            .expect("warm-up PUSH socket creation failed");
        Some(ctx)
    } else {
        None
    };

    if startup_target == 0 {
        stage_ready.store(true, Ordering::Release);
        info!(log, "stage startup ready", stage = stage.name, initialized_replicas = 0);
    }

    let mut workers: Vec<WorkerHandle> = Vec::new();
    let mut free_indices: std::collections::BTreeSet<usize> = (0..boot.max).collect();
    let mut index_hwm = boot.max;
    let mut last_params = (boot.min, boot.max, boot.queue_up.to_bits());
    let mut last_iter = Instant::now();
    let mut last_sample = Instant::now();
    let mut last_slo_warn: Option<Instant> = None;
    let mut tick_period = fast_tick;
    let mut timing_cursor = TimingCursor::default();
    let mut votes = RegulatorVotes::default();
    let mut yield_ms: u64 = 0;
    let mut ms_since_spawn: u64 = u64::MAX;
    let mut warmup_target: usize = initial_replicas.min(boot.max);
    let mut has_pending_cs_backfill = false;
    let mut budget_guard = BudgetGuard::new(&budget);
    let mut skip_sleep = false;

    loop {
        if skip_sleep {
            skip_sleep = false;
        } else {
            std::thread::sleep(tick_period);
        }

        let now = Instant::now();
        let elapsed_ms = now.saturating_duration_since(last_iter).as_millis() as u64;
        last_iter = now;
        ms_since_spawn = ms_since_spawn.saturating_add(elapsed_ms);
        tick_period = fast_tick;

        let crate::scaling::ScalingSnapshot { min: min_rep, max: max_rep, queue_up } =
            scaling.snapshot();
        if (min_rep, max_rep, queue_up.to_bits()) != last_params {
            info!(
                log,
                "scaling params changed",
                stage = stage.name,
                min_rep = min_rep,
                max_rep = max_rep,
                queue_up = format!("{queue_up}")
            );
            last_params = (min_rep, max_rep, queue_up.to_bits());
        }
        if max_rep > index_hwm {
            free_indices.extend(index_hwm..max_rep);
            index_hwm = max_rep;
        }

        if let Some(worker) = workers.iter().find(|worker| worker.startup_failed()) {
            crate::telemetry::fail_run(
                &telemetry,
                &stage.name,
                "worker.startup",
                format!(
                    "replica {} exited before initialization completed",
                    worker.replica_idx
                ),
            );
            break;
        }

        workers.retain_mut(|w| {
            if w.is_finished() {
                let replica_idx = w.replica_idx;
                if w.join_finished().is_err() {
                    error!(log, "worker thread panicked", stage = stage.name, replica = replica_idx);
                    crate::telemetry::fail_run(
                        &telemetry,
                        &stage.name,
                        "worker.join",
                        format!("replica {replica_idx} panicked"),
                    );
                }
                // Reclaim only after join proves the old owner has completely
                // terminated and dropped all queue handles.
                if let Some(sched) = shard_sched.as_ref() {
                    let reassign = !barrier.is_finishing()
                        && !stop.load(Ordering::Acquire)
                        && !crate::supervisor::SHUTDOWN.load(Ordering::Acquire);
                    sched
                        .lock()
                        .expect("shard scheduler poisoned")
                        .on_worker_exited(replica_idx, reassign);
                }
                free_indices.insert(replica_idx);
                budget.release();
                false
            } else {
                true
            }
        });
        let current = workers.len();
        live_replicas.store(current, Ordering::Relaxed);
        budget_guard.set_cold(current == 0);
        if !stage_ready.load(Ordering::Acquire)
            && workers.iter().filter(|worker| worker.is_ready()).count() >= startup_target
        {
            stage_ready.store(true, Ordering::Release);
            info!(log, "stage startup ready",
                  stage = stage.name,
                  initialized_replicas = startup_target);
        }
        if current >= warmup_target { warmup_target = 0; }

        // ── Stop (morph teardown) ────────────────────────────────────────────
        // Raise every replica's drain flag and exit once each has confirmed it
        // finished. Drain is the SAME mechanism scale-down already uses, so the
        // residue path that conserves events under scale-down conserves them
        // here too: an in-proc consumer closes its mesh column and hands out
        // what is left before returning None.
        //
        // Checked before the queue-depth fetch, which `continue`s when a
        // dispatcher is unreachable — a stopping stage must not be able to get
        // stuck behind that.
        let global_shutdown = crate::supervisor::SHUTDOWN.load(Ordering::Acquire);
        if global_shutdown {
            // A failure in any owned component cancels every stage. Publish the
            // same hard-stop flag workers observe during transactional
            // retirement before evaluating any spawn branch below.
            stop.store(true, Ordering::Release);
        }
        if shutdown_requires_drain(stop.load(Ordering::Acquire), global_shutdown) {
            if let Some(sched) = shard_sched.as_ref() {
                sched.lock().expect("shard scheduler poisoned").release_all();
            }
            for w in workers.iter() {
                w.drain_flag.store(true, Ordering::Relaxed);
            }
            if workers.is_empty() {
                live_replicas.store(0, Ordering::Relaxed);
                // `join_finished` synchronizes with the worker's final
                // `TimingAccum::flush_into`, so this read cannot miss the
                // residual (< threshold / < sample interval) window. Without
                // it, short successful runs reported zero timing samples.
                if let Ok(mut tel) = telemetry.lock() {
                    append_stage_timing(
                        &mut timing_cursor,
                        &timing,
                        &mut tel,
                        &stage.name,
                        input_edge.is_some(),
                    );
                }
                info!(log, "autoscaler stopped (all replicas drained)", stage = stage.name);
                return;
            }
            continue;
        }

        // Queue-depth signal. An in-process consumer stage has no dispatcher to
        // poll, so its input Edge's occupancy is the signal — and we must NOT
        // `continue` on a missing dispatcher, or the min-replica spawn below
        // never runs, no worker ever drains the ring, and the pipeline
        // deadlocks behind backpressure.
        let (qd, dispatcher_metrics) = if input_edge.is_some() {
            (input_edge.len() as f64, None)
        } else {
            let client = ctrl_client.as_mut().expect("ctrl_client present for zmq stage");
            match fetch_dispatcher_metrics(client) {
                Some(m) => (m.queue_depth, Some(m)),
                None => {
                    if client
                        .failure_duration()
                        .is_some_and(|duration| duration >= DISPATCHER_CONTROL_FAILURE_LIMIT)
                    {
                        crate::telemetry::fail_run(
                            &telemetry,
                            &stage.name,
                            "dispatcher.control.unavailable",
                            format!(
                                "dispatcher control endpoint {} failed for at least {} ms ({} consecutive failures)",
                                client.endpoint(),
                                DISPATCHER_CONTROL_FAILURE_LIMIT.as_millis(),
                                client.consecutive_failures(),
                            ),
                        );
                        break;
                    }
                    continue;
                }
            }
        };
        live_queue_depth.store(qd as u64, Ordering::Relaxed);
        let output_pressure = output_backpressure(&output_edges, n_outputs);

        if let Some(metrics) = dispatcher_metrics.as_ref() {
            if !metrics.worker_samples.is_empty() || (has_pending_cs_backfill && !metrics.cold_start_ms_seen.is_empty()) {
                let guard = if has_pending_cs_backfill && !metrics.cold_start_ms_seen.is_empty() {
                    telemetry.lock().ok()
                } else {
                    telemetry.try_lock().ok()
                };
                if let Some(mut tel) = guard {
                    for (total, serde) in &metrics.worker_samples {
                        push_bounded(
                            tel.total_us_samples.entry(stage.name.clone()).or_default(),
                            SERIES_SAMPLE_CAP,
                            *total,
                        );
                        push_bounded(
                            tel.serde_us_samples.entry(stage.name.clone()).or_default(),
                            SERIES_SAMPLE_CAP,
                            *serde,
                        );
                    }
                    if has_pending_cs_backfill {
                        if let Some(cs_ms) = metrics.cold_start_ms_seen.first().copied() {
                            if let Some(ev) = tel.scaling_events.iter_mut().rev().find(|e| {
                                e.stage == stage.name
                                    && e.action == "cold_start"
                                    && e.cold_start_ms.is_none()
                            }) {
                                ev.cold_start_ms = Some(cs_ms);
                            }
                            has_pending_cs_backfill = false;
                        }
                    }
                }
            }
        }

        // Queue-depth time series — recorded for BOTH transports every
        // SAMPLE_INTERVAL. Previously this lived inside the dispatcher-metrics
        // block above, so in-proc stages (dispatcher_metrics == None) produced
        // an empty queue_depth block in the summary and nothing to plot.
        //
        // Paced by elapsed time rather than by a tick count, so the series
        // keeps its ~50 ms cadence whatever the tick is doing. On the idle
        // tick the samples land on the tick boundary just past 50 ms, so the
        // effective cadence is the idle period rounded up — the series is a
        // diagnostic, and that is well inside its useful resolution.
        if now.saturating_duration_since(last_sample) >= SAMPLE_INTERVAL {
            last_sample = now;
            // Worker timing (D7). On the zmq path the block above already
            // pushed per-event samples forwarded by the dispatcher; here the
            // SAME maps are fed from the stage's shared counters, which exist
            // on every transport. `advance` returns None when no event was
            // processed in the window, so an idle stage contributes nothing
            // rather than a run of zeros that would drag its quantiles down.
            //
            // The two sources differ in shape and that is deliberate: the zmq
            // path samples individual events, this one samples a ~50 ms mean.
            // A mean is the right unit here — the summary block reports
            // distributions over samples, and a 50 ms window at any rate the
            // pipeline runs at is many events, so the sample count stays high
            // enough for the percentiles to mean something.
            if let Ok(mut tel) = telemetry.try_lock() {
                let t_s = test_start.elapsed().as_secs_f64();
                push_bounded(
                    tel.queue_depth_samples.entry(stage.name.clone()).or_default(),
                    SERIES_SAMPLE_CAP,
                    (round3(t_s), qd as u64),
                );
                push_bounded(
                    tel.output_backpressure_samples
                        .entry(stage.name.clone()).or_default(),
                    SERIES_SAMPLE_CAP,
                    (round3(t_s), output_pressure),
                );

                // Advanced INSIDE the guard: the cursor consumes the window it
                // reads, so advancing before a `try_lock` that then fails would
                // discard that window's timing outright rather than merely
                // deferring it.
                // Shared counters carry the input/output partition on every
                // transport. ZMQ still supplies its legacy per-event
                // total/serde samples via dispatcher metrics, so avoid
                // duplicating those two series while retaining the new ones.
                append_stage_timing(
                    &mut timing_cursor,
                    &timing,
                    &mut tel,
                    &stage.name,
                    dispatcher_metrics.is_none(),
                );
            }
        }

        if barrier.all_markers_seen() && !barrier.is_finishing() {
            let sharded_has_unassigned_backlog =
                matches!(input_edge, EdgeInSrc::Sharded(_)) && current == 0 && qd > 0.0;
            let dispatcher_empty =
                (input_edge.is_some() && !sharded_has_unassigned_backlog) || qd <= 0.0;
            if dispatcher_empty {
                let (won, immediate_marker) = barrier.begin_finishing();
                if won {
                    info!(
                        log,
                        "EOS barrier complete; draining all replicas",
                        stage = stage.name,
                        live = workers.len()
                    );
                    for w in workers.iter() {
                        w.drain_flag.store(true, Ordering::Relaxed);
                    }
                    if let Some(marker) = immediate_marker {
                        info!(
                            log,
                            "stage had 0 live replicas on EOS; forwarding marker directly",
                            stage = stage.name
                        );
                        let marker = crate::eos::stamp_completed_stage(
                            &marker,
                            stage.terminal_logical_name(),
                        )
                        .unwrap_or(marker);
                        let idx = free_indices.first().copied().unwrap_or(0);
                        match build_output_specs(idx) {
                            Ok(specs) => {
                                if !forward_eos_direct(specs, worker_ctx.clone(), marker) {
                                    crate::telemetry::fail_run(
                                        &telemetry,
                                        &stage.name,
                                        "send.control",
                                        "direct EOS marker forward failed".to_string(),
                                    );
                                    break;
                                }
                            }
                            Err(error) => {
                                crate::telemetry::fail_run(
                                    &telemetry,
                                    &stage.name,
                                    "send.control",
                                    format!("direct EOS output acquisition failed: {error}"),
                                );
                                break;
                            }
                        }
                    }
                }
            }
        }
        if barrier.is_finishing() {
            continue;
        }

        let fluid_mode = shard_sched
            .as_ref()
            .map(|s| s.lock().expect("shard scheduler poisoned").fluid_mode())
            .unwrap_or(crate::state::FluidMode::Normal);

        // A retiring stage in a zero-STW fluid cutover is actively donating
        // shards to its replacement; freeze autonomous worker churn until
        // cutover finishes and `stop` tears it down cleanly.
        if fluid_mode == crate::state::FluidMode::Retiring {
            continue;
        }

        if current > max_rep && fluid_mode == crate::state::FluidMode::Normal {
            let mut newly_drained = 0usize;
            for w in workers.iter().take(current - max_rep) {
                if !w.drain_flag.load(Ordering::Relaxed) {
                    if let Some(sched) = shard_sched.as_ref() {
                        let _ = sched
                            .lock()
                            .expect("shard scheduler poisoned")
                            .on_worker_retiring(w.replica_idx);
                    }
                }
                if !w.drain_flag.swap(true, Ordering::Relaxed) {
                    newly_drained += 1;
                }
            }
            if newly_drained > 0 {
                warn!(
                    log,
                    "current > max_rep, draining surplus",
                    current = current,
                    max_rep = max_rep,
                    draining = newly_drained
                );
            }
            votes.up_ms = 0;
            continue;
        }

        let entered_output_suppression = votes.observe(
            regulator_signal(qd, queue_up, queue_down, current, output_pressure == Some(true)),
            elapsed_ms,
        );
        if entered_output_suppression {
            if let Ok(mut tel) = telemetry.lock() {
                *tel.output_backpressure_suppressions
                    .entry(stage.name.clone())
                    .or_default() += 1;
            }
            info!(
                log,
                "scale up suppressed by downstream backpressure",
                stage = stage.name,
                qd = format!("{:.0}", qd),
                current = current
            );
        }

        // Unified spawn trigger: cold-start, below-floor, or sustained scale-up.
        let spawn_floor = min_rep.max(warmup_target);
        let spawn_reason: Option<&'static str> = if current < spawn_floor {
            Some("below_floor")
        } else if fluid_mode != crate::state::FluidMode::Normal {
            None
        } else if current == 0 && qd > 0.0 && current < max_rep {
            Some("cold_start")
        } else if votes.up_ms >= cooldown_up_ms
            && ms_since_spawn >= SPAWN_SETTLE_MS
            && current < max_rep
        {
            if shard_sched
                .as_ref()
                .is_some_and(|s| s.lock().expect("shard scheduler poisoned").is_single_shard_bottleneck())
            {
                let due = last_slo_warn
                    .map(|t| now.saturating_duration_since(t) >= SLO_WARN_INTERVAL)
                    .unwrap_or(true);
                if due {
                    last_slo_warn = Some(now);
                    warn!(
                        log,
                        "scale up suppressed: single-shard hot-key bottleneck",
                        stage = stage.name,
                        qd = format!("{:.0}", qd),
                        current = current
                    );
                }
                votes.up_ms = 0;
                None
            } else {
                Some("scale_up")
            }
        } else {
            None
        };

        if let Some(reason) = spawn_reason {
            let acquire_kind = if fluid_mode == crate::state::FluidMode::Intake && reason == "below_floor" {
                crate::scaling::AcquireKind::FluidCutover
            } else if reason == "cold_start" || current == 0 {
                crate::scaling::AcquireKind::ColdStart
            } else if reason == "below_floor" {
                crate::scaling::AcquireKind::Floor
            } else {
                crate::scaling::AcquireKind::ScaleUp
            };
            if !budget.try_acquire(acquire_kind) {
                if acquire_kind == crate::scaling::AcquireKind::ScaleUp && budget.morph_in_flight() {
                    continue;
                }
                if reason == "scale_up" || reason == "below_floor" {
                    budget_guard.set_starved(true);
                }
                let due = last_slo_warn
                    .map(|t| now.saturating_duration_since(t) >= SLO_WARN_INTERVAL)
                    .unwrap_or(true);
                if due {
                    last_slo_warn = Some(now);
                    warn!(
                        log,
                        "scale up deferred: global replica budget exhausted",
                        stage = stage.name,
                        reason = reason,
                        current = current,
                        used = budget.used(),
                        limit = budget.limit().unwrap_or(0)
                    );
                }
                continue;
            }
            budget_guard.set_starved(false);
            let decision_ts = epico_logger::wall_now();
            if worker_chain.is_empty() {
                if let Err(error) = compile_chain_now(&mut worker_chain) {
                    budget.release();
                    crate::telemetry::fail_run(
                        &telemetry,
                        &stage.name,
                        "component.jit_prepare",
                        error.to_string(),
                    );
                    break;
                }
            }
            match reason {
                "cold_start" => info!(
                    log,
                    "cold start: spawning replica",
                    qd = format!("{:.0}", qd),
                    max_rep = max_rep
                ),
                "below_floor" => info!(
                    log,
                    "below min: spawning replica",
                    current = current,
                    min_rep = min_rep,
                    floor = spawn_floor
                ),
                _ => info!(
                    log,
                    "scale up",
                    qd = format!("{:.0}", qd),
                    current = current,
                    new = (current + 1),
                    max_rep = max_rep
                ),
            }
            let Some(replica_idx) = free_indices.pop_first() else {
                budget.release();
                warn!(log, "no free replica index; deferring spawn", live = workers.len());
                continue;
            };
            let (worker_outputs, worker_input) = match acquire_worker_io(replica_idx) {
                Ok(io) => io,
                Err(error) => {
                    free_indices.insert(replica_idx);
                    budget.release();
                    crate::telemetry::fail_run(
                        &telemetry,
                        &stage.name,
                        "worker.queue_ownership",
                        error.to_string(),
                    );
                    break;
                }
            };
            let sharded_cid = worker_input
                .as_ref()
                .and_then(|edge| edge.sharded_consumer_id());
            workers.push(spawn_worker(WorkerSpawnArgs {
                stage: &stage,
                replica_idx,
                in_endpoint: &in_endpoint,
                output_specs: worker_outputs,
                input_edge: worker_input,
                credit_window,
                engine: &engine,
                chain: &worker_chain,
                decision_ts,
                worker_ctx: worker_ctx.clone(),
                event_format: event_format.clone(),
                barrier: barrier.clone(),
                stage_stop: stop.clone(),
                timing: timing.clone(),
                telemetry: telemetry.clone(),
                state_mgr: state_mgr.clone(),
                log: log.with_component(&format!("worker/{}", stage.name)),
            }));
            if let (Some(sched), Some(cid)) = (shard_sched.as_ref(), sharded_cid) {
                sched
                    .lock()
                    .expect("shard scheduler poisoned")
                    .on_worker_spawned(replica_idx, cid);
            }
            if reason == "below_floor" && workers.len() < spawn_floor {
                // Burst-spawn floor/warmup replicas back to back without
                // sleeping 1 ms per replica.
                skip_sleep = true;
            }
            if reason == "cold_start" {
                if let Ok(mut tel) = telemetry.lock() {
                    tel.push_scaling_event(ScalingEvent {
                        t_s: test_start.elapsed().as_secs_f64(),
                        stage: stage.name.clone(),
                        action: "cold_start".to_string(),
                        new_count: workers.len(),
                        cold_start_ms: None,
                        compile_ms: None,
                        instantiate_pre_ms: None,
                    });
                    has_pending_cs_backfill = true;
                }
                votes.up_ms = 0;
            } else {
                record_event(
                    &telemetry,
                    test_start,
                    &stage.name,
                    "spawn",
                    workers.len(),
                    None,
                    None,
                    None,
                );
                if reason == "scale_up" {
                    votes.up_ms = 0;
                }
            }
            ms_since_spawn = 0;
            continue;
        }
        budget_guard.set_starved(false);

        let yield_candidate = budget.is_starved()
            && current > min_rep.max(1)
            && (output_pressure == Some(true) || qd <= queue_down);
        if yield_candidate {
            yield_ms = yield_ms.saturating_add(elapsed_ms);
        } else {
            yield_ms = yield_ms.saturating_sub(elapsed_ms);
        }

        if fluid_mode == crate::state::FluidMode::Normal
            && (votes.down_ms >= cooldown_down_ms || yield_ms >= YIELD_COOLDOWN_MS)
            && current > min_rep
        {
            let yield_reason = yield_ms >= YIELD_COOLDOWN_MS && votes.down_ms < cooldown_down_ms;
            let mut drained = false;
            for w in workers.iter() {
                if !w.drain_flag.load(Ordering::Relaxed) {
                    if let Some(sched) = shard_sched.as_ref() {
                        let _ = sched
                            .lock()
                            .expect("shard scheduler poisoned")
                            .on_worker_retiring(w.replica_idx);
                    }
                    w.drain_flag.store(true, Ordering::Relaxed);
                    drained = true;
                    break;
                }
            }
            if drained {
                info!(log, "scale down",
                      qd = format!("{:.0}", qd),
                      current = current,
                      min_rep = min_rep,
                      budget_yield = yield_reason);
                record_event(&telemetry, test_start, &stage.name, "drain",
                             current.saturating_sub(1), None, None, None);
            }
            votes.down_ms = 0;
            yield_ms = 0;
        }

        if qd > queue_up && current >= max_rep {
            // Rate-limited rather than throttled by an exact vote value: the
            // old test only fired because votes advanced in units of one 1 ms
            // tick, so it would have gone silent (or become chatty) the moment
            // the tick changed.
            let due = last_slo_warn
                .map(|t| now.saturating_duration_since(t) >= SLO_WARN_INTERVAL)
                .unwrap_or(true);
            if due {
                last_slo_warn = Some(now);
                warn!(log, "SLO breach: queue depth at max replicas",
                      qd = format!("{:.0}", qd),
                      max_rep = max_rep);
            }
        }

        // ── Tick backoff (IMPROVEMENTS.md 1.1) ──────────────────────────────
        // Reached only on the fall-through path: every branch above that acted
        // on something has already `continue`d with `tick_period` still at
        // `fast_tick`. So the question here is narrow — given that nothing
        // happened this iteration, how finely does the next one need to look?
        //
        // The answer is set by the cooldown, not by the queue. A scaling
        // decision does not fire on a reading; it fires on a reading that has
        // held for `cooldown_*_s`. Sampling a 30 s scale-down window a
        // thousand times a second does not make the decision any better or
        // any earlier — the votes accumulate in elapsed milliseconds either
        // way — it just costs 30,000 wakeups to learn what 1,500 would have
        // said. So the tick is sized to put COOLDOWN_SAMPLES readings across
        // whichever cooldown could actually fire, and when neither can fire,
        // there is nothing to resolve at all.
        //
        // "Could actually fire" is meant literally: a stage pinned at
        // `max_replicas` with a deep queue accumulates `up_votes` forever
        // without ever being able to spend them, and that is precisely the
        // state a saturated pipeline sits in for its whole run.
        //
        // `current == 0` is deliberately excluded from all of it. A stage with
        // no replicas is waiting for its first event, so the poll period lands
        // directly on the cold-start critical path — the one place where the
        // extra wakeups are genuinely buying something. Retiring that last
        // always-on poll needs the event-driven scale-up signal (a condvar on
        // the queue) that IMPROVEMENTS.md 1.1 raises as its second option, and
        // that is a bigger change than this one.
        let can_scale_up   = current < max_rep;
        let can_scale_down = current > min_rep;

        // The cooldown this stage is currently accumulating toward, if any.
        // Scale-up is checked first: it is the direction with the SLO on it,
        // and its cooldown is normally the shorter of the two.
        let live_cooldown_ms = if yield_candidate {
            Some(YIELD_COOLDOWN_MS)
        } else if qd > queue_up
            && can_scale_up
            && output_pressure != Some(true)
        {
            Some(cooldown_up_ms)
        } else if qd <= queue_down && can_scale_down {
            Some(cooldown_down_ms)
        } else {
            None
        };

        if current > 0 && ms_since_spawn >= SPAWN_SETTLE_MS {
            tick_period = match live_cooldown_ms {
                // Nothing can fire from here: back all the way off.
                None => idle_tick,
                // Something can fire: tick fine enough to resolve it, but no
                // finer. Clamped into [fast, idle] so a pathologically short
                // cooldown still cannot spin faster than the configured floor.
                Some(cd) => Duration::from_millis(
                    (cd / COOLDOWN_SAMPLES)
                        .clamp(fast_tick.as_millis() as u64, idle_tick.as_millis() as u64),
                ),
            };
        }
    }

    // Error-exit cleanup: never orphan live worker threads or queue handles.
    if let Some(sched) = shard_sched.as_ref() {
        sched.lock().expect("shard scheduler poisoned").release_all();
    }
    stop.store(true, Ordering::Release);
    for w in workers.iter() {
        w.drain_flag.store(true, Ordering::Relaxed);
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while !workers.is_empty() && Instant::now() < deadline {
        workers.retain_mut(|w| {
            if w.is_finished() {
                let _ = w.join_finished();
                budget.release();
                false
            } else {
                true
            }
        });
        if !workers.is_empty() {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    live_replicas.store(workers.len(), Ordering::Relaxed);
}

struct DispatcherMetrics {
    queue_depth: f64,
    worker_samples: Vec<(u64, u64)>,
    /// cold_start_ms values reported by workers that booted since the last poll.
    /// The dispatcher forwards the first refill payload from each worker, which
    /// carries the wall-clock cold_start_ms measured by the worker itself.
    cold_start_ms_seen: Vec<f64>,
}

/// Recoverable ZeroMQ REQ client. A REQ socket enters a strict send/receive
/// state machine: after a receive timeout it cannot legally send the next
/// request. Rebuilding the socket is therefore part of timeout recovery, not
/// merely an optimization.
struct CtrlClient {
    context: zmq::Context,
    endpoint: String,
    timeout_ms: i32,
    socket: zmq::Socket,
    next_request_id: u64,
    consecutive_failures: u64,
    first_failure: Option<Instant>,
}

impl CtrlClient {
    fn new(context: &zmq::Context, endpoint: &str, timeout_ms: i32) -> zmq::Result<Self> {
        let socket = Self::connect(context, endpoint, timeout_ms)?;
        Ok(Self {
            context: context.clone(),
            endpoint: endpoint.to_owned(),
            timeout_ms,
            socket,
            next_request_id: 1,
            consecutive_failures: 0,
            first_failure: None,
        })
    }

    fn connect(
        context: &zmq::Context,
        endpoint: &str,
        timeout_ms: i32,
    ) -> zmq::Result<zmq::Socket> {
        let socket = context.socket(zmq::REQ)?;
        socket.set_linger(0)?;
        socket.set_rcvtimeo(timeout_ms)?;
        socket.set_sndtimeo(timeout_ms)?;
        socket.connect(endpoint)?;
        Ok(socket)
    }

    fn note_failure(&mut self) {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        self.first_failure.get_or_insert_with(Instant::now);
        if let Ok(socket) = Self::connect(&self.context, &self.endpoint, self.timeout_ms) {
            self.socket = socket;
        }
    }

    fn note_success(&mut self) {
        self.consecutive_failures = 0;
        self.first_failure = None;
    }

    fn failure_duration(&self) -> Option<Duration> {
        self.first_failure.map(|started| started.elapsed())
    }

    fn consecutive_failures(&self) -> u64 {
        self.consecutive_failures
    }

    fn endpoint(&self) -> &str {
        &self.endpoint
    }
}

fn fetch_dispatcher_metrics(ctrl: &mut CtrlClient) -> Option<DispatcherMetrics> {
    let request_id = ctrl.next_request_id;
    ctrl.next_request_id = ctrl.next_request_id.wrapping_add(1).max(1);
    let request = serde_json::json!({
        "version": 1,
        "kind": "get_metrics",
        "request_id": request_id,
    });
    if ctrl.socket.send(request.to_string().as_bytes(), 0).is_err() {
        ctrl.note_failure();
        return None;
    }
    let reply = match ctrl.socket.recv_bytes(0) {
        Ok(r) => r,
        Err(_) => {
            ctrl.note_failure();
            return None;
        }
    };
    let json = match serde_json::from_slice::<serde_json::Value>(&reply) {
        Ok(v) => v,
        Err(_) => {
            ctrl.note_failure();
            return None;
        }
    };

    if json.get("request_id").and_then(|value| value.as_u64()) != Some(request_id) {
        ctrl.note_failure();
        return None;
    }

    let queue_depth = json.get("dispatcher_queue_depth")
        .and_then(|v| v.as_f64())
        .unwrap_or(-1.0);
    if queue_depth < 0.0 {
        ctrl.note_failure();
        return None;
    }

    let mut worker_samples: Vec<(u64, u64)> = Vec::new();
    let mut cold_start_ms_seen: Vec<f64> = Vec::new();
    if let Some(consumers) = json.get("consumers").and_then(|v| v.as_array()) {
        for c in consumers {
            // Worker now reports nanoseconds (`total_ns`/`serde_ns`) so
            // sub-µs serde survives. Fall back to the legacy µs keys
            // (scaled to ns) if an older worker is in the mix. Stored
            // throughout as nanoseconds; converted to µs at summary time.
            let total = c.get("total_ns").and_then(|v| v.as_u64())
                .or_else(|| c.get("total_us").and_then(|v| v.as_u64()).map(|us| us * 1000))
                .unwrap_or(0);
            let serde = c.get("serde_ns").and_then(|v| v.as_u64())
                .or_else(|| c.get("serde_us").and_then(|v| v.as_u64()).map(|us| us * 1000))
                .unwrap_or(0);
            if total > 0 {
                worker_samples.push((total, serde));
            }
            if let Some(cs) = c.get("cold_start_ms").and_then(|v| v.as_f64()) {
                if cs > 0.0 {
                    cold_start_ms_seen.push(cs);
                }
            }
        }
    }

    ctrl.note_success();
    Some(DispatcherMetrics { queue_depth, worker_samples, cold_start_ms_seen })
}
