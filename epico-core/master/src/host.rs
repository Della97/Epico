//! Wasmtime host integration — the per-worker `Store` data and the
//! engine-construction helper.
//!
//! `HostState` is what every worker carries in its `Store<HostState>`.
//! It holds the resource table plus the two WASI contexts the stages
//! can import (core WASI and wasi:http). The view trait impls are the
//! glue that makes `wasmtime_wasi::add_to_linker_sync` and
//! `wasmtime_wasi_http::add_only_http_to_linker_sync` work against it.
//!
//! `build_engine` centralizes the Wasmtime `Config` choices so there's
//! one place to tune pooling sizes, Cranelift opt level, CoW memory,
//! etc. The pool size is derived from the pipeline's aggregate
//! `max_replicas` with 20% headroom, floored at 100 slots.
//!
//! Cold-start optimizations (pooling allocator, CoW memory init,
//! Cranelift Speed opt level, parallel compilation) are compiled in
//! only when the `cold-start-opt` feature is enabled. Build with:
//!
//!   cargo build --release --features cold-start-opt
//!
//! or via the CLI:
//!
//!   epico bootstrap --cold-start-opt

use wasmtime::Engine;
use wasmtime::{StoreLimits, StoreLimitsBuilder};
use wasmtime_wasi::{ResourceTable, WasiCtx, WasiView};
use wasmtime_wasi_http::{WasiHttpCtx, WasiHttpView};

pub(crate) struct EpochTicker {
    stop: std::sync::Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl EpochTicker {
    fn start(engine: Engine, period: std::time::Duration) -> std::io::Result<Self> {
        let stop = std::sync::Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        let thread_stop = stop.clone();
        let handle = std::thread::Builder::new()
            .name("epoch-ticker".into())
            .spawn(move || {
                let (lock, wake) = &*thread_stop;
                let mut stopped = lock.lock().expect("epoch ticker mutex poisoned");
                while !*stopped {
                    let (next, _) = wake.wait_timeout(stopped, period)
                        .expect("epoch ticker mutex poisoned");
                    stopped = next;
                    if !*stopped {
                        engine.increment_epoch();
                    }
                }
            })?;
        Ok(Self { stop, handle: Some(handle) })
    }

    pub(crate) fn shutdown(&mut self) -> std::thread::Result<()> {
        let (lock, wake) = &*self.stop;
        if let Ok(mut stopped) = lock.lock() {
            *stopped = true;
            wake.notify_all();
        }
        match self.handle.take() {
            Some(handle) => handle.join(),
            None => Ok(()),
        }
    }

}

impl Drop for EpochTicker {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

pub(crate) struct EngineRuntime {
    engine: Engine,
    ticker: EpochTicker,
    settings: epico_engine::EngineSettings,
}

impl EngineRuntime {
    pub(crate) fn engine(&self) -> &Engine { &self.engine }
    pub(crate) fn settings(&self) -> &epico_engine::EngineSettings { &self.settings }

    pub(crate) fn shutdown(&mut self) -> std::thread::Result<()> {
        self.ticker.shutdown()
    }
}

// ---------------------------------------------------------------------------
// Store payload
// ---------------------------------------------------------------------------

/// Per-`Store` state carried by every worker.
///
/// Created fresh on each worker spawn; never shared across workers.
/// The `ResourceTable` is what wasmtime-wasi uses to hand resource
/// handles to guests; WASI and HTTP each need their own context
/// (they're independent subsystems).
pub struct HostState {
    pub table: ResourceTable,
    pub wasi: WasiCtx,
    pub http: WasiHttpCtx,
    /// Per-instance resource ceiling (linear memory, tables). Bounds how much
    /// a single guest can allocate so one component can't exhaust the shared
    /// host process. Hooked up per-Store via `store.limiter(|s| &mut s.limits)`.
    pub limits: StoreLimits,
    /// Wall-clock times of the `fuse-trace.boundary` calls made during the
    /// current `process-event` call. Only a composed fused stage makes them;
    /// the worker clears this before each call and turns it into per-half hops.
    pub fuse_marks: Vec<f64>,
}

// ---------------------------------------------------------------------------
// Guest resource & compute bounds
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct GuestBudgets {
    pub init_ms: u64,
    pub event_ms: u64,
    pub epoch_tick_ms: u64,
}

static GUEST_BUDGETS: std::sync::OnceLock<GuestBudgets> = std::sync::OnceLock::new();

fn guest_budgets() -> GuestBudgets {
    *GUEST_BUDGETS.get_or_init(|| GuestBudgets {
        init_ms: crate::config::default_init_budget_ms(),
        event_ms: crate::config::default_event_budget_ms(),
        epoch_tick_ms: crate::config::default_epoch_tick_ms(),
    })
}

/// Install the already-validated effective deadline settings before the engine
/// or any worker is created. The agent supports one run per process, so later
/// attempts may only repeat the same values.
pub(crate) fn configure_guest_budgets(budgets: GuestBudgets) -> Result<(), String> {
    if let Some(existing) = GUEST_BUDGETS.get() {
        return if *existing == budgets {
            Ok(())
        } else {
            Err(format!(
                "guest budgets were already configured as {existing:?}, cannot replace them with {budgets:?}"
            ))
        };
    }
    GUEST_BUDGETS
        .set(budgets)
        .map_err(|_| "guest budgets were configured concurrently".to_string())
}

/// Epoch-ticker period in milliseconds. Environment variables are resolved
/// and strictly validated in `RuntimeOverrides`; the hot path reads only this
/// immutable effective value.
pub(crate) fn epoch_tick_ms() -> u64 {
    guest_budgets().epoch_tick_ms
}

/// Per-call CPU budget expressed in epoch ticks, which is the unit
/// `Store::set_epoch_deadline` takes.
///
/// Derived from the configured event budget so changing the tick period cannot
/// silently change how long a guest is allowed to run. Rounds up.
pub(crate) fn max_call_epoch_ticks() -> u64 {
    event_budget_ms().div_ceil(epoch_tick_ms()).max(1)
}

pub(crate) fn event_budget_ms() -> u64 {
    guest_budgets().event_ms
}

/// Component-initialization budget in wall-clock milliseconds. Initialization
/// is deliberately separate from the per-event call budget because WASI
/// adapters and language runtimes may need more startup work than one event.
pub(crate) fn init_budget_ms() -> u64 {
    guest_budgets().init_ms
}

pub(crate) fn init_epoch_ticks() -> u64 {
    init_budget_ms().div_ceil(epoch_tick_ms()).max(1)
}

/// Default per-instance resource ceiling. Caps linear-memory and table growth
/// with ample headroom for legitimate stages — the point is to bound the worst
/// case (a memory-bomb guest OOM-killing the host), not to constrain normal use.
pub(crate) fn default_store_limits() -> StoreLimits {
    StoreLimitsBuilder::new()
        .memory_size(256 * 1024 * 1024) // 256 MiB per instance
        .table_elements(10_000)
        .build()
}

impl WasiView for HostState {
    fn table(&mut self) -> &mut ResourceTable {
        &mut self.table
    }
    fn ctx(&mut self) -> &mut WasiCtx {
        &mut self.wasi
    }
}

impl WasiHttpView for HostState {
    fn ctx(&mut self) -> &mut WasiHttpCtx {
        &mut self.http
    }
    fn table(&mut self) -> &mut ResourceTable {
        &mut self.table
    }
}

// ---------------------------------------------------------------------------
// Engine construction
// ---------------------------------------------------------------------------

/// Minimal WAT component compiled at engine creation to force Cranelift's
/// lazy per-engine state to materialize. Without this, the first call to
/// `Component::from_file` for any stage pays a one-time Cranelift setup
/// cost (~10-15 ms) for register allocator pools, the engine's code-page
/// allocator, parallel compilation worker pool, and various relocation
/// tables. Subsequent compilations reuse all of that state and run in the
/// steady-state ~10 ms.
///
/// We deliberately keep the warmup module microscopic — we want to amortize
/// Cranelift's per-engine init, not arbitrary per-function compilation
/// work. A core module with a single empty function inside a component
/// wrapper is enough to traverse the same compilation path that real
/// stages take.
///
/// The compiled `Component` is dropped immediately after compilation;
/// only the side effect on the engine's internal state matters.
const ENGINE_WARMUP_WAT: &str = r#"
(component
  (core module
    (func (export "noop"))
  )
)
"#;

/// Build the shared Wasmtime `Engine`.
///
/// One engine is reused across every stage and every worker. JIT output
/// is cached in the engine, so two stages built from the same component
/// compile once.
///
/// `total_max_replicas` is the sum of every stage's `max_replicas`.
///
/// When the `cold-start-opt` feature is enabled:
///   - Cranelift opt level: Speed
///   - Parallel compilation: on
///   - CoW memory init: on
///   - Pooling allocator: capacity = ceil(total_max_replicas * 1.2), min 100
///
/// Without the feature all of those are disabled and Wasmtime uses its
/// defaults (OnDemand allocator, None opt level, no CoW, single-threaded
/// compilation). This gives a clean baseline for cold-start benchmarking.
///
/// When `allow_component_warmup` is true, after the engine is built we eagerly
/// compile a tiny throwaway component to populate Cranelift's lazy internal state. This shifts
/// the first-compile penalty out of the user-visible cold-start window
/// and into agent startup. Without this step, whichever real stage
/// compiles first absorbs ~13 ms of extra time that the others don't
/// pay — visible as a misleading "compile_ms" outlier for the leading
/// stage in the decomposition figures.
pub(crate) fn build_engine(
    total_max_replicas: usize,
    allow_component_warmup: bool,
) -> EngineRuntime {
    #[cfg(feature = "cold-start-opt")]
    eprintln!("[epico] cold-start-opt: ENABLED");
    #[cfg(not(feature = "cold-start-opt"))]
    eprintln!("[epico] cold-start-opt: DISABLED");

    let settings = epico_engine::EngineSettings::new(
        cfg!(feature = "cold-start-opt"),
        total_max_replicas,
    );
    let engine = settings
        .build_engine()
        .expect("Failed to create Wasmtime engine from shared settings");

    // ── Cranelift warmup ──────────────────────────────────────────────────────
    // Compile a microscopic throwaway component to populate Cranelift's
    // lazy per-engine state. Drop the result immediately — we only need
    // the side effect on engine internals. Non-fatal on failure: if the
    // warmup compile somehow errors, we log and continue rather than
    // refusing to start.
    if allow_component_warmup {
        let t_warm = std::time::Instant::now();
        match wasmtime::component::Component::new(&engine, ENGINE_WARMUP_WAT) {
            Ok(_throwaway) => {
                eprintln!(
                    "[engine] cranelift warmup complete in {:.2} ms",
                    t_warm.elapsed().as_secs_f64() * 1000.0
                );
            }
            Err(e) => {
                eprintln!(
                    "[engine] cranelift warmup failed (continuing without it): {}",
                    e
                );
            }
        }
    }

    // Epoch ticker: advances the engine's epoch once per `epoch_tick_ms()` so
    // the per-call deadlines armed on each worker Store actually fire.
    // Detached daemon for the life of the process. The Engine is Arc-backed,
    // so the clone just shares the same engine.
    //
    // The period is deliberately coarse (IMPROVEMENTS.md 1.2): this thread
    // used to wake 1000x/s from process start to process exit regardless of
    // load, and its sole consumer is a 1 s deadline.
    let period = std::time::Duration::from_millis(epoch_tick_ms());
    eprintln!(
        "[engine] epoch ticker period {} ms (init budget {} ms; event budget {} ms = {} ticks)",
        epoch_tick_ms(),
        init_budget_ms(),
        event_budget_ms(),
        max_call_epoch_ticks(),
    );
    let ticker = EpochTicker::start(engine.clone(), period)
        .expect("failed to spawn epoch ticker");

    EngineRuntime { engine, ticker, settings }
}
