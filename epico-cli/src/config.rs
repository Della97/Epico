//! Pipeline config parsing — supports two YAML formats.
//!
//! **New format** (what developers write going forward):
//! ```yaml
//! package: epico:temps@1.0.0
//! types:
//!   reading:
//!     sensor_id: string
//!     value:     f64
//! stages:
//!   - name: normalize
//!     in:  reading
//!     out: reading
//!     src: ./stages/normalize.rs
//!     scaling: { max: 4, queue_up: 50 }
//! edges:
//!   - normalize -> detect
//! deploy:
//!   collector: tcp://localhost:9999
//!   port_base: 9000
//! ```
//!
//! **Old format** (what the agent already consumes, what `dags/pipeline.yaml`
//! uses today):
//! ```yaml
//! dispatchers:
//!   - name: dispatch-a
//!     push_port: 9004
//!     pull_port: 9014
//!     ctrl_port: 9024
//! pipeline:
//!   - name: fn-a
//!     wasm: path/to/fn_a.wasm
//!     input: tcp://localhost:9014
//!     output: tcp://localhost:9002
//!     slo: { p99_ms: 100, max_replicas: 2, min_replicas: 0, ... }
//! ```
//!
//! We detect by the presence of `types:` or `stages:` at the root (new)
//! vs `pipeline:` + `dispatchers:` (old).
//!
//! Both formats parse into the same `PipelineSpec` struct. Callers don't
//! care which file format produced it.

use anyhow::{anyhow, bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// Internal unified representation. Everything downstream of config
/// parsing works with this type.
#[derive(Debug, Clone)]
pub struct PipelineSpec {
    pub package: String,
    /// Physical node placements. If the YAML has no `nodes:` block, this
    /// contains a single implicit node named "local" at 127.0.0.1. That
    /// collapses cleanly to today's single-host behavior while letting
    /// the rest of the pipeline reference a real named placement.
    pub nodes: Vec<NodeSpec>,
    /// Which node this agent instance represents. When single-host, every
    /// stage is placed here and nothing is filtered. When distributed,
    /// the agent only launches dispatchers and autoscalers for stages
    /// whose placement matches this value.
    pub this_host: String,
    /// Per-stage spec. Order defines default linear topology if `edges`
    /// is empty.
    pub stages: Vec<StageSpec>,
    /// Explicit topology. If empty, implied as `stages[i] -> stages[i+1]`.
    pub edges: Vec<(String, String)>,
    /// Ingress (initial stage) URI. Required in the new format — the first
    /// dispatcher binds here, and any external producer (loadgen or a
    /// user-supplied pusher) connects here. Supports `tcp://host:port` and
    /// `ipc:///path` schemes. In the old format there was no declaration for
    /// this, so we synthesize one from host + port_base for backwards
    /// compatibility; either way, downstream code can rely on a value.
    pub ingress: String,
    /// Collector (final sink) URI.
    pub collector: String,
    /// First port to allocate for dispatchers. Each dispatcher gets three
    /// consecutive ports starting from this base.
    pub port_base: u16,
    /// Informational. Host stays generic (Path A), so these aren't used
    /// for code generation yet. Kept so we can later switch to Path B
    /// without changing the YAML format.
    pub types: BTreeMap<String, TypeDef>,
    /// Optional declarative source. If present, `epico run` will launch
    /// the specified event source alongside the agent (typically our own
    /// `epico-loadgen` binary). If absent, the agent is launched alone
    /// and the user is expected to push events in from a separate process.
    pub source: Option<SourceSpec>,
    /// Native source node (option A): `source: { placement, src: ./x.rs }`.
    /// Distinct from the loadgen `source: { kind: ... }` above — when this is
    /// set, the CLI compiles the `.rs` into the per-pipeline agent and the
    /// runtime drives it as an in-process `EventSource`. Mutually exclusive
    /// with the loadgen `source` in practice.
    pub source_node: Option<BoundaryNode>,
    /// Built-in native dataset source (`source: { kind: dataset, ... }`) driven
    /// directly inside `master` on an SPSC or MPMC ingress ring.
    pub dataset_source: Option<epico_engine::spec::DatasetSourceSpec>,
    /// Native sink node (option A): `sink: { placement, src: ./x.rs }`. Compiled
    /// into the agent and driven as an in-process `EventSink`.
    pub sink_node: Option<BoundaryNode>,
    /// Interval between agent-process resource samples (CPU + RSS), in ms.
    /// Default is 1000 ms — the cadence used in baseline evaluations. Set
    /// to 0 to disable the sampler entirely; this skips the kernel calls
    /// `sysinfo` makes on every tick and avoids the periodic scheduler
    /// jitter they introduce, at the cost of losing the resource plot.
    /// Useful when the goal is the cleanest possible tail-latency numbers
    /// and resource numbers are coming from elsewhere (e.g. a sidecar).
    pub resource_sample_interval_ms: u64,
    /// Maximum wall-clock time for component initialization.
    pub init_budget_ms: u64,
    /// Maximum wall-clock time for one guest event invocation.
    pub event_budget_ms: u64,
    /// Wasmtime epoch-interruption granularity in milliseconds.
    pub epoch_tick_ms: u64,
    /// Credit window for the dispatcher↔worker protocol. Default 1
    /// reproduces legacy strict-request/reply behaviour. Larger values
    /// amortise round-trip cost across multiple in-flight events,
    /// raising per-worker throughput at the cost of weakening per-event
    /// backpressure to per-window. Reasonable values: 1 (legacy), 16
    /// (typical sweet spot), 64 (high-throughput, looser backpressure).
    pub credit_window: u32,
    /// Events per ROUTER message to a worker. Default 1. Amortises the
    /// per-message zmq poll/command overhead; orthogonal to credit_window.
    pub batch_events: usize,
    /// Transport envelope format for events. `json` is the compatible default;
    /// `binary` is reserved for the generated binary envelope path.
    pub event_format: String,
    /// Wire format the source emits at the ingress (`json` | `binary`). Read by
    /// the loadgen and the native in-process source. Independent of
    /// `event_format` (interior edges). Roadmap item 2.
    pub source_format: String,
    /// Ingress spine mode for co-located sources: `socket` (default) collapses
    /// nothing; `inprocess` lets the host replace the ZMQ ingress dispatcher
    /// with in-process rings when the source resolves to this host.
    pub ingress_mode: String,
    /// In-process source fan-in width (pump threads). `None` = host default /
    /// `EPICO_SOURCE_THREADS`.
    pub source_threads: Option<usize>,
    /// Transport for stage-to-stage in-process edges:
    /// `zmq` (default) | `mpmc` | `spsc`
    pub edge_impl: String,
    /// Slot capacity of each shared MPMC edge. Default 1024. Environment
    /// override at launch: `EPICO_EDGE_CAP`.
    pub edge_cap: usize,
    /// Slot capacity of each individual SPSC ring. Only used when
    /// `edge_impl: spsc`. Default 256. Env override: EPICO_SPSC_RING_CAP.
    pub spsc_ring_cap: usize,
    /// Pre-declared physical alternatives: ordered edges `a -> b` that may be
    /// contracted into one fused stage at runtime. Declaring a pair is what
    /// lets the agent widen the affected replica-index spaces at boot, so
    /// fusion needs no runtime mesh swap.
    pub fusible: Vec<(String, String)>,
    /// Deterministic morph schedule. Break-even needs morphs at known instants,
    /// repeated; a controller deciding for itself obstructs that measurement.
    pub morphs: Vec<MorphEntry>,
    /// The cost-model controller, if the pipeline asks for one. Mutually
    /// exclusive with `morphs:` — see [`RawController`].
    pub controller: Option<RawController>,
    /// Declared QoS intents (Cardiff PoC). Validated here, then passed to the
    /// agent verbatim so its evaluator can report attainment.
    pub intents: Option<epico_engine::spec::IntentsSpec>,
}

pub use epico_engine::spec::{
    ControllerSpec as RawController, IntentsSpec as RawIntents, StageStateSpec,
};

/// One scheduled topology morph. Exactly one action per entry.
#[derive(Debug, Clone)]
pub struct MorphEntry {
    /// Seconds after agent start.
    pub at_s: f64,
    pub action: MorphAction,
}

#[derive(Debug, Clone)]
pub enum MorphAction {
    Fuse(String, String),
    Split(String),
    /// Redeploy unchanged — isolates switch mechanism cost from workload effect.
    Identity(String),
}

/// A native boundary node (source or sink) compiled into the per-pipeline
/// agent. `src` is the resolved absolute path to a `.rs` implementing the
/// `EventSource`/`EventSink` contract.
#[derive(Debug, Clone)]
pub struct BoundaryNode {
    pub placement: String,
    pub src: PathBuf,
}

/// Declarative source specification from the pipeline YAML. Today only
/// `kind: loadgen` is handled; the YAML shape is extensible so that
/// future source kinds (file replay, network listener, custom binary)
/// can be added without breaking existing pipelines.
#[derive(Debug, Clone)]
pub struct SourceSpec {
    pub kind: String,
    /// Kind-specific free-form config. For `kind: loadgen` this maps
    /// onto `epico-loadgen`'s CLI flags (rate, duration_s, profile,
    /// sensors, ramp_start, …). Unknown keys are ignored by the CLI so
    /// adding new loadgen flags doesn't require a schema change.
    pub params: BTreeMap<String, serde_yaml::Value>,
}

/// A named physical placement. Today all stages resolve to `host:
/// 127.0.0.1` because everything is single-host, but the data model is
/// already shaped to support multi-host without schema churn.
#[derive(Debug, Clone)]
pub struct NodeSpec {
    /// Referenced by `placement:` on stages and `this_host:` on the
    /// pipeline. Arbitrary identifier; conventionally lowercase.
    pub name: String,
    /// IP or hostname. Used when codegen needs to emit a TCP endpoint
    /// for an edge that crosses hosts.
    pub host: String,
    /// Safety valve: force TCP endpoints even for same-host edges. Only
    /// flip this on if IPC causes trouble for some reason (tmpfs full,
    /// weird permission model, debugging across namespaces). Default
    /// false — same-host edges use IPC, which is measurably faster than
    /// loopback TCP at high event rates.
    pub force_tcp: bool,
}

#[derive(Debug, Clone)]
pub struct StageSpec {
    pub name: String,
    /// Name of input type. For now only used as documentation — the host
    /// uses a single all-option<T> Event. When Path B lands, this drives
    /// per-stage WIT generation.
    pub input_type: String,
    pub output_type: String,
    /// Either a path to a .rs file (new format) or an absolute path to
    /// a prebuilt .wasm component (old format / manual workflow).
    pub source: StageSource,
    pub scaling: ScalingSpec,
    /// Which node runs this stage. Resolved at parse time: if the YAML
    /// omits the field, this is set to the first node's name (or the
    /// implicit "local" if no `nodes:` block was declared). Always
    /// populated by the time anyone downstream sees a StageSpec.
    pub placement: String,
    pub deps: BTreeMap<String, serde_yaml::Value>,
    pub state: Option<StageStateSpec>,
}

#[derive(Debug, Clone)]
pub enum StageSource {
    /// A Rust source file the CLI will wrap into a stage crate and build.
    RustFile(PathBuf),
    /// A prebuilt wasm component. CLI does not try to compile.
    PrebuiltWasm(PathBuf),
}

#[derive(Debug, Clone)]
pub struct ScalingSpec {
    pub min_replicas: usize,
    pub max_replicas: usize,
    pub queue_up: f64,
    pub queue_down: f64,
    pub cooldown_up_s: f64,
    pub cooldown_down_s: f64,
    pub p99_ms: f64,
}

impl Default for ScalingSpec {
    fn default() -> Self {
        // Conservative defaults aimed at low-latency stream workloads.
        // The new autoscaler in master.rs reads these from its SLO block.
        Self {
            min_replicas: 0,
            max_replicas: 2,
            queue_up: 50.0,
            queue_down: 0.0,
            cooldown_up_s: 0.1,
            cooldown_down_s: 5.0,
            p99_ms: 50.0,
        }
    }
}

/// Informational type definition — today this is "here are the fields
/// this stage expects/produces" but the host doesn't enforce it yet
/// (Path A). Kept for validator hookup and future Path B migration.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TypeDef {
    #[serde(flatten)]
    pub fields: BTreeMap<String, String>,
}

// ---------------------------------------------------------------------------
// Raw YAML structs — deserialize targets, one set per format.
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct NewFormat {
    #[serde(default = "default_package")]
    package: String,
    #[serde(default)]
    types: BTreeMap<String, TypeDef>,
    /// Physical nodes. Omitted = implicit single "local" node. Future
    /// distributed deployments populate this to pin stages to machines.
    #[serde(default)]
    nodes: Vec<RawNode>,
    stages: Vec<NewStage>,
    #[serde(default)]
    edges: Vec<String>,
    /// Edges that MAY be contracted at runtime, written like `edges:`:
    /// `- normalize -> detect`.
    #[serde(default)]
    fusible: Vec<String>,
    /// Scheduled morphs: `- { at_s: 10.0, fuse: normalize -> detect }`.
    #[serde(default)]
    morphs: Vec<RawMorph>,
    /// The cost-model controller. An alternative producer of the same requests
    /// `morphs:` emits, not a layer on top of it.
    #[serde(default)]
    controller: Option<RawController>,
    /// QoS intents for the out-of-process agents. See [`RawIntents`].
    #[serde(default)]
    intents: Option<RawIntents>,
    #[serde(default)]
    deploy: DeploySpec,
    /// Optional event source launched alongside the agent. See `SourceSpec`.
    #[serde(default)]
    source: Option<RawSource>,
    /// Optional native sink node compiled into the agent. See `BoundaryNode`.
    #[serde(default)]
    sink: Option<RawBoundary>,
}

#[derive(Debug, Deserialize)]
struct RawSource {
    /// Loadgen form: `kind: loadgen`. Absent when this is a native source node.
    #[serde(default)]
    kind: Option<String>,
    /// Native-node form: `src: ./x.rs`. Absent for the loadgen form.
    #[serde(default)]
    src: Option<String>,
    #[serde(default)]
    placement: Option<String>,
    #[serde(flatten)]
    params: BTreeMap<String, serde_yaml::Value>,
}

#[derive(Debug, Deserialize)]
struct RawMorph {
    at_s: f64,
    #[serde(default)]
    fuse: Option<String>,
    #[serde(default)]
    split: Option<String>,
    #[serde(default)]
    identity: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RawBoundary {
    src: String,
    #[serde(default)]
    placement: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RawNode {
    name: String,
    #[serde(default = "default_host")]
    host: String,
    #[serde(default)]
    force_tcp: bool,
}

fn default_host() -> String {
    "127.0.0.1".to_string()
}

fn default_package() -> String {
    "epico:pipeline@0.1.0".to_string()
}

#[derive(Debug, Deserialize)]
struct NewStage {
    name: String,
    #[serde(rename = "in", default = "default_type")]
    input_type: String,
    #[serde(rename = "out", default = "default_type")]
    output_type: String,
    src: Option<String>,
    wasm: Option<String>,
    #[serde(default)]
    scaling: NewScaling,
    #[serde(default)]
    placement: Option<String>,
    /// Extra Cargo deps. See `StageSpec::deps`. Default = empty.
    #[serde(default)]
    deps: BTreeMap<String, serde_yaml::Value>,
    /// Optional keyed host-owned state contract (M3/M4).
    #[serde(default)]
    state: Option<StageStateSpec>,
}

fn default_type() -> String {
    "event".to_string()
}

#[derive(Debug, Deserialize, Default)]
struct NewScaling {
    min: Option<usize>,
    max: Option<usize>,
    queue_up: Option<f64>,
    queue_down: Option<f64>,
    cooldown_up_s: Option<f64>,
    cooldown_down_s: Option<f64>,
    p99_ms: Option<f64>,
}

#[derive(Debug, Deserialize, Default)]
struct DeploySpec {
    collector: Option<String>,
    ingress: Option<String>,
    port_base: Option<u16>,
    host: Option<String>,
    /// Which node this agent instance represents. Used to filter stages
    /// and dispatchers at agent startup in multi-host deployments.
    /// Omitted in single-host YAMLs; defaults to the first node's name.
    this_host: Option<String>,
    /// Sampling interval for the agent's CPU/RSS resource sampler, in ms.
    /// Default 1000. Set to 0 to disable the sampler entirely (no kernel
    /// trap once per tick — useful when chasing clean tail-latency numbers).
    resource_sample_interval_ms: Option<u64>,
    /// Maximum component-initialization time. Default 5000 ms.
    init_budget_ms: Option<u64>,
    /// Maximum time for one guest event call. Default 1000 ms.
    event_budget_ms: Option<u64>,
    /// Wasmtime epoch-interruption granularity. Default 4 ms; maximum 100 ms.
    epoch_tick_ms: Option<u64>,
    /// Credit window for dispatcher↔worker flow control. Default 1.
    credit_window: Option<u32>,
    /// Events packed into one ROUTER message to a worker. Default 1 (one
    /// event per message). Larger values amortise per-message zmq overhead;
    /// orthogonal to credit_window (credits are still counted in events).
    batch_events: Option<usize>,
    /// Event envelope format. Defaults to `json`. `binary` is currently emitted
    /// as an experimental runtime knob and schema artifact, but JSON remains the
    /// only fully implemented codec.
    event_format: Option<String>,
    /// Wire format the SOURCE (loadgen / native in-process source) emits at the
    /// ingress: `json` (default) or `binary`. Distinct from `event_format`,
    /// which governs interior edges — a pipeline may take binary in while
    /// keeping JSON edges, or vice versa (roadmap item 2).
    source_format: Option<String>,
    /// Ingress/egress spine mode for co-located sources:
    /// `socket` (default — ZMQ ingress dispatcher) or `inprocess` (collapse the
    /// spine to in-process rings when the source resolves to this host). The
    /// host still falls back to sockets when an external producer is declared.
    ingress_mode: Option<String>,
    /// Source fan-in width — number of in-process source pump threads. Mirrors
    /// the `EPICO_SOURCE_THREADS` env override so it is reproducible from YAML.
    source_threads: Option<usize>,
    /// Transport for stage-to-stage in-process edges:
    ///   `zmq`  — ZMQ dispatcher (default, same as no inproc)
    ///   `mpmc` — crossbeam bounded ring shared across all replica pairs
    ///   `spsc` — FastFlow-style N×M SPSC mesh (one ring per prod/cons pair)
    edge_impl: Option<String>,
    /// Slot capacity of each shared MPMC ring. Default 1024. Env override:
    /// `EPICO_EDGE_CAP`.
    edge_cap: Option<usize>,
    /// Slot capacity of each individual SPSC ring in the mesh. Only used when
    /// `edge_impl: spsc`. Default 256. Env override: EPICO_SPSC_RING_CAP.
    spsc_ring_cap: Option<usize>,
}

// ---------------------------------------------------------------------------
// Public entry point: load a pipeline.yaml and produce PipelineSpec.
// ---------------------------------------------------------------------------

pub fn load(path: &Path) -> Result<PipelineSpec> {
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("reading pipeline file {:?}", path))?;
    let yaml_dir = path.parent().unwrap_or_else(|| Path::new("."));
    let raw: NewFormat = serde_yaml::from_str(&text)
        .with_context(|| format!("parsing {:?} as pipeline.yaml", path))?;
    from_new_format(raw, yaml_dir)
}

/// Validate the effective configuration after defaults have been applied.
/// This is public within the CLI so code generation can defensively recheck a
/// programmatically constructed `PipelineSpec` before it writes any files.
pub fn validate_effective(spec: &PipelineSpec) -> Result<()> {
    use std::collections::HashSet;

    if spec.stages.is_empty() {
        bail!("pipeline has no stages");
    }

    let mut stage_names = HashSet::new();
    for stage in &spec.stages {
        if stage.name.trim().is_empty() {
            bail!("stage name must not be empty");
        }
        if !stage_names.insert(stage.name.as_str()) {
            bail!("duplicate stage name {:?}", stage.name);
        }

        let s = &stage.scaling;
        if s.max_replicas == 0 {
            bail!(
                "stage {:?}: scaling.max must be greater than zero (use min: 0 with a positive max for scale-to-zero)",
                stage.name
            );
        }
        if s.min_replicas > s.max_replicas {
            bail!(
                "stage {:?}: scaling.min ({}) exceeds scaling.max ({})",
                stage.name,
                s.min_replicas,
                s.max_replicas
            );
        }
        validate_finite_nonnegative(&stage.name, "queue_up", s.queue_up)?;
        validate_finite_nonnegative(&stage.name, "queue_down", s.queue_down)?;
        if s.queue_down > s.queue_up {
            bail!(
                "stage {:?}: scaling.queue_down ({}) exceeds queue_up ({})",
                stage.name,
                s.queue_down,
                s.queue_up
            );
        }
        validate_finite_nonnegative(&stage.name, "cooldown_up_s", s.cooldown_up_s)?;
        validate_finite_nonnegative(&stage.name, "cooldown_down_s", s.cooldown_down_s)?;
        if !s.p99_ms.is_finite() || s.p99_ms <= 0.0 {
            bail!(
                "stage {:?}: scaling.p99_ms must be finite and greater than zero, got {}",
                stage.name,
                s.p99_ms
            );
        }
    }

    let mut node_names = HashSet::new();
    for node in &spec.nodes {
        if node.name.trim().is_empty() {
            bail!("node name must not be empty");
        }
        if !node_names.insert(node.name.as_str()) {
            bail!("duplicate node name {:?}", node.name);
        }
    }
    if !node_names.contains(spec.this_host.as_str()) {
        bail!(
            "deploy.this_host {:?} does not match any declared node",
            spec.this_host
        );
    }
    for stage in &spec.stages {
        if !node_names.contains(stage.placement.as_str()) {
            bail!(
                "stage {:?}: placement {:?} does not match any declared node",
                stage.name,
                stage.placement
            );
        }
    }
    if let Some(source) = &spec.source_node {
        if !node_names.contains(source.placement.as_str()) {
            bail!(
                "source placement {:?} does not match any declared node",
                source.placement
            );
        }
    }
    if let Some(sink) = &spec.sink_node {
        if !node_names.contains(sink.placement.as_str()) {
            bail!(
                "sink placement {:?} does not match any declared node",
                sink.placement
            );
        }
    }

    for (from, to) in &spec.edges {
        if !stage_names.contains(from.as_str()) {
            bail!("edge source {:?} is not a declared stage", from);
        }
        if !stage_names.contains(to.as_str()) {
            bail!("edge target {:?} is not a declared stage", to);
        }
    }

    match spec.event_format.as_str() {
        "json" | "binary" | "epico-binary" => {}
        other => bail!("deploy.event_format {:?} is invalid; expected `json` or `binary`", other),
    }
    match spec.source_format.as_str() {
        "json" | "binary" | "epico-binary" => {}
        other => bail!("deploy.source_format {:?} is invalid; expected `json` or `binary`", other),
    }
    match spec.ingress_mode.as_str() {
        "socket" | "inprocess" | "inproc" => {}
        other => bail!("deploy.ingress_mode {:?} is invalid; expected `socket` or `inprocess`", other),
    }
    match spec.edge_impl.as_str() {
        "zmq" | "mpmc" | "spsc" => {}
        other => bail!("deploy.edge_impl {:?} is invalid; expected `zmq`, `mpmc`, or `spsc`", other),
    }
    if spec.edge_impl == "zmq" && spec.stages.iter().any(|s| s.state.is_some()) {
        bail!("stateful stages require in-process edges (`edge_impl: mpmc` or `spsc`); `zmq` is not supported");
    }

    for (type_name, typedef) in &spec.types {
        if type_name.trim().is_empty() {
            bail!("type name must not be empty");
        }
        for (field_name, field_type) in &typedef.fields {
            if field_name.trim().is_empty() {
                bail!("type {:?} has an empty field name", type_name);
            }
            let base = field_type.strip_suffix('?').unwrap_or(field_type);
            if !matches!(
                base,
                "string" | "str" | "f64" | "float" | "double" |
                "f32" | "float32" | "u64" | "uint64" |
                "u32" | "uint32" | "uint" | "s64" | "int64" | "int" |
                "s32" | "int32" | "bool" | "boolean"
            ) {
                bail!(
                    "type {:?} field {:?}: unsupported scalar type {:?}; supported types are string, f64, f32, u64, u32, s64, s32 and bool, optionally suffixed with `?`",
                    type_name,
                    field_name,
                    field_type
                );
            }
        }
    }
    if !spec.types.is_empty() {
        for stage in &spec.stages {
            if !spec.types.contains_key(&stage.input_type) {
                bail!(
                    "stage {:?} input type {:?} is not declared in `types:`",
                    stage.name,
                    stage.input_type
                );
            }
            if !spec.types.contains_key(&stage.output_type) {
                bail!(
                    "stage {:?} output type {:?} is not declared in `types:`",
                    stage.name,
                    stage.output_type
                );
            }
        }
    }

    if spec.credit_window == 0 {
        bail!("deploy.credit_window must be greater than zero");
    }
    if spec.batch_events == 0 {
        bail!("deploy.batch_events must be greater than zero");
    }
    if spec.edge_cap == 0 {
        bail!("deploy.edge_cap must be greater than zero");
    }
    if spec.spsc_ring_cap == 0 {
        bail!("deploy.spsc_ring_cap must be greater than zero");
    }
    if spec.source_threads == Some(0) {
        bail!("deploy.source_threads must be greater than zero when set");
    }
    validate_bounded_positive_u64("deploy.init_budget_ms", spec.init_budget_ms, 3_600_000)?;
    validate_bounded_positive_u64("deploy.event_budget_ms", spec.event_budget_ms, 3_600_000)?;
    validate_bounded_positive_u64("deploy.epoch_tick_ms", spec.epoch_tick_ms, 100)?;

    let required_ports = spec
        .stages
        .len()
        .checked_mul(3)
        .and_then(|n| n.checked_sub(1))
        .ok_or_else(|| anyhow!("pipeline has too many stages to allocate dispatcher ports"))?;
    if required_ports > (u16::MAX - spec.port_base) as usize {
        bail!(
            "deploy.port_base {} leaves too few ports for {} stage dispatcher(s)",
            spec.port_base,
            spec.stages.len()
        );
    }

    for morph in &spec.morphs {
        if !morph.at_s.is_finite() || morph.at_s < 0.0 {
            bail!("morph time must be finite and nonnegative, got {}", morph.at_s);
        }
    }

    if let Some(controller) = &spec.controller {
        epico_engine::spec::validate_controller_spec(
            controller,
            !spec.morphs.is_empty(),
            !spec.fusible.is_empty(),
        )?;
    }

    if let Some(i) = &spec.intents {
        let min_total: usize = spec.stages.iter().map(|s| s.scaling.min_replicas).sum();
        epico_engine::spec::validate_intents_spec(i, min_total)?;
    }

    Ok(())
}

fn validate_finite_nonnegative(stage: &str, field: &str, value: f64) -> Result<()> {
    if !value.is_finite() || value < 0.0 {
        bail!(
            "stage {:?}: scaling.{} must be finite and nonnegative, got {}",
            stage,
            field,
            value
        );
    }
    Ok(())
}

fn validate_bounded_positive_u64(name: &str, value: u64, maximum: u64) -> Result<()> {
    if value == 0 {
        bail!("{name} must be greater than zero");
    }
    if value > maximum {
        bail!("{name} must not exceed {maximum}, got {value}");
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Format conversions.
// ---------------------------------------------------------------------------

fn from_new_format(raw: NewFormat, yaml_dir: &Path) -> Result<PipelineSpec> {
    if raw.stages.is_empty() {
        bail!("pipeline has no stages");
    }

    // Resolve nodes. If the YAML omits the `nodes:` block, synthesize
    // one implicit "local" node so downstream code never has to deal
    // with an empty list. Parse the declared host for old-format
    // compatibility, though it's only used for TCP endpoints.
    let nodes: Vec<NodeSpec> = if raw.nodes.is_empty() {
        vec![NodeSpec {
            name: "local".to_string(),
            host: raw
                .deploy
                .host
                .clone()
                .unwrap_or_else(|| "127.0.0.1".to_string()),
            force_tcp: false,
        }]
    } else {
        raw.nodes
            .into_iter()
            .map(|n| NodeSpec {
                name: n.name,
                host: n.host,
                force_tcp: n.force_tcp,
            })
            .collect()
    };

    let default_placement = nodes[0].name.clone();
    let node_names: std::collections::HashSet<&str> =
        nodes.iter().map(|n| n.name.as_str()).collect();

    let stages: Result<Vec<StageSpec>> = raw
        .stages
        .into_iter()
        .map(|s| {
            // Resolve source or prebuilt wasm, resolve path relative to yaml file.
            let source = match (s.src.as_ref(), s.wasm.as_ref()) {
                (Some(_), Some(_)) => bail!(
                    "stage {} has both `src` and `wasm`; pick one",
                    s.name
                ),
                (Some(src), None) => {
                    let abs = yaml_dir.join(src);
                    if !abs.exists() {
                        bail!(
                            "stage {}: src file not found: {:?}",
                            s.name,
                            abs
                        );
                    }
                    StageSource::RustFile(abs)
                }
                (None, Some(w)) => {
                    let abs = yaml_dir.join(w);
                    StageSource::PrebuiltWasm(abs)
                }
                (None, None) => bail!(
                    "stage {} has neither `src` nor `wasm`; one is required",
                    s.name
                ),
            };

            let defaults = ScalingSpec::default();
            let scaling = ScalingSpec {
                min_replicas: s.scaling.min.unwrap_or(defaults.min_replicas),
                max_replicas: s.scaling.max.unwrap_or(defaults.max_replicas),
                queue_up: s.scaling.queue_up.unwrap_or(defaults.queue_up),
                queue_down: s.scaling.queue_down.unwrap_or(defaults.queue_down),
                cooldown_up_s: s.scaling.cooldown_up_s.unwrap_or(defaults.cooldown_up_s),
                cooldown_down_s: s.scaling.cooldown_down_s.unwrap_or(defaults.cooldown_down_s),
                p99_ms: s.scaling.p99_ms.unwrap_or(defaults.p99_ms),
            };

            // Resolve placement. Explicit values must reference a
            // declared node; missing values fall back to the first
            // node so toy pipelines "just work" without ceremony.
            let placement = match s.placement {
                Some(p) => {
                    if !node_names.contains(p.as_str()) {
                        bail!(
                            "stage {}: placement {:?} does not match any declared node",
                            s.name,
                            p
                        );
                    }
                    p
                }
                None => default_placement.clone(),
            };

            if let Some(st) = &s.state {
                if st.key_field.trim().is_empty() {
                    bail!("stage {}: state.key_field must not be empty", s.name);
                }
                if st.shards == 0 {
                    bail!("stage {}: state.shards must be greater than zero", s.name);
                }
                if st.shards < scaling.max_replicas {
                    bail!(
                        "stage {}: state.shards ({}) must be >= scaling.max ({})",
                        s.name,
                        st.shards,
                        scaling.max_replicas
                    );
                }
                if st.max_keys == 0 || st.max_bytes == 0 || st.max_entry_bytes == 0 {
                    bail!(
                        "stage {}: state max_keys, max_bytes, and max_entry_bytes must be > 0",
                        s.name
                    );
                }
            }

            Ok(StageSpec {
                name: s.name,
                input_type: s.input_type,
                output_type: s.output_type,
                source,
                scaling,
                placement,
                deps: s.deps,
                state: s.state,
            })
        })
        .collect();
    let stages = stages?;

    // Parse edges. Format is "a -> b", whitespace-flexible.
    let edges: Result<Vec<(String, String)>> = raw
        .edges
        .iter()
        .map(|e| parse_arrow(e))
        .collect();
    let mut edges = edges?;

    // If no edges declared, imply linear topology from stage order.
    if edges.is_empty() {
        for pair in stages.windows(2) {
            edges.push((pair[0].name.clone(), pair[1].name.clone()));
        }
    }

    // Validate edges reference known stages.
    let known: std::collections::HashSet<&str> =
        stages.iter().map(|s| s.name.as_str()).collect();
    for (from, to) in &edges {
        if !known.contains(from.as_str()) {
            bail!("edge source {:?} is not a declared stage", from);
        }
        if !known.contains(to.as_str()) {
            bail!("edge target {:?} is not a declared stage", to);
        }
    }

    // Validate edge type compatibility: for every edge A -> B, the
    // declared output type of A must equal the declared input type of B.
    // If the YAML provides a `types:` block, both endpoints' types must
    // be entries in it. When no `types:` is declared we skip the
    // existence check so YAMLs that rely on the default "event" type
    // keep working unchanged.
    //
    // This is a purely syntactic (string-name) check. Structural
    // verification of the wasm components' actual WIT signatures still
    // happens later, at agent startup, in master/pipeline_validator.rs.
    // Running this check here just moves the common class of mismatch
    // to parse time — before any cargo build has been kicked off.
    let stage_by_name: std::collections::HashMap<&str, &StageSpec> =
        stages.iter().map(|s| (s.name.as_str(), s)).collect();
    let types_declared = !raw.types.is_empty();
    for (from, to) in &edges {
        // Unwraps are safe: the loop above already bailed on unknown names.
        let a = stage_by_name.get(from.as_str()).unwrap();
        let b = stage_by_name.get(to.as_str()).unwrap();

        if a.output_type != b.input_type {
            bail!(
                "edge {} -> {} type mismatch: '{}' produces `{}`, but '{}' consumes `{}`",
                from, to, from, a.output_type, to, b.input_type
            );
        }

        if types_declared {
            if !raw.types.contains_key(&a.output_type) {
                bail!(
                    "stage '{}' declares out: '{}', but no such type in `types:`",
                    a.name, a.output_type
                );
            }
            if !raw.types.contains_key(&b.input_type) {
                bail!(
                    "stage '{}' declares in: '{}', but no such type in `types:`",
                    b.name, b.input_type
                );
            }
        }
    }

    // ── Fusible pairs ─────────────────────────────────────────────────────
    // Fusion is edge contraction on the DAG, so a pair is only fusible on a
    // linear chain segment: contracting across a fan-out or a fan-in would
    // change semantics (broadcast copies, merge ordering). Rejecting an
    // impossible declaration HERE — before any cargo build is kicked off, with
    // a named reason — is the point; the alternative is discovering it during a
    // benchmark run when the actuator refuses the morph.
    let mut fusible: Vec<(String, String)> = Vec::new();
    for spec in &raw.fusible {
        let (a, b) = parse_arrow(spec)
            .with_context(|| format!("bad fusible spec {spec:?}"))?;
        if !known.contains(a.as_str()) || !known.contains(b.as_str()) {
            bail!("fusible {a} -> {b} names a stage that is not declared");
        }
        if !edges.iter().any(|(f, t)| *f == a && *t == b) {
            bail!("fusible {a} -> {b} is not an edge of this pipeline");
        }
        let out_deg = edges.iter().filter(|(f, _)| *f == a).count();
        let in_deg  = edges.iter().filter(|(_, t)| *t == b).count();
        if out_deg != 1 {
            bail!("fusible {a} -> {b}: out-degree({a}) = {out_deg}, not 1 — \
                   contracting across a fan-out would change semantics");
        }
        if in_deg != 1 {
            bail!("fusible {a} -> {b}: in-degree({b}) = {in_deg}, not 1 — \
                   contracting across a fan-in would change semantics");
        }
        let sa = stage_by_name[a.as_str()];
        let sb = stage_by_name[b.as_str()];
        let fused_max = sa.scaling.max_replicas + sb.scaling.max_replicas;
        match (&sa.state, &sb.state) {
            (Some(sta), Some(stb)) => {
                if sta.key_field != stb.key_field || sta.shards != stb.shards {
                    bail!(
                        "fusible {a} -> {b}: stateful halves must share key_field and shards \
                         ({}:{} vs {}:{})",
                        sta.key_field, sta.shards, stb.key_field, stb.shards
                    );
                }
                if sta.shards < fused_max {
                    bail!(
                        "fusible {a} -> {b}: state.shards ({}) must be >= fused max ({fused_max})",
                        sta.shards
                    );
                }
            }
            (Some(st), None) | (None, Some(st)) => {
                if st.shards < fused_max {
                    bail!(
                        "fusible {a} -> {b}: state.shards ({}) must be >= fused max ({fused_max})",
                        st.shards
                    );
                }
            }
            (None, None) => {}
        }
        fusible.push((a, b));
    }

    // ── Morph schedule ────────────────────────────────────────────────────
    let mut morphs: Vec<MorphEntry> = Vec::new();
    for m in &raw.morphs {
        let action = match (&m.fuse, &m.split, &m.identity) {
            (Some(spec), None, None) => {
                let (a, b) = parse_arrow(spec)
                    .with_context(|| format!("bad morph fuse spec {spec:?}"))?;
                if !fusible.iter().any(|(x, y)| *x == a && *y == b) {
                    bail!("morph at {}s fuses {a} -> {b}, which is not declared \
                           under `fusible:` — index spaces are widened for \
                           declared pairs only, at boot", m.at_s);
                }
                MorphAction::Fuse(a, b)
            }
            (None, Some(name), None) => MorphAction::Split(name.clone()),
            (None, None, Some(name)) => {
                if !known.contains(name.as_str()) {
                    bail!("morph at {}s redeploys unknown stage {name:?}", m.at_s);
                }
                MorphAction::Identity(name.clone())
            }
            _ => bail!(
                "morph at {}s needs exactly one of `fuse: a -> b`, \
                 `split: <stage>`, `identity: <stage>`", m.at_s
            ),
        };
        morphs.push(MorphEntry { at_s: m.at_s, action });
    }

    // ── Controller ────────────────────────────────────────────────────────
    // A scripted schedule and a cost-model controller are alternative
    // producers of the same requests on the same channel. Running both would
    // give a run whose morph history cannot be attributed to either, which
    // silently ruins the measurement rather than failing. Caught here, before
    // any cargo build is kicked off.
    let controller = raw.controller.clone();
    if let Some(c) = controller.as_ref() {
        if c.enabled && !morphs.is_empty() {
            bail!("`controller: {{ enabled: true }}` and a non-empty `morphs:` block are \
                   mutually exclusive: a scripted schedule places morphs at KNOWN instants \
                   so switch cost and break-even are measurable, which is exactly what a \
                   controller deciding for itself destroys. Keep one.");
        }
        if c.enabled && fusible.is_empty() {
            bail!("`controller: {{ enabled: true }}` with no `fusible:` pairs declared — \
                   the controller can only contract pre-declared edges (index spaces are \
                   widened at boot for those pairs only), so it would have nothing to \
                   propose.");
        }
    }

    // Resolve this_host: explicit field wins, otherwise default to the
    // first node. This means a single-host YAML with no `this_host:`
    // still works — everything gets placed on the one node, and that's
    // also where `this_host` points.
    let this_host = match raw.deploy.this_host {
        Some(h) => {
            if !node_names.contains(h.as_str()) {
                bail!(
                    "this_host {:?} does not match any declared node",
                    h
                );
            }
            h
        }
        None => default_placement,
    };

    // Ingress is the declared entry URI of the pipeline. It's required in the
    // new format — the first dispatcher binds here and the loadgen (or any
    // external producer) connects here. Omitting it would leave the entry
    // endpoint implicit, which is the ambiguity we're moving away from.
    // An in-process source node (`src: ./x.rs` or `kind: dataset`) generates
    // events directly onto an internal ring, so there is no external ingress
    // URI to bind unless explicitly declared.
    let has_inproc_source = raw
        .source
        .as_ref()
        .map(|s| s.src.is_some() || s.kind.as_deref() == Some("dataset"))
        .unwrap_or(false);
    let ingress = match raw.deploy.ingress.clone() {
        Some(uri) => uri,
        None if has_inproc_source => "inproc://source".to_string(),
        None => {
            return Err(anyhow!(
                "deploy.ingress: is required. Declare the pipeline entry URI \
                 explicitly, e.g.\n  \
                 deploy:\n    \
                   ingress:   tcp://localhost:9100   # or ipc:///tmp/my-pipeline-push\n    \
                   collector: tcp://localhost:9999"
            ));
        }
    };

    // Identify entry stage's declared input fields (used to type `kind: dataset` columns).
    let entry_input_fields: Vec<epico_engine::spec::DatasetFieldSpec> = stages
        .iter()
        .find(|st| !edges.iter().any(|(_, to)| to == &st.name))
        .and_then(|entry| raw.types.get(&entry.input_type))
        .map(|tdef| {
            tdef.fields
                .iter()
                .map(|(fname, fty)| epico_engine::spec::DatasetFieldSpec {
                    name: fname.clone(),
                    ty: fty.clone(),
                })
                .collect()
        })
        .unwrap_or_default();

    // Source can be:
    //   1) `src: ./x.rs`    — user-compiled native Rust `EventSource`
    //   2) `kind: dataset`  — built-in native Rust dataset ring node
    //   3) `kind: loadgen`  — external `epico-loadgen` producer process
    let (loadgen_source, source_node, dataset_source) = match raw.source {
        Some(s) => {
            if let Some(src_rel) = s.src {
                let abs = yaml_dir.join(&src_rel);
                if !abs.exists() {
                    bail!("source: src file not found: {:?}", abs);
                }
                let placement = s.placement.unwrap_or_else(|| this_host.clone());
                (None, Some(BoundaryNode { placement, src: abs }), None)
            } else if let Some(kind) = s.kind {
                let mut params = s.params;
                for key in ["trace_file", "payload_file"] {
                    if let Some(serde_yaml::Value::String(rel)) = params.get(key).cloned() {
                        let p = Path::new(&rel);
                        let abs = if p.is_absolute() {
                            p.to_path_buf()
                        } else {
                            yaml_dir.join(p)
                        };
                        if !abs.is_file() {
                            bail!("source.{key} file not found: {:?}", abs);
                        }
                        params.insert(
                            key.to_string(),
                            serde_yaml::Value::String(abs.display().to_string()),
                        );
                    }
                }
                if kind == "dataset" {
                    if let Some(ref pl) = s.placement {
                        if !node_names.contains(pl.as_str()) {
                            bail!("source placement {:?} does not match any declared node", pl);
                        }
                    }
                    let payload_file = params
                        .get("payload_file")
                        .and_then(|v| v.as_str())
                        .map(str::to_string)
                        .ok_or_else(|| anyhow!("source (kind: dataset) requires `payload_file`"))?;
                    let trace_file = params
                        .get("trace_file")
                        .and_then(|v| v.as_str())
                        .map(str::to_string);
                    let rate = params.get("rate").and_then(|v| v.as_u64());
                    let duration_s = params
                        .get("duration")
                        .or_else(|| params.get("duration_s"))
                        .and_then(|v| v.as_f64());
                    let count = params.get("count").and_then(|v| v.as_u64());
                    let default_pace = if trace_file.is_some() {
                        "trace"
                    } else if rate.is_some() {
                        "steady"
                    } else {
                        "max"
                    };
                    let pace = params
                        .get("pace")
                        .or_else(|| params.get("profile"))
                        .and_then(|v| v.as_str())
                        .unwrap_or(default_pace)
                        .to_ascii_lowercase();
                    if !matches!(pace.as_str(), "trace" | "steady" | "max") {
                        bail!(
                            "source.pace {:?} is invalid for kind: dataset; expected `trace`, `steady`, or `max`",
                            pace
                        );
                    }
                    if pace == "trace" && trace_file.is_none() {
                        bail!("source (kind: dataset, pace: trace) requires `trace_file`");
                    }
                    let drop_policy = params
                        .get("drop_policy")
                        .and_then(|v| v.as_str())
                        .unwrap_or("backpressure")
                        .to_ascii_lowercase();
                    if !matches!(drop_policy.as_str(), "backpressure" | "shed" | "drain_trace") {
                        bail!(
                            "source.drop_policy {:?} is invalid; expected `backpressure`, `shed`, or `drain_trace`",
                            drop_policy
                        );
                    }
                    let key_field = params
                        .get("key_field")
                        .and_then(|v| v.as_str())
                        .map(str::to_string);
                    let ds = epico_engine::spec::DatasetSourceSpec {
                        payload_file,
                        trace_file,
                        pace,
                        rate,
                        duration_s,
                        count,
                        drop_policy,
                        key_field,
                        fields: entry_input_fields,
                    };
                    (None, None, Some(ds))
                } else {
                    (Some(SourceSpec { kind, params }), None, None)
                }
            } else {
                bail!("source: needs `kind: dataset`, `kind: loadgen`, or `src: ./file.rs`");
            }
        }
        None => (None, None, None),
    };
    let sink_node = match raw.sink {
        Some(b) => {
            let abs = yaml_dir.join(&b.src);
            if !abs.exists() {
                bail!("sink: src file not found: {:?}", abs);
            }
            let placement = b.placement.unwrap_or_else(|| this_host.clone());
            Some(BoundaryNode { placement, src: abs })
        }
        None => None,
    };

    let event_format = raw.deploy.event_format.unwrap_or_else(|| "binary".to_string());
    match event_format.as_str() {
        "json" | "binary" | "epico-binary" => {}
        other => bail!("deploy.event_format {:?} is invalid; expected `json` or `binary`", other),
    }

    let source_format = raw.deploy.source_format.unwrap_or_else(|| "binary".to_string());
    match source_format.as_str() {
        "json" | "binary" | "epico-binary" => {}
        other => bail!("deploy.source_format {:?} is invalid; expected `json` or `binary`", other),
    }

    let ingress_mode = raw.deploy.ingress_mode.unwrap_or_else(|| "socket".to_string());
    match ingress_mode.as_str() {
        "socket" | "inprocess" | "inproc" => {}
        other => bail!("deploy.ingress_mode {:?} is invalid; expected `socket` or `inprocess`", other),
    }

    let edge_impl = raw.deploy.edge_impl.unwrap_or_else(|| {
        if has_inproc_source {
            "spsc".to_string()
        } else {
            "zmq".to_string()
        }
    });
    match edge_impl.as_str() {
        "zmq" | "mpmc" | "spsc" => {}
        other => bail!("deploy.edge_impl {:?} is invalid; expected `zmq`, `mpmc`, or `spsc`", other),
    }

    let spec = PipelineSpec {
        package: raw.package,
        nodes,
        this_host,
        stages,
        edges,
        ingress,
        collector: raw
            .deploy
            .collector
            .unwrap_or_else(|| "tcp://localhost:9999".to_string()),
        port_base: raw.deploy.port_base.unwrap_or(9000),
        types: raw.types,
        source: loadgen_source,
        source_node,
        dataset_source,
        sink_node,
        resource_sample_interval_ms: raw.deploy.resource_sample_interval_ms.unwrap_or(1000),
        init_budget_ms: raw.deploy.init_budget_ms.unwrap_or(5_000),
        event_budget_ms: raw.deploy.event_budget_ms.unwrap_or(1_000),
        epoch_tick_ms: raw.deploy.epoch_tick_ms.unwrap_or(4),
        credit_window: raw.deploy.credit_window.unwrap_or(1),
        batch_events: raw.deploy.batch_events.unwrap_or(1),
        event_format,
        source_format,
        ingress_mode,
        source_threads: raw.deploy.source_threads,
        edge_impl,
        edge_cap: raw.deploy.edge_cap.unwrap_or(1024),
        spsc_ring_cap: raw.deploy.spsc_ring_cap.unwrap_or(256),
        fusible,
        morphs,
        controller,
        intents: raw.intents.clone(),
    };
    validate_effective(&spec)?;
    Ok(spec)
}

/// Parse an `a -> b` spec, whitespace-flexible. Shared by `edges:` and
/// `fusible:` so the two blocks can never drift in syntax.
fn parse_arrow(spec: &str) -> Result<(String, String)> {
    let parts: Vec<&str> = spec.split("->").map(str::trim).collect();
    if parts.len() != 2 || parts[0].is_empty() || parts[1].is_empty() {
        bail!("bad spec {:?}; expected 'from -> to'", spec);
    }
    Ok((parts[0].to_string(), parts[1].to_string()))
}
