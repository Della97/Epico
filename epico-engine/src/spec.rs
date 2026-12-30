//! Shared runtime topology & configuration schema (`runtime.yaml`) used by
//! both `epico-cli` (serializer) and `epico-core/master` (deserializer).
//!
//! Having a single source of truth eliminates the ~400-line struct and
//! validation duplication that previously drifted between CLI and master.

use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

pub const MAX_GUEST_BUDGET_MS: u64 = 3_600_000;
pub const MAX_EPOCH_TICK_MS: u64 = 100;

pub fn default_placement() -> String {
    "local".to_string()
}
pub fn default_credit_window() -> u32 {
    1
}
pub fn default_batch_events() -> usize {
    1
}
pub fn default_source_format() -> String {
    "binary".to_string()
}
pub fn default_event_format() -> String {
    "binary".to_string()
}
pub fn default_ingress_mode() -> String {
    "socket".to_string()
}
pub fn default_edge_impl() -> String {
    "zmq".to_string()
}
pub fn default_edge_cap() -> usize {
    1024
}
pub fn default_spsc_ring_cap() -> usize {
    256
}
pub fn default_resource_sample_interval_ms() -> u64 {
    1000
}
pub fn default_init_budget_ms() -> u64 {
    5_000
}
pub fn default_event_budget_ms() -> u64 {
    1_000
}
pub fn default_epoch_tick_ms() -> u64 {
    4
}
pub fn default_compile_mode() -> String {
    "startup".to_string()
}
pub fn default_dataset_pace() -> String {
    "trace".to_string()
}
pub fn default_dataset_drop_policy() -> String {
    "backpressure".to_string()
}
pub fn default_state_shards() -> usize {
    64
}
pub fn default_max_state_keys() -> usize {
    100_000
}
pub fn default_max_state_bytes() -> usize {
    64 * 1024 * 1024
}
pub fn default_max_entry_bytes() -> usize {
    64 * 1024
}

/// Canonical physical name for fusing `a -> b`. Shared by CLI codegen,
/// composition, and runtime morphing.
pub fn fused_stage_name(a: &str, b: &str) -> String {
    format!("{a}_{b}")
}

/// Canonical same-host IPC endpoint URI for a dispatcher.
pub fn ipc_endpoint(dispatcher_name: &str, suffix: &str) -> String {
    format!("ipc:///tmp/epico-{dispatcher_name}-{suffix}")
}

/// Legacy fallback path for hand-written `runtime.yaml` without explicit `wasm:`.
pub fn default_wasm_path(stage_name: &str) -> String {
    let function_name = stage_name.replace('-', "_");
    format!("./functions-rs/target/wasm32-wasip2/release/{function_name}.wasm")
}

// ---------------------------------------------------------------------------
// Per-stage scaling / SLO knobs
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StageSlo {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p99_ms: Option<f64>,
    pub max_replicas: usize,
    pub min_replicas: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_up: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_down: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replica_capacity_eps: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cooldown_up_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cooldown_down_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub calm_window: Option<f64>,
}

// ---------------------------------------------------------------------------
// Pipeline stage & fusion metadata
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageStateSpec {
    /// Event field name used to extract the canonical partition key (e.g. `sensor_id`).
    pub key_field: String,
    /// Fixed number of logical virtual shards K (default 64; must satisfy K >= max_replicas).
    #[serde(default = "default_state_shards")]
    pub shards: usize,
    /// Maximum live keys across all shards of this logical stage.
    #[serde(default = "default_max_state_keys")]
    pub max_keys: usize,
    /// Maximum total state bytes across all shards of this logical stage.
    #[serde(default = "default_max_state_bytes")]
    pub max_bytes: usize,
    /// Maximum byte size of a single key's state entry.
    #[serde(default = "default_max_entry_bytes")]
    pub max_entry_bytes: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FusedHalf {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wasm: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<StageStateSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FusedComponent {
    pub a: String,
    pub b: String,
    pub wasm: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PipelineStage {
    pub name: String,
    pub input: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub outputs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wasm: Option<String>,
    pub slo: StageSlo,
    #[serde(default = "default_placement")]
    pub placement: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fused_from: Vec<FusedHalf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub composed_wasm: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<StageStateSpec>,
}

impl PipelineStage {
    pub fn halves(&self) -> Vec<(String, String)> {
        if self.fused_from.is_empty() {
            let wasm = self
                .wasm
                .clone()
                .unwrap_or_else(|| default_wasm_path(&self.name));
            return vec![(self.name.clone(), wasm)];
        }
        self.fused_from
            .iter()
            .map(|h| {
                let wasm = h
                    .wasm
                    .clone()
                    .unwrap_or_else(|| default_wasm_path(&h.name));
                (h.name.clone(), wasm)
            })
            .collect()
    }

    pub fn is_fused(&self) -> bool {
        self.fused_from.len() > 1
    }

    /// Effective partition spec for this physical stage: its own `state` or,
    /// for a fused stage, the first stateful half's spec (co-partitioned).
    pub fn effective_state(&self) -> Option<&StageStateSpec> {
        self.state
            .as_ref()
            .or_else(|| self.fused_from.iter().find_map(|h| h.state.as_ref()))
    }

    pub fn is_stateful(&self) -> bool {
        self.effective_state().is_some()
    }

    /// The logical name of the last half in this physical stage (equals `name`
    /// for ordinary stages, and `b` for fused stage `a_b`). Used to stamp EOS
    /// markers so `TerminalEosQuorum` recognizes fused terminal stages.
    pub fn terminal_logical_name(&self) -> &str {
        self.fused_from
            .last()
            .map(|h| h.name.as_str())
            .unwrap_or(self.name.as_str())
    }

    pub fn components(&self) -> Vec<(String, String)> {
        match (&self.composed_wasm, self.is_fused()) {
            (Some(wasm), true) => vec![(self.name.clone(), wasm.clone())],
            _ => self.halves(),
        }
    }

    pub fn instance_slots(&self) -> usize {
        match (&self.composed_wasm, self.is_fused()) {
            (Some(_), true) => self.fused_from.len() + 1,
            _ => self.halves().len(),
        }
    }
}

pub fn stage_owned_by(stage: &PipelineStage, this_host: &str) -> bool {
    stage.placement == this_host
}

// ---------------------------------------------------------------------------
// Dispatchers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DispatcherConfig {
    pub name: String,
    pub ctrl_port: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub push_port: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull_port: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub push_uri: Option<String>,
    #[serde(default = "default_credit_window")]
    pub credit_window: u32,
    #[serde(default = "default_batch_events")]
    pub batch_events: usize,
    #[serde(default = "default_placement")]
    pub placement: String,
}

// ---------------------------------------------------------------------------
// Edges, intents, controller, morphs
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EdgeSpec {
    pub from: String,
    pub to: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct IntentsSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latency: Option<LatencyIntent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub throughput: Option<ThroughputIntent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget: Option<BudgetIntent>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub priority: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_s: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LatencyIntent {
    pub p99_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ThroughputIntent {
    pub min_eps: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BudgetIntent {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_instances: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cores: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ControllerSpec {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub period_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alpha: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cooldown_fuse_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cooldown_split_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub significance_floor_us: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_s: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_rate_eps: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MorphSpec {
    pub at_s: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fuse: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub split: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatasetFieldSpec {
    pub name: String,
    pub ty: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatasetSourceSpec {
    pub payload_file: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_file: Option<String>,
    #[serde(default = "default_dataset_pace")]
    pub pace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub count: Option<u64>,
    #[serde(default = "default_dataset_drop_policy")]
    pub drop_policy: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_field: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fields: Vec<DatasetFieldSpec>,
}

// ---------------------------------------------------------------------------
// Top-level runtime.yaml config
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeEndpointSpec {
    pub name: String,
    pub host: String,
    #[serde(default)]
    pub force_tcp: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeConfig {
    pub pipeline: Vec<PipelineStage>,
    pub dispatchers: Vec<DispatcherConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nodes: Vec<NodeEndpointSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub edges: Vec<EdgeSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ingress: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collector: Option<String>,
    #[serde(default = "default_placement")]
    pub this_host: String,
    #[serde(default = "default_resource_sample_interval_ms")]
    pub resource_sample_interval_ms: u64,
    #[serde(default = "default_init_budget_ms")]
    pub init_budget_ms: u64,
    #[serde(default = "default_event_budget_ms")]
    pub event_budget_ms: u64,
    #[serde(default = "default_epoch_tick_ms")]
    pub epoch_tick_ms: u64,
    #[serde(default = "default_compile_mode")]
    pub compile_mode: String,
    #[serde(default = "default_event_format")]
    pub event_format: String,
    #[serde(default = "default_source_format")]
    pub source_format: String,
    #[serde(default = "default_ingress_mode")]
    pub ingress_mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_threads: Option<usize>,
    #[serde(default = "default_edge_impl")]
    pub edge_impl: String,
    #[serde(default = "default_edge_cap")]
    pub edge_cap: usize,
    #[serde(default = "default_spsc_ring_cap")]
    pub spsc_ring_cap: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fusible: Vec<Vec<String>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fused_components: Vec<FusedComponent>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub morphs: Vec<MorphSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub controller: Option<ControllerSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intents: Option<IntentsSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dataset_source: Option<DatasetSourceSpec>,
}

// ---------------------------------------------------------------------------
// Shared validation helpers
// ---------------------------------------------------------------------------

pub fn validate_bounded_positive_u64(name: &str, value: u64, maximum: u64) -> Result<()> {
    if value == 0 {
        bail!("{name} must be greater than zero");
    }
    if value > maximum {
        bail!("{name} must not exceed {maximum}, got {value}");
    }
    Ok(())
}

pub fn validate_optional_nonnegative(stage: &str, field: &str, value: Option<f64>) -> Result<()> {
    if let Some(value) = value {
        if !value.is_finite() || value < 0.0 {
            bail!("stage {stage:?}: {field} must be finite and nonnegative, got {value}");
        }
    }
    Ok(())
}

pub fn validate_controller_spec(
    controller: &ControllerSpec,
    has_morphs: bool,
    has_fusible: bool,
) -> Result<()> {
    for (name, value) in [
        ("period_s", controller.period_s),
        ("alpha", controller.alpha),
        ("cooldown_fuse_s", controller.cooldown_fuse_s),
        ("cooldown_split_s", controller.cooldown_split_s),
        ("significance_floor_us", controller.significance_floor_us),
        ("min_rate_eps", controller.min_rate_eps),
    ] {
        if let Some(value) = value {
            if !value.is_finite() || value < 0.0 {
                bail!("controller.{name} must be finite and nonnegative, got {value}");
            }
        }
    }
    if controller.window_s == Some(0) {
        bail!("controller.window_s must be greater than zero when set");
    }
    if controller.enabled && has_morphs {
        bail!("an enabled controller and scheduled morphs are mutually exclusive");
    }
    if controller.enabled && !has_fusible {
        bail!("an enabled controller requires at least one fusible pair");
    }
    Ok(())
}

pub fn validate_intents_spec(intents: &IntentsSpec, total_min_replicas: usize) -> Result<()> {
    if let Some(l) = &intents.latency {
        if !l.p99_ms.is_finite() || l.p99_ms <= 0.0 {
            bail!("intents.latency.p99_ms must be finite and > 0, got {}", l.p99_ms);
        }
    }
    if let Some(t) = &intents.throughput {
        if !t.min_eps.is_finite() || t.min_eps <= 0.0 {
            bail!(
                "intents.throughput.min_eps must be finite and > 0, got {}",
                t.min_eps
            );
        }
    }
    if let Some(b) = &intents.budget {
        if let Some(mi) = b.max_instances {
            if mi == 0 {
                bail!("intents.budget.max_instances must be > 0");
            }
            if mi < total_min_replicas {
                bail!(
                    "intents.budget.max_instances ({mi}) is below the sum of stage min_replicas ({total_min_replicas})"
                );
            }
        }
        if let Some(mc) = b.max_cores {
            if !mc.is_finite() || mc <= 0.0 {
                bail!("intents.budget.max_cores must be finite and > 0, got {mc}");
            }
        }
    }
    let mut seen_prio = HashSet::new();
    for p in &intents.priority {
        if p != "latency" && p != "throughput" {
            bail!("intents.priority entry {p:?} must be \"latency\" or \"throughput\"");
        }
        if !seen_prio.insert(p.as_str()) {
            bail!("duplicate intents.priority entry {p:?}");
        }
    }
    if intents.window_s == Some(0) {
        bail!("intents.window_s must be greater than zero when set");
    }
    Ok(())
}

impl RuntimeConfig {
    pub fn effective_diagnostics(&self) -> Vec<String> {
        let mut diagnostics = Vec::new();
        for stage in &self.pipeline {
            if stage.slo.min_replicas == 0 && stage.slo.max_replicas > 0 {
                diagnostics.push(format!(
                    "stage {:?}: scale-to-zero enabled; activation signal is input queue depth > 0",
                    stage.name,
                ));
            }
            for (knob, configured) in [
                ("p99_ms", stage.slo.p99_ms.is_some()),
                (
                    "replica_capacity_eps",
                    stage.slo.replica_capacity_eps.is_some(),
                ),
                ("calm_window", stage.slo.calm_window.is_some()),
            ] {
                if configured {
                    diagnostics.push(format!(
                        "stage {:?}: {knob} is informational/inactive; queue_up/queue_down drive the current queue-threshold regulator",
                        stage.name,
                    ));
                }
            }
        }
        diagnostics
    }

    pub fn validate_effective(&self) -> Result<()> {
        if self.pipeline.is_empty() {
            bail!("pipeline has no stages");
        }

        let mut stages = HashSet::new();
        let mut max_total = 0usize;
        let mut min_total = 0usize;
        for stage in &self.pipeline {
            if stage.name.trim().is_empty() {
                bail!("stage name must not be empty");
            }
            if !stages.insert(stage.name.as_str()) {
                bail!("duplicate stage name {:?}", stage.name);
            }
            if stage.slo.max_replicas == 0 {
                bail!(
                    "stage {:?}: max_replicas must be greater than zero (use min_replicas: 0 with a positive maximum for scale-to-zero)",
                    stage.name
                );
            }
            if stage.slo.min_replicas > stage.slo.max_replicas {
                bail!(
                    "stage {:?}: min_replicas ({}) exceeds max_replicas ({})",
                    stage.name,
                    stage.slo.min_replicas,
                    stage.slo.max_replicas
                );
            }
            max_total = max_total
                .checked_add(stage.slo.max_replicas)
                .ok_or_else(|| anyhow::anyhow!("sum of max_replicas overflows usize"))?;
            min_total = min_total.saturating_add(stage.slo.min_replicas);

            validate_optional_nonnegative(&stage.name, "queue_up", stage.slo.queue_up)?;
            validate_optional_nonnegative(&stage.name, "queue_down", stage.slo.queue_down)?;
            let queue_up = stage.slo.queue_up.unwrap_or(50.0);
            let queue_down = stage.slo.queue_down.unwrap_or(0.0);
            if queue_down > queue_up {
                bail!(
                    "stage {:?}: queue_down ({queue_down}) exceeds queue_up ({queue_up})",
                    stage.name
                );
            }
            validate_optional_nonnegative(
                &stage.name,
                "replica_capacity_eps",
                stage.slo.replica_capacity_eps,
            )?;
            validate_optional_nonnegative(&stage.name, "cooldown_up_s", stage.slo.cooldown_up_s)?;
            validate_optional_nonnegative(
                &stage.name,
                "cooldown_down_s",
                stage.slo.cooldown_down_s,
            )?;
            validate_optional_nonnegative(&stage.name, "calm_window", stage.slo.calm_window)?;
            if let Some(p99) = stage.slo.p99_ms {
                if !p99.is_finite() || p99 <= 0.0 {
                    bail!(
                        "stage {:?}: p99_ms must be finite and greater than zero, got {p99}",
                        stage.name
                    );
                }
            }
            if let Some(st) = &stage.state {
                if st.key_field.trim().is_empty() {
                    bail!("stage {:?}: state.key_field must not be empty", stage.name);
                }
                if st.shards == 0 {
                    bail!("stage {:?}: state.shards must be greater than zero", stage.name);
                }
                if st.shards < stage.slo.max_replicas {
                    bail!(
                        "stage {:?}: state.shards ({}) must be >= max_replicas ({})",
                        stage.name,
                        st.shards,
                        stage.slo.max_replicas
                    );
                }
                if st.max_keys == 0 || st.max_bytes == 0 || st.max_entry_bytes == 0 {
                    bail!(
                        "stage {:?}: state max_keys, max_bytes, and max_entry_bytes must be > 0",
                        stage.name
                    );
                }
            }
        }

        for edge in &self.edges {
            if !stages.contains(edge.from.as_str()) {
                bail!("edge source {:?} is not a declared stage", edge.from);
            }
            if !stages.contains(edge.to.as_str()) {
                bail!("edge target {:?} is not a declared stage", edge.to);
            }
        }
        if self.collector.as_deref().is_none_or(str::is_empty) {
            bail!("collector endpoint is missing or empty");
        }

        let mut dispatchers = HashSet::new();
        for dispatcher in &self.dispatchers {
            if dispatcher.name.trim().is_empty() {
                bail!("dispatcher name must not be empty");
            }
            if !dispatchers.insert(dispatcher.name.as_str()) {
                bail!("duplicate dispatcher name {:?}", dispatcher.name);
            }
            if dispatcher.credit_window == 0 {
                bail!(
                    "dispatcher {:?}: credit_window must be greater than zero",
                    dispatcher.name
                );
            }
            if dispatcher.batch_events == 0 {
                bail!(
                    "dispatcher {:?}: batch_events must be greater than zero",
                    dispatcher.name
                );
            }
        }

        match self.compile_mode.as_str() {
            "aot" | "jit" | "startup" => {}
            other => {
                bail!("compile_mode {other:?} is invalid; expected `aot`, `jit`, or `startup`")
            }
        }
        match self.event_format.as_str() {
            "json" | "binary" | "epico-binary" => {}
            other => bail!("event_format {other:?} is invalid; expected `json` or `binary`"),
        }
        match self.source_format.as_str() {
            "json" | "binary" | "epico-binary" => {}
            other => bail!("source_format {other:?} is invalid; expected `json` or `binary`"),
        }
        match self.ingress_mode.as_str() {
            "socket" | "inprocess" | "inproc" => {}
            other => bail!("ingress_mode {other:?} is invalid; expected `socket` or `inprocess`"),
        }
        match self.edge_impl.as_str() {
            "zmq" | "mpmc" | "spsc" => {}
            other => bail!("edge_impl {other:?} is invalid; expected `zmq`, `mpmc`, or `spsc`"),
        }
        if self.edge_impl == "zmq" && self.pipeline.iter().any(PipelineStage::is_stateful) {
            bail!("stateful stages are only supported on in-process edges (`spsc` or `mpmc`), not `zmq`");
        }
        if self.edge_cap == 0 {
            bail!("edge_cap must be greater than zero");
        }
        if self.spsc_ring_cap == 0 {
            bail!("spsc_ring_cap must be greater than zero");
        }
        if self.source_threads == Some(0) {
            bail!("source_threads must be greater than zero when set");
        }
        validate_bounded_positive_u64("init_budget_ms", self.init_budget_ms, MAX_GUEST_BUDGET_MS)?;
        validate_bounded_positive_u64(
            "event_budget_ms",
            self.event_budget_ms,
            MAX_GUEST_BUDGET_MS,
        )?;
        validate_bounded_positive_u64("epoch_tick_ms", self.epoch_tick_ms, MAX_EPOCH_TICK_MS)?;

        let mut seen_fusible = HashSet::new();
        for pair in &self.fusible {
            if pair.len() != 2 {
                bail!("fusible entry {pair:?} must contain exactly two stage names");
            }
            let a = &pair[0];
            let b = &pair[1];
            if !seen_fusible.insert((a.as_str(), b.as_str())) {
                bail!("duplicate fusible pair [{a:?}, {b:?}]");
            }
            let a_max = self
                .stage(a)
                .map(|s| s.slo.max_replicas)
                .ok_or_else(|| anyhow::anyhow!("fusible entry names unknown stage {a:?}"))?;
            let b_max = self
                .stage(b)
                .map(|s| s.slo.max_replicas)
                .ok_or_else(|| anyhow::anyhow!("fusible entry names unknown stage {b:?}"))?;
            let fused_max = a_max.checked_add(b_max).ok_or_else(|| {
                anyhow::anyhow!("fused replica ceiling for {a:?} -> {b:?} overflows usize")
            })?;
            if let (Some(sa), Some(sb)) = (self.stage(a), self.stage(b)) {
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
                                "fusible {a} -> {b}: state.shards ({}) must be >= fused max_replicas ({fused_max})",
                                sta.shards
                            );
                        }
                    }
                    (Some(st), None) | (None, Some(st)) => {
                        if st.shards < fused_max {
                            bail!(
                                "fusible {a} -> {b}: state.shards ({}) must be >= fused max_replicas ({fused_max})",
                                st.shards
                            );
                        }
                    }
                    (None, None) => {}
                }
            }
        }

        for morph in &self.morphs {
            if !morph.at_s.is_finite() || morph.at_s < 0.0 {
                bail!(
                    "morph time must be finite and nonnegative, got {}",
                    morph.at_s
                );
            }
            let actions = usize::from(morph.fuse.is_some())
                + usize::from(morph.split.is_some())
                + usize::from(morph.identity.is_some());
            if actions != 1 {
                bail!("morph at {}s must specify exactly one action", morph.at_s);
            }
            if let Some(pair) = &morph.fuse {
                if pair.len() != 2 {
                    bail!(
                        "morph fuse at {}s must contain exactly two stage names",
                        morph.at_s
                    );
                }
            }
        }

        if let Some(controller) = &self.controller {
            validate_controller_spec(controller, !self.morphs.is_empty(), !self.fusible.is_empty())?;
        }
        if let Some(intents) = &self.intents {
            validate_intents_spec(intents, min_total)?;
        }

        let _ = max_total;
        Ok(())
    }

    pub fn normalize_topology(&mut self) {
        if self.edges.is_empty() {
            for pair in self.pipeline.windows(2) {
                self.edges.push(EdgeSpec {
                    from: pair[0].name.clone(),
                    to: pair[1].name.clone(),
                });
            }
        }
        if self.collector.is_none() {
            self.collector = self.pipeline.last().and_then(|s| s.output.clone());
        }
        for stage in self.pipeline.iter_mut() {
            if stage.outputs.is_empty() {
                if let Some(o) = stage.output.clone() {
                    stage.outputs.push(o);
                }
            }
        }
    }

    pub fn preds(&self, stage: &str) -> Vec<&str> {
        self.edges
            .iter()
            .filter(|e| e.to == stage)
            .map(|e| e.from.as_str())
            .collect()
    }

    pub fn succs(&self, stage: &str) -> Vec<&str> {
        self.edges
            .iter()
            .filter(|e| e.from == stage)
            .map(|e| e.to.as_str())
            .collect()
    }

    pub fn in_degree(&self, stage: &str) -> usize {
        self.edges.iter().filter(|e| e.to == stage).count()
    }

    pub fn out_degree(&self, stage: &str) -> usize {
        self.edges.iter().filter(|e| e.from == stage).count()
    }

    pub fn sources(&self) -> Vec<&PipelineStage> {
        self.pipeline
            .iter()
            .filter(|s| self.in_degree(&s.name) == 0)
            .collect()
    }

    pub fn sinks(&self) -> Vec<&PipelineStage> {
        self.pipeline
            .iter()
            .filter(|s| self.out_degree(&s.name) == 0)
            .collect()
    }

    pub fn stage(&self, name: &str) -> Option<&PipelineStage> {
        self.pipeline.iter().find(|s| s.name == name)
    }

    pub fn composed_wasm(&self, a: &str, b: &str) -> Option<String> {
        self.fused_components
            .iter()
            .find(|c| c.a == a && c.b == b)
            .map(|c| c.wasm.clone())
    }

    pub fn fusible_pairs(&self) -> Vec<(String, String)> {
        self.fusible
            .iter()
            .filter(|p| p.len() == 2)
            .filter(|p| self.stage(&p[0]).is_some() && self.stage(&p[1]).is_some())
            .map(|p| (p[0].clone(), p[1].clone()))
            .collect()
    }

    pub fn max_consumers(&self, stage: &str) -> usize {
        let own = self.stage(stage).map(|s| s.slo.max_replicas).unwrap_or(0);
        self.fusible_pairs()
            .iter()
            .filter(|(a, _)| a == stage)
            .filter_map(|(a, b)| self.fused_max_replicas(a, b))
            .fold(own, usize::max)
    }

    pub fn max_producers(&self, stage: &str) -> usize {
        let own = self.stage(stage).map(|s| s.slo.max_replicas).unwrap_or(0);
        self.fusible_pairs()
            .iter()
            .filter(|(_, b)| b == stage)
            .filter_map(|(a, b)| self.fused_max_replicas(a, b))
            .fold(own, usize::max)
    }

    pub fn fused_max_replicas(&self, a: &str, b: &str) -> Option<usize> {
        Some(self.stage(a)?.slo.max_replicas + self.stage(b)?.slo.max_replicas)
    }

    pub fn fusion_illegal_reason(&self, a: &str, b: &str) -> Option<String> {
        let (Some(sa), Some(sb)) = (self.stage(a), self.stage(b)) else {
            return Some(format!("stage {a:?} or {b:?} is not on this host"));
        };
        if !self.edges.iter().any(|e| e.from == a && e.to == b) {
            return Some(format!("no edge {a} -> {b} in the topology"));
        }
        if self.out_degree(a) != 1 {
            return Some(format!("out-degree({a}) = {} != 1 (fan-out)", self.out_degree(a)));
        }
        if self.in_degree(b) != 1 {
            return Some(format!("in-degree({b}) = {} != 1 (fan-in)", self.in_degree(b)));
        }
        if sa.is_fused() || sb.is_fused() {
            return Some(format!("{a} or {b} is already a fused stage"));
        }
        if let (Some(sta), Some(stb)) = (&sa.state, &sb.state) {
            if sta.key_field != stb.key_field || sta.shards != stb.shards {
                return Some(format!(
                    "stateful key/shard mismatch ({}:{} vs {}:{}); cannot fuse without repartition",
                    sta.key_field, sta.shards, stb.key_field, stb.shards
                ));
            }
        }
        if !self.fusible_pairs().iter().any(|(x, y)| x == a && y == b) {
            return Some(format!(
                "[{a}, {b}] is not declared under `fusible:`; index spaces were \
                 not widened for it at boot"
            ));
        }
        None
    }
}
