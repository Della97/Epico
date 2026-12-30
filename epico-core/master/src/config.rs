//! Runtime configuration and startup environment overrides.
//!
//! The `runtime.yaml` schema and validation live in [`epico_engine::spec`] so
//! `epico-cli` and `master` share a single source of truth. This module adds
//! process-startup `EPICO_*` override parsing.

use anyhow::{bail, Result};

pub(crate) use epico_engine::spec::{
    default_epoch_tick_ms, default_event_budget_ms, default_init_budget_ms, fused_stage_name,
    stage_owned_by, validate_bounded_positive_u64, ControllerSpec, DispatcherConfig, FusedHalf,
    IntentsSpec, MorphSpec, PipelineStage, RuntimeConfig as Config, StageSlo, MAX_EPOCH_TICK_MS,
    MAX_GUEST_BUDGET_MS,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FuseImpl {
    Chain,
    Composed,
}

impl FuseImpl {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            FuseImpl::Chain => "chain",
            FuseImpl::Composed => "composed",
        }
    }
}

#[derive(Debug, Default, Clone)]
pub(crate) struct RuntimeOverrides {
    pub this_host: Option<String>,
    pub source_gen: Option<bool>,
    pub inproc_ingress: Option<bool>,
    pub inproc_edges: Option<bool>,
    pub edge_cap: Option<usize>,
    pub edge_impl: Option<String>,
    pub spsc_ring_cap: Option<usize>,
    pub source_threads: Option<usize>,
    pub source_format: Option<String>,
    pub init_budget_ms: Option<u64>,
    pub event_budget_ms: Option<u64>,
    pub epoch_tick_ms: Option<u64>,
    pub fuse_impl: Option<FuseImpl>,
}

impl RuntimeOverrides {
    pub(crate) fn from_env() -> Result<Self> {
        let read = |name: &str| std::env::var(name).ok();
        let this_host = read("EPICO_THIS_HOST")
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        let source_gen = read("EPICO_SOURCE_GEN");
        let inproc_ingress = read("EPICO_INPROC_INGRESS");
        let inproc_edges = read("EPICO_INPROC_EDGES");
        let edge_cap = read("EPICO_EDGE_CAP");
        let spsc_ring_cap = read("EPICO_SPSC_RING_CAP");
        let source_threads = read("EPICO_SOURCE_THREADS");
        let source_format = read("EPICO_SOURCE_FORMAT");
        let edge_impl = read("EPICO_EDGE_IMPL");
        let init_budget_ms = read("EPICO_INIT_BUDGET_MS");
        let event_budget_ms = read("EPICO_EVENT_BUDGET_MS");
        let epoch_tick_ms = read("EPICO_EPOCH_TICK_MS");
        let fuse_impl = read("EPICO_FUSE_IMPL");

        if let Some(value) = edge_impl.as_deref() {
            match value {
                "zmq" | "mpmc" | "spsc" => {}
                _ => bail!("EPICO_EDGE_IMPL must be zmq, mpmc, or spsc; got {value:?}"),
            }
        }
        if let Some(value) = source_format.as_deref() {
            match value.trim() {
                "json" | "binary" | "epico-binary" => {}
                _ => bail!("EPICO_SOURCE_FORMAT must be json or binary; got {value:?}"),
            }
        }
        let fuse_impl = match fuse_impl.as_deref().map(str::trim) {
            None | Some("") => None,
            Some("chain") => Some(FuseImpl::Chain),
            Some("composed") => Some(FuseImpl::Composed),
            Some(other) => {
                bail!("EPICO_FUSE_IMPL must be \"chain\" or \"composed\"; got {other:?}")
            }
        };

        Ok(Self {
            this_host,
            source_gen: parse_bool_override("EPICO_SOURCE_GEN", source_gen.as_deref())?,
            inproc_ingress: parse_bool_override(
                "EPICO_INPROC_INGRESS",
                inproc_ingress.as_deref(),
            )?,
            inproc_edges: parse_bool_override("EPICO_INPROC_EDGES", inproc_edges.as_deref())?,
            edge_cap: parse_positive_usize_override("EPICO_EDGE_CAP", edge_cap.as_deref())?,
            edge_impl,
            spsc_ring_cap: parse_positive_usize_override(
                "EPICO_SPSC_RING_CAP",
                spsc_ring_cap.as_deref(),
            )?,
            source_threads: parse_positive_usize_override(
                "EPICO_SOURCE_THREADS",
                source_threads.as_deref(),
            )?,
            source_format: source_format.map(|v| v.trim().to_owned()),
            init_budget_ms: parse_bounded_positive_u64_override(
                "EPICO_INIT_BUDGET_MS",
                init_budget_ms.as_deref(),
                MAX_GUEST_BUDGET_MS,
            )?,
            event_budget_ms: parse_bounded_positive_u64_override(
                "EPICO_EVENT_BUDGET_MS",
                event_budget_ms.as_deref(),
                MAX_GUEST_BUDGET_MS,
            )?,
            epoch_tick_ms: parse_bounded_positive_u64_override(
                "EPICO_EPOCH_TICK_MS",
                epoch_tick_ms.as_deref(),
                MAX_EPOCH_TICK_MS,
            )?,
            fuse_impl,
        })
    }

    pub(crate) fn effective_fuse_impl(&self) -> FuseImpl {
        self.fuse_impl.unwrap_or(FuseImpl::Chain)
    }
}

fn parse_bounded_positive_u64_override(
    name: &str,
    value: Option<&str>,
    maximum: u64,
) -> Result<Option<u64>> {
    let Some(value) = value else { return Ok(None) };
    let parsed = value
        .trim()
        .parse::<u64>()
        .map_err(|_| anyhow::anyhow!("{name} must be a positive integer, got {value:?}"))?;
    validate_bounded_positive_u64(name, parsed, maximum)?;
    Ok(Some(parsed))
}

fn parse_positive_usize_override(name: &str, value: Option<&str>) -> Result<Option<usize>> {
    let Some(value) = value else { return Ok(None) };
    let parsed = value
        .trim()
        .parse::<usize>()
        .map_err(|_| anyhow::anyhow!("{name} must be a positive integer, got {value:?}"))?;
    if parsed == 0 {
        bail!("{name} must be greater than zero");
    }
    Ok(Some(parsed))
}

fn parse_bool_override(name: &str, value: Option<&str>) -> Result<Option<bool>> {
    let Some(value) = value else { return Ok(None) };
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" => Ok(Some(true)),
        "0" | "false" => Ok(Some(false)),
        _ => bail!("{name} must be one of 0, 1, false, or true; got {value:?}"),
    }
}
