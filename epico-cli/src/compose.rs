//! Build-time component composition for declared `fusible:` pairs.
//!
//! The host-chained fusion path (`WorkerChain` in master) keeps the halves as
//! two components and hands `a`'s result to `b` as a host `Val`, which forces
//! the dynamic dispatch path. This module produces the alternative: ONE
//! component per pair, composed ahead of time from
//!
//! ```text
//!   glue { first: a.process, second: b.process }  →  export process
//! ```
//!
//! The glue is generated per pair by codegen (`make_glue_wit`). It imports two
//! `process`-shaped instances plus the host `fuse-trace` interface, and exports
//! one `process` that calls `first`, marks the half boundary, then calls
//! `second`. The composed component has the same export signature as a single
//! stage, so the host can treat a fused stage like any other one. Its imports
//! are the type-only `epico:pipeline/types`, WASI, and `fuse-trace`.
//!
//! Composition is wiring only. Each half keeps its own linear memory and the
//! `a -> b` crossing is a component-to-component call through Wasmtime's
//! compiled adapters; nothing is shared that was not shared before.

use anyhow::{bail, Context, Result};
use std::path::{Path, PathBuf};
use wac_graph::{types::Package, CompositionGraph, EncodeOptions};

/// The interface every stage exports, and the one the composition re-exports.
const PROCESS_IFACE: &str = "epico:pipeline/process@0.1.0";

/// One declared fusible pair and where its build artifacts live.
#[derive(Debug, Clone)]
pub struct FusedArtifact {
    pub a: String,
    pub b: String,
    /// The generated glue component (a Cargo artifact).
    pub glue_wasm: PathBuf,
    /// Where the composed component is written.
    pub wasm: PathBuf,
}

impl FusedArtifact {
    /// The runtime's name for the fused physical stage. Must stay equal to
    /// master's `config::fused_stage_name`.
    pub fn stage_name(&self) -> String {
        format!("{}_{}", self.a, self.b)
    }
}

/// Compose every declared pair and check that each result exposes exactly the
/// external contract of the host-chained pair: `a`'s input and `b`'s output.
/// Returns validation report lines.
pub fn compose_fused_stages(
    fused: &[FusedArtifact],
    wasm_by_stage: &[(String, PathBuf)],
) -> Result<Vec<String>> {
    if fused.is_empty() {
        return Ok(Vec::new());
    }
    println!("==> Composing fused stages (glue + halves → one component)");
    let wasm_of = |stage: &str| -> Result<&Path> {
        wasm_by_stage
            .iter()
            .find(|(name, _)| name == stage)
            .map(|(_, path)| path.as_path())
            .with_context(|| format!("fusible stage {stage:?} has no component artifact"))
    };

    let mut report = Vec::new();
    for pair in fused {
        let name = pair.stage_name();
        let a_wasm = wasm_of(&pair.a)?;
        let b_wasm = wasm_of(&pair.b)?;
        compose_pair(a_wasm, b_wasm, &pair.glue_wasm, &pair.wasm)
            .with_context(|| format!("composing fused stage {name} ({} -> {})", pair.a, pair.b))?;

        let halves = [
            epico_engine::validator::introspect_component(&pair.a, a_wasm)?,
            epico_engine::validator::introspect_component(&pair.b, b_wasm)?,
        ];
        let chained = epico_engine::validator::compose_stage_signatures(&name, &halves, &mut report)?;
        let composed = epico_engine::validator::introspect_component(&name, &pair.wasm)?;
        if composed.input != chained.input || composed.output != chained.output {
            bail!(
                "composed {name} does not match the chained contract {} -> {}: \
                 composed is {:?} -> {:?}, chain is {:?} -> {:?}",
                pair.a, pair.b,
                composed.input, composed.output, chained.input, chained.output,
            );
        }
        report.push(format!(
            "[{name}] OK: composed {} + {} ({} fields in, {} fields out)",
            pair.a,
            pair.b,
            composed.input.fields.len(),
            composed.output.fields.len(),
        ));
    }
    Ok(report)
}

fn compose_pair(a_wasm: &Path, b_wasm: &Path, glue_wasm: &Path, out: &Path) -> Result<()> {
    let mut graph = CompositionGraph::new();
    let mut register = |name: &str, path: &Path| -> Result<_> {
        let package = Package::from_file(name, None, path, graph.types_mut())
            .with_context(|| format!("loading {}", path.display()))?;
        Ok(graph.register_package(package)?)
    };
    let a = register("epico:fused-first", a_wasm)?;
    let b = register("epico:fused-second", b_wasm)?;
    let glue = register("epico:fused-glue", glue_wasm)?;

    let a_inst = graph.instantiate(a);
    let b_inst = graph.instantiate(b);
    let glue_inst = graph.instantiate(glue);
    let a_process = graph.alias_instance_export(a_inst, PROCESS_IFACE)?;
    let b_process = graph.alias_instance_export(b_inst, PROCESS_IFACE)?;
    graph.set_instantiation_argument(glue_inst, "first", a_process)?;
    graph.set_instantiation_argument(glue_inst, "second", b_process)?;
    let process = graph.alias_instance_export(glue_inst, PROCESS_IFACE)?;
    graph.export(process, PROCESS_IFACE)?;

    // Everything left unsatisfied (types, WASI, fuse-trace) becomes an import
    // of the composition; same-named imports of the three parts are merged.
    let bytes = graph.encode(EncodeOptions {
        define_components: true,
        validate: true,
        ..Default::default()
    })?;
    if let Some(parent) = out.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let temporary = out.with_extension(format!("tmp-{}", std::process::id()));
    std::fs::write(&temporary, &bytes)
        .with_context(|| format!("writing {}", temporary.display()))?;
    std::fs::rename(&temporary, out).with_context(|| format!("publishing {}", out.display()))?;
    Ok(())
}
