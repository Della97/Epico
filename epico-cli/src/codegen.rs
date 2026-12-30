//! Codegen: turns a PipelineSpec into a filesystem tree that cargo can
//! build and the existing agent can consume.
//!
//! Layout produced at `target/epico/`:
//!
//!   target/epico/
//!   ├── Cargo.toml                   (workspace)
//!   ├── wit/epico.wit              (copied from epico-sdk/wit/)
//!   ├── stages/
//!   │   ├── <stage1>/
//!   │   │   ├── Cargo.toml
//!   │   │   ├── wit/world.wit        (per-stage world naming)
//!   │   │   └── src/lib.rs           (includes user's .rs)
//!   │   └── ...
//!   └── runtime.yaml                 (what master consumes)
//!
//! Three kinds of stages coexist:
//!   - src pointing to .rs: full scaffold generated, cargo builds the .wasm
//!   - prebuilt wasm: no scaffold needed, just referenced in runtime.yaml
//!   - prebuilt wasm is also what old-format pipelines always produce

use crate::compose::FusedArtifact;
use crate::config::{MorphAction, NodeSpec, PipelineSpec, StageSource, StageSpec};
use anyhow::{Context, Result};
use std::path::{Path, PathBuf};

/// Result of codegen: paths the caller needs to build and run.
#[derive(Debug)]
pub struct CodegenOutput {
    /// Path to the generated workspace Cargo.toml. Pass to `cargo build`.
    pub workspace_manifest: PathBuf,
    /// Path to the generated runtime.yaml. Pass to the agent.
    pub runtime_yaml: PathBuf,
    /// Map of stage name -> absolute path of the .wasm the runtime should load.
    /// For src-based stages this is inside target/ (filled in after cargo build);
    /// for prebuilt stages it's whatever the user provided.
    pub wasm_by_stage: Vec<(String, PathBuf)>,
    /// Whether any stage needs compilation. If false, caller can skip cargo.
    pub needs_build: bool,
    /// If the pipeline declares a native `source:`/`sink:`, the path to the
    /// generated per-pipeline agent crate's Cargo.toml. `cargo build` this for
    /// the host target and launch its binary instead of stock `master`.
    pub agent_manifest: Option<PathBuf>,
    /// One entry per declared `fusible:` pair: its generated glue crate's
    /// artifact and the composed component built from it (see `compose.rs`).
    pub fused: Vec<FusedArtifact>,
}

impl CodegenOutput {
    /// Every component the build produces for the runtime: the stages, then
    /// the composed fused stages. This is the set AOT precompiles.
    pub fn runtime_components(&self) -> Vec<(String, PathBuf)> {
        let mut all = self.wasm_by_stage.clone();
        all.extend(self.fused.iter().map(|f| (f.stage_name(), f.wasm.clone())));
        all
    }

    /// The artifact-manifest entries: stage components plus glue components,
    /// so `--no-build` can recompose without asking Cargo again.
    fn manifest_entries(&self) -> Vec<(String, PathBuf)> {
        let mut all = self.wasm_by_stage.clone();
        all.extend(self.fused.iter().map(|f| (glue_manifest_key(&f.a, &f.b), f.glue_wasm.clone())));
        all
    }
}

/// The sdk_path is the absolute or relative path from target/epico/ to
/// the epico-sdk crate, used in generated Cargo.tomls.
pub fn generate(
    spec: &PipelineSpec,
    project_root: &Path,
    output_dir: &Path,
    compile_mode: Option<&str>,
    cold_start_opt: bool,
) -> Result<CodegenOutput> {
    crate::config::validate_effective(spec)?;
    validate_dag(spec)?;
    validate_codegen_identifiers(spec)?;

    std::fs::create_dir_all(output_dir)
        .with_context(|| format!("creating codegen dir {:?}", output_dir))?;

    // Copy the canonical WIT file into output/wit/. Per-stage crates then
    // copy THIS one (we always want stages to match what the host loaded).
    //
    // The canonical WIT lives under epico-sdk/wit/epico.wit — the SDK
    // crate owns it so there's one source of truth. The old repo-root
    // wit/epico.wit location is supported as a fallback for projects
    // that haven't migrated yet.
    let wit_src = {
        let sdk_path = project_root.join("epico-sdk").join("wit").join("epico.wit");
        let root_path = project_root.join("wit").join("epico.wit");
        if sdk_path.exists() {
            sdk_path
        } else if root_path.exists() {
            root_path
        } else {
            anyhow::bail!(
                "canonical WIT not found. Expected one of:\n  {:?}\n  {:?}\n\
                 Is this a epico project root?",
                sdk_path, root_path
            );
        }
    };
    let wit_dst_dir = output_dir.join("wit");
    std::fs::create_dir_all(&wit_dst_dir)?;
    std::fs::copy(&wit_src, wit_dst_dir.join("epico.wit"))
        .context("copying epico.wit to output dir")?;

    // Scaffold each src-based stage, collect workspace members.
    let mut workspace_members: Vec<String> = Vec::new();
    let mut wasm_by_stage: Vec<(String, PathBuf)> = Vec::new();
    let mut needs_build = false;

    let stages_root = output_dir.join("stages");
    std::fs::create_dir_all(&stages_root)?;
    let current_dir = std::env::current_dir().context("resolving current directory")?;
    let target_override = std::env::var_os("CARGO_TARGET_DIR").map(PathBuf::from);
    let cargo_target_root = cargo_target_dir(
        output_dir,
        target_override.as_deref(),
        &current_dir,
    );

    for stage in &spec.stages {
        match &stage.source {
            StageSource::RustFile(src_rs) => {
                let crate_name = stage_crate_name(&stage.name);
                let crate_dir = stages_root.join(&crate_name);
                scaffold_rust_stage(&crate_dir, stage, src_rs, &wit_src, project_root, &spec.types)
                    .with_context(|| format!("scaffolding stage {}", stage.name))?;

                let member_rel = format!("stages/{}", crate_name);
                workspace_members.push(member_rel);

                // Where cargo will produce the wasm. After `cargo build`
                // this path will exist; before, the file is absent but
                // the runtime.yaml still points here.
                let wasm_path = cargo_target_root
                    .join("wasm32-wasip2")
                    .join("release")
                    .join(format!("{}.wasm", crate_name));
                wasm_by_stage.push((stage.name.clone(), wasm_path));
                needs_build = true;
            }
            StageSource::PrebuiltWasm(abs_path) => {
                // Nothing to generate — just point runtime.yaml at the file.
                wasm_by_stage.push((stage.name.clone(), abs_path.clone()));
            }
        }
    }

    // One glue crate per declared fusible pair. The glue is what lets the pair
    // be composed into a single component at build time (`compose.rs`). It
    // depends only on the pair's types, not on the halves' sources, so prebuilt
    // halves are composed the same way.
    let mut fused: Vec<FusedArtifact> = Vec::new();
    if !spec.fusible.is_empty() {
        let fused_root = output_dir.join("fused");
        std::fs::create_dir_all(&fused_root)?;
        for (a, b) in &spec.fusible {
            let stage_of = |name: &str| {
                spec.stages.iter().find(|stage| stage.name == name).ok_or_else(|| {
                    anyhow::anyhow!("fusible pair {a} -> {b} names unknown stage {name:?}")
                })
            };
            let (stage_a, stage_b) = (stage_of(a)?, stage_of(b)?);
            // Stateful pairs use host-chained `WorkerChain` execution so the
            // host can read and atomically commit per-half state between calls
            // rather than opaque wac component composition.
            if stage_a.state.is_some() || stage_b.state.is_some() {
                continue;
            }
            let crate_name = glue_crate_name(a, b);
            let crate_dir = fused_root.join(&crate_name);
            scaffold_glue_crate(&crate_dir, stage_a, stage_b, &spec.types, &wit_src)
                .with_context(|| format!("scaffolding fusion glue for {a} -> {b}"))?;
            workspace_members.push(format!("fused/{crate_name}"));
            fused.push(FusedArtifact {
                a: a.clone(),
                b: b.clone(),
                glue_wasm: cargo_target_root
                    .join("wasm32-wasip2")
                    .join("release")
                    .join(format!("{crate_name}.wasm")),
                wasm: fused_root.join(format!("{}.wasm", fused_component_stem(a, b))),
            });
            needs_build = true;
        }
    }

    // Emit workspace Cargo.toml only if we have crates to build.
    let workspace_manifest = output_dir.join("Cargo.toml");
    if needs_build {
        write_workspace_cargo(&workspace_manifest, &workspace_members, project_root)?;
    }

    let runtime_yaml_path = output_dir.join("runtime.yaml");
    write_runtime_yaml(&runtime_yaml_path, spec, &wasm_by_stage, compile_mode)?;

    // The per-pipeline agent crate is now ALWAYS scaffolded: besides linking
    // native source/sink (option A), it carries the generated typed-dispatch
    // module (concrete host-side types per YAML record), which is what lets
    // workers bypass the per-event Val layer. Legacy all-optional `event`
    // pipelines still build an agent, just with an empty typed registry.
    let agent_manifest = {
        let agent_dir = output_dir.join("agent");
        scaffold_agent_crate(
            &agent_dir,
            spec.source_node.as_ref(),
            spec.sink_node.as_ref(),
            project_root,
            &spec.stages,
            &spec.types,
            &spec.fusible,
            cold_start_opt,
        )
        .context("scaffolding per-pipeline agent crate")?;
        Some(agent_dir.join("Cargo.toml"))
    };

    Ok(CodegenOutput {
        workspace_manifest,
        runtime_yaml: runtime_yaml_path,
        wasm_by_stage,
        needs_build,
        agent_manifest,
        fused,
    })
}

fn cargo_target_dir(
    generated_workspace: &Path,
    override_path: Option<&Path>,
    process_current_dir: &Path,
) -> PathBuf {
    match override_path {
        Some(path) if path.is_absolute() => path.to_path_buf(),
        Some(path) => process_current_dir.join(path),
        None => generated_workspace.join("target"),
    }
}

/// Replace provisional `target/...` component locations with the exact paths
/// Cargo reported in its compiler-artifact stream, then regenerate the runtime
/// config so launch and validation consume those same files. This is what
/// makes `CARGO_TARGET_DIR`, Cargo config overrides, and paths containing
/// spaces work without guessing Cargo's output layout.
pub fn apply_compiled_stage_artifacts(
    output: &mut CodegenOutput,
    spec: &PipelineSpec,
    artifact_paths: &[PathBuf],
    compile_mode: Option<&str>,
) -> Result<()> {
    let compiled_names = spec
        .stages
        .iter()
        .filter(|stage| matches!(stage.source, StageSource::RustFile(_)))
        .map(|stage| stage.name.clone())
        .collect::<Vec<_>>();
    resolve_compiled_stage_paths(
        &mut output.wasm_by_stage,
        &compiled_names,
        artifact_paths,
    )?;
    for pair in &mut output.fused {
        let label = format!("fusion glue {} -> {}", pair.a, pair.b);
        pair.glue_wasm = find_wasm_artifact(&label, &glue_crate_name(&pair.a, &pair.b), artifact_paths)?;
    }
    persist_compiled_artifacts(&output.runtime_yaml, &output.manifest_entries())?;
    write_runtime_yaml(
        &output.runtime_yaml,
        spec,
        &output.wasm_by_stage,
        compile_mode,
    )
}

/// Restore the last Cargo-reported paths for `--no-build`. This also covers a
/// target directory selected in `.cargo/config.toml`, which cannot be derived
/// reliably without invoking Cargo again.
pub fn reuse_compiled_stage_artifacts(
    output: &mut CodegenOutput,
    spec: &PipelineSpec,
    compile_mode: Option<&str>,
) -> Result<()> {
    let persisted = load_compiled_artifacts(&output.runtime_yaml).with_context(|| {
        "--no-build requires the artifact manifest from a prior successful `epico build`"
    })?;
    for stage in spec
        .stages
        .iter()
        .filter(|stage| matches!(&stage.source, StageSource::RustFile(_)))
    {
        let path = persisted
            .iter()
            .find(|(name, _)| name == &stage.name)
            .map(|(_, path)| path.clone())
            .ok_or_else(|| anyhow::anyhow!(
                "saved artifact manifest has no path for compiled stage `{}`",
                stage.name
            ))?;
        let (_, current) = output
            .wasm_by_stage
            .iter_mut()
            .find(|(name, _)| name == &stage.name)
            .expect("generated stage has an artifact map entry");
        *current = path;
    }
    for pair in &mut output.fused {
        let key = glue_manifest_key(&pair.a, &pair.b);
        pair.glue_wasm = persisted
            .iter()
            .find(|(name, _)| *name == key)
            .map(|(_, path)| path.clone())
            .ok_or_else(|| anyhow::anyhow!(
                "saved artifact manifest has no glue for fusible pair {} -> {}; \
                 run once without --no-build",
                pair.a, pair.b
            ))?;
    }
    write_runtime_yaml(
        &output.runtime_yaml,
        spec,
        &output.wasm_by_stage,
        compile_mode,
    )
}

fn compiled_artifact_manifest_path(runtime_yaml: &Path) -> PathBuf {
    runtime_yaml
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join("compiled-artifacts.json")
}

fn persist_compiled_artifacts(
    runtime_yaml: &Path,
    artifacts: &[(String, PathBuf)],
) -> Result<()> {
    let destination = compiled_artifact_manifest_path(runtime_yaml);
    let temporary = destination.with_extension(format!("tmp-{}", std::process::id()));
    std::fs::write(&temporary, serde_json::to_vec_pretty(artifacts)?)
        .with_context(|| format!("writing artifact manifest {}", temporary.display()))?;
    std::fs::rename(&temporary, &destination)
        .with_context(|| format!("publishing artifact manifest {}", destination.display()))?;
    Ok(())
}

fn load_compiled_artifacts(runtime_yaml: &Path) -> Result<Vec<(String, PathBuf)>> {
    let path = compiled_artifact_manifest_path(runtime_yaml);
    let bytes = std::fs::read(&path)
        .with_context(|| format!("reading artifact manifest {}", path.display()))?;
    serde_json::from_slice(&bytes)
        .with_context(|| format!("parsing artifact manifest {}", path.display()))
}

fn resolve_compiled_stage_paths(
    wasm_by_stage: &mut [(String, PathBuf)],
    compiled_stage_names: &[String],
    artifact_paths: &[PathBuf],
) -> Result<()> {
    for logical_name in compiled_stage_names {
        let resolved = find_wasm_artifact(
            &format!("stage `{logical_name}`"),
            &stage_crate_name(logical_name),
            artifact_paths,
        )?;
        let (_, current_path) = wasm_by_stage
            .iter_mut()
            .find(|(name, _)| name == logical_name)
            .ok_or_else(|| anyhow::anyhow!(
                "internal error: compiled stage `{logical_name}` is absent from generated artifact map"
            ))?;
        *current_path = resolved;
    }
    Ok(())
}

/// The one `.wasm` Cargo reported for the crate whose target is `expected_stem`.
fn find_wasm_artifact(label: &str, expected_stem: &str, artifact_paths: &[PathBuf]) -> Result<PathBuf> {
    let matches = artifact_paths
        .iter()
        .filter(|path| {
            path.extension().and_then(|extension| extension.to_str()) == Some("wasm")
                && path.file_stem().and_then(|stem| stem.to_str()) == Some(expected_stem)
        })
        .collect::<Vec<_>>();
    match matches.as_slice() {
        [] => anyhow::bail!(
            "Cargo did not report the wasm artifact for {label} (expected target `{expected_stem}`)"
        ),
        [path] => Ok((*path).clone()),
        paths => anyhow::bail!(
            "Cargo reported ambiguous wasm artifacts for {label}: {}",
            paths
                .iter()
                .map(|path| path.display().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

/// Generate the per-pipeline agent crate: a standalone host binary that links
/// the user's native source/sink and `epico_master`, then calls `run_agent`.
/// Built for the host target (not wasm), separate from the stage workspace.
fn scaffold_agent_crate(
    agent_dir: &Path,
    source_node: Option<&crate::config::BoundaryNode>,
    sink_node: Option<&crate::config::BoundaryNode>,
    project_root: &Path,
    stages: &[StageSpec],
    types: &std::collections::BTreeMap<String, crate::config::TypeDef>,
    fusible: &[(String, String)],
    cold_start_opt: bool,
) -> Result<()> {
    let src_dir = agent_dir.join("src");
    std::fs::create_dir_all(&src_dir)?;

    let master_dir = project_root.join("epico-core").join("master");
    let master_dir = std::fs::canonicalize(&master_dir).unwrap_or(master_dir);

    // Cargo.toml — depends on the agent library by path, plus serde for the
    // user's source/sink event (de)serialization. No clap: the binary uses
    // epico_master::parse_args().
    //
    // THIS manifest is what decides whether the running agent gets
    // `cold-start-opt`, because this crate — not `target/release/master` — is
    // the binary `epico run` launches. `master` enables the feature by default,
    // so the opt-out has to be spelled here as `default-features = false`.
    // Flipping it rewrites this file, which is itself the rebuild trigger.
    let master_dep_extra = if cold_start_opt {
        ""
    } else {
        ", default-features = false"
    };
    let cargo = format!(
        r#"[package]
name = "epico-agent"
version = "0.1.0"
edition = "2021"

[[bin]]
name = "epico-agent"
path = "src/main.rs"

[dependencies]
# cold-start-opt: {cso}
epico_master = {{ path = "{master}", package = "master"{extra} }}
serde = {{ version = "1", features = ["derive"] }}
serde_json = "1"
# Typed dispatch: the generated structs derive wasmtime component traits.
# MUST stay semver-compatible with master's wasmtime so cargo unifies them
# into one copy (foreign-crate trait impls would not typecheck otherwise).
wasmtime = {{ version = "=26.0.1", features = ["component-model"] }}

# Standalone crate: it lives under target/epico/ next to the generated stage
# workspace, so declare an empty workspace table to keep Cargo from treating it
# as a member of that workspace.
[workspace]
"#,
        master = master_dir.display().to_string().replace('\\', "/"),
        extra = master_dep_extra,
        cso = if cold_start_opt { "enabled (default)" } else { "DISABLED (baseline arm)" },
    );
    std::fs::write(agent_dir.join("Cargo.toml"), cargo).context("writing agent Cargo.toml")?;

    // Copy the user's source/sink modules verbatim.
    if let Some(s) = source_node {
        std::fs::copy(&s.src, src_dir.join("source.rs"))
            .with_context(|| format!("copying source src {:?}", s.src))?;
    }
    if let Some(s) = sink_node {
        std::fs::copy(&s.src, src_dir.join("sink.rs"))
            .with_context(|| format!("copying sink src {:?}", s.src))?;
    }

    // Generate main.rs wiring the modules into run_agent. A missing source/sink
    // is passed as None, so the runtime falls back (PULL ingress / collector).
    let (src_mod, src_expr) = match source_node {
        Some(_) => (
            "mod source;\n",
            "Some(Box::new(|| -> Box<dyn epico_master::EventSource> { \
             Box::new(source::Source::new()) }))",
        ),
        None    => ("", "None"),
    };
    let (sink_mod, sink_expr) = match sink_node {
        Some(_) => ("mod sink;\n", "Some(Box::new(sink::Sink::new()))"),
        None    => ("", "None"),
    };
    let main_rs = format!(
        r#"//! Generated per-pipeline agent. Do not edit — regenerated by `epico build`.
//!
//! Links the pipeline's native source/sink and typed dispatch into the agent
//! library and runs it.
{src_mod}{sink_mod}mod typed_dispatch;

fn main() {{
    epico_master::typed::register(typed_dispatch::registry());
    epico_master::run_agent(
        epico_master::parse_args(),
        {src_expr},
        {sink_expr},
    );
}}
"#,
    );
    std::fs::write(src_dir.join("main.rs"), main_rs).context("writing agent main.rs")?;

    // Generated typed-dispatch module: concrete structs per YAML record +
    // FromEvent/ToEvent impls + per-stage registry.
    let typed_rs = emit_typed_dispatch(stages, types, fusible);
    std::fs::write(src_dir.join("typed_dispatch.rs"), typed_rs)
        .context("writing agent typed_dispatch.rs")?;

    Ok(())
}

/// Cargo-compatible crate name derived from stage name. Rust crate names
/// can't contain dashes in the name field — well, they can, but they
/// resolve to underscores in `extern crate`. Be explicit: force snake_case.
pub(crate) fn stage_crate_name(stage_name: &str) -> String {
    let mut out = String::with_capacity(stage_name.len() + 6);
    out.push_str("stage_");
    for ch in stage_name.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
        } else {
            out.push('_');
        }
    }
    out
}

fn dispatcher_name(stage_name: &str) -> String {
    format!("dispatch-{}", stage_name.trim_start_matches("fn-"))
}

/// Validate every generated namespace before creating the output directory.
/// The generator intentionally rejects collisions instead of trying to append
/// unstable suffixes: the logical name remains the clear source of artifact
/// identity and an invalid pipeline cannot overwrite an earlier stage.
fn validate_codegen_identifiers(spec: &PipelineSpec) -> Result<()> {
    use std::collections::HashMap;

    fn register(
        seen: &mut HashMap<String, String>,
        namespace: &str,
        source: &str,
        generated: String,
    ) -> Result<()> {
        if let Some(previous) = seen.insert(generated.clone(), source.to_string()) {
            anyhow::bail!(
                "generated {namespace} collision: {previous:?} and {source:?} both map to {generated:?}"
            );
        }
        Ok(())
    }

    let mut crates = HashMap::new();
    let mut dispatchers = HashMap::new();
    let mut portable_paths = HashMap::new();
    for stage in &spec.stages {
        let valid_stage = !stage.name.is_empty()
            && stage
                .name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
        if !valid_stage {
            anyhow::bail!(
                "stage name {:?} must contain only ASCII alphanumerics, '_' or '-'",
                stage.name
            );
        }
        register(
            &mut portable_paths,
            "case-insensitive filesystem stage path",
            &stage.name,
            stage.name.to_ascii_lowercase(),
        )?;
        register(
            &mut dispatchers,
            "dispatcher name",
            &stage.name,
            dispatcher_name(&stage.name),
        )?;
        if matches!(stage.source, StageSource::RustFile(_)) {
            register(
                &mut crates,
                "stage crate/artifact path",
                &stage.name,
                stage_crate_name(&stage.name),
            )?;
        }
    }

    let mut fusible_pairs = HashMap::new();
    for (a, b) in &spec.fusible {
        let fused_name = epico_engine::spec::fused_stage_name(a, b);
        register(&mut fusible_pairs, "fused stage name", &format!("{a}->{b}"), fused_name.clone())?;
        if portable_paths.contains_key(&fused_name.to_ascii_lowercase()) {
            anyhow::bail!("fused stage name {fused_name:?} collides with an existing stage");
        }
    }

    let mut wit_types = HashMap::new();
    let mut rust_types = HashMap::new();
    for (type_name, typedef) in &spec.types {
        let wit_name = to_wit_ident(type_name);
        validate_wit_ident("type", type_name, &wit_name)?;
        register(&mut wit_types, "WIT type", type_name, wit_name)?;

        let rust_name = camel_case(type_name);
        if !is_rust_identifier(&rust_name) || is_rust_keyword(&rust_name) {
            anyhow::bail!(
                "type name {type_name:?} maps to invalid generated Rust type {rust_name:?}"
            );
        }
        register(&mut rust_types, "Rust type", type_name, rust_name)?;

        let mut wit_fields = HashMap::new();
        for field_name in typedef.fields.keys() {
            if !is_rust_identifier(field_name) || is_rust_keyword(field_name) {
                anyhow::bail!(
                    "type {type_name:?} field {field_name:?} is not a supported Rust field identifier; use snake_case and avoid Rust keywords"
                );
            }
            let wit_field = to_wit_ident(field_name);
            validate_wit_ident("field", field_name, &wit_field)?;
            register(
                &mut wit_fields,
                &format!("WIT field in type {type_name:?}"),
                field_name,
                wit_field,
            )?;
        }
    }

    Ok(())
}

fn validate_wit_ident(kind: &str, source: &str, generated: &str) -> Result<()> {
    let valid = !generated.is_empty()
        && generated.split('-').all(|part| {
            let mut chars = part.chars();
            matches!(chars.next(), Some(c) if c.is_ascii_lowercase())
                && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        });
    if !valid {
        anyhow::bail!(
            "{kind} name {source:?} maps to invalid WIT identifier {generated:?}; use lowercase snake_case or kebab-case words beginning with a letter"
        );
    }
    Ok(())
}

fn is_rust_identifier(value: &str) -> bool {
    let mut chars = value.chars();
    matches!(chars.next(), Some(c) if c == '_' || c.is_ascii_alphabetic())
        && chars.all(|c| c == '_' || c.is_ascii_alphanumeric())
}

fn is_rust_keyword(value: &str) -> bool {
    matches!(
        value,
        "as" | "break" | "const" | "continue" | "crate" | "else" | "enum" |
        "extern" | "false" | "fn" | "for" | "if" | "impl" | "in" | "let" |
        "loop" | "match" | "mod" | "move" | "mut" | "pub" | "ref" | "return" |
        "self" | "Self" | "static" | "struct" | "super" | "trait" | "true" |
        "type" | "unsafe" | "use" | "where" | "while" | "async" | "await" |
        "dyn" | "abstract" | "become" | "box" | "do" | "final" | "macro" |
        "override" | "priv" | "typeof" | "unsized" | "virtual" | "yield" | "try"
    )
}

/// Generate one stage crate: Cargo.toml + wit/world.wit + src/lib.rs.
fn scaffold_rust_stage(
    crate_dir: &Path,
    stage: &StageSpec,
    user_rs: &Path,
    wit_src: &Path,
    project_root: &Path,
    types: &std::collections::BTreeMap<String, crate::config::TypeDef>,
) -> Result<()> {
    std::fs::create_dir_all(crate_dir.join("src"))?;
    std::fs::create_dir_all(crate_dir.join("wit"))?;

    // Write a per-stage WIT.
    //
    // wit-bindgen 0.34's generate! macro refuses to build when a WIT file
    // contains multiple worlds unless a `world: "..."` option is passed.
    // The shared wit/epico.wit declares fn-a/fn-b/fn-c worlds (kept for
    // the host-side binding which uses fn-a). For the guest, we want
    // exactly one world. Simplest: extract the `package` / `interface types`
    // / `interface process` sections from the shared WIT and append a
    // Write a per-stage WIT with real typed records from the pipeline's
    // types: block. Falls back to the shared all-optional WIT for legacy.
    let shared = std::fs::read_to_string(wit_src)
        .with_context(|| format!("reading shared WIT {:?}", wit_src))?;
    let stage_wit = make_typed_stage_wit(stage, types, &shared)?;
    std::fs::write(crate_dir.join("wit").join("world.wit"), stage_wit)
        .context("writing per-stage world.wit")?;

    // Cargo.toml for the stage crate.
    // - cdylib so it produces a .wasm file (wit-bindgen + wasm32-wasip2
    //   target produces a component automatically).
    // - wit-bindgen for the guest-side type generation.
    // - epico-sdk for the stage! macro.
    // - any extra crates the user declared under `deps:` for this stage.
    let sdk_path = relative_path(crate_dir, &project_root.join("epico-sdk"));
    let crate_name = stage_crate_name(&stage.name);

    let extra_deps = render_extra_deps(&stage.deps)
        .with_context(|| format!("rendering deps for stage {}", stage.name))?;

    let cargo_toml = format!(
        r#"# GENERATED by epico-cli. Do not edit directly — edit the source .rs
# or the pipeline.yaml and re-run `epico build`.
[package]
name = "{crate_name}"
version = "0.1.0"
edition = "2021"

[lib]
crate-type = ["cdylib"]

[dependencies]
wit-bindgen = "0.34"
epico-sdk = {{ path = "{sdk_path}" }}
{extra_deps}"#,
        crate_name = crate_name,
        sdk_path = sdk_path.display(),
        extra_deps = extra_deps,
    );
    std::fs::write(crate_dir.join("Cargo.toml"), cargo_toml)?;

    // src/lib.rs: include the user's .rs file verbatim. The user's file
    // invokes `epico_sdk::stage! { ... }` which expands to the full
    // component glue. The `include!` keeps the user's editing surface
    // at their original path (no copy-back synchronization).
    //
    // Use the absolute path so cargo never has to reason about how deep
    // in the target/epico/stages/<name>/src/ tree we are.
    let user_rs_abs = user_rs
        .canonicalize()
        .with_context(|| format!("resolving stage source {:?}", user_rs))?;
    let lib_rs = format!(
        r#"// GENERATED by epico-cli. Do not edit directly.
// The real source lives at: {user_rs_display}

include!("{user_rs_abs}");
"#,
        user_rs_display = user_rs.display(),
        user_rs_abs = user_rs_abs.display(),
    );
    std::fs::write(crate_dir.join("src").join("lib.rs"), lib_rs)?;

    Ok(())
}

/// Render the user's per-stage `deps:` YAML map as Cargo `[dependencies]`
/// lines. Each entry becomes one line of the form `name = <toml-value>`.
///
/// Supported value shapes (which is the subset Cargo actually accepts):
///   - YAML string                   → `"version"` (quoted TOML string)
///   - YAML mapping {k: v, ...}      → inline TOML table `{ k = v, ... }`
///   - YAML scalars inside a mapping: string / bool / int / float
///
/// Anything else (sequences, nulls, nested tables) is rejected with a
/// clear error rather than emitted as garbage TOML that cargo would
/// reject with a less useful message.
fn render_extra_deps(
    deps: &std::collections::BTreeMap<String, serde_yaml::Value>,
) -> Result<String> {
    if deps.is_empty() {
        return Ok(String::new());
    }
    let mut out = String::new();
    for (name, value) in deps {
        let rendered = yaml_to_toml_value(value)
            .with_context(|| format!("dep {:?}", name))?;
        out.push_str(&format!("{} = {}\n", name, rendered));
    }
    Ok(out)
}

/// Convert one YAML value into its TOML text representation. Intentionally
/// limited to the shapes Cargo accepts in `[dependencies]` entries.
fn yaml_to_toml_value(v: &serde_yaml::Value) -> Result<String> {
    use serde_yaml::Value;
    match v {
        Value::String(s) => Ok(format!("\"{}\"", escape_toml_string(s))),
        Value::Bool(b) => Ok(b.to_string()),
        Value::Number(n) => Ok(n.to_string()),
        Value::Mapping(m) => {
            // Inline TOML table: { k = v, k = v }
            let mut parts = Vec::with_capacity(m.len());
            for (k, val) in m {
                let k_str = k.as_str().ok_or_else(|| {
                    anyhow::anyhow!("dep table key must be a string, got {:?}", k)
                })?;
                // Inside an inline table we only support scalars and
                // (recursively) inline tables. Sequences in Cargo are rare
                // (features = [...] uses one, but features-as-array is a
                // valid use case worth supporting).
                let val_str = yaml_to_inline_toml(val)
                    .with_context(|| format!("key {:?}", k_str))?;
                parts.push(format!("{} = {}", k_str, val_str));
            }
            Ok(format!("{{ {} }}", parts.join(", ")))
        }
        Value::Null => anyhow::bail!(
            "null is not a valid dependency spec; use a version string \
             like \"1.0\" or an inline table like {{ version = \"1.0\" }}"
        ),
        Value::Sequence(_) => anyhow::bail!(
            "a top-level sequence is not a valid dependency spec; \
             use an inline table {{ version = \"...\", features = [...] }}"
        ),
        Value::Tagged(t) => yaml_to_toml_value(&t.value),
    }
}

/// Like `yaml_to_toml_value`, but additionally accepts sequences (for
/// `features = ["..."]` etc.). Used for values inside an inline table.
fn yaml_to_inline_toml(v: &serde_yaml::Value) -> Result<String> {
    use serde_yaml::Value;
    match v {
        Value::Sequence(items) => {
            let mut parts = Vec::with_capacity(items.len());
            for it in items {
                parts.push(yaml_to_inline_toml(it)?);
            }
            Ok(format!("[{}]", parts.join(", ")))
        }
        _ => yaml_to_toml_value(v),
    }
}

/// Minimal TOML string escaper: backslashes, double quotes, control chars.
/// Dependency-spec strings are short and almost always plain ASCII version
/// requirements or paths, so this doesn't need to be exhaustive.
fn escape_toml_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04X}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// Generate a per-stage WIT file from the pipeline's `types:` block.
///
/// If the stage has `in: reading, out: enriched` and the types block
/// defines both, the WIT declares concrete records for `reading` and
/// `enriched` with real fields and a `process-event` function that
/// takes the input type and returns the output type.
///
/// If the `types:` block is empty (legacy pipeline), falls back to the
/// shared WIT with the all-optional `event` record.
fn make_typed_stage_wit(
    stage: &StageSpec,
    types: &std::collections::BTreeMap<String, crate::config::TypeDef>,
    shared_wit: &str,
) -> Result<String> {
    // Fallback: if no types defined or both in/out are "event", use the
    // shared WIT's all-optional event record (Path A compatibility).
    if types.is_empty()
        || (stage.input_type == "event" && stage.output_type == "event")
    {
        return Ok(make_stage_wit_legacy(shared_wit));
    }

    let in_type = types.get(&stage.input_type).ok_or_else(|| {
        anyhow::anyhow!(
            "stage {:?} input type {:?} not found in types: block",
            stage.name,
            stage.input_type
        )
    })?;
    let out_type = types.get(&stage.output_type).ok_or_else(|| {
        anyhow::anyhow!(
            "stage {:?} output type {:?} not found in types: block",
            stage.name,
            stage.output_type
        )
    })?;

    let in_wit_name = to_wit_ident(&stage.input_type);
    let out_wit_name = to_wit_ident(&stage.output_type);

    let mut wit = String::with_capacity(2048);
    wit.push_str("// GENERATED per-stage typed WIT. Do not edit.\n");
    wit.push_str("package epico:pipeline@0.1.0;\n\n");
    wit.push_str("interface types {\n");
    emit_record(&mut wit, &in_wit_name, in_type);
    if stage.input_type != stage.output_type {
        emit_record(&mut wit, &out_wit_name, out_type);
    }
    wit.push_str(
        "    record bench-ctx {\n\
         \x20       bench-ts-wall: option<f64>,\n\
         \x20       bench-ts:      option<f64>,\n\
         \x20       bench-seq:     option<u64>,\n\
         \x20       bench-hops:    list<bench-hop>,\n\
         \x20   }\n\
         \x20   record bench-hop {\n\
         \x20       stage:    string,\n\
         \x20       enter-ts: f64,\n\
         \x20       exit-ts:  f64,\n\
         \x20   }\n",
    );
    wit.push_str("}\n\n");

    wit.push_str("interface process {\n");
    let fn_sig = if stage.state.is_some() {
        format!(
            "    process-stateful: func(ev: {in_wit_name}, bench: bench-ctx, state: option<list<u8>>) -> tuple<{out_wit_name}, bench-ctx, option<list<u8>>>;\n"
        )
    } else {
        format!(
            "    process-event: func(ev: {in_wit_name}, bench: bench-ctx) -> tuple<{out_wit_name}, bench-ctx>;\n"
        )
    };
    if stage.input_type == stage.output_type {
        wit.push_str(&format!(
            "    use types.{{{}, bench-ctx}};\n",
            in_wit_name
        ));
    } else {
        wit.push_str(&format!(
            "    use types.{{{}, {}, bench-ctx}};\n",
            in_wit_name, out_wit_name
        ));
    }
    wit.push_str(&fn_sig);
    wit.push_str("}\n\n");

    wit.push_str("world stage {\n    export process;\n}\n");

    Ok(wit)
}

/// Emit the agent's typed_dispatch.rs: one struct per YAML record type
/// (deriving the wasmtime component traits against the SAME generated WIT —
/// field iteration order is the TypeDef BTreeMap's alphabetical order, which
/// is exactly what emit_record writes), FromEvent/ToEvent impls, and a
/// registry mapping each stage to TypedStage<In, Out>.
///
/// Stages on the legacy all-optional `event` record are NOT registered
/// (mirrors make_typed_stage_wit's fallback); they keep the dynamic path.
fn emit_typed_dispatch(
    stages: &[StageSpec],
    types: &std::collections::BTreeMap<String, crate::config::TypeDef>,
    fusible: &[(String, String)],
) -> String {
    use std::collections::BTreeSet;

    let legacy = |st: &StageSpec| {
        types.is_empty() || (st.input_type == "event" && st.output_type == "event")
    };

    // Which types do non-legacy stages actually use?
    let mut used: BTreeSet<&str> = BTreeSet::new();
    for st in stages {
        if legacy(st) {
            continue;
        }
        if types.contains_key(&st.input_type) && types.contains_key(&st.output_type) {
            used.insert(st.input_type.as_str());
            used.insert(st.output_type.as_str());
        }
    }

    let mut out = String::with_capacity(4096);
    out.push_str(
        "// GENERATED by epico-cli. Do not edit — regenerated by `epico build`.\n\
         //\n\
         // Typed dispatch: concrete host-side mirrors of this pipeline's WIT\n\
         // records. Field order matches the generated WIT (TypeDef BTreeMap\n\
         // order); component names are the kebab-case WIT field names.\n\n\
         #![allow(dead_code, unused_imports, unused_mut)]\n\n\
         use std::collections::HashMap;\n\
         use std::sync::Arc;\n\
         use epico_master::typed::{\n\
             EventView, FromEvent, ToEvent, TypedDispatch, TypedStage, WireValue,\n\
         };\n\
         use wasmtime::component::{ComponentType, Lift, Lower};\n\n",
    );

    for ty_name in &used {
        let td = &types[*ty_name];
        let struct_name = camel_case(ty_name);

        out.push_str(&format!(
            "#[derive(ComponentType, Lift, Lower, Clone, Debug)]\n\
             #[component(record)]\n\
             pub struct {struct_name} {{\n"
        ));
        for (fname, ftype) in &td.fields {
            let (rust_ty, _optional, _kind) = yaml_type_to_rust(ftype);
            let wit_name = to_wit_ident(fname);
            if wit_name != *fname {
                out.push_str(&format!("    #[component(name = \"{wit_name}\")]\n"));
            }
            out.push_str(&format!("    pub {fname}: {rust_ty},\n"));
        }
        out.push_str("}\n\n");

        // FromEvent
        out.push_str(&format!(
            "impl FromEvent for {struct_name} {{\n\
             \x20   fn from_event(v: &dyn EventView) -> epico_master::typed::EventResult<Self> {{\n\
             \x20       Ok(Self {{\n"
        ));
        for (fname, ftype) in &td.fields {
            let (_rust_ty, optional, kind) = yaml_type_to_rust(ftype);
            let getter = format!("v.{kind}_field(\"{fname}\")");
            if optional {
                out.push_str(&format!("            {fname}: {getter}?,\n"));
            } else {
                out.push_str(&format!(
                    "            {fname}: {getter}?.ok_or_else(|| \
                     epico_master::typed::missing_required_field(\"{fname}\"))?,\n"
                ));
            }
        }
        out.push_str("        })\n    }\n}\n\n");

        // ToEvent
        out.push_str(&format!(
            "impl ToEvent for {struct_name} {{\n\
             \x20   fn to_fields(&self, out: &mut Vec<(&'static str, WireValue)>) {{\n"
        ));
        for (fname, ftype) in &td.fields {
            let (_rust_ty, optional, kind) = yaml_type_to_rust(ftype);
            let variant = wire_variant(kind);
            let expr = if optional {
                let inner = if kind == "str" {
                    format!("WireValue::{variant}(x.clone())")
                } else {
                    format!("WireValue::{variant}(*x)")
                };
                format!(
                    "match &self.{fname} {{ Some(x) => {inner}, None => WireValue::Absent }}"
                )
            } else if kind == "str" {
                format!("WireValue::{variant}(self.{fname}.clone())")
            } else {
                format!("WireValue::{variant}(self.{fname})")
            };
            out.push_str(&format!("        out.push((\"{fname}\", {expr}));\n"));
        }
        out.push_str("    }\n}\n\n");
    }

    // Registry
    out.push_str(
        "pub fn registry() -> HashMap<String, Arc<dyn TypedDispatch>> {\n\
         \x20   let mut m: HashMap<String, Arc<dyn TypedDispatch>> = HashMap::new();\n",
    );
    for st in stages {
        if legacy(st)
            || st.state.is_some()
            || !types.contains_key(&st.input_type)
            || !types.contains_key(&st.output_type)
        {
            continue;
        }
        let in_s = camel_case(&st.input_type);
        let out_s = camel_case(&st.output_type);
        out.push_str(&format!(
            "    m.insert(\"{name}\".to_string(), \
             Arc::new(TypedStage::<{in_s}, {out_s}>::new()));\n",
            name = st.name,
        ));
    }
    // A composed fused stage is one component `a.in -> b.out`, registered
    // under its physical name (master's `fused_stage_name`) so it runs typed.
    for (a, b) in fusible {
        let (Some(sa), Some(sb)) = (
            stages.iter().find(|st| &st.name == a),
            stages.iter().find(|st| &st.name == b),
        ) else {
            continue;
        };
        if legacy(sa)
            || legacy(sb)
            || sa.state.is_some()
            || sb.state.is_some()
            || !types.contains_key(&sa.input_type)
            || !types.contains_key(&sb.output_type)
        {
            continue;
        }
        out.push_str(&format!(
            "    m.insert(\"{a}_{b}\".to_string(), \
             Arc::new(TypedStage::<{in_s}, {out_s}>::new()));\n",
            in_s = camel_case(&sa.input_type),
            out_s = camel_case(&sb.output_type),
        ));
    }
    out.push_str("    m\n}\n");
    out
}

/// YAML field type -> (rust type, is_option, accessor kind for EventView).
fn yaml_type_to_rust(s: &str) -> (String, bool, &'static str) {
    let (base, optional) = match s.strip_suffix('?') {
        Some(inner) => (inner, true),
        None => (s, false),
    };
    let (rust, kind) = match base {
        "string" | "str" => ("String", "str"),
        "f64" | "float" | "double" => ("f64", "f64"),
        "f32" | "float32" => ("f32", "f32"),
        "u64" | "uint64" => ("u64", "u64"),
        "u32" | "uint32" | "uint" => ("u32", "u32"),
        "s64" | "int64" | "int" => ("i64", "s64"),
        "s32" | "int32" => ("i32", "s32"),
        "bool" | "boolean" => ("bool", "bool"),
        other => (other, "str"), // mirrors yaml_type_to_wit's passthrough
    };
    let rust_ty = if optional {
        format!("Option<{rust}>")
    } else {
        rust.to_string()
    };
    (rust_ty, optional, kind)
}

fn wire_variant(kind: &str) -> &'static str {
    match kind {
        "str" => "Str",
        "f64" => "F64",
        "f32" => "F32",
        "u64" => "U64",
        "u32" => "U32",
        "s64" => "S64",
        "s32" => "S32",
        _ => "Bool",
    }
}

fn camel_case(s: &str) -> String {
    s.split(['_', '-'])
        .filter(|p| !p.is_empty())
        .map(|p| {
            let mut c = p.chars();
            match c.next() {
                Some(f) => f.to_uppercase().collect::<String>() + c.as_str(),
                None => String::new(),
            }
        })
        .collect()
}

/// Emit a WIT record definition from a TypeDef.
fn emit_record(wit: &mut String, name: &str, typedef: &crate::config::TypeDef) {
    wit.push_str(&format!("    record {} {{\n", name));
    for (field_name, field_type) in &typedef.fields {
        let wit_field = to_wit_ident(field_name);
        let wit_type = yaml_type_to_wit(field_type);
        wit.push_str(&format!("        {}: {},\n", wit_field, wit_type));
    }
    wit.push_str("    }\n");
}

/// Convert a YAML type string to a WIT type.
/// Supported: string, f64, f32, u64, u32, s64, s32, bool.
/// Trailing `?` means `option<T>`.
fn yaml_type_to_wit(s: &str) -> String {
    let (base, optional) = if let Some(inner) = s.strip_suffix('?') {
        (inner, true)
    } else {
        (s, false)
    };
    let wit_base = match base {
        "string" | "str" => "string",
        "f64" | "float" | "double" => "f64",
        "f32" | "float32" => "f32",
        "u64" | "uint64" => "u64",
        "u32" | "uint32" | "uint" => "u32",
        "s64" | "int64" | "int" => "s64",
        "s32" | "int32" => "s32",
        "bool" | "boolean" => "bool",
        other => other, // pass through for user-defined types
    };
    if optional {
        format!("option<{}>", wit_base)
    } else {
        wit_base.to_string()
    }
}

/// Convert a user-facing name to a WIT identifier.
/// WIT uses kebab-case; underscores → dashes.
fn to_wit_ident(s: &str) -> String {
    s.replace('_', "-")
}

// ── Fusion glue ──────────────────────────────────────────────────────────────
//
// For each declared `fusible: a -> b` the build generates one glue component
// and composes it with both halves into a single component (`compose.rs`):
//
//   world chain {
//       import first:  <a's process-event: A_in  -> A_out>
//       import second: <b's process-event: A_out -> B_out>
//       import fuse-trace;
//       export process;                     // A_in -> B_out
//   }
//
// `first`/`second` are named imports with inline interfaces because a world
// cannot import the same interface twice. Instance subtyping lets each half's
// exported `epico:pipeline/process` satisfy them.

fn crate_safe(name: &str) -> String {
    name.chars()
        .map(|ch| if ch.is_ascii_alphanumeric() { ch.to_ascii_lowercase() } else { '_' })
        .collect()
}

/// Cargo crate (and target) name of the glue for `a -> b`.
fn glue_crate_name(a: &str, b: &str) -> String {
    format!("glue_{}_to_{}", crate_safe(a), crate_safe(b))
}

/// File stem of the composed component for `a -> b`.
fn fused_component_stem(a: &str, b: &str) -> String {
    format!("{}_to_{}", crate_safe(a), crate_safe(b))
}

/// Artifact-manifest key of the glue for `a -> b`. Cannot collide with a stage
/// name, which is a WIT-safe identifier.
fn glue_manifest_key(a: &str, b: &str) -> String {
    format!("glue:{a}->{b}")
}

/// The host-provided interface the glue calls between halves. The host stamps
/// the time of each call, which splits the one host-timed call to the fused
/// component back into one hop per logical stage.
const FUSE_TRACE_WIT: &str = "\
interface fuse-trace {
    // Half `half` (0-based) has returned and the next half is about to run.
    boundary: func(half: u32);
}
";

/// Generate one glue crate: Cargo.toml + wit/world.wit + src/lib.rs.
fn scaffold_glue_crate(
    crate_dir: &Path,
    a: &StageSpec,
    b: &StageSpec,
    types: &std::collections::BTreeMap<String, crate::config::TypeDef>,
    wit_src: &Path,
) -> Result<()> {
    std::fs::create_dir_all(crate_dir.join("src"))?;
    std::fs::create_dir_all(crate_dir.join("wit"))?;
    let shared = std::fs::read_to_string(wit_src)
        .with_context(|| format!("reading shared WIT {:?}", wit_src))?;
    let (wit, rust_types) = make_glue_wit(a, b, types, &shared)?;
    std::fs::write(crate_dir.join("wit").join("world.wit"), wit)
        .context("writing glue world.wit")?;

    let crate_name = glue_crate_name(&a.name, &b.name);
    std::fs::write(
        crate_dir.join("Cargo.toml"),
        format!(
            "# GENERATED by epico-cli: fusion glue for `{a} -> {b}`. Do not edit.\n\
             [package]\n\
             name = \"{crate_name}\"\n\
             version = \"0.1.0\"\n\
             edition = \"2021\"\n\n\
             [lib]\n\
             crate-type = [\"cdylib\"]\n\n\
             [dependencies]\n\
             wit-bindgen = \"0.34\"\n",
            a = a.name,
            b = b.name,
        ),
    )?;

    let [input, output] = rust_types;
    let types_mod = "epico::pipeline::types";
    std::fs::write(
        crate_dir.join("src").join("lib.rs"),
        format!(
            r#"// GENERATED by epico-cli: fusion glue for `{a} -> {b}`. Do not edit.
//
// Composed at build time with both halves into one component: `first` is
// `{a}`'s exported `process`, `second` is `{b}`'s.

wit_bindgen::generate!({{ world: "chain", path: "wit" }});

struct Glue;

impl exports::epico::pipeline::process::Guest for Glue {{
    fn process_event(
        ev: {types_mod}::{input},
        bench: {types_mod}::BenchCtx,
    ) -> ({types_mod}::{output}, {types_mod}::BenchCtx) {{
        // The host owns the benchmark context: each half sees the host's copy,
        // as on the host-chained path, and the copies they return are ignored.
        let (mid, _) = first::process_event(&ev, &bench);
        epico::pipeline::fuse_trace::boundary(0);
        second::process_event(&mid, &bench)
    }}
}}

export!(Glue);
"#,
            a = a.name,
            b = b.name,
        ),
    )?;
    Ok(())
}

/// The glue's WIT, plus the Rust names wit-bindgen gives its input and output
/// records. The `types` interface declares every record either half uses, so
/// it is a superset of each half's own `types` import.
fn make_glue_wit(
    a: &StageSpec,
    b: &StageSpec,
    types: &std::collections::BTreeMap<String, crate::config::TypeDef>,
    shared_wit: &str,
) -> Result<(String, [String; 2])> {
    let legacy = |st: &StageSpec| {
        types.is_empty() || (st.input_type == "event" && st.output_type == "event")
    };
    let mut wit = String::with_capacity(2048);
    wit.push_str("// GENERATED fusion-glue WIT. Do not edit.\n");
    let (input, mid, output) = match (legacy(a), legacy(b)) {
        (true, true) => {
            wit.push_str(wit_before_worlds(shared_wit));
            ("event".to_string(), "event".to_string(), "event".to_string())
        }
        (false, false) => {
            if a.output_type != b.input_type {
                anyhow::bail!(
                    "fusible pair {} -> {}: {} emits `{}` but {} consumes `{}`",
                    a.name, b.name, a.name, a.output_type, b.name, b.input_type
                );
            }
            let (input, mid, output) = (
                to_wit_ident(&a.input_type),
                to_wit_ident(&a.output_type),
                to_wit_ident(&b.output_type),
            );
            wit.push_str("package epico:pipeline@0.1.0;\n\ninterface types {\n");
            let mut emitted: Vec<&str> = Vec::new();
            for name in [&a.input_type, &a.output_type, &b.output_type] {
                if emitted.contains(&name.as_str()) {
                    continue;
                }
                let typedef = types.get(name).ok_or_else(|| {
                    anyhow::anyhow!("type {name:?} of fusible pair {} -> {} not found in types:", a.name, b.name)
                })?;
                emit_record(&mut wit, &to_wit_ident(name), typedef);
                emitted.push(name);
            }
            wit.push_str(
                "    record bench-ctx {\n\
                 \x20       bench-ts-wall: option<f64>,\n\
                 \x20       bench-ts:      option<f64>,\n\
                 \x20       bench-seq:     option<u64>,\n\
                 \x20       bench-hops:    list<bench-hop>,\n\
                 \x20   }\n\
                 \x20   record bench-hop {\n\
                 \x20       stage:    string,\n\
                 \x20       enter-ts: f64,\n\
                 \x20       exit-ts:  f64,\n\
                 \x20   }\n}\n\n",
            );
            wit.push_str(&format!(
                "interface process {{\n{}}}\n\n",
                process_event_decl(&input, &output, "    ")
            ));
            (input, mid, output)
        }
        _ => anyhow::bail!(
            "fusible pair {} -> {} mixes the legacy `event` record with typed records",
            a.name, b.name
        ),
    };

    wit.push('\n');
    wit.push_str(FUSE_TRACE_WIT);
    wit.push_str(&format!(
        "\nworld chain {{\n\
         \x20   import first: interface {{\n{first}    }}\n\
         \x20   import second: interface {{\n{second}    }}\n\
         \x20   import fuse-trace;\n\
         \x20   export process;\n}}\n",
        first = process_event_decl(&input, &mid, "        "),
        second = process_event_decl(&mid, &output, "        "),
    ));
    Ok((wit, [camel_case(&input), camel_case(&output)]))
}

/// `use` line plus `process-event` declaration for `input -> output`.
fn process_event_decl(input: &str, output: &str, indent: &str) -> String {
    let uses = if input == output {
        format!("{input}, bench-ctx")
    } else {
        format!("{input}, {output}, bench-ctx")
    };
    format!(
        "{indent}use types.{{{uses}}};\n\
         {indent}process-event: func(ev: {input}, bench: bench-ctx) -> tuple<{output}, bench-ctx>;\n"
    )
}

/// The shared WIT up to (not including) its first `world` declaration.
fn wit_before_worlds(shared: &str) -> &str {
    let mut cut = shared.len();
    let mut offset = 0;
    for line in shared.split_inclusive('\n') {
        if line.trim_start().starts_with("world ") {
            cut = offset;
            break;
        }
        offset += line.len();
    }
    &shared[..cut]
}

/// Legacy fallback: strip multi-world declarations from shared WIT,
/// add a single `world stage { export process; }`.
fn make_stage_wit_legacy(shared: &str) -> String {
    let mut out = String::with_capacity(shared.len() + 128);
    out.push_str(wit_before_worlds(shared));
    out.push_str(
        "\nworld stage {\n    export process;\n}\n",
    );
    out
}

/// Workspace Cargo.toml listing all stage crates. We also exclude the
/// `epico-sdk` crate from the workspace — it lives at the project
/// root and has its own compilation target (host-side, not wasm).
/// `resolver = "2"` is required for workspace-level target-specific
/// deps to work with wasm targets.
fn write_workspace_cargo(path: &Path, members: &[String], project_root: &Path) -> Result<()> {
    let mut toml = String::from(
        "# GENERATED by epico-cli. Workspace for all wasm stage crates.\n\
         [workspace]\n\
         resolver = \"2\"\n\
         members = [\n",
    );
    for m in members {
        toml.push_str(&format!("    \"{}\",\n", m));
    }
    toml.push_str("]\n\n");

    // profile.release: aggressive optimization since these ship as binaries.
    toml.push_str(
        "[profile.release]\n\
         opt-level = 3\n\
         lto = true\n\
         codegen-units = 1\n\
         strip = true\n",
    );

    // Suppress clippy warnings in this generated workspace. Not our code.
    let _ = project_root; // reserved for future path-based config
    std::fs::write(path, toml)?;
    Ok(())
}

/// Parse a TCP port number out of a `tcp://host:PORT` URI.
/// Returns `None` for IPC URIs or anything that doesn't match the pattern.
fn port_from_tcp_uri(uri: &str) -> Option<u16> {
    let rest = uri.strip_prefix("tcp://")?;
    let port_str = rest.rsplit_once(':')?.1;
    port_str.parse().ok()
}

/// Emit runtime.yaml — the format the existing agent consumes. This is
/// the "old format" structure: `dispatchers:` + `pipeline:`. The CLI
/// auto-allocates ports from port_base: dispatcher i gets ports
/// port_base + 3i, +1, +2 for push/pull/ctrl.
///
/// `spec.ingress` is always set (required in the new format, synthesized
/// for the old format) and is propagated to the first dispatcher as
/// `push_uri:`. That dispatcher binds only at the declared URI — no
/// parallel TCP+IPC dual bind, and no fallback to the auto-allocated
/// push_port. Inner dispatchers keep the legacy dual-bind behavior so
/// same-host workers can reach them over IPC.
fn write_runtime_yaml(
    path: &Path,
    spec: &PipelineSpec,
    wasm_by_stage: &[(String, PathBuf)],
    compile_mode: Option<&str>,
) -> Result<()> {
    use epico_engine::spec::{
        ipc_endpoint, DispatcherConfig, EdgeSpec, FusedComponent, MorphSpec, PipelineStage,
        RuntimeConfig, StageSlo,
    };

    validate_dag(spec)?;

    let node_by_name: std::collections::HashMap<&str, &NodeSpec> =
        spec.nodes.iter().map(|n| (n.name.as_str(), n)).collect();
    let node_for = |stage_idx: usize| -> &NodeSpec {
        let placement = &spec.stages[stage_idx].placement;
        node_by_name
            .get(placement.as_str())
            .copied()
            .expect("stage placement references a node that doesn't exist — parser bug")
    };
    let tcp_endpoint = |host: &str, port: u16| -> String { format!("tcp://{host}:{port}") };

    // Identify the unique in-degree-0 entry stage (do NOT assume stages[0]).
    let entry_stage_name: Option<&str> = spec
        .stages
        .iter()
        .find(|s| !spec.edges.iter().any(|(_, to)| to == &s.name))
        .map(|s| s.name.as_str());

    let mut dispatchers = Vec::with_capacity(spec.stages.len());
    let mut pipeline = Vec::with_capacity(spec.stages.len());

    for (i, stage) in spec.stages.iter().enumerate() {
        let push_port = spec.port_base + (i as u16) * 3;
        let pull_port = push_port + 1;
        let ctrl_port = push_port + 2;
        let dispatch_name = dispatcher_name(&stage.name);

        let is_entry = entry_stage_name == Some(stage.name.as_str());
        let (effective_push_port, push_uri) = if is_entry {
            let uri = spec.ingress.clone();
            let port = port_from_tcp_uri(&uri).unwrap_or(push_port);
            (port, Some(uri))
        } else {
            (push_port, None)
        };

        dispatchers.push(DispatcherConfig {
            name: dispatch_name.clone(),
            ctrl_port,
            push_port: Some(effective_push_port),
            pull_port: Some(pull_port),
            push_uri,
            credit_window: spec.credit_window,
            batch_events: spec.batch_events,
            placement: stage.placement.clone(),
        });

        let my_node = node_for(i);
        let input = if my_node.force_tcp {
            tcp_endpoint(&my_node.host, pull_port)
        } else {
            ipc_endpoint(&dispatch_name, "pull")
        };

        let succ_indices: Vec<usize> = spec
            .edges
            .iter()
            .filter(|(from, _)| *from == stage.name)
            .filter_map(|(_, to)| spec.stages.iter().position(|s| s.name == *to))
            .collect();

        let outputs: Vec<String> = if succ_indices.is_empty() {
            vec![spec.collector.clone()]
        } else {
            succ_indices
                .iter()
                .map(|&j| {
                    let next = node_for(j);
                    let next_push = spec.port_base + (j as u16) * 3;
                    let next_dispatch_name = dispatcher_name(&spec.stages[j].name);
                    if my_node.name == next.name && !my_node.force_tcp && !next.force_tcp {
                        ipc_endpoint(&next_dispatch_name, "push")
                    } else {
                        tcp_endpoint(&next.host, next_push)
                    }
                })
                .collect()
        };

        let scaling = &stage.scaling;
        pipeline.push(PipelineStage {
            name: stage.name.clone(),
            input,
            output: outputs.first().cloned(),
            outputs,
            wasm: Some(wasm_by_stage[i].1.display().to_string()),
            slo: StageSlo {
                p99_ms: Some(scaling.p99_ms),
                min_replicas: scaling.min_replicas,
                max_replicas: scaling.max_replicas,
                queue_up: Some(scaling.queue_up),
                queue_down: Some(scaling.queue_down),
                replica_capacity_eps: None,
                cooldown_up_s: Some(scaling.cooldown_up_s),
                cooldown_down_s: Some(scaling.cooldown_down_s),
                calm_window: None,
            },
            placement: stage.placement.clone(),
            fused_from: Vec::new(),
            composed_wasm: None,
            state: stage.state.clone(),
        });
    }

    let fused_dir = path
        .parent()
        .context("runtime.yaml has no parent directory")?
        .join("fused");
    let fused_components: Vec<FusedComponent> = spec
        .fusible
        .iter()
        .filter(|(a, b)| {
            let sa = spec.stages.iter().find(|s| &s.name == a);
            let sb = spec.stages.iter().find(|s| &s.name == b);
            !sa.is_some_and(|s| s.state.is_some()) && !sb.is_some_and(|s| s.state.is_some())
        })
        .map(|(a, b)| FusedComponent {
            a: a.clone(),
            b: b.clone(),
            wasm: fused_dir
                .join(format!("{}.wasm", fused_component_stem(a, b)))
                .display()
                .to_string(),
        })
        .collect();

    let morphs: Vec<MorphSpec> = spec
        .morphs
        .iter()
        .map(|m| match &m.action {
            MorphAction::Fuse(a, b) => MorphSpec {
                at_s: m.at_s,
                fuse: Some(vec![a.clone(), b.clone()]),
                split: None,
                identity: None,
            },
            MorphAction::Split(name) => MorphSpec {
                at_s: m.at_s,
                fuse: None,
                split: Some(name.clone()),
                identity: None,
            },
            MorphAction::Identity(nm) => MorphSpec {
                at_s: m.at_s,
                fuse: None,
                split: None,
                identity: Some(nm.clone()),
            },
        })
        .collect();

    let runtime_cfg = RuntimeConfig {
        pipeline,
        dispatchers,
        nodes: spec
            .nodes
            .iter()
            .map(|n| epico_engine::spec::NodeEndpointSpec {
                name: n.name.clone(),
                host: n.host.clone(),
                force_tcp: n.force_tcp,
            })
            .collect(),
        edges: spec
            .edges
            .iter()
            .map(|(from, to)| EdgeSpec {
                from: from.clone(),
                to: to.clone(),
            })
            .collect(),
        ingress: Some(spec.ingress.clone()),
        collector: Some(spec.collector.clone()),
        this_host: spec.this_host.clone(),
        resource_sample_interval_ms: spec.resource_sample_interval_ms,
        init_budget_ms: spec.init_budget_ms,
        event_budget_ms: spec.event_budget_ms,
        epoch_tick_ms: spec.epoch_tick_ms,
        compile_mode: compile_mode.unwrap_or("startup").to_string(),
        event_format: spec.event_format.clone(),
        source_format: spec.source_format.clone(),
        ingress_mode: spec.ingress_mode.clone(),
        source_threads: spec.source_threads,
        edge_impl: spec.edge_impl.clone(),
        edge_cap: spec.edge_cap,
        spsc_ring_cap: spec.spsc_ring_cap,
        fusible: spec
            .fusible
            .iter()
            .map(|(a, b)| vec![a.clone(), b.clone()])
            .collect(),
        fused_components,
        morphs,
        controller: spec.controller.clone(),
        intents: spec.intents.clone(),
        dataset_source: spec.dataset_source.clone(),
    };

    let header = format!(
        "# GENERATED by epico-cli from pipeline.yaml. Do not edit directly.\n\
         # Source package: {}\n\n",
        spec.package
    );
    let body = serde_yaml::to_string(&runtime_cfg).context("serializing runtime.yaml")?;
    std::fs::write(path, format!("{header}{body}"))?;
    Ok(())
}

/// Best-effort relative path from `from_dir` to `to`. Falls back to the
/// absolute path if they're not comparable (e.g. different drives on
/// Windows). Good enough for Cargo.toml `path = "..."` entries.
fn relative_path(from_dir: &Path, to: &Path) -> PathBuf {
    // Normalize both to absolute paths where possible.
    let from_abs = from_dir.canonicalize().unwrap_or_else(|_| from_dir.to_path_buf());
    let to_abs = to.canonicalize().unwrap_or_else(|_| to.to_path_buf());

    // Walk up from_abs until to_abs is a descendant, counting .. entries.
    let mut ups: Vec<&Path> = Vec::new();
    let mut anchor = from_abs.as_path();
    loop {
        if let Ok(rel) = to_abs.strip_prefix(anchor) {
            let mut result = PathBuf::new();
            for _ in 0..ups.len() {
                result.push("..");
            }
            result.push(rel);
            return result;
        }
        match anchor.parent() {
            Some(p) => {
                ups.push(anchor);
                anchor = p;
            }
            None => return to_abs,
        }
    }
}

/// Reject topologies the M1 runtime cannot run, with actionable messages.
///
/// Allowed: any acyclic graph with exactly one entry stage. Fan-out is
/// broadcast (every successor gets a copy) and fan-in merges into one input
/// queue per consumer stage.
fn validate_dag(spec: &PipelineSpec) -> Result<()> {
    use std::collections::{HashMap, HashSet, VecDeque};

    let names: Vec<&str> = spec.stages.iter().map(|s| s.name.as_str()).collect();

    // ── Cycles: Kahn's algorithm. A DAG is the whole premise — a cycle would
    // deadlock the EOS barrier (every stage waiting on an upstream marker).
    let mut in_deg: HashMap<&str, usize> = names.iter().map(|n| (*n, 0)).collect();
    let mut succ: HashMap<&str, Vec<&str>> = HashMap::new();
    for (from, to) in &spec.edges {
        *in_deg.get_mut(to.as_str()).expect("edge target validated at parse time") += 1;
        succ.entry(from.as_str()).or_default().push(to.as_str());
    }
    let mut queue: VecDeque<&str> = in_deg.iter()
        .filter(|(_, d)| **d == 0)
        .map(|(n, _)| *n)
        .collect();
    let mut visited = 0usize;
    let mut in_deg_work = in_deg.clone();
    while let Some(n) = queue.pop_front() {
        visited += 1;
        for m in succ.get(n).into_iter().flatten() {
            let d = in_deg_work.get_mut(*m).unwrap();
            *d -= 1;
            if *d == 0 {
                queue.push_back(m);
            }
        }
    }
    if visited != names.len() {
        let stuck: Vec<&str> = in_deg_work.iter()
            .filter(|(_, d)| **d > 0)
            .map(|(n, _)| *n)
            .collect();
        anyhow::bail!(
            "pipeline topology has a cycle (stages involved: {}). \
             `edges:` must form a DAG.",
            stuck.join(", ")
        );
    }

    // ── Exactly one entry stage. Multi-source needs ingress fan-in plumbing
    // (the loadgen/source feeds one URI), which is a later milestone.
    let sources: Vec<&str> = names.iter()
        .copied()
        .filter(|n| in_deg.get(n).copied().unwrap_or(0) == 0)
        .collect();
    match sources.len() {
        1 => {}
        0 => anyhow::bail!("pipeline has no entry stage (every stage has an inbound edge)"),
        _ => anyhow::bail!(
            "pipeline has {} entry stages ({}); exactly one is supported — \
             the source feeds a single ingress. Chain them, or wait for \
             multi-source support.",
            sources.len(),
            sources.join(", ")
        ),
    }

    // ── Weak connectivity: a stage unreachable from the entry never runs.
    let mut seen: HashSet<&str> = HashSet::new();
    let mut stack = vec![sources[0]];
    while let Some(n) = stack.pop() {
        if !seen.insert(n) {
            continue;
        }
        for m in succ.get(n).into_iter().flatten() {
            stack.push(m);
        }
    }
    let orphans: Vec<&str> = names.iter().copied().filter(|n| !seen.contains(n)).collect();
    if !orphans.is_empty() {
        anyhow::bail!(
            "stage(s) unreachable from the entry stage {:?}: {}",
            sources[0],
            orphans.join(", ")
        );
    }
    Ok(())
}
