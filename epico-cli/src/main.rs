//! epico CLI — build and run pipelines from a single YAML file.

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

mod build;
mod codegen;
mod compose;
mod config;
mod ctl;

#[derive(Parser)]
#[command(name = "epico")]
// Reads CARGO_PKG_VERSION, which the workspace supplies — so `epico --version`
// and the git tag a release is cut from share one source of truth.
#[command(version)]
#[command(about = "Build and run epico stream-processing pipelines", long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Generate stage crates and compile wasm components.
    Build {
        #[arg(short, long, default_value = "pipeline.yaml")]
        config: PathBuf,
        #[arg(long)]
        project_root: Option<PathBuf>,
        /// AOT-precompile each stage's .wasm into a .cwasm artifact.
        /// At runtime the agent skips Cranelift if .cwasm is present.
        /// Mutually exclusive with --jit.
        #[arg(long)]
        aot: bool,
        /// JIT mode: stage source is compiled to .wasm (always), but
        /// .wasm→.cwasm compilation is deferred to cold-start time.
        /// The agent writes the .cwasm on first spawn so subsequent
        /// spawns are fast. Mutually exclusive with --aot.
        #[arg(long)]
        jit: bool,
        /// Build the BASELINE arm: disable cold-start optimizations (pooling
        /// allocator, CoW memory init, Cranelift Speed, parallel compilation).
        /// They are ON by default, which is what a real deployment wants; turn
        /// them off only to reproduce cold-start decomposition figures, and say
        /// so alongside any number produced this way.
        #[arg(long)]
        no_cold_start_opt: bool,
    },
    /// Build and launch the full pipeline (dispatchers + agent).
    Run {
        #[arg(short, long, default_value = "pipeline.yaml")]
        config: PathBuf,
        #[arg(long)]
        project_root: Option<PathBuf>,
        #[arg(long, default_value = "logs")]
        log_dir: PathBuf,
        /// AOT-precompile stages before running (.wasm→.cwasm at build time).
        /// Cold-start = thread spawn + Wasm instantiation only.
        /// Mutually exclusive with --jit.
        #[arg(long)]
        aot: bool,
        /// JIT-compile stages at cold-start time (.wasm→.cwasm deferred to
        /// first spawn). Cold-start measurement includes compilation.
        /// Mutually exclusive with --aot.
        #[arg(long)]
        jit: bool,
        /// Skip the stage (re)build and launch against the .wasm already on
        /// disk. runtime.yaml is still regenerated from the pipeline YAML, so
        /// launch-time knobs (batch_events, credit_window, ports, collector,
        /// scaling caps, resource sampling) take effect immediately. Use this
        /// to sweep those without paying a wasm recompile each run. Only safe
        /// when the stage .rs sources are unchanged since the last build.
        #[arg(long)]
        no_build: bool,
        /// Build the BASELINE arm: disable cold-start optimizations (pooling
        /// allocator, CoW memory init, Cranelift Speed, parallel compilation).
        /// They are ON by default, which is what a real deployment wants; turn
        /// them off only to reproduce cold-start decomposition figures, and say
        /// so alongside any number produced this way.
        #[arg(long)]
        no_cold_start_opt: bool,
        /// Stream raw agent/source logs to the terminal instead of switching to
        /// the live dashboard (auto-disabled when stdout/stdin is not a TTY).
        #[arg(long)]
        raw_logs: bool,
    },
    /// Launch a multi-node distributed cluster (1 Coordinator + N Worker Node
    /// OS processes connected over ZMQ TCP + Worker RPC, with optional dual agents).
    Cluster {
        #[arg(short, long, default_value = "pipeline.yaml")]
        config: PathBuf,
        #[arg(long)]
        project_root: Option<PathBuf>,
        #[arg(long, default_value = "logs")]
        log_dir: PathBuf,
        #[arg(long)]
        aot: bool,
        #[arg(long)]
        jit: bool,
        #[arg(long)]
        no_build: bool,
        #[arg(long)]
        no_cold_start_opt: bool,
        #[arg(long)]
        raw_logs: bool,
        /// Comma-separated host names (first = coordinator, rest = worker nodes).
        /// Defaults to the `nodes:` list declared in `pipeline.yaml`.
        #[arg(long)]
        nodes: Option<String>,
        /// Optional `stage=host,...` initial placement overrides.
        #[arg(long)]
        placements: Option<String>,
        /// TCP Control API bind address on the Coordinator.
        #[arg(long, default_value = "127.0.0.1:0")]
        control_tcp: String,
        /// Automatically launch detached Logical + Physical Agents (`dual/run_both.py`).
        #[arg(long)]
        with_agents: bool,
        /// Optional per-host max replica slots (`node-1:8,node-2:8`) for Physical Agent.
        #[arg(long)]
        host_caps: Option<String>,
        /// Semicolon-separated CPU/NUMA pinning map per host (and optional `agents`),
        /// e.g. `host1=0,8,16,24,32,40,48,56@0;host2=4,12,20,28,36,44,52,60@2;agents=numa7`
        /// or `host1=numa0;host2=numa2;host3=numa4;host4=numa6;agents=numa7`.
        #[arg(long)]
        pin_cores: Option<String>,
    },
    /// Generate stage crates + validate components.
    Validate {
        #[arg(short, long, default_value = "pipeline.yaml")]
        config: PathBuf,
        #[arg(long)]
        project_root: Option<PathBuf>,
    },
    /// Remove the entire target/ directory.
    Clean {
        #[arg(short, long, default_value = "pipeline.yaml")]
        config: PathBuf,
        #[arg(long)]
        project_root: Option<PathBuf>,
    },
    /// Build the runtime binaries (agent + dispatcher).
    Bootstrap {
        #[arg(long)]
        project_root: Option<PathBuf>,
        /// Build the BASELINE arm: disable cold-start optimizations. They are
        /// ON by default.
        #[arg(long)]
        no_cold_start_opt: bool,
        /// Deprecated no-op: cold-start optimizations are on by default now.
        /// Accepted so existing scripts keep working; use --no-cold-start-opt
        /// to get the baseline arm instead.
        #[arg(long, hide = true)]
        cold_start_opt: bool,
    },
    /// Talk to a running pipeline's control socket or TCP control endpoint.
    /// With no subcommand: a live screen of the pipeline and the fuse agent.
    Ctl {
        /// Run directory holding control.sock. Defaults to $EPICO_RUN_DIR,
        /// then the newest logs/run_* under the current directory.
        #[arg(long, global = true)]
        run_dir: Option<PathBuf>,
        /// TCP control endpoint (`host:port`). Overrides `--run-dir` socket;
        /// defaults to `$EPICO_CONTROL_ADDR` when set.
        #[arg(long, global = true)]
        addr: Option<String>,
        /// Optional bearer token for TCP control endpoints (`$EPICO_CONTROL_TOKEN`).
        #[arg(long, global = true)]
        token: Option<String>,
        #[command(subcommand)]
        cmd: Option<ctl::CtlCmd>,
    },
    /// Run the detached optimizer (`epico-optimizer/optimizer.py`) against a live pipeline.
    Optimizer {
        /// Arguments forwarded directly to `epico-optimizer/optimizer.py`.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Commands::Build { config, project_root, aot, jit, no_cold_start_opt } =>
            cmd_build(&config, project_root.as_deref(), aot, jit, !no_cold_start_opt),
        Commands::Run { config, project_root, log_dir, aot, jit, no_build, no_cold_start_opt, raw_logs } =>
            cmd_run(&config, project_root.as_deref(), &log_dir, aot, jit, no_build,
                    !no_cold_start_opt, raw_logs),
        Commands::Cluster {
            config,
            project_root,
            log_dir,
            aot,
            jit,
            no_build,
            no_cold_start_opt,
            raw_logs,
            nodes,
            placements,
            control_tcp,
            with_agents,
            host_caps,
            pin_cores,
        } => cmd_cluster(
            &config,
            project_root.as_deref(),
            &log_dir,
            aot,
            jit,
            no_build,
            !no_cold_start_opt,
            raw_logs,
            nodes.as_deref(),
            placements.as_deref(),
            &control_tcp,
            with_agents,
            host_caps.as_deref(),
            pin_cores.as_deref(),
        ),
        Commands::Validate { config, project_root } =>
            cmd_validate(&config, project_root.as_deref()),
        Commands::Clean { config, project_root } =>
            cmd_clean(&config, project_root.as_deref()),
        Commands::Bootstrap { project_root, no_cold_start_opt, cold_start_opt } => {
            if cold_start_opt {
                eprintln!("warning: --cold-start-opt is a no-op; cold-start \
                           optimizations are enabled by default. Use \
                           --no-cold-start-opt for the baseline arm.");
            }
            cmd_bootstrap(project_root.as_deref(), !no_cold_start_opt)
        }
        Commands::Ctl { run_dir, addr, token, cmd } => {
            std::process::exit(ctl::run(run_dir, addr, token, cmd))
        }
        Commands::Optimizer { args } => std::process::exit(cmd_optimizer(&args)),
    }
}

fn cmd_optimizer(args: &[String]) -> i32 {
    let candidates = [
        PathBuf::from("epico-optimizer/optimizer.py"),
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .map(|p| p.join("epico-optimizer/optimizer.py"))
            .unwrap_or_else(|| PathBuf::from("epico-optimizer/optimizer.py")),
    ];
    let Some(script) = candidates.into_iter().find(|p| p.is_file()) else {
        eprintln!("epico optimizer: could not find epico-optimizer/optimizer.py");
        return 1;
    };
    match std::process::Command::new("python3")
        .arg(script)
        .args(args)
        .status()
    {
        Ok(status) => status.code().unwrap_or(1),
        Err(err) => {
            eprintln!("epico optimizer: failed to launch python3: {err}");
            1
        }
    }
}

fn cmd_build(config_path: &Path, project_root: Option<&Path>, aot: bool, jit: bool,
             cold_start_opt: bool) -> Result<()> {
    if aot && jit {
        anyhow::bail!("--aot and --jit are mutually exclusive");
    }
    let compile_mode: Option<&str> = if aot { Some("aot") } else if jit { Some("jit") } else { None };
    let (spec, root) = load_and_resolve(config_path, project_root)?;
    let output_dir = root.join("target").join("epico");

    let mut out = codegen::generate(&spec, &root, &output_dir, compile_mode, cold_start_opt)?;

    if out.needs_build {
        let artifacts = build::build_stages(&out.workspace_manifest)?;
        codegen::apply_compiled_stage_artifacts(&mut out, &spec, &artifacts, compile_mode)?;
    } else {
        println!("==> No Rust stages to build (all stages use prebuilt wasm).");
    }

    print_component_validation(validate_generated_components(&out, &spec)?);
    print_component_validation(compose::compose_fused_stages(&out.fused, &out.wasm_by_stage)?);

    if let Some(manifest) = &out.agent_manifest {
        build::build_agent(manifest)?;
    }

    // AOT: precompile .wasm→.cwasm now so the agent deserializes at startup.
    // JIT: remove any stale .cwasm so the agent defers compilation to cold-start.
    // Neither flag: also remove stale .cwasm (legacy startup-JIT behaviour).
    if aot {
        build::aot_compile_stages(
            &out.runtime_components(),
            &engine_settings_for(&spec, cold_start_opt),
        )?;
    } else {
        build::remove_aot_artifacts(&out.runtime_components())?;
    }

    println!("==> runtime.yaml written to {}", out.runtime_yaml.display());
    println!("==> wasm outputs:");
    for (name, path) in &out.runtime_components() {
        let exists = path.exists();
        let cwasm  = path.with_extension("cwasm");
        let cwasm_exists = cwasm.exists();
        let mode = if cwasm_exists { "AOT" } else if exists && jit { "JIT (deferred)" } else if exists { "JIT (startup)" } else { "MISSING" };
        println!(
            "    {:<20} {} ({})",
            name, path.display(), mode
        );
    }
    println!("==> Build complete.");
    Ok(())
}

fn validate_generated_components(
    output: &codegen::CodegenOutput,
    spec: &config::PipelineSpec,
) -> Result<Vec<String>> {
    let missing = output
        .wasm_by_stage
        .iter()
        .filter(|(_, path)| !path.is_file())
        .map(|(stage, path)| format!("{stage} ({})", path.display()))
        .collect::<Vec<_>>();
    if !missing.is_empty() {
        bail!("component validation cannot run; missing wasm: {}", missing.join(", "));
    }
    let stages = output
        .wasm_by_stage
        .iter()
        .map(|(name, path)| (name.clone(), path.display().to_string()))
        .collect::<Vec<_>>();
    epico_engine::validator::validate_pipeline_components(&stages, &spec.edges)
        .context("component/edge preflight failed")
}

fn print_component_validation(report: Vec<String>) {
    for line in report {
        println!("  {line}");
    }
}

fn cmd_validate(config_path: &Path, project_root: Option<&Path>) -> Result<()> {
    let (spec, root) = load_and_resolve(config_path, project_root)?;
    let output_dir = root.join("target").join("epico");
    // Validate against existing compiled stage artifacts without overwriting
    // `target/epico/runtime.yaml` or agent scaffolding.
    let wasm_by_stage: Vec<(String, PathBuf)> = spec
        .stages
        .iter()
        .map(|s| {
            let path = match &s.source {
                config::StageSource::PrebuiltWasm(p) => p.clone(),
                config::StageSource::RustFile(_) => output_dir
                    .join("target")
                    .join("wasm32-wasip2")
                    .join("release")
                    .join(format!("{}.wasm", codegen::stage_crate_name(&s.name))),
            };
            (s.name.clone(), path)
        })
        .collect();
    let missing: Vec<String> = wasm_by_stage
        .iter()
        .filter(|(_, p)| !p.is_file())
        .map(|(n, p)| format!("{n} ({})", p.display()))
        .collect();
    if !missing.is_empty() {
        bail!(
            "component validation requires compiled wasm (run `epico build` first); missing: {}",
            missing.join(", ")
        );
    }
    let stages: Vec<(String, String)> = wasm_by_stage
        .iter()
        .map(|(n, p)| (n.clone(), p.display().to_string()))
        .collect();
    print_component_validation(
        epico_engine::validator::validate_pipeline_components(&stages, &spec.edges)
            .context("component/edge preflight failed")?,
    );
    println!(
        "==> Pipeline YAML, component signatures, and all {} declared edges are valid.",
        spec.edges.len()
    );
    Ok(())
}

/// Copy the config this run executed into its own log directory.
///
/// Without this a finished run cannot say what it ran. `master.jsonl` records
/// only the path of the GENERATED `target/epico/runtime.yaml`, which the next
/// run overwrites — and a pipeline directory routinely holds several configs
/// (`pipeline.yaml`, `.morph_test.yaml`, `.controller_test.yaml`, …) differing
/// in exactly the fields that matter after the fact: `fusible:`, `morphs:`,
/// `controller:`, scaling caps. Reading a run's results against the wrong one
/// is silently wrong rather than obviously wrong.
///
/// Both files are written: the source is what a person wrote, the runtime is
/// what the agent actually consumed, and the difference between them is where
/// a generation bug would hide.
///
/// Archiving is part of run finalization: if these authoritative inputs cannot
/// be preserved, the CLI refuses to launch a run whose results would be
/// impossible to reproduce. Files are created exclusively even though the run
/// directory is already reserved, providing a second no-overwrite boundary.
fn write_exclusive(path: &Path, bytes: &[u8]) -> Result<()> {
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .with_context(|| format!("creating archived run input {}", path.display()))?;
    file.write_all(bytes)
        .with_context(|| format!("writing archived run input {}", path.display()))?;
    file.flush()
        .with_context(|| format!("flushing archived run input {}", path.display()))
}

fn archive_config(config_path: &Path, runtime_yaml: &Path, run_dir: &Path) -> Result<()> {
    let source = config_path.canonicalize().unwrap_or_else(|_| config_path.to_path_buf());
    let text = std::fs::read_to_string(config_path)
        .with_context(|| format!("reading source config {} for archival", source.display()))?;
    let stamped = format!("# source: {}\n{}", source.display(), text);
    write_exclusive(&run_dir.join("config.yaml"), stamped.as_bytes())?;

    let runtime = std::fs::read(runtime_yaml)
        .with_context(|| format!("reading generated runtime config {}", runtime_yaml.display()))?;
    write_exclusive(&run_dir.join("runtime.yaml"), &runtime)?;
    Ok(())
}

fn provenance_for_files(
    files: &[(&str, Option<&str>, &Path)],
) -> Result<Vec<serde_json::Value>> {
    let mut entries = Vec::with_capacity(files.len());
    for (kind, stage, path) in files {
        let bytes = std::fs::read(path)
            .with_context(|| format!("reading provenance input {}", path.display()))?;
        let aot_fingerprint = if *kind == "cwasm" {
            let metadata_path = epico_engine::metadata_path(path);
            if metadata_path.exists() {
                let metadata: epico_engine::ArtifactMetadata = serde_json::from_slice(
                    &std::fs::read(&metadata_path).with_context(|| {
                        format!("reading AOT metadata {}", metadata_path.display())
                    })?,
                )
                .with_context(|| format!("parsing AOT metadata {}", metadata_path.display()))?;
                Some(metadata.fingerprint)
            } else {
                None
            }
        } else {
            None
        };
        entries.push(serde_json::json!({
            "kind": kind,
            "stage": stage,
            "path": path,
            "bytes": bytes.len(),
            "sha256": epico_engine::sha256_hex(&bytes),
            "aot_fingerprint": aot_fingerprint,
        }));
    }
    Ok(entries)
}

fn capture_command(program: &str, args: &[&str], cwd: &Path) -> serde_json::Value {
    match std::process::Command::new(program).args(args).current_dir(cwd).output() {
        Ok(output) => serde_json::json!({
            "status": output.status.code(),
            "stdout": String::from_utf8_lossy(&output.stdout).trim(),
            "stderr": String::from_utf8_lossy(&output.stderr).trim(),
        }),
        Err(error) => serde_json::json!({ "error": error.to_string() }),
    }
}

fn collect_provenance_manifests(
    root: &Path,
    workspace_manifest: &Path,
    agent_manifest: Option<&Path>,
    generated_stage_crates: &[String],
) -> Result<Vec<(String, PathBuf)>> {
    let generated_root = workspace_manifest
        .parent()
        .context("generated workspace manifest has no parent")?;
    let mut manifests = vec![
        ("root-Cargo.toml".to_string(), root.join("Cargo.toml")),
        ("root-Cargo.lock".to_string(), root.join("Cargo.lock")),
        ("generated-Cargo.toml".to_string(), workspace_manifest.to_path_buf()),
        ("generated-Cargo.lock".to_string(), generated_root.join("Cargo.lock")),
    ];
    if let Some(agent_manifest) = agent_manifest {
        let agent_dir = agent_manifest
            .parent()
            .context("generated agent manifest has no parent")?;
        manifests.push(("agent-Cargo.toml".to_string(), agent_manifest.to_path_buf()));
        manifests.push(("agent-Cargo.lock".to_string(), agent_dir.join("Cargo.lock")));
    }
    for crate_name in generated_stage_crates {
        manifests.push((
            format!("stage-{crate_name}-Cargo.toml"),
            generated_root.join("stages").join(crate_name).join("Cargo.toml"),
        ));
    }
    Ok(manifests)
}

fn archive_provenance(
    root: &Path,
    source_config: &Path,
    output: &codegen::CodegenOutput,
    spec: &config::PipelineSpec,
    run_dir: &Path,
    requested_compile_mode: &str,
    cold_start_opt: bool,
    agent_binary: &Path,
    dispatcher_binary: &Path,
    source_binary: Option<&Path>,
) -> Result<()> {
    let provenance_dir = run_dir.join("provenance");
    std::fs::create_dir(&provenance_dir)
        .with_context(|| format!("creating provenance directory {}", provenance_dir.display()))?;

    let generated_stage_crates = spec
        .stages
        .iter()
        .filter_map(|stage| match stage.source {
            config::StageSource::RustFile(_) => Some(codegen::stage_crate_name(&stage.name)),
            config::StageSource::PrebuiltWasm(_) => None,
        })
        .collect::<Vec<_>>();
    let manifests = collect_provenance_manifests(
        root,
        &output.workspace_manifest,
        output.agent_manifest.as_deref(),
        &generated_stage_crates,
    )?;
    for (archive_name, path) in &manifests {
        if path.is_file() {
            let bytes = std::fs::read(path)
                .with_context(|| format!("reading provenance manifest {}", path.display()))?;
            write_exclusive(&provenance_dir.join(archive_name), &bytes)?;
        }
    }

    let mut owned_files: Vec<(String, Option<String>, PathBuf)> = Vec::new();
    owned_files.push(("source_config".into(), None, source_config.to_path_buf()));
    owned_files.push(("runtime_config".into(), None, output.runtime_yaml.clone()));
    owned_files.push(("agent_binary".into(), None, agent_binary.to_path_buf()));
    owned_files.push(("dispatcher_binary".into(), None, dispatcher_binary.to_path_buf()));
    if let Ok(cli_binary) = std::env::current_exe() {
        owned_files.push(("cli_binary".into(), None, cli_binary));
    }
    if let Some(source_binary) = source_binary {
        owned_files.push(("source_binary".into(), None, source_binary.to_path_buf()));
    }
    for stage in &spec.stages {
        let source = match &stage.source {
            config::StageSource::RustFile(path) | config::StageSource::PrebuiltWasm(path) => path,
        };
        owned_files.push(("stage_source".into(), Some(stage.name.clone()), source.clone()));
    }
    if let Some(source) = &spec.source_node {
        owned_files.push(("native_source".into(), None, source.src.clone()));
    }
    if let Some(sink) = &spec.sink_node {
        owned_files.push(("native_sink".into(), None, sink.src.clone()));
    }
    for (stage, wasm) in &output.runtime_components() {
        owned_files.push(("wasm".into(), Some(stage.clone()), wasm.clone()));
        let cwasm = wasm.with_extension("cwasm");
        if cwasm.is_file() {
            owned_files.push(("cwasm".into(), Some(stage.clone()), cwasm.clone()));
            let metadata = epico_engine::metadata_path(&cwasm);
            if metadata.is_file() {
                owned_files.push(("aot_metadata".into(), Some(stage.clone()), metadata));
            }
        }
    }
    for (_, path) in &manifests {
        if path.is_file() {
            owned_files.push(("manifest_or_lock".into(), None, path.clone()));
        }
    }
    let borrowed_files = owned_files
        .iter()
        .map(|(kind, stage, path)| (kind.as_str(), stage.as_deref(), path.as_path()))
        .collect::<Vec<_>>();
    let files = provenance_for_files(&borrowed_files)?;

    let override_names = [
        "EPICO_ADVERTISE_HOST",
        "EPICO_AUTOSCALER_IDLE_TICK_MS",
        "EPICO_AUTOSCALER_TICK_MS",
        "EPICO_CLUSTER_WORKERS",
        "EPICO_CONTROL_STRICT_ROLE",
        "EPICO_CONTROL_TCP",
        "EPICO_DYNAMIC_DISPATCH",
        "EPICO_EDGE_CAP",
        "EPICO_EDGE_IMPL",
        "EPICO_EOS_DRAIN_SECS",
        "EPICO_EPOCH_TICK_MS",
        "EPICO_EVENT_BUDGET_MS",
        "EPICO_FUSE_IMPL",
        "EPICO_INIT_BUDGET_MS",
        "EPICO_INITIAL_PLACEMENTS",
        "EPICO_INPROC_EDGES",
        "EPICO_INPROC_INGRESS",
        "EPICO_NATIVE_STAGE",
        "EPICO_RAW_TELEMETRY_MAX_BYTES",
        "EPICO_RAW_TELEMETRY_PATH",
        "EPICO_RAW_TELEMETRY_QUEUE",
        "EPICO_SOURCE_FORMAT",
        "EPICO_SOURCE_GEN",
        "EPICO_SOURCE_SECONDS",
        "EPICO_SOURCE_THREADS",
        "EPICO_SPSC_RING_CAP",
        "EPICO_THIS_HOST",
        "EPICO_VIRTUAL_HOSTS",
        "EPICO_WORKER_RPC_BIND",
    ];
    let runtime_overrides = override_names
        .iter()
        .filter_map(|name| std::env::var(name).ok().map(|value| ((*name).to_string(), value)))
        .collect::<std::collections::BTreeMap<_, _>>();
    let settings = engine_settings_for(spec, cold_start_opt);
    let document = serde_json::json!({
        "schema_version": 1,
        "requested_compile_mode": requested_compile_mode,
        "effective_compile_mode": if requested_compile_mode == "startup" {
            "jit"
        } else {
            requested_compile_mode
        },
        "aot_fallback_allowed": false,
        "engine_settings": settings,
        "effective_pipeline": {
            "edge_impl": spec.edge_impl,
            "source_format": spec.source_format,
            "event_format": spec.event_format,
            "ingress_mode": spec.ingress_mode,
            "source_threads": spec.source_threads,
            "init_budget_ms": spec.init_budget_ms,
            "event_budget_ms": spec.event_budget_ms,
            "epoch_tick_ms": spec.epoch_tick_ms,
        },
        "runtime_environment_overrides": runtime_overrides,
        "git": {
            "revision": capture_command("git", &["rev-parse", "HEAD"], root),
            "status_porcelain": capture_command("git", &["status", "--porcelain=v1"], root),
        },
        "toolchain": {
            "rustc": capture_command("rustc", &["-vV"], root),
            "cargo": capture_command("cargo", &["--version", "--verbose"], root),
        },
        "files": files,
    });
    let serialized = serde_json::to_vec_pretty(&document)?;
    write_exclusive(&run_dir.join("run-provenance.json"), &serialized)
}

fn cmd_run(
    config_path: &Path,
    project_root: Option<&Path>,
    log_dir: &Path,
    aot: bool,
    jit: bool,
    no_build: bool,
    cold_start_opt: bool,
    raw_logs: bool,
) -> Result<()> {
    if aot && jit {
        anyhow::bail!("--aot and --jit are mutually exclusive");
    }
    let compile_mode: Option<&str> = if aot { Some("aot") } else if jit { Some("jit") } else { None };
    let (spec, root) = load_and_resolve(config_path, project_root)?;
    let output_dir = root.join("target").join("epico");

    let mut out = codegen::generate(&spec, &root, &output_dir, compile_mode, cold_start_opt)?;

    if out.needs_build && !no_build {
        let artifacts = build::build_stages(&out.workspace_manifest)?;
        codegen::apply_compiled_stage_artifacts(&mut out, &spec, &artifacts, compile_mode)?;
    } else if no_build {
        if out.needs_build {
            codegen::reuse_compiled_stage_artifacts(&mut out, &spec, compile_mode)?;
        }
        // Launch-time-only change (e.g. batch_events / credit_window): skip the
        // wasm rebuild and use the .wasm already on disk. Sanity-check it exists
        // so we fail clearly rather than inside the agent.
        let missing: Vec<_> = out.wasm_by_stage.iter()
            .filter(|(_, p)| !p.exists())
            .map(|(s, _)| s.clone())
            .collect();
        if !missing.is_empty() {
            bail!(
                "--no-build but wasm is missing for stage(s): {}. Run once without \
                 --no-build to build them first.",
                missing.join(", ")
            );
        }
        println!("==> --no-build: reusing existing .wasm; runtime.yaml regenerated \
                  (launch-time config applied)");
    }

    // Composition is cheap and deterministic, so it runs on every launch, even
    // under --no-build, and AOT below always sees the current composed stages.
    let composed_report = compose::compose_fused_stages(&out.fused, &out.wasm_by_stage)?;

    // Reconcile AOT/JIT artifacts. AOT: precompile .cwasm now.
    // JIT or neither: remove stale .cwasm so agent doesn't accidentally
    // pick up an AOT artifact from a previous run.
    if aot {
        build::aot_compile_stages(
            &out.runtime_components(),
            &engine_settings_for(&spec, cold_start_opt),
        )?;
    } else {
        build::remove_aot_artifacts(&out.runtime_components())?;
    }

    // Actual component signatures and every declared edge are checked through
    // the same validator used by `epico validate` and the runtime. This happens
    // before dispatcher/agent/source construction, so an incompatible prebuilt
    // component cannot create child processes or reserve a run directory.
    print_component_validation(validate_generated_components(&out, &spec)?);
    print_component_validation(composed_report);

    // Resolve the dispatcher from Cargo's compiler-artifact stream. This is a
    // cheap fresh build when cached and remains correct under CARGO_TARGET_DIR,
    // Cargo target overrides, paths with spaces, and non-default host triples.
    let dispatcher = build::build_dispatcher(&root)?;
    let source_binary = match spec.source.as_ref() {
        Some(source) if source.kind == "loadgen" => Some(build::build_loadgen(&root)?),
        _ => None,
    };

    // Build the generated agent before capturing provenance so its independent
    // Cargo.lock exists and the archived dependency set is the one executed.
    let agent = match &out.agent_manifest {
        Some(manifest) => build::build_agent(manifest)?,
        None => build::bootstrap_runtime(&root, cold_start_opt)?.master,
    };

    let log_dir_abs = std::env::current_dir()
        .unwrap_or_else(|_| root.clone())
        .join(log_dir);

    // One directory per run, holding every component's log. The CLI is the
    // only party that knows all the processes belong to the same run — the
    // agent, its dispatchers, and the loadgen start seconds apart and would
    // each mint their own folder otherwise — so it mints the path here and
    // exports it. Children inherit the environment, which is what carries it
    // to the dispatchers the agent spawns without threading an argument
    // through the agent.
    let run_dir = epico_logger::reserve_run_dir(&log_dir_abs)
        .with_context(|| format!("reserving run directory under {}", log_dir_abs.display()))?;
    std::env::set_var(epico_logger::RUN_DIR_ENV, &run_dir);
    archive_config(config_path, &out.runtime_yaml, &run_dir)?;
    archive_provenance(
        &root,
        config_path,
        &out,
        &spec,
        &run_dir,
        compile_mode.unwrap_or("startup"),
        cold_start_opt,
        &agent,
        &dispatcher,
        source_binary.as_deref(),
    )?;
    let log_dir_abs = run_dir;

    println!("==> Log directory: {}", log_dir_abs.display());
    println!("==> Component mode: {}",
        if aot { "AOT (.cwasm precompiled)" }
        else if jit { "JIT (.wasm->.cwasm at cold-start)" }
        else { "startup-JIT (.wasm compiled at autoscaler start)" }
    );

    let live_ui = {
        #[cfg(unix)]
        {
            use std::io::IsTerminal;
            !raw_logs && std::io::stdout().is_terminal() && std::io::stdin().is_terminal()
        }
        #[cfg(not(unix))]
        {
            let _ = raw_logs;
            false
        }
    };

    let source_opt = match &spec.source {
        Some(src) => Some((
            src,
            source_binary
                .as_deref()
                .context("loadgen source binary was not resolved")?,
        )),
        None => None,
    };

    run_supervised(
        &agent,
        &out.runtime_yaml,
        &dispatcher,
        &log_dir_abs,
        source_opt,
        live_ui,
        None,
    )
}

fn expand_cpu_list(list: &str) -> Result<Vec<usize>> {
    let mut cpus = Vec::new();
    for part in list.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        if let Some((a, b)) = part.split_once('-') {
            let start: usize = a.trim().parse().with_context(|| format!("bad CPU id {a:?}"))?;
            let end: usize = b.trim().parse().with_context(|| format!("bad CPU id {b:?}"))?;
            if end < start {
                bail!("invalid CPU range {part:?}");
            }
            cpus.extend(start..=end);
        } else {
            cpus.push(part.parse().with_context(|| format!("bad CPU id {part:?}"))?);
        }
    }
    if cpus.is_empty() {
        bail!("empty CPU list {list:?}");
    }
    Ok(cpus)
}

/// Resolve `numa<N>` (physical cores on Linux NUMA node `N`, excluding SMT siblings
/// when topology files are readable) or an explicit `cores[@mem_node]` spec.
fn resolve_single_pin_spec(raw: &str) -> Result<build::PinSpec> {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed
        .strip_prefix("numa:")
        .or_else(|| trimmed.strip_prefix("numa"))
    {
        let node: u32 = rest
            .trim()
            .parse()
            .with_context(|| format!("invalid NUMA node in {trimmed:?}"))?;
        let cpulist_path = format!("/sys/devices/system/node/node{node}/cpulist");
        if let Ok(cpulist) = std::fs::read_to_string(&cpulist_path) {
            let all_cpus = expand_cpu_list(cpulist.trim())?;
            let mut phys = Vec::new();
            for &cpu in &all_cpus {
                let sib_path = format!(
                    "/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list"
                );
                if let Ok(sib_txt) = std::fs::read_to_string(&sib_path) {
                    if let Ok(sibs) = expand_cpu_list(sib_txt.trim()) {
                        if sibs.first().copied() == Some(cpu) {
                            phys.push(cpu);
                        }
                        continue;
                    }
                }
                phys.push(cpu);
            }
            let chosen = if phys.is_empty() { all_cpus } else { phys };
            let cores = chosen
                .iter()
                .map(usize::to_string)
                .collect::<Vec<_>>()
                .join(",");
            return Ok(build::PinSpec {
                cores,
                mem_node: Some(node),
            });
        }
        if cfg!(target_os = "linux") {
            bail!("could not read {cpulist_path} for {trimmed:?}");
        }
        return Ok(build::PinSpec {
            cores: format!("numa{node}"),
            mem_node: Some(node),
        });
    }

    let (cores_part, mem_node) = match trimmed.split_once('@') {
        Some((c, m)) => {
            let m_clean = m.trim().trim_start_matches("numa").trim_start_matches(':');
            let node: u32 = m_clean
                .parse()
                .with_context(|| format!("invalid @numa node in {trimmed:?}"))?;
            (c.trim(), Some(node))
        }
        None => (trimmed, None),
    };
    let _ = expand_cpu_list(cores_part)?;
    Ok(build::PinSpec {
        cores: cores_part.to_owned(),
        mem_node,
    })
}

fn parse_pin_cores_map(raw: Option<&str>) -> Result<std::collections::HashMap<String, build::PinSpec>> {
    let mut map = std::collections::HashMap::new();
    let Some(text) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(map);
    };
    for entry in text.split(';').map(str::trim).filter(|s| !s.is_empty()) {
        let Some((host, spec_s)) = entry.split_once('=') else {
            bail!(
                "invalid --pin-cores entry {entry:?}; expected `host=cores[@numa]` separated by `;`"
            );
        };
        let host = host.trim();
        if host.is_empty() {
            bail!("empty host name in --pin-cores entry {entry:?}");
        }
        map.insert(host.to_owned(), resolve_single_pin_spec(spec_s)?);
    }
    Ok(map)
}

#[allow(clippy::too_many_arguments)]
fn cmd_cluster(
    config_path: &Path,
    project_root: Option<&Path>,
    log_dir: &Path,
    aot: bool,
    jit: bool,
    no_build: bool,
    cold_start_opt: bool,
    raw_logs: bool,
    nodes_override: Option<&str>,
    placements_override: Option<&str>,
    control_tcp: &str,
    with_agents: bool,
    host_caps: Option<&str>,
    pin_cores_raw: Option<&str>,
) -> Result<()> {
    let pin_map = parse_pin_cores_map(pin_cores_raw)?;
    if aot && jit {
        anyhow::bail!("--aot and --jit are mutually exclusive");
    }
    let compile_mode: Option<&str> = if aot {
        Some("aot")
    } else if jit {
        Some("jit")
    } else {
        None
    };
    let (spec, root) = load_and_resolve(config_path, project_root)?;
    let output_dir = root.join("target").join("epico");

    let mut out = codegen::generate(&spec, &root, &output_dir, compile_mode, cold_start_opt)?;
    if out.needs_build && !no_build {
        let artifacts = build::build_stages(&out.workspace_manifest)?;
        codegen::apply_compiled_stage_artifacts(&mut out, &spec, &artifacts, compile_mode)?;
    } else if no_build {
        if out.needs_build {
            codegen::reuse_compiled_stage_artifacts(&mut out, &spec, compile_mode)?;
        }
        let missing: Vec<_> = out
            .wasm_by_stage
            .iter()
            .filter(|(_, p)| !p.exists())
            .map(|(s, _)| s.clone())
            .collect();
        if !missing.is_empty() {
            bail!(
                "--no-build but wasm is missing for stage(s): {}. Run once without --no-build.",
                missing.join(", ")
            );
        }
    }

    let composed_report = compose::compose_fused_stages(&out.fused, &out.wasm_by_stage)?;
    if aot {
        build::aot_compile_stages(
            &out.runtime_components(),
            &engine_settings_for(&spec, cold_start_opt),
        )?;
    } else {
        build::remove_aot_artifacts(&out.runtime_components())?;
    }
    print_component_validation(validate_generated_components(&out, &spec)?);
    print_component_validation(composed_report);

    let dispatcher = build::build_dispatcher(&root)?;
    let source_binary = match spec.source.as_ref() {
        Some(source) if source.kind == "loadgen" => Some(build::build_loadgen(&root)?),
        _ => None,
    };
    let agent = match &out.agent_manifest {
        Some(manifest) => build::build_agent(manifest)?,
        None => build::bootstrap_runtime(&root, cold_start_opt)?.master,
    };

    // Resolve cluster host roster: [coordinator_host, worker_1, worker_2, ...].
    let host_names: Vec<String> = match nodes_override {
        Some(raw) => raw
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect(),
        None => {
            let mut names = vec![spec.this_host.clone()];
            for n in &spec.nodes {
                if !names.contains(&n.name) {
                    names.push(n.name.clone());
                }
            }
            names
        }
    };
    if host_names.len() < 2 {
        bail!(
            "epico cluster requires at least 2 hosts (got {:?}); pass --nodes node-1,node-2 or declare multiple `nodes:` in pipeline.yaml",
            host_names
        );
    }
    let coord_host = host_names[0].clone();
    let worker_hosts = &host_names[1..];

    let log_dir_abs = std::env::current_dir()
        .unwrap_or_else(|_| root.clone())
        .join(log_dir);
    let run_dir = epico_logger::reserve_run_dir(&log_dir_abs)
        .with_context(|| format!("reserving run directory under {}", log_dir_abs.display()))?;
    archive_config(config_path, &out.runtime_yaml, &run_dir)?;
    archive_provenance(
        &root,
        config_path,
        &out,
        &spec,
        &run_dir,
        compile_mode.unwrap_or("startup"),
        cold_start_opt,
        &agent,
        &dispatcher,
        source_binary.as_deref(),
    )?;

    println!(
        "==> Cluster run directory: {} (coordinator={}, workers={})",
        run_dir.display(),
        coord_host,
        worker_hosts.join(",")
    );

    // 1. Spawn real OS processes for each remote Worker Node.
    let mut worker_children: Vec<(String, std::process::Child)> =
        Vec::with_capacity(worker_hosts.len());
    let mut worker_endpoints: Vec<String> = Vec::with_capacity(worker_hosts.len());
    for wh in worker_hosts {
        let w_dir = run_dir.join(format!("worker_{wh}"));
        std::fs::create_dir_all(&w_dir)?;
        let w_ready = w_dir.join(".ready");
        let w_rpc_file = w_dir.join("worker.rpc");
        let w_log_path = w_dir.join("worker.log");
        let w_log = std::fs::File::create(&w_log_path)?;
        let w_log_err = w_log.try_clone()?;

        let w_pin = pin_map.get(wh);
        if let Some(p) = w_pin {
            println!(
                "==> Pinning worker {wh} to cores={} mem_node={:?}",
                p.cores, p.mem_node
            );
        }
        let mut cmd = build::pinned_command(&agent, w_pin);
        cmd.arg(&out.runtime_yaml)
            .arg("--launch-dispatchers=false")
            .arg("--log-dir")
            .arg(&w_dir)
            .arg("--ready-file")
            .arg(&w_ready)
            .env(epico_logger::RUN_DIR_ENV, &w_dir)
            .env("EPICO_THIS_HOST", wh)
            .env("EPICO_WORKER_RPC_BIND", "127.0.0.1:0")
            .stdout(w_log)
            .stderr(w_log_err);
        let child = cmd
            .spawn()
            .with_context(|| format!("spawning cluster worker {wh:?}"))?;
        worker_children.push((wh.clone(), child));

        let t0 = Instant::now();
        let rpc_addr = loop {
            if w_ready.exists() && w_rpc_file.is_file() {
                if let Ok(txt) = std::fs::read_to_string(&w_rpc_file) {
                    let trimmed = txt.trim().to_owned();
                    if !trimmed.is_empty() {
                        break trimmed;
                    }
                }
            }
            if let Some((_, ref mut cur_child)) = worker_children.last_mut() {
                if let Ok(Some(status)) = cur_child.try_wait() {
                    dump_run_log_tail(&w_log_path, 40);
                    dump_run_log_tail(&w_dir.join("master.jsonl"), 20);
                    for (_, mut c) in worker_children {
                        let _ = c.kill();
                        let _ = c.wait();
                    }
                    bail!(
                        "cluster worker {wh:?} exited early ({status}); see {}",
                        w_log_path.display()
                    );
                }
            }
            if t0.elapsed() > Duration::from_secs(15) {
                dump_run_log_tail(&w_log_path, 40);
                dump_run_log_tail(&w_dir.join("master.jsonl"), 20);
                for (_, mut c) in worker_children {
                    let _ = c.kill();
                    let _ = c.wait();
                }
                bail!(
                    "cluster worker {wh:?} did not publish worker.rpc within 15 s; see {}",
                    w_log_path.display()
                );
            }
            std::thread::sleep(Duration::from_millis(25));
        };
        println!("==> Worker node {wh} ready at {rpc_addr}");
        worker_endpoints.push(format!("{wh}={rpc_addr}"));
    }

    // 2. Export Coordinator environment so `run_supervised` launches the Coordinator.
    std::env::set_var(epico_logger::RUN_DIR_ENV, &run_dir);
    std::env::set_var("EPICO_THIS_HOST", &coord_host);
    std::env::set_var("EPICO_CLUSTER_WORKERS", worker_endpoints.join(","));
    if !control_tcp.trim().is_empty() {
        std::env::set_var("EPICO_CONTROL_TCP", control_tcp.trim());
    }
    if let Some(pl) = placements_override.filter(|s| !s.trim().is_empty()) {
        std::env::set_var("EPICO_INITIAL_PLACEMENTS", pl.trim());
    }

    // 3. Optionally spawn detached Logical + Physical Agents once `control.tcp` appears.
    let mut dual_agents_child: Option<std::process::Child> = None;
    if with_agents {
        let dual_script = root.join("epico-optimizer/dual/run_both.py");
        if !dual_script.is_file() {
            for (_, mut c) in worker_children {
                let _ = c.kill();
                let _ = c.wait();
            }
            bail!("--with-agents could not find {}", dual_script.display());
        }
        let agents_pin = pin_map.get("agents");
        if let Some(p) = agents_pin {
            println!(
                "==> Pinning external Logical + Physical Agents to cores={} mem_node={:?}",
                p.cores, p.mem_node
            );
        }
        let python_path = std::env::var_os("PATH")
            .and_then(|paths| {
                std::env::split_paths(&paths)
                    .map(|d| d.join("python3"))
                    .find(|p| p.is_file())
            })
            .unwrap_or_else(|| PathBuf::from("python3"));
        let mut acmd = build::pinned_command(&python_path, agents_pin);
        acmd.arg(&dual_script)
            .arg("--run-dir")
            .arg(&run_dir)
            .arg("--hint-bus")
            .arg("udp");
        if let Some(caps) = host_caps.filter(|s| !s.trim().is_empty()) {
            acmd.arg("--host-caps").arg(caps);
        }
        if !raw_logs {
            let alog = std::fs::File::create(run_dir.join("dual_agents_stdout.log"))?;
            let alog_err = alog.try_clone()?;
            acmd.stdout(alog).stderr(alog_err);
        }
        dual_agents_child = Some(acmd.spawn().context("spawning dual/run_both.py")?);
    }

    let live_ui = {
        #[cfg(unix)]
        {
            use std::io::IsTerminal;
            !raw_logs && std::io::stdout().is_terminal() && std::io::stdin().is_terminal()
        }
        #[cfg(not(unix))]
        {
            false
        }
    };
    let source_gen_active = std::env::var("EPICO_SOURCE_GEN")
        .map(|v| matches!(v.trim(), "1" | "true" | "yes"))
        .unwrap_or(false);
    let source_opt = if source_gen_active {
        None
    } else {
        match &spec.source {
            Some(src) => Some((
                src,
                source_binary
                    .as_deref()
                    .context("loadgen source binary was not resolved")?,
            )),
            None => None,
        }
    };

    let coord_pin = pin_map.get(&coord_host);
    if let Some(p) = coord_pin {
        println!(
            "==> Pinning coordinator {coord_host} to cores={} mem_node={:?}",
            p.cores, p.mem_node
        );
    }
    let run_res = run_supervised(
        &agent,
        &out.runtime_yaml,
        &dispatcher,
        &run_dir,
        source_opt,
        live_ui,
        coord_pin,
    );

    if let Some(mut ac) = dual_agents_child {
        let _ = ac.terminate_or_kill();
    }
    for (_, mut wc) in worker_children {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Ok(Some(_)) = wc.try_wait() {
                break;
            }
            if Instant::now() >= deadline {
                let _ = wc.kill();
                let _ = wc.wait();
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    run_res
}

trait ChildCleanupExt {
    fn terminate_or_kill(&mut self) -> std::io::Result<()>;
}

impl ChildCleanupExt for std::process::Child {
    fn terminate_or_kill(&mut self) -> std::io::Result<()> {
        if self.try_wait()?.is_some() {
            return Ok(());
        }
        #[cfg(unix)]
        unsafe {
            let _ = libc::kill(self.id() as libc::pid_t, libc::SIGTERM);
        }
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline {
            if self.try_wait()?.is_some() {
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let _ = self.kill();
        let _ = self.wait();
        Ok(())
    }
}

fn engine_settings_for(
    spec: &config::PipelineSpec,
    cold_start_opt: bool,
) -> epico_engine::EngineSettings {
    let maximums = spec
        .stages
        .iter()
        .map(|stage| (stage.name.as_str(), stage.scaling.max_replicas))
        .collect::<std::collections::HashMap<_, _>>();
    let stage_max_sum = maximums.values().copied().sum::<usize>();
    let budget_max = spec
        .intents
        .as_ref()
        .and_then(|i| i.budget.as_ref())
        .and_then(|b| b.max_instances);
    let total_max = epico_engine::compute_pool_slots(
        stage_max_sum,
        spec.fusible
            .iter()
            .filter_map(|(a, b)| Some(maximums.get(a.as_str())? + maximums.get(b.as_str())?)),
        budget_max,
        3,
    );
    epico_engine::EngineSettings::new(cold_start_opt, total_max)
}

enum PeerExit {
    Agent(std::process::ExitStatus),
    Source(std::process::ExitStatus),
}

fn poll_peer_exit(
    agent: &mut std::process::Child,
    source: &mut std::process::Child,
) -> std::io::Result<Option<PeerExit>> {
    // Agent failure is the more dangerous condition because its dispatcher
    // descendants may still own sockets. Prefer it when both children became
    // ready between polls; the source status is still collected during cleanup.
    if let Some(status) = agent.try_wait()? {
        return Ok(Some(PeerExit::Agent(status)));
    }
    if let Some(status) = source.try_wait()? {
        return Ok(Some(PeerExit::Source(status)));
    }
    Ok(None)
}

fn dump_run_log_tail(run_log: &Path, max_lines: usize) {
    let Ok(text) = std::fs::read_to_string(run_log) else {
        return;
    };
    let lines: Vec<&str> = text.lines().collect();
    if lines.is_empty() {
        return;
    }
    eprintln!("==> Last lines of {}:", run_log.display());
    for line in &lines[lines.len().saturating_sub(max_lines)..] {
        eprintln!("    {line}");
    }
}

fn print_run_completion(log_dir: &Path, run_log: Option<&Path>) {
    let summary_path = log_dir.join("master_summary.json");
    if let Ok(raw) = std::fs::read_to_string(&summary_path) {
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(&raw) {
            let outcome = v["lifecycle"]["outcome"].as_str().unwrap_or("unknown");
            let events = v["counters"]["events_received"].as_u64().unwrap_or(0);
            let dur = v["duration"].as_f64().unwrap_or(0.0);
            println!(
                "==> Run complete  outcome={outcome}  events={events}  duration={dur:.1}s"
            );
            println!("    summary: {}", summary_path.display());
            if let Some(rl) = run_log {
                println!("    log:     {}", rl.display());
            }
            return;
        }
    }
    println!("==> Run complete");
    if let Some(rl) = run_log {
        println!("    log:     {}", rl.display());
    }
}

fn run_supervised(
    agent:        &Path,
    runtime_yaml: &Path,
    dispatcher:   &Path,
    log_dir:      &Path,
    source:       Option<(&config::SourceSpec, &Path)>,
    live_ui:      bool,
    coord_pin:    Option<&build::PinSpec>,
) -> Result<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    let ready_path = log_dir.join(".ready");
    if ready_path.exists() {
        let _ = std::fs::remove_file(&ready_path);
    }

    let run_log_path = log_dir.join("run.log");
    let run_log_file = if live_ui {
        Some(
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&run_log_path)
                .with_context(|| format!("opening {}", run_log_path.display()))?,
        )
    } else {
        None
    };

    println!("==> Starting agent");
    println!("    agent:      {}", agent.display());
    println!("    runtime:    {}", runtime_yaml.display());
    println!("    dispatcher: {}", dispatcher.display());
    println!("    ready-file: {}", ready_path.display());
    if live_ui {
        println!("    run-log:    {}", run_log_path.display());
    }

    let mut agent_child = build::spawn_agent_pinned(
        agent,
        runtime_yaml,
        Some(dispatcher),
        log_dir,
        &ready_path,
        run_log_file.as_ref(),
        coord_pin,
    )?;
    let agent_pid = agent_child.id();
    let mut process_group_guard = RunProcessGroupGuard::new(agent_pid);

    let sig_count = Arc::new(AtomicUsize::new(0));
    let sig_count_c = sig_count.clone();
    let _ = ctrlc::set_handler(move || {
        let n = sig_count_c.fetch_add(1, Ordering::Relaxed) + 1;
        if !live_ui {
            eprintln!("\n==> Ctrl+C received (#{n}) — propagating to children");
        }
    });

    let ready_timeout = Duration::from_secs(30);
    let start = Instant::now();
    let mut finished_before_ready: Option<std::process::ExitStatus> = None;
    loop {
        if ready_path.exists() {
            println!("==> Agent ready ({} ms)", start.elapsed().as_millis());
            break;
        }
        if let Ok(Some(status)) = agent_child.try_wait() {
            // A short native-source pipeline can finish cleanly before we
            // observe `.ready`; treat that as normal completion.
            if source.is_none() && status.success() {
                finished_before_ready = Some(status);
                break;
            }
            let _ = kill_process_group(agent_pid);
            if live_ui {
                dump_run_log_tail(&run_log_path, 40);
            }
            bail!(
                "agent exited before becoming ready (status {:?})",
                status.code()
            );
        }
        if start.elapsed() > ready_timeout {
            let _ = stop_group_and_reap(&mut agent_child, agent_pid, Duration::from_secs(5));
            if live_ui {
                dump_run_log_tail(&run_log_path, 40);
            }
            bail!("agent did not become ready within {} s", ready_timeout.as_secs());
        }
        if sig_count.load(Ordering::Relaxed) > 0 {
            let _ = stop_group_and_reap(&mut agent_child, agent_pid, Duration::from_secs(5));
            bail!("interrupted while waiting for agent readiness");
        }
        std::thread::sleep(Duration::from_millis(50));
    }

    if finished_before_ready.is_some() {
        process_group_guard.finish();
        print_run_completion(log_dir, live_ui.then_some(run_log_path.as_path()));
        return Ok(());
    }

    let mut src_child: Option<std::process::Child> = match source {
        Some((src, source_binary)) => {
            let child_res = match src.kind.as_str() {
                "loadgen" => spawn_loadgen(
                    source_binary,
                    runtime_yaml,
                    log_dir,
                    &src.params,
                    agent_pid,
                    run_log_file.as_ref(),
                ),
                other => Err(anyhow::anyhow!(
                    "unknown source kind {:?} (expected: loadgen)", other
                )),
            };
            match child_res {
                Ok(c) => Some(c),
                Err(e) => {
                    let agent_status = stop_group_and_reap(
                        &mut agent_child,
                        agent_pid,
                        Duration::from_secs(5),
                    );
                    eprintln!(
                        "==> Agent cleanup after source spawn failure: {:?}",
                        agent_status.and_then(|status| status.code())
                    );
                    return Err(e);
                }
            }
        }
        None => None,
    };

    let mut screen = if live_ui {
        Some(ctl::LiveScreen::enter(
            log_dir,
            Some(run_log_path.clone()),
            "stop",
        ))
    } else {
        None
    };

    let mut sigint_forwarded = false;

    // ── Phase 1: wait for source (or standalone native-source agent) ─────────
    let mut standalone_agent_status: Option<std::process::ExitStatus> = None;
    let source_status: Option<std::process::ExitStatus> = if let Some(ref mut src) = src_child {
        let status = loop {
            match poll_peer_exit(&mut agent_child, src)
                .context("polling orchestrated agent/source children")?
            {
                Some(PeerExit::Source(status)) => break status,
                Some(PeerExit::Agent(agent_status)) => {
                    // A fast source (e.g. `profile: tp`) can send EOS and the agent
                    // can finish draining before the source process itself exits.
                    // That is a normal completion: let the source exit on its own.
                    if agent_status.success() {
                        let deadline = Instant::now() + Duration::from_secs(5);
                        let source_exit = loop {
                            match src.try_wait() {
                                Ok(Some(status)) => break Some(status),
                                Ok(None) if Instant::now() < deadline => {
                                    std::thread::sleep(Duration::from_millis(25));
                                }
                                _ => break None,
                            }
                        };
                        if let Some(status) = source_exit.filter(|s| s.success()) {
                            standalone_agent_status = Some(agent_status);
                            break status;
                        }
                    }
                    screen.take();
                    let _ = send_sigint(src.id());
                    let source_status = wait_or_kill(src, Duration::from_secs(5));
                    if live_ui {
                        dump_run_log_tail(&run_log_path, 40);
                    }
                    bail!(
                        "agent exited while source was active (agent status {:?}, source status {:?})",
                        agent_status.code(),
                        source_status.and_then(|status| status.code())
                    );
                }
                None => {}
            }
            if let Some(ref mut sc) = screen {
                let note = (sig_count.load(Ordering::Relaxed) >= 1)
                    .then_some("SHUTTING DOWN (Ctrl+C)...");
                if sc.tick(note) == ctl::ScreenAction::Quit {
                    sig_count.fetch_add(1, Ordering::Relaxed);
                }
            }
            if sig_count.load(Ordering::Relaxed) == 1 && !sigint_forwarded {
                sigint_forwarded = true;
                if !live_ui {
                    println!("==> Forwarding SIGINT to run process group");
                }
                let _ = send_group_sigint(agent_pid);
            }
            if sig_count.load(Ordering::Relaxed) >= 2 {
                screen.take();
                eprintln!("==> Second Ctrl+C — killing children");
                let _ = kill_process_group(agent_pid);
                let _ = src.kill();
                let _ = agent_child.kill();
                let _ = src.wait();
                let _ = agent_child.wait();
                bail!("aborted by user");
            }
            std::thread::sleep(Duration::from_millis(50));
        };
        Some(status)
    } else {
        // Native-source pipeline: supervise the agent directly with the same
        // live screen and Ctrl+C handling.
        let mut kill_deadline: Option<Instant> = None;
        let status = loop {
            if let Ok(Some(status)) = agent_child.try_wait() {
                break status;
            }
            if let Some(ref mut sc) = screen {
                let note = (sig_count.load(Ordering::Relaxed) >= 1)
                    .then_some("SHUTTING DOWN (Ctrl+C)...");
                if sc.tick(note) == ctl::ScreenAction::Quit {
                    sig_count.fetch_add(1, Ordering::Relaxed);
                }
            }
            if sig_count.load(Ordering::Relaxed) == 1 && !sigint_forwarded {
                sigint_forwarded = true;
                if !live_ui {
                    println!("==> Forwarding SIGINT to run process group");
                }
                let _ = send_group_sigint(agent_pid);
                kill_deadline = Some(Instant::now() + Duration::from_secs(10));
            }
            if sig_count.load(Ordering::Relaxed) >= 2
                || kill_deadline.is_some_and(|kd| Instant::now() > kd)
            {
                screen.take();
                eprintln!("==> Force-killing agent");
                let _ = kill_process_group(agent_pid);
                let _ = agent_child.kill();
                let _ = agent_child.wait();
                bail!("aborted by user");
            }
            std::thread::sleep(Duration::from_millis(50));
        };
        standalone_agent_status = Some(status);
        None
    };

    if let Some(source_status) = source_status {
        if !source_status.success() {
            screen.take();
            let _ = send_group_sigint(agent_pid);
            let agent_status = wait_or_kill(&mut agent_child, Duration::from_secs(10));
            if live_ui {
                dump_run_log_tail(&run_log_path, 40);
            }
            bail!(
                "source exited with status {:?}; agent cleanup status {:?}",
                source_status.code(),
                agent_status.and_then(|status| status.code())
            );
        }
    }

    // ── Phase 2: wait for agent EOS drain (orchestrated source runs) ─────────
    let agent_status = if let Some(status) = standalone_agent_status {
        status
    } else {
        let user_aborted = sig_count.load(Ordering::Relaxed) >= 1;
        if user_aborted {
            if !live_ui {
                println!("==> Source exited via Ctrl+C; shutting down agent");
            }
            if !sigint_forwarded {
                let _ = send_group_sigint(agent_pid);
            }
        } else if !live_ui {
            println!(
                "==> Source exited cleanly (code {:?}); waiting for agent to drain on EOS",
                source_status.and_then(|s| s.code())
            );
        }

        let drain_grace = std::env::var("EPICO_EOS_DRAIN_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(30);
        let drain_deadline = Instant::now() + Duration::from_secs(drain_grace);
        let mut signalled = user_aborted;
        let mut kill_deadline: Option<Instant> = if user_aborted {
            Some(Instant::now() + Duration::from_secs(10))
        } else {
            None
        };

        loop {
            if let Ok(Some(status)) = agent_child.try_wait() {
                break status;
            }
            if let Some(ref mut sc) = screen {
                let note = if signalled {
                    "SHUTTING DOWN..."
                } else {
                    "DRAINING ON EOS..."
                };
                if sc.tick(Some(note)) == ctl::ScreenAction::Quit {
                    sig_count.fetch_add(1, Ordering::Relaxed);
                }
            }
            if !signalled && sig_count.load(Ordering::Relaxed) >= 1 {
                if !live_ui {
                    println!("==> Ctrl+C during drain — forwarding SIGINT to agent");
                }
                let _ = send_group_sigint(agent_pid);
                signalled = true;
                kill_deadline = Some(Instant::now() + Duration::from_secs(10));
            }
            if !signalled && Instant::now() > drain_deadline {
                if !live_ui {
                    eprintln!("==> Agent did not self-exit within {drain_grace} s of EOS — sending SIGINT");
                }
                let _ = send_group_sigint(agent_pid);
                signalled = true;
                kill_deadline = Some(Instant::now() + Duration::from_secs(10));
            }
            if let Some(kd) = kill_deadline {
                if Instant::now() > kd {
                    screen.take();
                    eprintln!("==> Agent did not shut down after SIGINT — killing");
                    let _ = kill_process_group(agent_pid);
                    let _ = agent_child.kill();
                    match agent_child.wait() {
                        Ok(status) => break status,
                        Err(error) => return Err(error).context("reaping killed agent"),
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    };

    screen.take();

    if !agent_status.success() {
        if live_ui {
            dump_run_log_tail(&run_log_path, 40);
        }
        bail!("agent exited with status {:?}", agent_status.code());
    }
    process_group_guard.finish();
    print_run_completion(log_dir, live_ui.then_some(run_log_path.as_path()));
    Ok(())
}

fn spawn_loadgen(
    loadgen:      &Path,
    runtime_yaml: &Path,
    log_dir:      &Path,
    params:       &std::collections::BTreeMap<String, serde_yaml::Value>,
    process_group: u32,
    log_output:   Option<&std::fs::File>,
) -> Result<std::process::Child> {
    if !loadgen.exists() {
        bail!(
            "epico-loadgen binary not found at {}. Run `cargo build \
             --release -p epico-loadgen` first.",
            loadgen.display()
        );
    }

    if log_output.is_none() {
        println!("==> Starting source (loadgen)");
        println!("    binary:     {}", loadgen.display());
        println!("    runtime:    {}", runtime_yaml.display());
    }

    let mut cmd = std::process::Command::new(loadgen);
    cmd.arg("--config").arg(runtime_yaml);
    cmd.arg("--log-dir").arg(log_dir);

    for (k, v) in params {
        let flag = format!("--{}", k.replace('_', "-"));
        let s = match v {
            serde_yaml::Value::Null          => continue,
            serde_yaml::Value::Bool(true)    => { cmd.arg(&flag); continue; }
            serde_yaml::Value::Bool(false)   => continue,
            serde_yaml::Value::Number(n)     => n.to_string(),
            serde_yaml::Value::String(s)     => s.clone(),
            other => {
                bail!("source param {:?} has unsupported type {:?}", k, other);
            }
        };
        cmd.arg(&flag).arg(&s);
        if log_output.is_none() {
            println!("    {} {}", flag, s);
        }
    }

    if let Some(file) = log_output {
        cmd.stdout(std::process::Stdio::from(
            file.try_clone().context("cloning run.log for loadgen stdout")?,
        ));
        cmd.stderr(std::process::Stdio::from(
            file.try_clone().context("cloning run.log for loadgen stderr")?,
        ));
    }

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(process_group as i32);
    }

    cmd.spawn()
        .with_context(|| format!("spawning {:?}", loadgen))
}

#[cfg(unix)]
fn send_sigint(pid: u32) -> std::io::Result<()> {
    let r = unsafe { libc::kill(pid as libc::pid_t, libc::SIGINT) };
    if r == 0 { Ok(()) } else { Err(std::io::Error::last_os_error()) }
}

#[cfg(unix)]
fn send_group_sigint(group: u32) -> std::io::Result<()> {
    let result = unsafe { libc::kill(-(group as libc::pid_t), libc::SIGINT) };
    if result == 0 { Ok(()) } else { Err(std::io::Error::last_os_error()) }
}

#[cfg(not(unix))]
fn send_group_sigint(group: u32) -> std::io::Result<()> { send_sigint(group) }

#[cfg(unix)]
fn kill_process_group(group: u32) -> std::io::Result<()> {
    let result = unsafe { libc::kill(-(group as libc::pid_t), libc::SIGKILL) };
    if result == 0 { Ok(()) } else { Err(std::io::Error::last_os_error()) }
}

#[cfg(not(unix))]
fn kill_process_group(_group: u32) -> std::io::Result<()> { Ok(()) }

/// Last-resort ownership boundary for an orchestrated run. All ordinary paths
/// still signal and reap their direct children so statuses remain available;
/// this guard additionally guarantees that an early `?`, error return, or
/// panic cannot leave dispatcher/source descendants in the run's process
/// group alive.
struct RunProcessGroupGuard {
    group: u32,
    armed: bool,
}

impl RunProcessGroupGuard {
    fn new(group: u32) -> Self { Self { group, armed: true } }

    fn finish(&mut self) {
        // The direct children have exited successfully. Sweep any descendant
        // that violated its parent's shutdown contract before disarming.
        let _ = kill_process_group(self.group);
        self.armed = false;
    }
}

impl Drop for RunProcessGroupGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = kill_process_group(self.group);
        }
    }
}

fn wait_or_kill(
    child: &mut std::process::Child,
    grace: std::time::Duration,
) -> Option<std::process::ExitStatus> {
    let deadline = std::time::Instant::now() + grace;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Some(status),
            Ok(None) if std::time::Instant::now() < deadline => {
                std::thread::sleep(std::time::Duration::from_millis(25));
            }
            _ => {
                let _ = child.kill();
                return child.wait().ok();
            }
        }
    }
}

fn stop_group_and_reap(
    child: &mut std::process::Child,
    process_group: u32,
    grace: std::time::Duration,
) -> Option<std::process::ExitStatus> {
    let _ = send_group_sigint(process_group);
    let deadline = std::time::Instant::now() + grace;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Some(status),
            Ok(None) if std::time::Instant::now() < deadline => {
                std::thread::sleep(std::time::Duration::from_millis(25));
            }
            _ => {
                let _ = kill_process_group(process_group);
                let _ = child.kill();
                return child.wait().ok();
            }
        }
    }
}

#[cfg(not(unix))]
fn send_sigint(_pid: u32) -> std::io::Result<()> { Ok(()) }

fn cmd_bootstrap(project_root: Option<&Path>, cold_start_opt: bool) -> Result<()> {
    let root = resolve_root_for_rootless_cmd(Path::new("pipeline.yaml"), project_root)?;

    let binaries = build::bootstrap_runtime(&root, cold_start_opt)?;
    println!("==> Bootstrap complete.");
    println!("    agent:      {}", binaries.master.display());
    println!("    dispatcher: {}", binaries.dispatcher.display());
    Ok(())
}

fn cmd_clean(config_path: &Path, project_root: Option<&Path>) -> Result<()> {
    let root = resolve_root_for_rootless_cmd(config_path, project_root)?;

    let target_dir = root.join("target").join("epico");
    if target_dir.exists() {
        std::fs::remove_dir_all(&target_dir)
            .with_context(|| format!("removing {:?}", target_dir))?;
        println!("Removed {}", target_dir.display());
    } else {
        println!("Nothing to clean at {}", target_dir.display());
    }
    Ok(())
}

fn load_and_resolve(
    config_path: &Path,
    explicit_root: Option<&Path>,
) -> Result<(config::PipelineSpec, PathBuf)> {
    let spec = config::load(config_path)?;

    let root = match explicit_root {
        Some(r) => r.canonicalize().context("resolving --project-root")?,
        None => autodetect_project_root(config_path)?,
    };

    let wit_sdk = root.join("epico-sdk").join("wit").join("epico.wit");
    let wit_legacy = root.join("wit").join("epico.wit");
    let sdk = root.join("epico-sdk").join("Cargo.toml");
    if !sdk.exists() || (!wit_sdk.exists() && !wit_legacy.exists()) {
        bail!(
            "project root {:?} is missing epico-sdk/ or the WIT file. \
             Pass --project-root explicitly if the autodetection is wrong.",
            root
        );
    }

    Ok((spec, root))
}

fn autodetect_project_root(config_path: &Path) -> Result<PathBuf> {
    let start = config_path
        .canonicalize()
        .with_context(|| format!("resolving {:?}", config_path))?;
    let mut cursor = start.parent().unwrap_or_else(|| Path::new("/"));

    for _ in 0..10 {
        if cursor.join("epico-sdk").join("Cargo.toml").exists() {
            return Ok(cursor.to_path_buf());
        }
        match cursor.parent() {
            Some(p) => cursor = p,
            None => break,
        }
    }

    bail!(
        "could not autodetect project root starting from {:?}.",
        config_path
    )
}

fn find_project_root_from_cwd() -> Result<PathBuf> {
    let cwd = std::env::current_dir()
        .context("resolving current working directory")?
        .canonicalize()
        .context("canonicalizing current working directory")?;

    let mut cursor: &Path = &cwd;
    for _ in 0..20 {
        if cursor.join("epico-sdk").join("Cargo.toml").exists()
            && cursor.join("Cargo.toml").exists()
        {
            return Ok(cursor.to_path_buf());
        }
        match cursor.parent() {
            Some(p) => cursor = p,
            None => break,
        }
    }

    bail!("not inside a epico project — walked up from {:?} without finding epico-sdk/Cargo.toml.", cwd)
}

fn resolve_root_for_rootless_cmd(
    config_path: &Path,
    explicit_root: Option<&Path>,
) -> Result<PathBuf> {
    if let Some(r) = explicit_root {
        return r.canonicalize().context("resolving --project-root");
    }

    match find_project_root_from_cwd() {
        Ok(root) => Ok(root),
        Err(cwd_err) => {
            if config_path.exists() {
                autodetect_project_root(config_path)
            } else {
                Err(cwd_err)
            }
        }
    }
}
