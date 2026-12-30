//! Build orchestration: invokes `cargo` to compile stage crates to
//! wasm32-wasip2 components. Thin wrapper around `std::process::Command`
//! that gives useful error messages.

use anyhow::{bail, Context, Result};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

#[derive(Clone, Copy)]
enum ArtifactExpectation<'a> {
    Executable { target_name: &'a str },
    WasmCdylibs,
}

fn artifact_from_message(
    message: &serde_json::Value,
    expectation: ArtifactExpectation<'_>,
) -> Option<PathBuf> {
    if message.get("reason")?.as_str()? != "compiler-artifact" {
        return None;
    }
    let target = message.get("target")?;
    let name = target.get("name")?.as_str()?;
    let kinds = target.get("kind")?.as_array()?;
    match expectation {
        ArtifactExpectation::Executable { target_name }
            if name == target_name && kinds.iter().any(|kind| kind.as_str() == Some("bin")) =>
        {
            message.get("executable")?.as_str().map(PathBuf::from)
        }
        ArtifactExpectation::WasmCdylibs
            if kinds.iter().any(|kind| kind.as_str() == Some("cdylib")) =>
        {
            message
                .get("filenames")?
                .as_array()?
                .iter()
                .filter_map(|filename| filename.as_str())
                .find(|filename| filename.ends_with(".wasm"))
                .map(PathBuf::from)
        }
        _ => None,
    }
}

/// Execute Cargo with its stable JSON message stream, forwarding rendered
/// compiler diagnostics while retaining only the authoritative artifact paths.
fn run_cargo_for_artifacts(
    mut command: Command,
    expectation: ArtifactExpectation<'_>,
    failure_context: &str,
) -> Result<Vec<PathBuf>> {
    command
        .arg("--message-format=json-render-diagnostics")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    let mut child = command
        .spawn()
        .context("failed to invoke `cargo` — is it installed and on PATH?")?;
    let stdout = child.stdout.take().context("Cargo stdout pipe was unavailable")?;
    let mut artifacts = Vec::new();
    for line in BufReader::new(stdout).lines() {
        let line = line.context("reading Cargo JSON output")?;
        match serde_json::from_str::<serde_json::Value>(&line) {
            Ok(message) => {
                if let Some(rendered) = message
                    .get("message")
                    .and_then(|value| value.get("rendered"))
                    .and_then(|value| value.as_str())
                {
                    eprint!("{rendered}");
                }
                if let Some(path) = artifact_from_message(&message, expectation) {
                    if !artifacts.contains(&path) {
                        artifacts.push(path);
                    }
                }
            }
            Err(_) => println!("{line}"),
        }
    }
    let status = child.wait().context("waiting for Cargo")?;
    if !status.success() {
        bail!("{failure_context} (exit code {:?})", status.code());
    }

    match expectation {
        ArtifactExpectation::Executable { target_name } => match artifacts.len() {
            1 => Ok(artifacts),
            0 => bail!("Cargo succeeded but produced no executable for target {target_name:?}"),
            n => bail!("Cargo produced {n} executables for target {target_name:?}; expected 1"),
        },
        ArtifactExpectation::WasmCdylibs => {
            if artifacts.is_empty() {
                bail!("Cargo succeeded but produced no wasm32-wasip2 cdylib artifacts");
            }
            Ok(artifacts)
        }
    }
}

/// Run `cargo build --release --target wasm32-wasip2` against the
/// generated workspace manifest. Returns Ok(()) on success; returns
/// an error with cargo's stderr attached on failure.
pub fn build_stages(workspace_manifest: &Path) -> Result<Vec<PathBuf>> {
    println!("==> Building stage components (target: wasm32-wasip2)");
    println!("    manifest: {}", workspace_manifest.display());

    let mut command = Command::new("cargo");
    command
        .arg("build")
        .arg("--release")
        .arg("--target")
        .arg("wasm32-wasip2")
        .arg("--manifest-path")
        .arg(workspace_manifest);
    run_cargo_for_artifacts(
        command,
        ArtifactExpectation::WasmCdylibs,
        "cargo stage build failed; common causes include a missing wasm32-wasip2 target, a wit-bindgen mismatch, or invalid stage source",
    )
}

/// Build the generated per-pipeline agent crate for the host target and return
/// the path to its binary. This is the agent that has the pipeline's native
/// source/sink compiled in (option A); `epico run` launches it instead of the
/// stock `master`. Built into the agent crate's own target/ dir.
pub fn build_agent(agent_manifest: &Path) -> Result<PathBuf> {
    println!("==> Building per-pipeline agent (native source/sink, host target)");
    println!("    manifest: {}", agent_manifest.display());

    let mut command = Command::new("cargo");
    command
        .arg("build")
        .arg("--release")
        .arg("--manifest-path")
        .arg(agent_manifest);
    let mut artifacts = run_cargo_for_artifacts(
        command,
        ArtifactExpectation::Executable { target_name: "epico-agent" },
        "agent build failed; check the generated source/sink implementations and dependencies",
    )?;
    let bin = artifacts.pop().expect("artifact parser enforces one executable");
    if !bin.exists() {
        bail!("Cargo reported an agent binary that does not exist at {}", bin.display());
    }
    Ok(bin)
}
/// At runtime the agent prefers the .cwasm if present and skips Cranelift
/// entirely (Component::deserialize_file instead of Component::from_file).
///
/// Uses `Engine::precompile_component` with the shared engine-settings
/// contract. The runtime still validates the source hash, target/CPU profile,
/// Wasmtime version, and compile-relevant settings before deserialization;
/// matching a library version alone is not a compatibility guarantee.
pub fn aot_compile_stages(
    wasm_paths: &[(String, PathBuf)],
    settings: &epico_engine::EngineSettings,
) -> Result<()> {
    println!("==> AOT precompiling stages (.wasm → .cwasm)");
    println!("    wasmtime: {}", epico_engine::WASMTIME_VERSION);
    println!("    engine fingerprint profile: {}", if settings.cold_start_opt {
        "cold-start-opt"
    } else {
        "baseline"
    });

    let engine = settings.build_engine()
        .context("failed to create shared Wasmtime engine for AOT compilation")?;

    let mut compiled = 0;
    for (stage_name, wasm_path) in wasm_paths {
        if !wasm_path.exists() {
            bail!(
                "explicit AOT requested but wasm for stage `{stage_name}` is missing at {}",
                wasm_path.display()
            );
        }
        let cwasm_path = wasm_path.with_extension("cwasm");
        println!(
            "    [{:<12}] {} → {}",
            stage_name,
            wasm_path.file_name().unwrap().to_string_lossy(),
            cwasm_path.file_name().unwrap().to_string_lossy()
        );

        let wasm_bytes = std::fs::read(wasm_path)
            .with_context(|| format!("failed to read {}", wasm_path.display()))?;
        let cwasm_bytes = engine
            .precompile_component(&wasm_bytes)
            .with_context(|| format!("AOT compilation failed for {}", wasm_path.display()))?;
        let write_atomic = |path: &Path, bytes: &[u8]| -> Result<()> {
            let tmp = path.with_extension(format!("tmp-{}", std::process::id()));
            std::fs::write(&tmp, bytes)
                .with_context(|| format!("failed to write {}", tmp.display()))?;
            std::fs::rename(&tmp, path)
                .with_context(|| format!("failed to publish {}", path.display()))?;
            Ok(())
        };
        write_atomic(&cwasm_path, &cwasm_bytes)?;
        let metadata = epico_engine::ArtifactMetadata::new(settings.clone(), &wasm_bytes);
        let metadata_path = epico_engine::metadata_path(&cwasm_path);
        write_atomic(&metadata_path, &serde_json::to_vec_pretty(&metadata)?)?;

        compiled += 1;
    }

    println!("==> AOT compiled {} component(s)", compiled);
    Ok(())
}

/// Remove any .cwasm files next to the given .wasm paths. Used when
/// switching back to JIT mode so stale AOT artifacts don't get picked up
/// by the agent's "cwasm if present, else wasm" loader.
pub fn remove_aot_artifacts(wasm_paths: &[(String, PathBuf)]) -> Result<()> {
    let mut removed = 0;
    for (_, wasm_path) in wasm_paths {
        let cwasm = wasm_path.with_extension("cwasm");
        if cwasm.exists() {
            std::fs::remove_file(&cwasm)
                .with_context(|| format!("removing {:?}", cwasm))?;
            removed += 1;
        }
        let metadata = epico_engine::metadata_path(&cwasm);
        if metadata.exists() {
            std::fs::remove_file(&metadata)
                .with_context(|| format!("removing {:?}", metadata))?;
        }
    }
    if removed > 0 {
        println!("==> Removed {} stale .cwasm artifact(s)", removed);
    }
    Ok(())
}

/// Build the runtime binaries (agent + dispatcher) from the workspace
/// root. Used by `epico bootstrap` and by `epico run` when the
/// binaries are missing.
pub struct RuntimeBinaries {
    pub master: PathBuf,
    pub dispatcher: PathBuf,
}

fn build_runtime_binary(
    workspace_root: &Path,
    package: &str,
    target_name: &str,
    no_default_features: bool,
) -> Result<PathBuf> {
    let manifest = workspace_root.join("Cargo.toml");
    let mut command = Command::new("cargo");
    command
        .arg("build")
        .arg("--release")
        .arg("--manifest-path")
        .arg(&manifest)
        .arg("-p")
        .arg(package);
    if no_default_features {
        command.arg("--no-default-features");
    }
    let mut artifacts = run_cargo_for_artifacts(
        command,
        ArtifactExpectation::Executable { target_name },
        &format!("cargo build failed for runtime package `{package}`"),
    )?;
    let binary = artifacts.pop().expect("artifact parser enforces one executable");
    if !binary.is_file() {
        bail!("Cargo reported a runtime binary that does not exist at {}", binary.display());
    }
    Ok(binary)
}

pub fn build_dispatcher(workspace_root: &Path) -> Result<PathBuf> {
    build_runtime_binary(workspace_root, "dispatcher", "dispatcher", false)
}

pub fn build_loadgen(workspace_root: &Path) -> Result<PathBuf> {
    build_runtime_binary(workspace_root, "epico-loadgen", "epico-loadgen", false)
}

pub fn bootstrap_runtime(workspace_root: &Path, cold_start_opt: bool) -> Result<RuntimeBinaries> {
    println!("==> Building runtime (agent + dispatcher)");
    println!("    workspace: {}", workspace_root.display());
    if cold_start_opt {
        println!("    cold-start-opt: enabled (default)");
    } else {
        println!("    cold-start-opt: DISABLED (baseline arm)");
    }

    let manifest = workspace_root.join("Cargo.toml");
    if !manifest.exists() {
        bail!(
            "workspace Cargo.toml not found at {:?}. \
             Is this a Epico project root?",
            manifest
        );
    }

    // `master` enables cold-start-opt by DEFAULT, so the flag to pass is the
    // opt-out. `dispatcher` declares no features, so turning defaults off for
    // the whole selection affects only `master`.
    //
    // Note this shapes `target/release/master`, which `epico run` does not
    // execute — it launches the generated per-pipeline agent, whose own
    // manifest carries the same choice (see codegen's `scaffold_agent_crate`).
    // Both are built the same way so a stray `master` binary can never disagree
    // with the agent about what was measured.
    let master = build_runtime_binary(
        workspace_root,
        "master",
        "master",
        !cold_start_opt,
    )?;
    let dispatcher = build_dispatcher(workspace_root)?;
    Ok(RuntimeBinaries { master, dispatcher })
}

/// Optional CPU / NUMA pinning directive for a spawned node process.
#[derive(Clone, Debug)]
pub struct PinSpec {
    pub cores: String,
    pub mem_node: Option<u32>,
}

fn command_exists(bin: &str) -> bool {
    std::env::var_os("PATH")
        .map(|paths| std::env::split_paths(&paths).any(|dir| dir.join(bin).is_file()))
        .unwrap_or(false)
}

fn numa_node_has_memory(node: u32) -> bool {
    let path = format!("/sys/devices/system/node/node{node}/meminfo");
    let Ok(text) = std::fs::read_to_string(path) else {
        return false;
    };
    // Match e.g. `Node 2 MemTotal:       0 kB`
    for line in text.lines() {
        if let Some((_, rest)) = line.split_once("MemTotal:") {
            let kb: u64 = rest
                .split_whitespace()
                .next()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            return kb > 0;
        }
    }
    false
}

/// Build a `Command` optionally wrapped in `numactl` or `taskset -c` on Linux.
/// Both `numactl` and `taskset` `execvp` directly into `program`, preserving PID
/// and process-group leadership.
pub fn pinned_command(program: &Path, pin: Option<&PinSpec>) -> Command {
    let Some(spec) = pin else {
        return Command::new(program);
    };
    if !cfg!(target_os = "linux") {
        eprintln!(
            "==> [pin-cores] note: CPU/NUMA pinning ({}) skipped on non-Linux host",
            spec.cores
        );
        return Command::new(program);
    }
    if command_exists("numactl") {
        let mut cmd = Command::new("numactl");
        cmd.arg(format!("--physcpubind={}", spec.cores));
        match spec.mem_node {
            Some(node) if numa_node_has_memory(node) => {
                cmd.arg(format!("--preferred={node}"));
            }
            _ => {
                // Memoryless EPYC die or no explicit node: allocate from the
                // nearest populated memory controller on the pinned socket.
                cmd.arg("--localalloc");
            }
        }
        cmd.arg(program);
        return cmd;
    }
    if command_exists("taskset") {
        let mut cmd = Command::new("taskset");
        cmd.arg("-c").arg(&spec.cores).arg(program);
        return cmd;
    }
    eprintln!(
        "==> [pin-cores] warning: neither `numactl` nor `taskset` found in PATH; running unpinned"
    );
    Command::new(program)
}

pub fn spawn_agent_pinned(
    agent_path:      &Path,
    runtime_yaml:    &Path,
    dispatcher_path: Option<&Path>,
    log_dir:         &Path,
    ready_file:      &Path,
    log_output:      Option<&std::fs::File>,
    pin:             Option<&PinSpec>,
) -> Result<std::process::Child> {
    let mut cmd = pinned_command(agent_path, pin);
    cmd.arg(runtime_yaml);
    cmd.arg("--log-dir").arg(log_dir);
    cmd.arg("--ready-file").arg(ready_file);
    if let Some(dp) = dispatcher_path {
        cmd.arg("--dispatcher-bin").arg(dp);
    }
    if let Some(file) = log_output {
        cmd.stdout(Stdio::from(file.try_clone().context("cloning run.log for agent stdout")?));
        cmd.stderr(Stdio::from(file.try_clone().context("cloning run.log for agent stderr")?));
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // The agent leads a run-scoped process group. Dispatchers inherit it,
        // and the orchestrated source explicitly joins it, so cancellation can
        // target this run and its descendants without touching unrelated jobs.
        cmd.process_group(0);
    }
    cmd.spawn()
        .with_context(|| format!("failed to spawn agent at {:?}", agent_path))
}
