//! Dispatcher subprocess supervision and graceful shutdown.

use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use epico_logger::Logger;
use epico_logger::{error, info};

use crate::config::DispatcherConfig;

pub(crate) static CHILDREN: Mutex<Vec<Child>> = Mutex::new(Vec::new());
pub(crate) static SHUTDOWN: AtomicBool = AtomicBool::new(false);

pub(crate) fn install_shutdown_handler() {
    ctrlc::set_handler(|| {
        eprintln!("\n[agent] Ctrl+C received; shutting down...");
        SHUTDOWN.store(true, Ordering::SeqCst);
    })
    .expect("installing Ctrl+C handler");
}

/// Spawn all required dispatcher subprocesses. On any error, kills any
/// dispatchers already started before returning `Err` so no children leak.
pub(crate) fn spawn_dispatchers(
    dispatchers: &[DispatcherConfig],
    dispatcher_bin: &Path,
    log: &Logger,
) -> Result<()> {
    info!(log, "dispatcher binary", path = dispatcher_bin.display());

    for d in dispatchers.iter().rev() {
        let push_port = d.push_port;
        let push_uri = d.push_uri.as_deref();
        if push_uri.is_none() && push_port.is_none() {
            error!(
                log,
                "dispatcher missing both push_port and push_uri",
                name = d.name
            );
            kill_children(log);
            bail!("dispatcher {:?} missing both push_port and push_uri", d.name);
        }
        let Some(pull) = d.pull_port else {
            error!(log, "dispatcher missing pull_port", name = d.name);
            kill_children(log);
            bail!("dispatcher {:?} missing pull_port", d.name);
        };
        let ctrl = d.ctrl_port;

        let mut info_fields: Vec<(&str, String)> = vec![
            ("name", d.name.clone()),
            ("pull", pull.to_string()),
            ("ctrl", ctrl.to_string()),
        ];
        if let Some(uri) = push_uri {
            info_fields.push(("push_uri", uri.to_string()));
        }
        if let Some(p) = push_port {
            info_fields.push(("push_port", p.to_string()));
        }
        log.info(
            "starting dispatcher",
            &info_fields
                .iter()
                .map(|(k, v)| (*k, v.as_str()))
                .collect::<Vec<_>>(),
        );

        let mut cmd = Command::new(dispatcher_bin);
        cmd.arg("--name")
            .arg(&d.name)
            .arg("--pull-port")
            .arg(pull.to_string())
            .arg("--ctrl-port")
            .arg(ctrl.to_string());
        if let Some(uri) = push_uri {
            cmd.arg("--push-uri").arg(uri);
        }
        if let Some(p) = push_port {
            cmd.arg("--push-port").arg(p.to_string());
        }
        cmd.arg("--credit-window").arg(d.credit_window.to_string());
        cmd.arg("--batch-events").arg(d.batch_events.to_string());

        let child = match cmd
            .spawn()
            .with_context(|| format!("failed to spawn dispatcher {:?}", d.name))
        {
            Ok(c) => c,
            Err(e) => {
                error!(log, "failed to spawn dispatcher", name = d.name, err = e);
                kill_children(log);
                return Err(e);
            }
        };

        CHILDREN.lock().unwrap().push(child);
        std::thread::sleep(Duration::from_millis(200));
    }
    std::thread::sleep(Duration::from_millis(300));
    Ok(())
}

pub(crate) fn kill_children(log: &Logger) {
    let mut children = CHILDREN.lock().unwrap();
    if children.is_empty() {
        return;
    }
    info!(log, "killing dispatcher children", count = children.len());
    for child in children.iter_mut() {
        let _ = child.kill();
    }
    for child in children.iter_mut() {
        let _ = child.wait();
    }
    children.clear();
}

pub(crate) fn failed_dispatchers() -> Vec<String> {
    let Ok(mut children) = CHILDREN.lock() else {
        return vec!["dispatcher registry lock poisoned".to_owned()];
    };
    children
        .iter_mut()
        .filter_map(|child| match child.try_wait() {
            Ok(Some(status)) => Some(format!("pid={} status={status}", child.id())),
            Ok(None) => None,
            Err(error) => Some(format!("pid={} wait_error={error}", child.id())),
        })
        .collect()
}

pub(crate) fn resolve_dispatcher_binary(explicit: Option<&Path>) -> Result<PathBuf> {
    if let Some(p) = explicit {
        if p.exists() {
            return Ok(p.to_path_buf());
        }
        bail!("--dispatcher-bin {:?} does not exist", p);
    }

    if let Ok(env_path) = std::env::var("EPICO_DISPATCHER") {
        let p = PathBuf::from(env_path);
        if p.exists() {
            return Ok(p);
        }
    }

    let exe = std::env::current_exe()?;
    let exe_dir = exe.parent().map(|p| p.to_path_buf()).unwrap_or_default();

    let sibling = exe_dir.join("dispatcher");
    if sibling.exists() {
        return Ok(sibling);
    }

    let mut cursor = exe_dir.as_path();
    for _ in 0..8 {
        let candidate = cursor.join("target").join("release").join("dispatcher");
        if candidate.exists() {
            return Ok(candidate);
        }
        match cursor.parent() {
            Some(p) => cursor = p,
            None => break,
        }
    }

    bail!(
        "dispatcher binary not found next to agent ({:?}) or at target/release/dispatcher. \
         Run `cargo build --release --workspace` first.",
        exe_dir
    )
}
