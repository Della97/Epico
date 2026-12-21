//! Resource sampler. Spawns a background thread that polls the agent
//! process's CPU and RSS once per second via the `sysinfo` crate and
//! pushes the samples into `RunTelemetry`. Cross-platform (Linux +
//! macOS) without per-OS `/proc` vs. Mach code in the hot path.
//!
//! Overhead is dominated by sysinfo's `refresh_process` call (a few ms
//! per tick) — negligible at 1 Hz. The sampler starts immediately after
//! the agent's startup sequence and terminates when the shared
//! `running` flag flips to false.
//!
//! The t_s field on each sample is *seconds since test_start*, so the
//! sample series aligns with the other per-stage timestamps emitted by
//! the autoscaler and collector.

use super::{push_bounded, ResourceSample, RunTelemetry, RESOURCE_SAMPLE_CAP};
use epico_logger::Logger;
use epico_logger::{info, warn};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use sysinfo::{Pid, ProcessRefreshKind, System};

/// Owned resource-sampler task. Shutdown clears the shared run flag, wakes an
/// interval wait immediately, and joins the thread before telemetry is read for
/// finalization.
pub(crate) struct ResourceSampler {
    running: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl ResourceSampler {
    pub(crate) fn shutdown(&mut self) -> std::thread::Result<()> {
        self.running.store(false, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            handle.thread().unpark();
            handle.join()
        } else {
            Ok(())
        }
    }

}

impl Drop for ResourceSampler {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

/// Start the sampler thread and return its owner.
///
/// `interval_ms` is the cadence between samples. A value of 0 means the
/// caller has chosen to disable resource sampling; that's handled at the
/// call site (we don't spawn at all), so this function asserts a positive
/// interval and panics otherwise to surface call-site bugs immediately.
pub(crate) fn spawn(
    telemetry:   Arc<Mutex<RunTelemetry>>,
    running:     Arc<AtomicBool>,
    test_start:  Instant,
    interval_ms: u64,
    log:         Logger,
) -> ResourceSampler {
    assert!(
        interval_ms > 0,
        "resources::spawn called with interval_ms=0 — caller should skip the spawn entirely",
    );
    let task_running = running.clone();
    let handle = std::thread::spawn(move || {
        sample_loop(telemetry, task_running, test_start, interval_ms, log)
    });
    ResourceSampler { running, handle: Some(handle) }
}

/// Read this process's resident set without retaining a long-lived sampler.
/// Summary construction uses the snapshots to include its own allocation peak
/// in the run's memory budget.
pub(crate) fn current_rss_bytes() -> Option<u64> {
    let pid = Pid::from_u32(std::process::id());
    let mut system = System::new();
    system.refresh_process_specifics(pid, ProcessRefreshKind::new().with_memory());
    system.process(pid).map(sysinfo::Process::memory)
}

fn sample_loop(
    telemetry:   Arc<Mutex<RunTelemetry>>,
    running:     Arc<AtomicBool>,
    test_start:  Instant,
    interval_ms: u64,
    log:         Logger,
) {
    let pid = Pid::from_u32(std::process::id());
    let kind = ProcessRefreshKind::new().with_cpu().with_memory();
    let mut sys = System::new();
    let cpu_norm_cpus = detect_available_cpus();

    // First refresh establishes baseline CPU counters for this PID only.
    sys.refresh_process_specifics(pid, kind);
    std::thread::park_timeout(Duration::from_millis(interval_ms));

    info!(log, "resource sampler started",
          interval_ms = interval_ms,
          pid = pid.as_u32(),
          cpu_norm_cpus = cpu_norm_cpus);

    while running.load(Ordering::Relaxed) {
        sys.refresh_process_specifics(pid, kind);

        let sample = match sys.process(pid) {
            Some(p) => ResourceSample {
                t_s:       test_start.elapsed().as_secs_f64(),
                // sysinfo reports process CPU in core-percent units
                // (100 == one saturated core). Normalize by CPUs available to
                // this process so cpu_pct is true utilization percentage.
                cpu_pct:   p.cpu_usage() / cpu_norm_cpus as f32,
                rss_bytes: p.memory(),
            },
            None => {
                // We're our own process — this shouldn't happen except in
                // extreme teardown scenarios.
                warn!(log, "resource sampler: own pid missing");
                break;
            }
        };

        if let Ok(mut tel) = telemetry.lock() {
            push_bounded(&mut tel.resource_samples, RESOURCE_SAMPLE_CAP, sample);
        }

        std::thread::park_timeout(Duration::from_millis(interval_ms));
    }

    info!(log, "resource sampler stopped");
}

pub(crate) fn detect_available_cpus() -> usize {
    #[cfg(target_os = "linux")]
    {
        if let Some(n) = linux_affinity_cpu_count() {
            return n.max(1);
        }
    }
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
}

#[cfg(target_os = "linux")]
fn linux_affinity_cpu_count() -> Option<usize> {
    let text = std::fs::read_to_string("/proc/self/status").ok()?;
    let list = text
        .lines()
        .find_map(|line| line.strip_prefix("Cpus_allowed_list:\t"))?;
    parse_linux_cpu_list_count(list)
}

#[cfg(target_os = "linux")]
fn parse_linux_cpu_list_count(list: &str) -> Option<usize> {
    let mut total = 0usize;
    for part in list.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        if let Some((a, b)) = part.split_once('-') {
            let start = a.trim().parse::<usize>().ok()?;
            let end = b.trim().parse::<usize>().ok()?;
            if end < start {
                return None;
            }
            total += end - start + 1;
        } else {
            let _ = part.parse::<usize>().ok()?;
            total += 1;
        }
    }
    if total == 0 { None } else { Some(total) }
}
