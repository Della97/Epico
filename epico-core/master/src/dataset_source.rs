//! Native in-process dataset source node — pushes CSV dataset rows directly
//! onto the entry stage's SPSC (`SpscMesh`) or MPMC (`Edge`) ring without an
//! external `epico-loadgen` process or ZeroMQ ingress socket.
//!
//! Supports three pacing modes (`pace`):
//!   * `trace`  — open-loop time-varying rate `rate * trace_curve(t)`
//!   * `steady` — open-loop constant rate `rate`
//!   * `max`    — closed-loop unpaced batch replay (as fast as the ring drains)
//!
//! And three ring overflow policies (`drop_policy`) for paced modes:
//!   * `backpressure` (default) — blocks on the ring using O(1) memory while
//!     stamping each event with its scheduled arrival time `t_scheduled` (so
//!     E2E queuing latency avoids Coordinated Omission), stopping when either
//!     the trace duration or wall-clock `duration_s` expires.
//!   * `drain_trace` — blocks on the ring until the full scheduled trace/count
//!     is delivered even if wall-clock exceeds `duration_s`.
//!   * `shed` — non-blocking `try_push` on the ring; full-ring rejections
//!     increment `RunTelemetry::source_dropped`.

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use bytes::Bytes;
use epico_engine::spec::DatasetSourceSpec;
use epico_logger::{error, info, Logger};
use epico_wire::{fnv1a64, tag, write_field, write_header, Scalar};

use crate::spsc::{EdgeOut, EdgeOutSrc};
use crate::supervisor;
use crate::telemetry::RunTelemetry;
use crate::wall_now;

struct PreparedRow {
    key_hash: Option<u64>,
    /// Pre-encoded binary payload tail: `u16 field_count` + `write_field(...)` records.
    bin_tail: Vec<u8>,
    /// Pre-parsed JSON fields (used only when `source_format == "json"`).
    json_fields: serde_json::Map<String, serde_json::Value>,
}

struct LoadedDataset {
    rows: Vec<PreparedRow>,
    trace_rates: Vec<f64>,
}

fn kind_tag_for_type(ty: &str) -> Option<u8> {
    let base = ty.trim().strip_suffix('?').unwrap_or(ty.trim());
    match base {
        "string" | "str" => Some(tag::STR),
        "f64" | "float" | "double" => Some(tag::F64),
        "f32" | "float32" => Some(tag::F32),
        "u64" | "uint64" => Some(tag::U64),
        "u32" | "uint32" => Some(tag::U32),
        "s64" | "i64" | "int64" => Some(tag::S64),
        "s32" | "i32" | "int32" => Some(tag::S32),
        "bool" | "boolean" => Some(tag::BOOL),
        _ => None,
    }
}

fn infer_column_kind(samples: &[&str]) -> u8 {
    let mut non_empty = samples.iter().map(|s| s.trim()).filter(|s| !s.is_empty()).peekable();
    if non_empty.peek().is_none() {
        return tag::STR;
    }
    let vals: Vec<&str> = non_empty.collect();
    if vals.iter().all(|v| matches!(*v, "true" | "false" | "True" | "False" | "TRUE" | "FALSE")) {
        return tag::BOOL;
    }
    if vals.iter().all(|v| v.parse::<u64>().is_ok()) {
        return tag::U64;
    }
    if vals.iter().all(|v| v.parse::<i64>().is_ok()) {
        return tag::S64;
    }
    if vals.iter().all(|v| v.parse::<f64>().map(|f| f.is_finite()).unwrap_or(false)) {
        return tag::F64;
    }
    tag::STR
}

fn parse_scalar(raw: &str, kind: u8) -> Result<(Option<Scalar>, serde_json::Value)> {
    let s = raw.trim();
    if s.is_empty() {
        return Ok((None, serde_json::Value::Null));
    }
    match kind {
        tag::STR => Ok((
            Some(Scalar::Str(s.to_string())),
            serde_json::Value::String(s.to_string()),
        )),
        tag::BOOL => {
            let b = match s {
                "1" | "true" | "True" | "TRUE" => true,
                "0" | "false" | "False" | "FALSE" => false,
                other => bail!("invalid bool value {other:?}"),
            };
            Ok((Some(Scalar::Bool(b)), serde_json::Value::Bool(b)))
        }
        tag::U64 => {
            let v: u64 = s.parse().with_context(|| format!("invalid u64 {s:?}"))?;
            Ok((Some(Scalar::U64(v)), serde_json::json!(v)))
        }
        tag::U32 => {
            let v: u32 = s.parse().with_context(|| format!("invalid u32 {s:?}"))?;
            Ok((Some(Scalar::U32(v)), serde_json::json!(v)))
        }
        tag::S64 => {
            let v: i64 = s.parse().with_context(|| format!("invalid i64 {s:?}"))?;
            Ok((Some(Scalar::S64(v)), serde_json::json!(v)))
        }
        tag::S32 => {
            let v: i32 = s.parse().with_context(|| format!("invalid i32 {s:?}"))?;
            Ok((Some(Scalar::S32(v)), serde_json::json!(v)))
        }
        tag::F64 => {
            let v: f64 = s.parse().with_context(|| format!("invalid f64 {s:?}"))?;
            if !v.is_finite() {
                bail!("non-finite f64 {s:?}");
            }
            Ok((Some(Scalar::F64(v)), serde_json::json!(v)))
        }
        tag::F32 => {
            let v: f32 = s.parse().with_context(|| format!("invalid f32 {s:?}"))?;
            if !v.is_finite() {
                bail!("non-finite f32 {s:?}");
            }
            Ok((Some(Scalar::F32(v)), serde_json::json!(v)))
        }
        _ => bail!("unsupported wire tag {kind}"),
    }
}

fn load_trace_rates(path: &Path) -> Result<Vec<f64>> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("reading dataset trace_file {}", path.display()))?;
    let mut vals = Vec::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let last = trimmed.rsplit(',').next().unwrap_or("").trim();
        if let Ok(v) = last.parse::<f64>() {
            if v.is_finite() && v >= 0.0 {
                vals.push(v);
            }
        }
    }
    if vals.is_empty() {
        bail!("trace_file {} contains no numeric rate values", path.display());
    }
    let peak = vals.iter().copied().fold(0.0_f64, f64::max);
    if peak <= 0.0 {
        bail!("trace_file {} has peak rate 0", path.display());
    }
    if peak > 1.0 {
        for v in &mut vals {
            *v /= peak;
        }
    }
    Ok(vals)
}

fn load_dataset(spec: &DatasetSourceSpec, need_json: bool) -> Result<LoadedDataset> {
    let payload_path = Path::new(&spec.payload_file);
    let raw = std::fs::read_to_string(payload_path)
        .with_context(|| format!("reading dataset payload_file {}", payload_path.display()))?;

    let mut lines = raw
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'));
    let header_line = lines
        .next()
        .ok_or_else(|| anyhow::anyhow!("dataset payload_file {} is empty", payload_path.display()))?;
    let headers: Vec<String> = header_line.split(',').map(|h| h.trim().to_string()).collect();
    if headers.is_empty() || headers.iter().any(|h| h.is_empty()) {
        bail!("dataset payload_file {} has an invalid CSV header", payload_path.display());
    }
    let n_cols = headers.len();

    let raw_rows: Vec<Vec<&str>> = lines
        .map(|line| line.split(',').collect::<Vec<&str>>())
        .filter(|parts| parts.len() == n_cols)
        .collect();
    if raw_rows.is_empty() {
        bail!(
            "dataset payload_file {} contained no valid rows matching {n_cols} header columns",
            payload_path.display()
        );
    }

    // Determine column wire kinds from declared schema fields, falling back to inference.
    let declared: std::collections::HashMap<&str, u8> = spec
        .fields
        .iter()
        .filter_map(|f| kind_tag_for_type(&f.ty).map(|k| (f.name.as_str(), k)))
        .collect();

    let mut col_kinds = Vec::with_capacity(n_cols);
    for (ci, col_name) in headers.iter().enumerate() {
        if let Some(&k) = declared.get(col_name.as_str()) {
            col_kinds.push(k);
        } else {
            let sample_slice: Vec<&str> = raw_rows.iter().take(128).map(|r| r[ci]).collect();
            col_kinds.push(infer_column_kind(&sample_slice));
        }
    }

    let key_col: Option<usize> = match spec.key_field.as_deref() {
        Some(kf) => headers.iter().position(|h| h == kf),
        None => col_kinds.iter().position(|&k| k == tag::STR),
    };

    let field_count_u16 = u16::try_from(n_cols)
        .context("dataset column count exceeds Epico wire field limit")?;

    let mut rows = Vec::with_capacity(raw_rows.len());
    for (ri, parts) in raw_rows.iter().enumerate() {
        let mut bin_tail = Vec::with_capacity(2 + n_cols * 16);
        bin_tail.extend_from_slice(&field_count_u16.to_le_bytes());
        let mut json_fields = serde_json::Map::new();

        for ci in 0..n_cols {
            let (scalar_opt, jval) = parse_scalar(parts[ci], col_kinds[ci])
                .with_context(|| format!("row {}, column {:?}", ri + 2, headers[ci]))?;
            write_field(&mut bin_tail, &headers[ci], col_kinds[ci], scalar_opt.as_ref())
                .with_context(|| format!("encoding row {}, column {:?}", ri + 2, headers[ci]))?;
            if need_json {
                json_fields.insert(headers[ci].clone(), jval);
            }
        }

        let key_hash = key_col.map(|ci| fnv1a64(parts[ci].trim().as_bytes()));
        rows.push(PreparedRow {
            key_hash,
            bin_tail,
            json_fields,
        });
    }

    let trace_rates = match spec.trace_file.as_deref() {
        Some(tf) => load_trace_rates(Path::new(tf))?,
        None => Vec::new(),
    };

    Ok(LoadedDataset { rows, trace_rates })
}

#[inline]
fn encode_row(row: &PreparedRow, seq: u64, ts_wall: f64, ts_perf: f64, binary: bool) -> Bytes {
    if binary {
        let mut out = Vec::with_capacity(40 + row.bin_tail.len());
        write_header(
            &mut out,
            Some(ts_wall),
            Some(ts_perf),
            Some(seq),
            row.key_hash,
            &[],
            None,
        )
        .expect("dataset event header timestamps must be finite");
        out.extend_from_slice(&row.bin_tail);
        Bytes::from(out)
    } else {
        let mut obj = row.json_fields.clone();
        obj.insert("bench_ts".to_string(), serde_json::json!(ts_perf));
        obj.insert("bench_ts_wall".to_string(), serde_json::json!(ts_wall));
        obj.insert("bench_seq".to_string(), serde_json::json!(seq));
        Bytes::from(serde_json::to_vec(&serde_json::Value::Object(obj)).unwrap_or_default())
    }
}

#[inline]
fn rate_at(pace: &str, base_rate: f64, trace_rates: &[f64], elapsed_s: f64) -> f64 {
    if pace == "trace" && !trace_rates.is_empty() {
        let n = trace_rates.len();
        let pos = elapsed_s.max(0.0);
        let i0 = (pos.floor() as usize) % n;
        let i1 = (i0 + 1) % n;
        let frac = pos.fract();
        let norm = trace_rates[i0] * (1.0 - frac) + trace_rates[i1] * frac;
        (base_rate * norm).max(1.0)
    } else {
        base_rate.max(1.0)
    }
}

pub(crate) fn run_source_dataset(
    out_src: EdgeOutSrc,
    spec: DatasetSourceSpec,
    threads: usize,
    binary: bool,
    pipeline_ready: Arc<AtomicBool>,
    telemetry: Arc<Mutex<RunTelemetry>>,
    log: Logger,
    startup: &mut crate::OwnedTaskStartupGuard,
) {
    let dataset = match load_dataset(&spec, !binary) {
        Ok(ds) => Arc::new(ds),
        Err(e) => {
            error!(log, "dataset source load failed", err = format!("{e:#}"));
            startup.mark_failed();
            crate::telemetry::fail_run(
                &telemetry,
                "source",
                "dataset.load",
                format!("dataset load failed: {e:#}"),
            );
            return;
        }
    };

    let pace = spec.pace.trim().to_ascii_lowercase();
    let drop_policy = spec.drop_policy.trim().to_ascii_lowercase();
    let k = if pace == "max" { threads.max(1) } else { 1usize };

    // Reserve per-thread producer handles upfront so any SPSC ownership mismatch
    // fails closed during startup before `mark_ready()`.
    let mut txs: Vec<EdgeOut> = Vec::with_capacity(k);
    for i in 0..k {
        match out_src.try_for_replica(i, 0) {
            Ok(Some(tx)) => txs.push(tx),
            Ok(None) => {
                startup.mark_failed();
                crate::telemetry::fail_run(
                    &telemetry,
                    "source",
                    "dataset.edge",
                    "dataset source received an empty ingress edge".to_string(),
                );
                return;
            }
            Err(e) => {
                startup.mark_failed();
                crate::telemetry::fail_run(
                    &telemetry,
                    "source",
                    "dataset.edge_ownership",
                    e.to_string(),
                );
                return;
            }
        }
    }

    let transport = txs[0].transport_name();
    info!(
        log,
        "dataset source loaded (in-process ring node)",
        rows = dataset.rows.len(),
        trace_points = dataset.trace_rates.len(),
        pace = pace.as_str(),
        rate = spec.rate.unwrap_or(0),
        duration_s = spec.duration_s.unwrap_or(0.0),
        drop_policy = drop_policy.as_str(),
        transport = transport,
        threads = k,
        format = if binary { "binary" } else { "json" }
    );
    startup.mark_ready();

    // Wait for initial stage workers to finish booting so `t = 0` of the
    // dataset schedule aligns identically with `master` entering `"running"`.
    while !pipeline_ready.load(Ordering::Acquire) {
        if supervisor::SHUTDOWN.load(Ordering::Relaxed) {
            return;
        }
        std::thread::sleep(Duration::from_micros(250));
    }

    let t0 = Instant::now();
    let wall0 = wall_now();
    let total_sent = Arc::new(AtomicU64::new(0));
    let total_dropped = Arc::new(AtomicU64::new(0));

    if pace == "max" {
        let target_count = spec.count.unwrap_or(dataset.rows.len() as u64);
        let dur_cap = spec.duration_s.filter(|&d| d > 0.0).map(Duration::from_secs_f64);
        let mut handles = Vec::with_capacity(k);
        for (i, tx) in txs.into_iter().enumerate() {
            let ds = dataset.clone();
            let sent_c = total_sent.clone();
            let stride = k as u64;
            handles.push(std::thread::spawn(move || {
                let n_rows = ds.rows.len();
                let mut seq = i as u64;
                let mut pushed = 0u64;
                while seq < target_count {
                    if supervisor::SHUTDOWN.load(Ordering::Relaxed) {
                        break;
                    }
                    if let Some(d) = dur_cap {
                        if t0.elapsed() >= d {
                            break;
                        }
                    }
                    let now_perf = t0.elapsed().as_secs_f64();
                    let now_wall = wall0 + now_perf;
                    let bytes = encode_row(&ds.rows[(seq as usize) % n_rows], seq, now_wall, now_perf, binary);
                    if !tx.push(bytes, &supervisor::SHUTDOWN) {
                        break;
                    }
                    pushed += 1;
                    seq += stride;
                }
                sent_c.fetch_add(pushed, Ordering::Relaxed);
            }));
        }
        for h in handles {
            if h.join().is_err() {
                crate::telemetry::fail_run(
                    &telemetry,
                    "source",
                    "dataset.join",
                    "dataset source worker thread panicked".to_string(),
                );
                return;
            }
        }
    } else {
        // Paced open-loop replay (`trace` or `steady`).
        let tx = txs.into_iter().next().expect("1 producer handle");
        let base_rate = spec.rate.unwrap_or(10_000).max(1) as f64;
        let max_dur = spec.duration_s.filter(|&d| d > 0.0);
        let max_count = spec.count;
        let shed = drop_policy == "shed";
        let drain_trace = drop_policy == "drain_trace";
        let n_rows = dataset.rows.len();

        let mut v_t = 0.0_f64;
        let mut seq = 0u64;
        let mut sent_n = 0u64;
        let mut drop_n = 0u64;

        'emit: loop {
            if supervisor::SHUTDOWN.load(Ordering::Relaxed) {
                break;
            }
            if let Some(c) = max_count {
                if seq >= c {
                    break;
                }
            }
            let r = rate_at(&pace, base_rate, &dataset.trace_rates, v_t);
            v_t += 1.0 / r;
            if let Some(dur) = max_dur {
                if v_t > dur {
                    break;
                }
            }

            // Wait until real wall-clock catches up to scheduled arrival `v_t`.
            loop {
                let elapsed = t0.elapsed().as_secs_f64();
                if !drain_trace {
                    if let Some(dur) = max_dur {
                        if elapsed >= dur && v_t < elapsed {
                            // Real wall-clock duration expired while backpressured behind schedule:
                            // count remaining scheduled events in `(v_t..dur]` as un-admitted/dropped.
                            let mut rem_t = v_t;
                            while rem_t <= dur {
                                drop_n += 1;
                                rem_t += 1.0 / rate_at(&pace, base_rate, &dataset.trace_rates, rem_t);
                            }
                            break 'emit;
                        }
                    }
                }
                if elapsed >= v_t {
                    break;
                }
                let wait_s = v_t - elapsed;
                if wait_s > 0.0015 {
                    std::thread::sleep(Duration::from_micros(((wait_s - 0.0005) * 1_000_000.0) as u64));
                } else {
                    std::hint::spin_loop();
                }
                if supervisor::SHUTDOWN.load(Ordering::Relaxed) {
                    break 'emit;
                }
            }

            // Stamp with the SCHEDULED sensor emission timestamp (`wall0 + v_t`) so
            // backpressure lag is captured honestly in `e2e_ms` & `ingress_wait_ms`
            // rather than hidden by Coordinated Omission.
            let sched_wall = wall0 + v_t;
            let bytes = encode_row(&dataset.rows[(seq as usize) % n_rows], seq, sched_wall, v_t, binary);
            seq += 1;

            if shed {
                match tx.try_push(bytes) {
                    Ok(()) => sent_n += 1,
                    Err(_) => drop_n += 1,
                }
            } else {
                if !tx.push(bytes, &supervisor::SHUTDOWN) {
                    break;
                }
                sent_n += 1;
            }
        }
        // Explicitly drop `tx` before acquiring slot 0 for the EOS control frame.
        drop(tx);
        total_sent.store(sent_n, Ordering::Relaxed);
        total_dropped.store(drop_n, Ordering::Relaxed);
    }

    let sent = total_sent.load(Ordering::Relaxed);
    let dropped = total_dropped.load(Ordering::Relaxed);
    if let Ok(mut tel) = telemetry.lock() {
        tel.source_admitted = tel.source_admitted.saturating_add(sent);
        tel.source_dropped = tel.source_dropped.saturating_add(dropped);
    }

    // Re-acquire producer slot 0 (now released by all worker threads) to emit EOS.
    let eos = crate::eos::make_marker(sent, sent, wall_now());
    match out_src.try_for_replica(0, 0) {
        Ok(Some(eos_tx)) => {
            let _ = eos_tx.push(eos, &supervisor::SHUTDOWN);
        }
        _ => {
            error!(log, "dataset source could not acquire slot 0 for EOS");
        }
    }

    info!(
        log,
        "dataset source finished",
        sent = sent,
        dropped = dropped,
        elapsed_s = format!("{:.3}", t0.elapsed().as_secs_f64())
    );
}
