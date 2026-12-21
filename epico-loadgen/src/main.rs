//! `epico-loadgen` — IoT sensor stream load generator.
//!
//! Profiles:
//!   steady  — constant rate for the whole run (duration-bounded)
//!   ramp    — linear ramp from --ramp-start to --rate over --ramp-time s
//!   burst   — steady baseline with periodic spikes to --rate
//!   wave    — sinusoidal between --wave-min and --rate
//!   tp      — throughput-max: send --count events as fast as the socket
//!             accepts them, then emit an EOS marker. No duration target,
//!             no token bucket, no per-tick sleeping. Used for measuring
//!             peak end-to-end throughput.
//!   pulse   — --count events in bursts of --pulse-events with --pulse-idle-s
//!             of silence between bursts, then EOS. Blocking sends, so the
//!             sent count is exact. Used for event-conservation tests across
//!             scale-up/scale-down cycles.
//!
//! # End-of-stream (EOS)
//!
//! In `tp` mode the loadgen emits an EOS marker after the requested
//! `--count` events have been pushed. The marker uses `epico-wire`'s bounded
//! binary control frame; its inner protocol payload is JSON:
//!
//!     {"__epico_control":{"version":1,"kind":"eos","topology_generation":0},
//!      "loadgen_sent":  <count>,
//!      "expected_count":<count>,
//!      "loadgen_done_ts": <unix_secs_f64>}
//!
//! Workers recognize only the complete transport discriminator and validate
//! the inner version/type. Each logical stage drains all replicas, stamps its
//! identity, and forwards the marker.
//! The collector shuts the agent down only after every expected terminal has
//! completed. Unframed legacy `__epico_eos` and `__epico_control` application
//! fields remain ordinary data. Malformed/unsupported framed control fails the
//! run, and control payloads larger than 64 KiB are rejected by the producer.

use anyhow::{bail, Context, Result};
use clap::Parser;
use epico_logger::{error, info, wall_now, Logger};
use rand::Rng;
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

// ============================================================================
// CLI
// ============================================================================

#[derive(Parser, Debug)]
#[command(name = "epico-loadgen")]
struct Args {
    /// Path to runtime YAML produced by `epico build` or to a raw pipeline YAML.
    #[arg(long)]
    config: String,

    /// Override entry-stage push endpoint. Default: derived from config.
    #[arg(long)]
    entry: Option<String>,

    /// JSONL log directory. Defaults to `./logs`.
    #[arg(long, default_value = "logs")]
    log_dir: PathBuf,

    /// Target events per second for steady/ramp/burst/wave. Ignored for tp.
    #[arg(long, default_value_t = 1000)]
    rate: u64,

    /// Run duration in seconds. Ignored for tp.
    #[arg(long, default_value_t = 60)]
    duration: u64,

    /// Number of distinct sensors to simulate.
    #[arg(long, default_value_t = 100)]
    sensors: usize,

    /// Load profile: steady | ramp | burst | wave | trace | tp | pulse
    #[arg(long, default_value = "steady")]
    profile: String,

    /// (trace profile) CSV file of per-second arrival-rate samples (e.g.
    /// `sec,active_jobs,norm_rate`). The last numeric column is normalized to
    /// [0, 1] and scaled so its peak equals `--rate`.
    #[arg(long)]
    trace_file: Option<PathBuf>,

    /// Optional CSV file of real telemetry payloads to replay instead of
    /// synthetic random-walk sensors (columns: node_id,partition,job_state,
    /// job_id,num_nodes,num_gpus,node_power_w,cpu_power_w,mem_power_w,is_anomaly).
    #[arg(long)]
    payload_file: Option<PathBuf>,

    /// (tp profile) Total events to send before emitting EOS.
    #[arg(long, default_value_t = 1_000_000)]
    count: u64,

    /// (ramp profile) Initial rate at t=0.
    #[arg(long, default_value_t = 100)]
    ramp_start: u64,
    /// (ramp profile) Seconds to reach --rate from --ramp-start.
    #[arg(long, default_value_t = 30)]
    ramp_time: u64,

    /// (burst profile) Baseline rate outside spikes.
    #[arg(long, default_value_t = 500)]
    burst_base_rate: u64,
    /// (burst profile) Seconds between spike starts.
    #[arg(long, default_value_t = 10)]
    burst_interval: u64,
    /// (burst profile) Seconds each spike lasts.
    #[arg(long, default_value_t = 2)]
    burst_duration: u64,

    /// (wave profile) Minimum rate (sine trough).
    #[arg(long, default_value_t = 200)]
    wave_min: u64,
    /// (wave profile) Period of the sine in seconds.
    #[arg(long, default_value_t = 60)]
    wave_period: u64,

    /// (pulse profile) Events per burst. `--count` events total are sent in
    /// bursts of this size with `--pulse-idle-s` of silence between them.
    #[arg(long, default_value_t = 20_000)]
    pulse_events: u64,
    /// (pulse profile) Idle seconds between bursts. Choose this longer than
    /// the stages' cooldown_down_s so replicas drain to min between bursts —
    /// each burst then re-exercises scale-up from (near) zero.
    #[arg(long, default_value_t = 5.0)]
    pulse_idle_s: f64,

    /// (tp profile) Reuse ONE pre-serialized event buffer instead of
    /// generating a fresh event per send. Removes the loadgen's per-event
    /// rng + serde cost (~10-15 us) so a single producer thread can saturate
    /// any in-process transport. THROUGHPUT ONLY: `bench_ts` is stamped once,
    /// so e2e latency is meaningless under --blast. Ignored unless profile=tp.
    #[arg(long)]
    blast: bool,

    /// Emit events in Epico's binary envelope format instead of JSON. The host
    /// sniffs the format per event (magic byte), so this removes the
    /// first-stage JSON parse on the saturating spine. EOS uses its own framed
    /// transport message either way. Can also be set via
    /// `source: { format: binary }` in the config.
    #[arg(long)]
    binary: bool,

    /// Field whose value is hashed (fnv1a64) into the binary envelope's
    /// key_hash header — the routing/shard key for key-affine routing (M0:
    /// carried only; consumers land with DAG route / state milestones).
    /// One of: sensor_id | sensor_type | location. JSON events carry no hash.
    #[arg(long, default_value = "sensor_id")]
    key_field: String,
}

/// On-wire encoding for domain events. EOS has an independent wire frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WireFormat {
    Json,
    Binary,
}

// ============================================================================
// Time helpers
// ============================================================================

fn perf_now() -> f64 {
    // Monotonic seconds since a fixed process-local epoch. Used internally for
    // per-hop latency math where wall-clock drift would corrupt results.
    static PERF_EPOCH: OnceLock<Instant> = OnceLock::new();
    PERF_EPOCH.get_or_init(Instant::now).elapsed().as_secs_f64()
}

// ============================================================================
// Config parsing (runtime.yaml from CLI) — minimal subset
//
// We parse the YAML once as a generic `serde_yaml::Value` and pluck out only
// the fields the loadgen needs (entry-stage ingress URI, stage names, source
// format).
// ============================================================================

struct LoadedConfig {
    entry_uri: String,
    stage_names: Vec<String>,
    source_binary: bool,
}

fn load_config(path: &str) -> Result<LoadedConfig> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("opening {path}"))?;
    let yaml: serde_yaml::Value = serde_yaml::from_str(&raw)
        .with_context(|| format!("parsing {path}"))?;

    let is_binary = |s: &str| {
        let t = s.trim();
        t.eq_ignore_ascii_case("binary") || t.eq_ignore_ascii_case("epico-binary")
    };
    let source_binary = yaml
        .get("source_format")
        .and_then(|f| f.as_str())
        .map(is_binary)
        .unwrap_or(false)
        || yaml
            .get("source")
            .and_then(|s| s.get("format"))
            .and_then(|f| f.as_str())
            .map(is_binary)
            .unwrap_or(false);

    let pipeline = yaml
        .get("pipeline")
        .and_then(|v| v.as_sequence())
        .ok_or_else(|| anyhow::anyhow!("config {} has no pipeline", path))?;

    if pipeline.is_empty() {
        bail!("config {} has empty pipeline", path);
    }

    let stage_names: Vec<String> = pipeline
        .iter()
        .filter_map(|s| s.get("name").and_then(|v| v.as_str()).map(String::from))
        .collect();

    // 1. Explicit top-level `ingress:` URI (emitted by `epico build`).
    if let Some(uri) = yaml.get("ingress").and_then(|v| v.as_str()) {
        return Ok(LoadedConfig {
            entry_uri: uri.to_string(),
            stage_names,
            source_binary,
        });
    }

    // 2. Identify the actual in-degree-0 entry stage (not referenced in any
    //    other stage's `downstream`) so DAG pipelines whose YAML order doesn't
    //    list the root first still connect to the true entry stage.
    let mut non_entry: HashSet<&str> = HashSet::new();
    for s in pipeline {
        if let Some(ds) = s.get("downstream").and_then(|v| v.as_sequence()) {
            for d in ds {
                if let Some(name) = d.as_str() {
                    non_entry.insert(name);
                }
            }
        }
    }
    let entry_stage = pipeline
        .iter()
        .find(|s| {
            s.get("name")
                .and_then(|v| v.as_str())
                .map(|n| !non_entry.contains(n))
                .unwrap_or(false)
        })
        .unwrap_or(&pipeline[0]);

    if let Some(uri) = entry_stage.get("ingress").and_then(|v| v.as_str()) {
        return Ok(LoadedConfig {
            entry_uri: uri.to_string(),
            stage_names,
            source_binary,
        });
    }

    if let Some(dispatchers) = yaml.get("dispatchers").and_then(|v| v.as_sequence()) {
        let entry_name = entry_stage.get("name").and_then(|v| v.as_str());
        let matching_disp = entry_name
            .and_then(|name| {
                dispatchers
                    .iter()
                    .find(|d| d.get("name").and_then(|v| v.as_str()) == Some(name))
            })
            .or_else(|| dispatchers.first());
        if let Some(d) = matching_disp {
            if let Some(uri) = d.get("push_uri").and_then(|v| v.as_str()) {
                return Ok(LoadedConfig {
                    entry_uri: uri.to_string(),
                    stage_names,
                    source_binary,
                });
            }
        }
    }

    bail!("could not derive entry ingress URI from {path}");
}

// ============================================================================
// Sensors
// ============================================================================

#[derive(Clone)]
struct SensorType {
    unit:        &'static str,
    mean:        f64,
    std:         f64,
    drift_per_s: f64,
    anomaly_mag: f64,
}

const SENSOR_TYPES: &[(&str, SensorType)] = &[
    ("temperature", SensorType { unit: "°C",   mean: 22.0,  std: 0.5, drift_per_s: 0.002, anomaly_mag: 15.0 }),
    ("vibration",   SensorType { unit: "mm/s", mean: 1.2,   std: 0.3, drift_per_s: 0.001, anomaly_mag: 12.0 }),
    ("pressure",    SensorType { unit: "kPa",  mean: 101.3, std: 0.2, drift_per_s: 0.001, anomaly_mag:  8.0 }),
    ("humidity",    SensorType { unit: "%",    mean: 45.0,  std: 2.0, drift_per_s: 0.005, anomaly_mag: 25.0 }),
    ("current",     SensorType { unit: "A",    mean: 3.5,   std: 0.4, drift_per_s: 0.003, anomaly_mag:  6.0 }),
];
const LOCATIONS: &[&str] = &["zone-A", "zone-B", "zone-C", "zone-D"];
const ANOMALY_PROB: f64  = 0.002;

struct Sensor {
    id:          String,
    type_idx:    usize,
    location:    &'static str,
    value:       f64,
    drift_dir:   f64,
    drift_acc:   f64,
}

impl Sensor {
    fn new(idx: usize) -> Self {
        let type_idx = idx % SENSOR_TYPES.len();
        let st       = &SENSOR_TYPES[type_idx].1;
        let mut rng  = rand::thread_rng();
        Sensor {
            id:        format!("sensor-{:04}", idx),
            type_idx,
            location:  LOCATIONS[idx % LOCATIONS.len()],
            value:     st.mean + rng.gen::<f64>() * st.std,
            drift_dir: if rng.gen_bool(0.5) { 1.0 } else { -1.0 },
            drift_acc: 0.0,
        }
    }

    /// Returns serialised event bytes (in the requested wire format) + whether
    /// it is an anomaly. JSON and binary carry identical field values — only
    /// the encoding differs — so a JSON-vs-binary run is a clean A/B.
    fn reading(&mut self, seq: u64, fmt: WireFormat, key_field: &str) -> (Vec<u8>, bool) {
        let (type_name, st) = &SENSOR_TYPES[self.type_idx];
        self.drift_acc += st.drift_per_s * self.drift_dir;
        if self.drift_acc.abs() > 3.0 * st.std {
            self.drift_dir *= -1.0;
        }

        let mut rng    = rand::thread_rng();
        let mut value  = self.value + self.drift_acc + rng.gen::<f64>() * st.std * 0.3;
        let is_anomaly = rng.gen::<f64>() < ANOMALY_PROB;
        if is_anomaly {
            let sign  = if rng.gen_bool(0.5) { 1.0 } else { -1.0 };
            value    += sign * st.anomaly_mag * (0.8 + rng.gen::<f64>() * 0.4);
        }
        self.value = value;
        let value = (value * 10_000.0).round() / 10_000.0;

        let now_wall = wall_now();
        let now_perf = perf_now();

        let bytes = match fmt {
            WireFormat::Json => serde_json::to_vec(&serde_json::json!({
                "bench_ts":      now_perf,
                "bench_ts_wall": now_wall,
                "bench_seq":     seq,
                "sensor_id":     self.id,
                "sensor_type":   type_name,
                "location":      self.location,
                "unit":          st.unit,
                "value":         value,
                "is_anomaly":    is_anomaly,
            }))
            .unwrap_or_default(),

            // Same fields, same names, binary envelope. The host decodes by
            // sniffing the magic byte; bench scalars ride in the header.
            WireFormat::Binary => epico_wire::EventBuilder::new()
                .ts_wall(now_wall)
                .ts(now_perf)
                .seq(seq)
                .key_hash(epico_wire::fnv1a64(match key_field {
                    "sensor_type" => type_name.as_bytes(),
                    "location"    => self.location.as_bytes(),
                    _             => self.id.as_bytes(), // default: sensor_id
                }))
                .str_field("sensor_id", self.id.as_str())
                .str_field("sensor_type", *type_name)
                .str_field("location", self.location)
                .str_field("unit", st.unit)
                .f64_field("value", value)
                .bool_field("is_anomaly", is_anomaly)
                .finish()
                .expect("generated sensor event must fit the Epico wire limits"),
        };

        (bytes, is_anomaly)
    }
}

// ============================================================================
// Real dataset replay (trace rate curve + telemetry payloads)
// ============================================================================

struct TracePayload {
    node_id:      String,
    partition:    String,
    job_state:    String,
    job_id:       u64,
    num_nodes:    u64,
    num_gpus:     u64,
    node_power_w: f64,
    cpu_power_w:  f64,
    mem_power_w:  f64,
    is_anomaly:   bool,
}

impl TracePayload {
    fn encode(&self, seq: u64, fmt: WireFormat, key_field: &str) -> (Vec<u8>, bool) {
        let now_wall = wall_now();
        let now_perf = perf_now();
        let bytes = match fmt {
            WireFormat::Json => serde_json::to_vec(&serde_json::json!({
                "bench_ts":      now_perf,
                "bench_ts_wall": now_wall,
                "bench_seq":     seq,
                "node_id":       self.node_id,
                "partition":     self.partition,
                "job_state":     self.job_state,
                "job_id":        self.job_id,
                "num_nodes":     self.num_nodes,
                "num_gpus":      self.num_gpus,
                "node_power_w":  self.node_power_w,
                "cpu_power_w":   self.cpu_power_w,
                "mem_power_w":   self.mem_power_w,
                "is_anomaly":    self.is_anomaly,
            }))
            .unwrap_or_default(),
            WireFormat::Binary => epico_wire::EventBuilder::new()
                .ts_wall(now_wall)
                .ts(now_perf)
                .seq(seq)
                .key_hash(epico_wire::fnv1a64(match key_field {
                    "partition" => self.partition.as_bytes(),
                    "job_state" => self.job_state.as_bytes(),
                    _           => self.node_id.as_bytes(),
                }))
                .str_field("node_id", self.node_id.as_str())
                .str_field("partition", self.partition.as_str())
                .str_field("job_state", self.job_state.as_str())
                .u64_field("job_id", self.job_id)
                .u64_field("num_nodes", self.num_nodes)
                .u64_field("num_gpus", self.num_gpus)
                .f64_field("node_power_w", self.node_power_w)
                .f64_field("cpu_power_w", self.cpu_power_w)
                .f64_field("mem_power_w", self.mem_power_w)
                .bool_field("is_anomaly", self.is_anomaly)
                .finish()
                .expect("trace payload event must fit the Epico wire limits"),
        };
        (bytes, self.is_anomaly)
    }
}

fn load_trace_rates(path: &std::path::Path) -> Result<Vec<f64>> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("reading trace file {}", path.display()))?;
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
        bail!("trace file {} contains no numeric rate values", path.display());
    }
    let peak = vals.iter().copied().fold(0.0_f64, f64::max);
    if peak <= 0.0 {
        bail!("trace file {} has peak rate 0", path.display());
    }
    if peak > 1.0 {
        for v in &mut vals {
            *v /= peak;
        }
    }
    Ok(vals)
}

fn load_payloads(path: &std::path::Path) -> Result<Vec<TracePayload>> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("reading payload file {}", path.display()))?;
    let mut out = Vec::new();
    for (idx, line) in raw.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let parts: Vec<&str> = trimmed.split(',').collect();
        if parts.len() < 10 {
            continue;
        }
        // Skip header row.
        if idx == 0 && parts[3].trim().parse::<u64>().is_err() {
            continue;
        }
        let Ok(job_id) = parts[3].trim().parse::<u64>() else { continue };
        let Ok(num_nodes) = parts[4].trim().parse::<u64>() else { continue };
        let Ok(num_gpus) = parts[5].trim().parse::<u64>() else { continue };
        let Ok(node_power_w) = parts[6].trim().parse::<f64>() else { continue };
        let Ok(cpu_power_w) = parts[7].trim().parse::<f64>() else { continue };
        let Ok(mem_power_w) = parts[8].trim().parse::<f64>() else { continue };
        if !node_power_w.is_finite() || !cpu_power_w.is_finite() || !mem_power_w.is_finite() {
            continue;
        }
        let is_anomaly = matches!(parts[9].trim(), "1" | "true" | "True" | "TRUE");
        out.push(TracePayload {
            node_id: parts[0].trim().to_string(),
            partition: parts[1].trim().to_string(),
            job_state: parts[2].trim().to_string(),
            job_id,
            num_nodes,
            num_gpus,
            node_power_w,
            cpu_power_w,
            mem_power_w,
            is_anomaly,
        });
    }
    if out.is_empty() {
        bail!("payload file {} contained no valid rows", path.display());
    }
    Ok(out)
}

/// Build the canonical, versioned EOS protocol payload and wrap it in the
/// shared bounded transport-control frame.
fn eos_payload(loadgen_sent: u64, expected_count: u64) -> Vec<u8> {
    epico_wire::encode_eos_frame(loadgen_sent, expected_count, wall_now())
        .expect("the fixed EOS control payload is below the framing limit")
}

// ============================================================================
// Load profiles
// ============================================================================

/// Sub-struct so we can ship just the profile knobs into the producer thread.
struct ProfileArgs {
    rate:             u64,
    profile:          String,
    ramp_start:       u64,
    ramp_time:        u64,
    burst_base_rate:  u64,
    burst_interval:   u64,
    burst_duration:   u64,
    wave_min:         u64,
    wave_period:      u64,
    trace_rates:      Vec<f64>,
}

fn profile_rate(args: &ProfileArgs, elapsed: f64) -> u64 {
    match args.profile.as_str() {
        "trace" => {
            if args.trace_rates.is_empty() {
                return args.rate;
            }
            let n = args.trace_rates.len();
            let pos = elapsed.max(0.0);
            let i0 = (pos.floor() as usize) % n;
            let i1 = (i0 + 1) % n;
            let frac = pos.fract();
            let norm = args.trace_rates[i0] * (1.0 - frac) + args.trace_rates[i1] * frac;
            (args.rate as f64 * norm).round().max(1.0) as u64
        }
        "ramp" => {
            if args.ramp_time == 0 {
                return args.rate;
            }
            let t = args.ramp_time as f64;
            if elapsed >= t {
                args.rate
            } else {
                let start = args.ramp_start as f64;
                let end = args.rate as f64;
                (start + (end - start) * (elapsed / t)).max(0.0) as u64
            }
        }
        "burst" => {
            if args.burst_interval == 0 {
                return args.rate;
            }
            let interval = args.burst_interval as f64;
            let dur = args.burst_duration as f64;
            if elapsed % interval < dur { args.rate } else { args.burst_base_rate }
        }
        "wave" => {
            if args.wave_period == 0 {
                return args.rate;
            }
            let t = (f64::sin(2.0 * std::f64::consts::PI * elapsed / args.wave_period as f64)
                + 1.0)
                / 2.0;
            let lo = args.wave_min as f64;
            let hi = args.rate as f64;
            (lo + (hi - lo) * t).max(0.0) as u64
        }
        _ => args.rate, // steady (and tp; tp doesn't use this path)
    }
}

fn profile_description(args: &Args) -> String {
    match args.profile.as_str() {
        "ramp"  => format!("ramp {}→{} ev/s over {}s", args.ramp_start, args.rate, args.ramp_time),
        "burst" => format!("burst {}→{} ev/s every {}s for {}s",
                           args.burst_base_rate, args.rate,
                           args.burst_interval, args.burst_duration),
        "wave"  => format!("wave {}–{} ev/s period {}s", args.wave_min, args.rate, args.wave_period),
        "trace" => format!(
            "trace peak={} ev/s file={}",
            args.rate,
            args.trace_file.as_ref().map(|p| p.display().to_string()).unwrap_or_default()
        ),
        "tp"    => format!("throughput-max ({} events as fast as possible, then EOS)",
                           args.count),
        "pulse" => format!("pulse ({} events in bursts of {}, {}s idle between, then EOS)",
                           args.count, args.pulse_events, args.pulse_idle_s),
        _       => format!("steady {} ev/s", args.rate),
    }
}

// ============================================================================
// Main
// ============================================================================

fn main() -> Result<()> {
    let args = Args::parse();
    if args.sensors == 0 {
        bail!("--sensors must be >= 1");
    }
    let trace_rates = if args.profile == "trace" {
        let path = args
            .trace_file
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("--profile trace requires --trace-file <path>"))?;
        load_trace_rates(path)?
    } else {
        Vec::new()
    };
    let payloads = match args.payload_file.as_deref() {
        Some(path) => Some(load_payloads(path)?),
        None => None,
    };

    let log = Logger::new("loadgen", &args.log_dir)
        .with_context(|| format!("opening log dir {}", args.log_dir.display()))?;

    let cfg = load_config(&args.config)?;

    // Binary if requested on the CLI or in the config. EOS uses the same
    // independent transport-control frame regardless.
    let wire_format = if args.binary || cfg.source_binary {
        WireFormat::Binary
    } else {
        WireFormat::Json
    };

    let addr = args.entry.clone().unwrap_or(cfg.entry_uri);
    let pipeline = cfg.stage_names;

    info!(log, "configuration",
          config = args.config,
          profile = profile_description(&args),
          rate = args.rate,
          duration = args.duration,
          count = args.count,
          sensors = args.sensors,
          entry_addr = addr,
          stages = pipeline.len(),
          format = if wire_format == WireFormat::Binary { "binary" } else { "json" });

    // ── ZMQ PUSH ──────────────────────────────────────────────────────────────
    let ctx  = zmq::Context::new();
    let push = ctx.socket(zmq::PUSH).context("creating PUSH socket")?;
    push.set_sndhwm(100_000).ok();
    // LINGER: how long context teardown waits to deliver queued messages.
    // This must NOT be 0: `send()` returning only means the message entered
    // zmq's local queue. When the producer outruns the pipeline (tp --blast),
    // up to SNDHWM messages plus the EOS marker are still queued at exit, and
    // linger=0 silently discards them — measured as a deterministic ~50k-event
    // shortfall at the collector and a run that never sees EOS (the agent then
    // sits until the CLI's EPICO_EOS_DRAIN_SECS SIGINT). A bounded linger
    // blocks exit until the queue drains, with a cap so a dead consumer can't
    // hang the loadgen forever.
    push.set_linger(120_000).ok();
    push.connect(&addr).with_context(|| format!("connecting to {addr}"))?;

    info!(log, "producer connected", addr = addr);

    let sent      = Arc::new(AtomicU64::new(0));
    let dropped   = Arc::new(AtomicU64::new(0));
    let anomalies = Arc::new(AtomicU64::new(0));
    let running   = Arc::new(AtomicBool::new(true));

    {
        let r = running.clone();
        ctrlc::set_handler(move || {
            r.store(false, Ordering::Relaxed);
        })
        .ok();
    }

    let mut sensors  = (0..args.sensors).map(Sensor::new).collect::<Vec<_>>();
    let n_sensors    = sensors.len();
    let duration     = Duration::from_secs(args.duration);
    if let Some(ref p) = payloads {
        info!(log, "loaded trace payloads", count = p.len());
    }
    if !trace_rates.is_empty() {
        info!(log, "loaded trace rate curve", seconds = trace_rates.len(), peak_eps = args.rate);
    }

    let sent_c    = sent.clone();
    let dropped_c = dropped.clone();
    let anom_c    = anomalies.clone();
    let running_c = running.clone();
    let log_prod  = log.with_component("loadgen/producer");

    let tp_count   = args.count;

    let args_rate      = args.rate;
    let args_profile   = args.profile.clone();
    let args_ramp_start   = args.ramp_start;
    let args_ramp_time    = args.ramp_time;
    let args_burst_base   = args.burst_base_rate;
    let args_burst_int    = args.burst_interval;
    let args_burst_dur    = args.burst_duration;
    let args_wave_min     = args.wave_min;
    let args_wave_period  = args.wave_period;
    let args_blast        = args.blast;
    let args_format       = wire_format;
    let args_pulse_events = args.pulse_events;
    let args_pulse_idle_s = args.pulse_idle_s;
    let args_key_field    = args.key_field.clone();

    let producer = std::thread::spawn(move || {
        let mut next_event = |si: &mut usize, seq: u64| -> (Vec<u8>, bool) {
            let idx = *si;
            *si += 1;
            if let Some(ref ps) = payloads {
                ps[idx % ps.len()].encode(seq, args_format, &args_key_field)
            } else {
                sensors[idx % n_sensors].reading(seq, args_format, &args_key_field)
            }
        };

        if args_profile == "tp" {
            // ── Throughput-max mode ───────────────────────────────────────────
            // Push events as fast as the socket accepts them; no token bucket,
            // no per-tick sleep. The socket's SNDHWM (100k) plus PUSH's natural
            // backpressure provide the upper bound. After tp_count successful
            // sends we emit the EOS marker and stop.
            //
            // We use a blocking send so backpressure from a saturated downstream
            // dispatcher actually slows us down rather than dropping events on
            // the floor. The throughput we measure at the collector is then the
            // true sustained capacity of the pipeline, not the loadgen's
            // unbounded transmit rate.
            info!(log_prod, "tp mode: starting", count = tp_count);
            let mut si  = 0usize;
            let mut seq = 0u64;
            let mut sent_n = 0u64;
            let mut anom_n = 0u64;

            if args_blast {
                let (cached, _) = next_event(&mut si, 0);
                info!(log_prod, "tp blast mode (cached event, latency invalid)",
                      bytes = cached.len(),
                      count = tp_count);
                while running_c.load(Ordering::Relaxed) && sent_n < tp_count {
                    match push.send(&cached as &[u8], 0) {
                        Ok(_) => {
                            sent_n += 1;
                            if sent_n & 4095 == 0 {
                                sent_c.store(sent_n, Ordering::Relaxed);
                            }
                        }
                        Err(_) => {
                            dropped_c.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            } else {
                while running_c.load(Ordering::Relaxed) && sent_n < tp_count {
                    let (bytes, is_anom) = next_event(&mut si, seq);
                    seq += 1;
                    match push.send(&bytes as &[u8], 0) {
                        Ok(_) => {
                            sent_n += 1;
                            if is_anom {
                                anom_n += 1;
                            }
                            if sent_n & 4095 == 0 {
                                sent_c.store(sent_n, Ordering::Relaxed);
                                anom_c.store(anom_n, Ordering::Relaxed);
                            }
                        }
                        Err(_) => {
                            dropped_c.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            }
            sent_c.store(sent_n, Ordering::Relaxed);
            anom_c.store(anom_n, Ordering::Relaxed);

            // ── EOS marker ────────────────────────────────────────────────────
            // Sent with a blocking send so we don't lose the marker under HWM
            // pressure. If the loop above sent N < count because of Ctrl+C,
            // include the actual N in the marker for diagnostics.
            let eos = eos_payload(sent_n, tp_count);
            match push.send(&eos as &[u8], 0) {
                Ok(_) => info!(log_prod, "EOS sent", loadgen_sent = sent_n, expected = tp_count),
                Err(e) => error!(log_prod, "EOS send failed", err = e),
            }
            running_c.store(false, Ordering::Relaxed);
            info!(log_prod, "producer finished (tp)",
                  sent = sent_n,
                  dropped = dropped_c.load(Ordering::Relaxed),
                  anomalies = anom_n);
            return;
        }

        if args_profile == "pulse" {
            // ── Pulse mode (event-conservation testing) ──────────────────────
            // `--count` events total, sent in bursts of `--pulse-events` with
            // `--pulse-idle-s` of silence between bursts, then the EOS marker
            // carrying the exact sent count. Sends are BLOCKING (like tp):
            // backpressure slows the producer instead of dropping, so
            // `loadgen_sent` is exact — the property a no-leak test needs.
            // With idle gaps longer than the stages' cooldown_down_s, every
            // burst re-triggers scale-up and every gap triggers scale-down,
            // so one run exercises repeated 0→N→0 replica cycles while the
            // event count stays exactly known.
            info!(log_prod, "pulse mode: starting",
                  count = tp_count,
                  pulse_events = args_pulse_events,
                  pulse_idle_s = args_pulse_idle_s);
            let burst_size = args_pulse_events.max(1);
            let idle       = Duration::from_secs_f64(args_pulse_idle_s.max(0.0));
            let mut si  = 0usize;
            let mut seq = 0u64;
            let mut sent_n = 0u64;
            let mut anom_n = 0u64;
            let mut burst_n = 0u64;

            'pulses: while running_c.load(Ordering::Relaxed) && sent_n < tp_count {
                let burst_end = (sent_n + burst_size).min(tp_count);
                while sent_n < burst_end {
                    if !running_c.load(Ordering::Relaxed) { break 'pulses; }
                    let (bytes, is_anom) = next_event(&mut si, seq);
                    seq += 1;
                    match push.send(&bytes as &[u8], 0) {
                        Ok(_) => {
                            sent_n += 1;
                            if is_anom {
                                anom_n += 1;
                            }
                            if sent_n & 4095 == 0 {
                                sent_c.store(sent_n, Ordering::Relaxed);
                                anom_c.store(anom_n, Ordering::Relaxed);
                            }
                        }
                        Err(_) => {
                            dropped_c.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
                sent_c.store(sent_n, Ordering::Relaxed);
                anom_c.store(anom_n, Ordering::Relaxed);
                burst_n += 1;
                info!(log_prod, "pulse burst complete", burst = burst_n, sent = sent_n);
                if sent_n < tp_count {
                    // Interruptible idle so Ctrl+C doesn't hang a gap.
                    let t0 = Instant::now();
                    while t0.elapsed() < idle {
                        if !running_c.load(Ordering::Relaxed) { break 'pulses; }
                        std::thread::sleep(Duration::from_millis(50));
                    }
                }
            }
            sent_c.store(sent_n, Ordering::Relaxed);
            anom_c.store(anom_n, Ordering::Relaxed);

            // EOS marker with the exact count, blocking send (same as tp).
            let eos = eos_payload(sent_n, tp_count);
            match push.send(&eos as &[u8], 0) {
                Ok(_) => info!(log_prod, "EOS sent", loadgen_sent = sent_n, expected = tp_count),
                Err(e) => error!(log_prod, "EOS send failed", err = e),
            }
            running_c.store(false, Ordering::Relaxed);
            info!(log_prod, "producer finished (pulse)",
                  sent = sent_n,
                  bursts = burst_n,
                  dropped = dropped_c.load(Ordering::Relaxed));
            return;
        }

        // ── Rate-controlled mode (steady / ramp / burst / wave) ───────────────
        const TICK: Duration = Duration::from_millis(1);
        let start   = Instant::now();
        let mut si  = 0usize;
        let mut seq = 0u64;
        let mut tokens = 0.0f64;
        let mut last   = Instant::now();

        let profile_args = ProfileArgs {
            rate: args_rate, profile: args_profile,
            ramp_start: args_ramp_start, ramp_time: args_ramp_time,
            burst_base_rate: args_burst_base,
            burst_interval: args_burst_int, burst_duration: args_burst_dur,
            wave_min: args_wave_min, wave_period: args_wave_period,
            trace_rates,
        };

        while running_c.load(Ordering::Relaxed) && start.elapsed() < duration {
            let now     = Instant::now();
            let elapsed = start.elapsed().as_secs_f64();
            let dt      = now.duration_since(last).as_secs_f64();
            last        = now;

            let target = profile_rate(&profile_args, elapsed).max(1);
            tokens = (tokens + target as f64 * dt).min(target as f64);

            let n_emit = tokens as u64;
            if n_emit == 0 {
                std::thread::sleep(TICK);
                continue;
            }
            tokens -= n_emit as f64;

            let mut sent_n = 0u64;
            let mut anom_n = 0u64;
            for _ in 0..n_emit {
                let (bytes, is_anom) = next_event(&mut si, seq);
                seq += 1;
                match push.send(&bytes as &[u8], zmq::DONTWAIT) {
                    Ok(_) => {
                        sent_n += 1;
                        if is_anom {
                            anom_n += 1;
                        }
                    }
                    Err(_) => {
                        dropped_c.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            sent_c.fetch_add(sent_n, Ordering::Relaxed);
            anom_c.fetch_add(anom_n, Ordering::Relaxed);

            std::thread::sleep(TICK);
        }

        // Duration-bounded profiles have no predeclared exact event count, so
        // their completion watermark is the number of sends that actually
        // succeeded. The EOS is a blocking send on the same PUSH socket: ZMQ
        // ordering then proves that every admitted event precedes completion.
        // Previously only `tp` and `pulse` emitted EOS, while CLI orchestration
        // waited for one after every clean source exit; steady/ramp/burst/wave
        // consequently timed out and were correctly classified as cancelled.
        let sent_n = sent_c.load(Ordering::Relaxed);
        let eos = eos_payload(sent_n, sent_n);
        match push.send(&eos as &[u8], 0) {
            Ok(_) => info!(log_prod, "EOS sent", loadgen_sent = sent_n, expected = sent_n),
            Err(e) => error!(log_prod, "EOS send failed", err = e),
        }
        running_c.store(false, Ordering::Relaxed);
        info!(log_prod, "producer finished",
              sent = sent_n,
              dropped = dropped_c.load(Ordering::Relaxed),
              anomalies = anom_c.load(Ordering::Relaxed));
    });

    // ── Progress loop ─────────────────────────────────────────────────────────
    let mut last_print = Instant::now();
    let log_progress   = log.with_component("loadgen/progress");

    while running.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(500));
        if last_print.elapsed() >= Duration::from_secs(2) {
            info!(log_progress, "progress",
                  sent = sent.load(Ordering::Relaxed),
                  dropped = dropped.load(Ordering::Relaxed),
                  anomalies = anomalies.load(Ordering::Relaxed));
            last_print = Instant::now();
        }
    }

    let _ = producer.join();
    info!(log, "exiting",
          total_sent = sent.load(Ordering::Relaxed),
          total_dropped = dropped.load(Ordering::Relaxed),
          total_anomalies = anomalies.load(Ordering::Relaxed));

    Ok(())
}
