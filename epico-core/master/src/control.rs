//! Control API (`<run_dir>/control.sock` mode 0600, plus optional TCP via
//! `EPICO_CONTROL_TCP=<host:port>`) for external Logical and Physical agents.
//!
//! One JSON object per line in, one per line out; mutating/non-quiet exchanges
//! are appended to `<run_dir>/control.jsonl`. Submissions pass through a single
//! admission gate (role grammar, request-ID deduplication, generation check,
//! transition/EOS exclusion, budget/ceiling checks) and feed into the same
//! `morph_tx` actuator channel as scheduled morphs and the heuristic controller.

use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use epico_logger::Logger;
use epico_logger::{info, warn};
use serde_json::{json, Value};

use crate::config::IntentsSpec;
use crate::intents::{Attainment, IntentState};
use crate::morph::{validate_set_scaling, Deployer, MorphCommand, MorphRequest};
use crate::scaling::ScalingUpdate;
use crate::telemetry::live::{LiveStats, LiveStatsHandle, StageBucket, RETAIN};
use crate::telemetry::stats::round3;

const MAX_LINE: u64 = 64 * 1024;
const ACCEPT_POLL: Duration = Duration::from_millis(100);
const READ_TIMEOUT: Duration = Duration::from_secs(2);
const WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const DEFAULT_WINDOW_S: u64 = 5;
const DEDUP_CAP: usize = 4096;

pub(crate) struct TopologyAccess {
    pub live_stats: Arc<LiveStatsHandle>,
    pub total_pool: usize,
    pub owner: Option<&'static str>,
}

#[derive(Default)]
struct DedupCache {
    order: VecDeque<String>,
    by_id: HashMap<String, Value>,
}

impl DedupCache {
    fn get(&self, id: &str) -> Option<Value> {
        self.by_id.get(id).cloned()
    }

    fn insert(&mut self, id: String, resp: Value) {
        if self.by_id.contains_key(&id) {
            self.by_id.insert(id, resp);
            return;
        }
        if self.order.len() >= DEDUP_CAP {
            if let Some(oldest) = self.order.pop_front() {
                self.by_id.remove(&oldest);
            }
        }
        self.order.push_back(id.clone());
        self.by_id.insert(id, resp);
    }
}

pub(crate) fn spawn(
    run_dir: &Path,
    morph_tx: Sender<MorphCommand>,
    dep: Arc<Deployer>,
    intents: Option<IntentsSpec>,
    state: Option<Arc<IntentState>>,
    topo: TopologyAccess,
    log: Logger,
) -> Option<std::thread::JoinHandle<()>> {
    let path = run_dir.join("control.sock");
    let _ = std::fs::remove_file(&path);
    let unix_listener = match UnixListener::bind(&path) {
        Ok(l) => match std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
            .and_then(|_| l.set_nonblocking(true))
        {
            Ok(()) => Some(l),
            Err(e) => {
                warn!(log, "control socket setup failed", path = path.display(), err = e);
                let _ = std::fs::remove_file(&path);
                None
            }
        },
        Err(e) => {
            warn!(log, "control socket unavailable", path = path.display(), err = e);
            None
        }
    };
    let journal = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(run_dir.join("control.jsonl"))
        .ok()
        .map(|f| Mutex::new(BufWriter::new(f)));

    let strict_role = std::env::var("EPICO_CONTROL_STRICT_ROLE")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false);
    let auth_token = std::env::var("EPICO_CONTROL_TOKEN")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());

    if unix_listener.is_some() {
        info!(log, "control socket bound", path = path.display(), strict_role = strict_role);
    }
    let server = Arc::new(Server {
        morph_tx,
        dep,
        intents,
        state,
        topo,
        log,
        journal,
        at_fuse: Mutex::new(HashMap::new()),
        dedup: Mutex::new(DedupCache::default()),
        strict_role,
        auth_token,
    });

    let tcp_addr_file = run_dir.join("control.tcp");
    let tcp_handle = std::env::var("EPICO_CONTROL_TCP")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .and_then(|bind_addr| {
            let tcp = match TcpListener::bind(&bind_addr) {
                Ok(l) => l,
                Err(e) => {
                    warn!(server.log, "control tcp bind failed", addr = bind_addr.as_str(), err = e);
                    return None;
                }
            };
            if let Err(e) = tcp.set_nonblocking(true) {
                warn!(server.log, "control tcp nonblocking setup failed", err = e);
                return None;
            }
            if let Ok(local) = tcp.local_addr() {
                let _ = std::fs::write(&tcp_addr_file, format!("{local}\n"));
                info!(
                    server.log,
                    "control tcp bound",
                    addr = local.to_string(),
                    token_required = server.auth_token.is_some()
                );
            }
            let srv = server.clone();
            let addr_file = tcp_addr_file.clone();
            Some(std::thread::spawn(move || {
                while !crate::supervisor::SHUTDOWN.load(Ordering::Acquire) {
                    match tcp.accept() {
                        Ok((stream, _)) => {
                            let s = srv.clone();
                            std::thread::spawn(move || s.serve_tcp(stream));
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(ACCEPT_POLL);
                        }
                        Err(e) => {
                            warn!(srv.log, "control tcp accept failed", err = e);
                            std::thread::sleep(ACCEPT_POLL);
                        }
                    }
                }
                let _ = std::fs::remove_file(&addr_file);
            }))
        });

    if unix_listener.is_none() && tcp_handle.is_none() {
        return None;
    }

    Some(std::thread::spawn(move || {
        if let Some(listener) = unix_listener {
            while !crate::supervisor::SHUTDOWN.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        // Handle each client on its own short-lived thread so one
                        // lingering client never blocks other callers or shutdown.
                        let srv = server.clone();
                        std::thread::spawn(move || srv.serve_unix(stream));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(ACCEPT_POLL);
                    }
                    Err(e) => {
                        warn!(server.log, "control accept failed", err = e);
                        std::thread::sleep(ACCEPT_POLL);
                    }
                }
            }
            let _ = std::fs::remove_file(&path);
        }
        if let Some(h) = tcp_handle {
            let _ = h.join();
        }
    }))
}

struct Server {
    morph_tx: Sender<MorphCommand>,
    dep: Arc<Deployer>,
    intents: Option<IntentsSpec>,
    state: Option<Arc<IntentState>>,
    topo: TopologyAccess,
    log: Logger,
    journal: Option<Mutex<BufWriter<File>>>,
    /// Unfused capacity recorded alongside the submitted `action_id` so
    /// rejected fuses do not pollute `at_fuse`.
    at_fuse: Mutex<HashMap<String, (u64, Value)>>,
    /// Bounded idempotency cache keyed by client `request_id`.
    dedup: Mutex<DedupCache>,
    /// When true, `submit` requires `"role": "logical" | "physical"`.
    strict_role: bool,
    /// Optional shared token enforced on TCP requests (`"token": "..."`).
    auth_token: Option<String>,
}

fn work_us(stats: &LiveStats, stage: &str, window: u64) -> Option<f64> {
    let total = stats.stage_mean_us(stage, window, |b: &StageBucket| b.total_ns)?;
    let blocked = stats.stage_mean_us(stage, window, |b: &StageBucket| b.output_blocked_ns)?;
    Some((total - blocked).max(0.0))
}

fn capacity_eps(replicas: usize, work_us: f64) -> Option<f64> {
    (replicas > 0 && work_us > 0.0).then(|| replicas as f64 * 1e6 / work_us)
}

fn pair_capacity(
    stats: &LiveStats,
    signals: &HashMap<String, crate::controller::StageSignal>,
    a: &str,
    b: &str,
    window: u64,
) -> Option<Value> {
    let r1 = |x: f64| (x * 10.0).round() / 10.0;
    let (sa, sb) = (signals.get(a)?, signals.get(b)?);
    let (wa, wb) = (work_us(stats, a, window)?, work_us(stats, b, window)?);
    let (ca, cb) = (capacity_eps(sa.max, wa)?, capacity_eps(sb.max, wb)?);
    let unfused = ca.min(cb);
    if unfused <= 0.0 {
        return None;
    }
    let fused = capacity_eps(sa.max + sb.max, wa + wb)?;
    Some(json!({
        "max_a": sa.max,
        "max_b": sb.max,
        "work_a_us": r1(wa),
        "work_b_us": r1(wb),
        "unfused_eps": unfused.round(),
        "fused_eps": fused.round(),
        "gain": (fused / unfused * 100.0).round() / 100.0,
    }))
}

fn reason_code_from_text(reason: &str) -> &'static str {
    if reason.contains("stale topology generation") {
        "stale_generation"
    } else if reason.contains("stale placement_version") {
        "stale_placement_version"
    } else if reason.contains("EOS barrier") {
        "eos_in_progress"
    } else if reason.contains("exceeds mesh capacity") {
        "ceiling_exceeded"
    } else if reason.contains("host_full:") {
        "host_full"
    } else if reason.contains("over budget") || reason.contains("pool capacity") {
        "over_budget"
    } else if reason.contains("co-location") {
        "colocation_required"
    } else if reason.contains("unknown stage") || reason.contains("not a live") {
        "not_live"
    } else {
        "precondition_failed"
    }
}

fn reject(code: &'static str, error: impl Into<String>) -> Value {
    json!({
        "accepted": false,
        "reason_code": code,
        "error": error.into(),
    })
}

impl Server {
    fn serve_unix(&self, stream: UnixStream) {
        if stream
            .set_nonblocking(false)
            .and_then(|_| stream.set_read_timeout(Some(READ_TIMEOUT)))
            .and_then(|_| stream.set_write_timeout(Some(WRITE_TIMEOUT)))
            .is_err()
        {
            return;
        }
        let Ok(out) = stream.try_clone() else {
            return;
        };
        self.serve_io(stream, out, false);
    }

    fn serve_tcp(&self, stream: TcpStream) {
        let _ = stream.set_nodelay(true);
        if stream
            .set_nonblocking(false)
            .and_then(|_| stream.set_read_timeout(Some(READ_TIMEOUT)))
            .and_then(|_| stream.set_write_timeout(Some(WRITE_TIMEOUT)))
            .is_err()
        {
            return;
        }
        let Ok(out) = stream.try_clone() else {
            return;
        };
        self.serve_io(stream, out, self.auth_token.is_some());
    }

    fn serve_io<R: Read, W: Write>(&self, reader: R, mut out: W, check_token: bool) {
        let mut reader = BufReader::new(reader);
        while !crate::supervisor::SHUTDOWN.load(Ordering::Acquire) {
            let mut buf = Vec::new();
            match (&mut reader).take(MAX_LINE + 1).read_until(b'\n', &mut buf) {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
            let too_large = buf.len() as u64 > MAX_LINE;
            let line = String::from_utf8_lossy(&buf).trim().to_owned();
            let (response, quiet) = if too_large {
                (
                    json!({"error": "request too large", "reason_code": "request_too_large"}),
                    false,
                )
            } else if line.is_empty() {
                continue;
            } else {
                self.handle(&line, check_token)
            };
            if !quiet {
                self.journal(&line, &response);
            }
            if writeln!(out, "{response}").and_then(|_| out.flush()).is_err() || too_large {
                return;
            }
        }
    }

    fn journal(&self, request: &str, response: &Value) {
        let Some(ref j) = self.journal else { return };
        let row = json!({
            "t_s": round3(self.dep.test_start.elapsed().as_secs_f64()),
            "request": request.chars().take(4096).collect::<String>(),
            "response": response,
        });
        if let Ok(mut w) = j.lock() {
            let _ = writeln!(w, "{row}");
            let _ = w.flush();
        }
    }

    fn overall_attainment(&self, morph_in_flight: bool) -> &'static str {
        if morph_in_flight {
            return "unavailable";
        }
        let Some(st) = self.state.as_ref().and_then(|s| s.current()) else {
            return "unavailable";
        };
        let readings = [st.latency, st.throughput, st.cores];
        let mut any_present = false;
        let mut any_unavailable = false;
        for r in readings.into_iter().flatten() {
            any_present = true;
            match r.status {
                Attainment::Violated => return "violated",
                Attainment::Unavailable => any_unavailable = true,
                Attainment::Met => {}
            }
        }
        if !any_present || any_unavailable {
            "unavailable"
        } else {
            "met"
        }
    }

    fn intents_response(&self) -> Value {
        let morph_in_flight = self.dep.morph_in_flight().load(Ordering::Acquire);
        let overall = self.overall_attainment(morph_in_flight);
        let status = if morph_in_flight {
            let now = round3(self.dep.test_start.elapsed().as_secs_f64());
            let unavail = json!({"status": "unavailable", "observed": null});
            self.intents.as_ref().map(|spec| {
                json!({
                    "t_s": now,
                    "latency": spec.latency.as_ref().map(|_| unavail.clone()),
                    "throughput": spec.throughput.as_ref().map(|_| unavail.clone()),
                    "cores": spec.budget.as_ref().and_then(|b| b.max_cores).map(|_| unavail),
                })
            })
        } else {
            self.state
                .as_ref()
                .and_then(|s| s.current())
                .and_then(|st| serde_json::to_value(st).ok())
        };
        json!({
            "spec": self.intents,
            "status": status,
            "overall": overall,
            "transition_in_flight": morph_in_flight,
        })
    }

    fn handle(&self, line: &str, check_token: bool) -> (Value, bool) {
        let req: Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(e) => {
                return (
                    json!({"error": format!("invalid json: {e}"), "reason_code": "invalid_json"}),
                    false,
                )
            }
        };
        if check_token {
            if let Some(ref expected) = self.auth_token {
                let got = req.get("token").and_then(Value::as_str).unwrap_or("");
                if got != expected {
                    return (
                        json!({"accepted": false, "error": "unauthorized", "reason_code": "unauthorized"}),
                        false,
                    );
                }
            }
        }
        let quiet = req.get("quiet").and_then(Value::as_bool).unwrap_or(false);
        let resp = match req.get("cmd").and_then(Value::as_str) {
            Some("state") => match req.get("view").and_then(Value::as_str).unwrap_or("deployment") {
                "deployment" => self.state(&req),
                "topology" => self.topology(&req),
                other => json!({"error": format!("unknown view {other}"), "reason_code": "unknown_view"}),
            },
            Some("intents") => self.intents_response(),
            Some("submit") => return (self.submit(&req), false),
            Some("result") => match req.get("action_id").and_then(Value::as_u64) {
                Some(id) => self.result(id),
                None => json!({"error": "result needs an integer action_id", "reason_code": "invalid_request"}),
            },
            Some(other) => json!({"error": format!("unknown cmd {other}"), "reason_code": "unknown_cmd"}),
            None => json!({"error": "missing cmd", "reason_code": "missing_cmd"}),
        };
        (resp, quiet)
    }

    fn state(&self, req: &Value) -> Value {
        let window = req
            .get("window_s")
            .and_then(Value::as_u64)
            .unwrap_or(DEFAULT_WINDOW_S)
            .clamp(1, (RETAIN - 1) as u64);
        let stats = self.topo.live_stats.load();
        let now_s = self.dep.test_start.elapsed().as_secs_f64();
        let morph_in_flight = self.dep.morph_in_flight().load(Ordering::Acquire);
        let r1 = |x: f64| (x * 10.0).round() / 10.0;
        let r2 = |x: f64| (x * 100.0).round() / 100.0;

        let signals = self.dep.stage_signals();
        let fusions = self.dep.live_fusions();
        let mut pressure: HashMap<String, Option<bool>> = self
            .dep
            .telemetry
            .lock()
            .map(|tel| {
                tel.output_backpressure_samples
                    .iter()
                    .map(|(k, v)| (k.clone(), v.last().and_then(|(_, p)| *p)))
                    .collect()
            })
            .unwrap_or_default();
        for (k, v) in self.dep.remote_backpressure() {
            pressure.entry(k).or_insert(v);
        }

        let mut names: Vec<&String> = signals.keys().collect();
        names.sort();
        let mut sum_max = 0usize;
        let mut sum_live = 0usize;
        let mut by_host_stages: HashMap<String, Vec<String>> = HashMap::new();
        let mut by_host_live: HashMap<String, usize> = HashMap::new();
        let mut by_host_max: HashMap<String, usize> = HashMap::new();

        let stages: Vec<Value> = names
            .into_iter()
            .map(|name| {
                let sig = &signals[name];
                let params = self.dep.scaling.get(name);
                let snap = params.as_ref().map(|p| p.snapshot());
                let ceiling = params.as_ref().and_then(|p| p.ceiling());
                let placement = self.dep.placement_of(name);
                let fused_from = fusions
                    .iter()
                    .find(|(n, _)| n == name)
                    .map(|(_, h)| h.clone());
                let w_us = work_us(&stats, name, window);
                let rate = stats.stage_rate(name, window);
                let cap = w_us.and_then(|w| capacity_eps(sig.max, w));
                let util = cap.filter(|c| *c > 0.0).map(|c| r2(rate / c));
                let at_max = sig.max > 0 && sig.live >= sig.max;
                let pinned_at_max = at_max && (sig.queue_depth as f64) >= sig.queue_up;

                sum_max += sig.max;
                sum_live += sig.live;
                by_host_stages
                    .entry(placement.host.clone())
                    .or_default()
                    .push(name.clone());
                *by_host_live.entry(placement.host.clone()).or_insert(0) += sig.live;
                *by_host_max.entry(placement.host.clone()).or_insert(0) += sig.max;

                let scaling = snap.map(|s| {
                    json!({
                        "min": s.min,
                        "max": s.max,
                        "queue_up": s.queue_up,
                        "ceiling": ceiling,
                    })
                });
                json!({
                    "name": name,
                    "host": placement.host,
                    "placement_version": placement.version,
                    "fused_from": fused_from,
                    "replicas": sig.live,
                    "queue_depth": sig.queue_depth,
                    "backpressured": pressure.get(name).copied().flatten(),
                    "at_max": at_max,
                    "pinned_at_max": pinned_at_max,
                    "rate_eps": r1(rate),
                    "work_us": w_us.map(r1),
                    "capacity_eps": cap.map(|c| c.round()),
                    "util": util,
                    "scaling": scaling,
                })
            })
            .collect();

        let known_hosts = self.dep.known_hosts();
        let hosts: Vec<Value> = known_hosts
            .iter()
            .map(|h| {
                let is_local = *h == self.dep.config.this_host;
                let res = self.dep.host_resources(h);
                json!({
                    "name": h,
                    "is_this_host": is_local,
                    "stages": by_host_stages.get(h).cloned().unwrap_or_default(),
                    "live_replicas": by_host_live.get(h).copied().unwrap_or(0),
                    "sum_max": by_host_max.get(h).copied().unwrap_or(0),
                    "cpu_pct": res.map(|(c, _)| r1(c as f64)),
                    "rss_mb": res.map(|(_, m)| r1(m)),
                })
            })
            .collect();

        let edges: Vec<Value> = self
            .dep
            .config
            .edges
            .iter()
            .map(|e| {
                let key = (e.from.clone(), e.to.clone());
                let inside = fusions
                    .iter()
                    .find(|(_, h)| h.windows(2).any(|w| w[0] == e.from && w[1] == e.to))
                    .map(|(n, _)| n.clone());
                let from_host = self.dep.placement_of(&e.from).host;
                let to_host = self.dep.placement_of(&e.to).host;
                let cross_host = from_host != to_host;
                let transport = if inside.is_some() {
                    "fused"
                } else if cross_host {
                    "zmq"
                } else {
                    self.dep.config.edge_impl.as_str()
                };
                let consumer = fusions
                    .iter()
                    .find(|(_, h)| h.first().is_some_and(|f| *f == e.to))
                    .map(|(n, _)| n.as_str())
                    .unwrap_or(e.to.as_str());
                let depth = if inside.is_some() {
                    Some(0)
                } else {
                    signals.get(consumer).map(|s| s.queue_depth)
                };
                json!({
                    "from": e.from,
                    "to": e.to,
                    "from_host": from_host,
                    "to_host": to_host,
                    "cross_host": cross_host,
                    "transport": transport,
                    "inside_fused": inside,
                    "rate_eps": r1(stats.edge_rate(&key, window)),
                    "p50_us": r1(stats.edge_p(&key, 0.5, window)),
                    "p99_us": r1(stats.edge_p(&key, 0.99, window)),
                    "consumer_queue_depth": depth,
                })
            })
            .collect();

        let live_instances = self.dep.live_instance_total();
        json!({
            "generation": self.dep.current_generation(),
            "t_s": round3(now_s),
            "window_s": window,
            "this_host": self.dep.config.this_host,
            "morph_in_flight": morph_in_flight,
            "eos_in_progress": self.dep.eos_in_progress(),
            "attainment": self.overall_attainment(morph_in_flight),
            "hosts": hosts,
            "stages": stages,
            "edges": edges,
            "budget": {
                "max_instances": self.intents.as_ref().and_then(|i| i.budget.as_ref()).and_then(|b| b.max_instances),
                "max_cores": self.intents.as_ref().and_then(|i| i.budget.as_ref()).and_then(|b| b.max_cores),
                "sum_max": sum_max,
                "live_replicas": sum_live,
                "live_instances": live_instances,
                "pool_total": self.topo.total_pool,
                "pool_free": self.topo.total_pool.saturating_sub(live_instances),
                "starved": self.dep.budget.is_starved(),
            },
        })
    }

    fn submit(&self, req: &Value) -> Value {
        let request_id = req
            .get("request_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);

        if let Some(ref rid) = request_id {
            if let Ok(cache) = self.dedup.lock() {
                if let Some(mut cached) = cache.get(rid) {
                    if let Some(obj) = cached.as_object_mut() {
                        obj.insert("duplicate".to_owned(), json!(true));
                    }
                    return cached;
                }
            }
        }

        let mut resp = self.submit_inner(req);
        if let Some(obj) = resp.as_object_mut() {
            if let Some(ref rid) = request_id {
                obj.insert("request_id".to_owned(), json!(rid));
            }
            if let Some(role) = req.get("role").and_then(Value::as_str) {
                obj.insert("role".to_owned(), json!(role));
            }
        }
        if let Some(rid) = request_id {
            if let Ok(mut cache) = self.dedup.lock() {
                cache.insert(rid, resp.clone());
            }
        }
        resp
    }

    fn submit_inner(&self, req: &Value) -> Value {
        // 1. Caller role & closed-grammar check.
        let role = req.get("role").and_then(Value::as_str);
        match role {
            None if self.strict_role => {
                return reject("missing_role", "role is required (logical or physical)");
            }
            Some(r) if r != "logical" && r != "physical" => {
                return reject(
                    "invalid_role",
                    format!("unknown role {r:?}; expected \"logical\" or \"physical\""),
                );
            }
            _ => {}
        }

        let Some(verb) = req.get("verb").and_then(Value::as_str) else {
            return reject(
                "unknown_verb",
                "verb must be set-scaling, move, fuse, split or hold",
            );
        };
        if !matches!(verb, "set-scaling" | "move" | "fuse" | "split" | "hold") {
            return reject(
                "unknown_verb",
                format!("unknown verb {verb:?}; must be set-scaling, move, fuse, split or hold"),
            );
        }
        match (role, verb) {
            (Some("logical"), "fuse" | "split" | "hold") => {}
            (Some("physical"), "set-scaling" | "move" | "hold") => {}
            (Some(r), _) => {
                return reject(
                    "grammar_violation",
                    format!("role {r:?} is not permitted to submit verb {verb:?}"),
                );
            }
            (None, _) => {}
        }

        // 2. Generation presence & fast generation check.
        let Some(expect_gen) = req.get("expect_gen").and_then(Value::as_u64) else {
            return reject("missing_expect_gen", "missing expect_gen");
        };
        let cur_gen = self.dep.current_generation();

        // 3. `hold` is an explicit no-op verb in both closed grammars.
        if verb == "hold" {
            if expect_gen != cur_gen {
                let mut r = reject(
                    "stale_generation",
                    format!("stale topology generation: expected {expect_gen}, current {cur_gen}"),
                );
                if let Some(obj) = r.as_object_mut() {
                    obj.insert("current_generation".to_owned(), json!(cur_gen));
                }
                return r;
            }
            return json!({
                "accepted": true,
                "noop": true,
                "verb": "hold",
                "generation": cur_gen,
            });
        }

        // 4. Freeze submissions while a structural transition is in flight.
        if self.dep.morph_in_flight().load(Ordering::Acquire) {
            return reject(
                "transition_in_progress",
                "structural transition in progress; retry after generation settles",
            );
        }

        // 5. Parse & pre-validate action parameters against closed contract.
        let mut fuse_cap: Option<(String, Value)> = None;
        let request = match verb {
            "set-scaling" => self.set_scaling_request(req),
            "move" => self.move_request(req),
            "fuse" | "split" => match self.topo.owner {
                Some(owner) => Err((
                    "topology_owned",
                    format!("{verb} is owned by {owner} in this run; external agents may not morph"),
                )),
                None if verb == "fuse" => self.fuse_request(req, &mut fuse_cap),
                None => self.split_request(req),
            },
            _ => unreachable!("validated above"),
        };
        let request = match request {
            Ok(r) => r,
            Err((code, error)) => return reject(code, error),
        };

        // 6. Fast generation check (still re-checked under serialization in `apply`).
        // Recording a rejected ActionEvent keeps `telemetry.action_events`
        // proposal-rejection accounting accurate while giving the caller an
        // immediate synchronous `accepted: false`.
        if expect_gen != cur_gen {
            let reason = format!(
                "stale topology generation: expected {expect_gen}, current {cur_gen}"
            );
            let command = self.dep.command_at(request, expect_gen);
            let action_id = command.action_id;
            self.dep
                .record_action(&command, "rejected", cur_gen, reason.clone());
            return json!({
                "accepted": false,
                "action_id": action_id,
                "reason_code": "stale_generation",
                "current_generation": cur_gen,
                "error": reason,
            });
        }

        let command = self.dep.command_at(request, expect_gen);
        let action_id = command.action_id;
        match self.morph_tx.send(command) {
            Ok(()) => {
                if let Some((fused_name, snap)) = fuse_cap {
                    if let Ok(mut m) = self.at_fuse.lock() {
                        m.insert(fused_name, (action_id, snap));
                    }
                }
                json!({"accepted": true, "action_id": action_id})
            }
            Err(_) => reject("actuator_stopped", "actuator stopped"),
        }
    }

    fn set_scaling_request(&self, req: &Value) -> Result<MorphRequest, (&'static str, String)> {
        let Some(stage) = req.get("stage").and_then(Value::as_str) else {
            return Err(("invalid_request", "missing stage".to_owned()));
        };
        let update: ScalingUpdate = serde_json::from_value(json!({
            "min": req.get("min"),
            "max": req.get("max"),
            "queue_up": req.get("queue_up"),
        }))
        .map_err(|e| ("invalid_request", format!("bad scaling fields: {e}")))?;
        let expect_placement_version = req
            .get("expect_placement_version")
            .and_then(Value::as_u64);
        validate_set_scaling(&self.dep, stage, &update, expect_placement_version)?;
        Ok(MorphRequest::SetScaling {
            stage: stage.to_owned(),
            update,
            expect_placement_version,
        })
    }

    fn move_request(&self, req: &Value) -> Result<MorphRequest, (&'static str, String)> {
        if self.dep.eos_in_progress() {
            return Err((
                "eos_in_progress",
                "run is finishing and its EOS barrier is armed".to_owned(),
            ));
        }
        let Some(stage) = req.get("stage").and_then(Value::as_str) else {
            return Err(("invalid_request", "move needs stage".to_owned()));
        };
        let Some(target_host) = req
            .get("target_host")
            .or_else(|| req.get("host"))
            .and_then(Value::as_str)
        else {
            return Err(("invalid_request", "move needs target_host".to_owned()));
        };
        if !self.dep.live_stage_names().iter().any(|s| s == stage) {
            return Err(("not_live", format!("{stage} is not a live stage")));
        }
        let hosts = self.dep.known_hosts();
        if !hosts.iter().any(|h| h == target_host) {
            return Err((
                "unknown_host",
                format!("target_host {target_host:?} is not in known hosts {hosts:?}"),
            ));
        }
        let cur_host = self.dep.placement_of(stage).host;
        if cur_host == target_host {
            return Err((
                "already_on_host",
                format!("{stage} is already placed on {target_host:?}"),
            ));
        }
        Ok(MorphRequest::Move {
            stage: stage.to_owned(),
            target_host: target_host.to_owned(),
        })
    }

    fn fuse_request(
        &self,
        req: &Value,
        fuse_cap: &mut Option<(String, Value)>,
    ) -> Result<MorphRequest, (&'static str, String)> {
        if self.dep.eos_in_progress() {
            return Err((
                "eos_in_progress",
                "run is finishing and its EOS barrier is armed".to_owned(),
            ));
        }
        let (Some(a), Some(b)) = (
            req.get("a").and_then(Value::as_str),
            req.get("b").and_then(Value::as_str),
        ) else {
            return Err(("invalid_request", "fuse needs a and b".to_owned()));
        };
        let live = self.dep.live_stage_names();
        for half in [a, b] {
            if !live.iter().any(|s| s == half) {
                return Err((
                    "not_live",
                    format!("{half} is not a live stage (already fused?)"),
                ));
            }
        }
        let pa = self.dep.placement_of(a);
        let pb = self.dep.placement_of(b);
        if pa.host != pb.host {
            return Err((
                "colocation_required",
                format!(
                    "{a} -> {b} cannot be fused: {a} is placed on {:?} but {b} on {:?}; fusion requires co-location",
                    pa.host, pb.host
                ),
            ));
        }
        if let Some(reason) = self.dep.live_fusion_illegal_reason(a, b) {
            return Err((
                "illegal_fusion",
                format!("{a} -> {b} cannot be fused: {reason}"),
            ));
        }
        let stats = self.topo.live_stats.load();
        let signals = self.dep.stage_signals();
        if let Some(snap) = pair_capacity(&stats, &signals, a, b, DEFAULT_WINDOW_S) {
            *fuse_cap = Some((crate::config::fused_stage_name(a, b), snap));
        }
        Ok(MorphRequest::Fuse {
            a: a.to_owned(),
            b: b.to_owned(),
        })
    }

    fn split_request(&self, req: &Value) -> Result<MorphRequest, (&'static str, String)> {
        if self.dep.eos_in_progress() {
            return Err((
                "eos_in_progress",
                "run is finishing and its EOS barrier is armed".to_owned(),
            ));
        }
        let Some(fused) = req.get("fused").and_then(Value::as_str) else {
            return Err(("invalid_request", "split needs fused".to_owned()));
        };
        if !self.dep.live_fusions().iter().any(|(name, _)| name == fused) {
            return Err(("not_live", format!("{fused} is not a live fused stage")));
        }
        Ok(MorphRequest::Split {
            fused: fused.to_owned(),
        })
    }

    fn topology(&self, req: &Value) -> Value {
        let window = req
            .get("window_s")
            .and_then(Value::as_u64)
            .unwrap_or(DEFAULT_WINDOW_S)
            .clamp(1, (RETAIN - 1) as u64);
        let stats = self.topo.live_stats.load();
        let now_s = self.dep.test_start.elapsed().as_secs_f64();
        let morph_in_flight = self.dep.morph_in_flight().load(Ordering::SeqCst);
        let r1 = |x: f64| (x * 10.0).round() / 10.0;

        let signals = self.dep.stage_signals();
        let fusions = self.dep.live_fusions();

        // Order stages topologically along `edges` (source -> sink) so
        // downstream backpressure is immediately visible; append any remaining
        // live stages alphabetically.
        let mut names: Vec<String> = Vec::new();
        let mut remaining: Vec<String> = signals.keys().cloned().collect();
        remaining.sort();
        let physical_name = |logical: &str| -> Option<String> {
            if signals.contains_key(logical) {
                return Some(logical.to_owned());
            }
            fusions
                .iter()
                .find(|(_, h)| h.iter().any(|x| x == logical))
                .map(|(n, _)| n.clone())
        };
        let mut logical_names: Vec<&str> = Vec::new();
        for e in &self.dep.config.edges {
            for s in [e.from.as_str(), e.to.as_str()] {
                if !logical_names.contains(&s) {
                    logical_names.push(s);
                }
            }
        }
        let mut indeg: Vec<usize> = logical_names
            .iter()
            .map(|n| self.dep.config.edges.iter().filter(|e| e.to == *n).count())
            .collect();
        let mut stack: Vec<usize> = (0..logical_names.len())
            .filter(|&i| indeg[i] == 0)
            .rev()
            .collect();
        while let Some(i) = stack.pop() {
            if let Some(p) = physical_name(logical_names[i]) {
                if !names.contains(&p) {
                    names.push(p);
                }
            }
            let mut ready = Vec::new();
            for e in &self.dep.config.edges {
                if e.from == logical_names[i] {
                    if let Some(j) = logical_names.iter().position(|n| *n == e.to) {
                        indeg[j] -= 1;
                        if indeg[j] == 0 {
                            ready.push(j);
                        }
                    }
                }
            }
            stack.extend(ready.into_iter().rev());
        }
        for n in remaining {
            if !names.contains(&n) {
                names.push(n);
            }
        }

        let r2 = |x: f64| (x * 100.0).round() / 100.0;
        let stage_caps: HashMap<String, Option<f64>> = names
            .iter()
            .map(|name| {
                let sig = &signals[name];
                let cap = work_us(&stats, name, window).and_then(|w| capacity_eps(sig.max, w));
                (name.clone(), cap)
            })
            .collect();
        let bottleneck_info: Option<(String, f64)> = stage_caps
            .iter()
            .filter_map(|(name, cap)| cap.map(|c| (name.clone(), c)))
            .min_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
        let bottleneck_name = bottleneck_info.as_ref().map(|(n, _)| n.as_str());

        let stages: Vec<Value> = names
            .iter()
            .map(|name| {
                let sig = &signals[name];
                let placement = self.dep.placement_of(name);
                let fused_from = fusions
                    .iter()
                    .find(|(n, _)| n == name)
                    .map(|(_, h)| h.clone());
                let w_us = work_us(&stats, name, window);
                let send_us = stats.stage_mean_us(name, window, |b: &StageBucket| b.output_blocked_ns);
                let rate = stats.stage_rate(name, window);
                let cap = stage_caps.get(name).copied().flatten();
                let util = cap.filter(|c| *c > 0.0).map(|c| r2(rate / c));
                let backpressured = match (send_us, w_us) {
                    (Some(s), Some(w)) => s > w && s > 1.0,
                    _ => false,
                };
                let is_bottleneck = bottleneck_name == Some(name.as_str());
                let state_shards: Option<usize> = if let Some(ref halves) = fused_from {
                    halves.iter().find_map(|h| {
                        self.dep
                            .config
                            .pipeline
                            .iter()
                            .find(|s| s.name == *h)
                            .and_then(|s| s.state.as_ref())
                            .map(|st| st.shards)
                    })
                } else {
                    self.dep
                        .config
                        .pipeline
                        .iter()
                        .find(|s| s.name == *name)
                        .and_then(|s| s.state.as_ref())
                        .map(|st| st.shards)
                };
                json!({
                    "name": name,
                    "host": placement.host,
                    "placement_version": placement.version,
                    "fused_from": fused_from,
                    "stateful": state_shards.is_some(),
                    "shards": state_shards,
                    "replicas": sig.live,
                    "max": sig.max,
                    "queue_depth": sig.queue_depth,
                    "queue_up": sig.queue_up,
                    "rate_eps": r1(rate),
                    "capacity_eps": cap.map(|c| c.round()),
                    "util": util,
                    "backpressured": backpressured,
                    "is_bottleneck": is_bottleneck,
                    "wasm_p50_us": r1(stats.stage_wasm_p(name, 0.5, window)),
                    "wasm_p99_us": r1(stats.stage_wasm_p(name, 0.99, window)),
                    "overhead_p50_us": r1(stats.stage_overhead_p(name, 0.5, window)),
                    "overhead_p99_us": r1(stats.stage_overhead_p(name, 0.99, window)),
                    "work_us": w_us.map(r1),
                    "serde_us": stats.stage_mean_us(name, window, |b: &StageBucket| b.serde_ns).map(r1),
                    "send_us": send_us.map(r1),
                    "input_wait_us": stats.stage_mean_us(name, window, |b: &StageBucket| b.input_wait_ns).map(r1),
                })
            })
            .collect();

        let edges: Vec<Value> = self
            .dep
            .config
            .edges
            .iter()
            .map(|e| {
                let key = (e.from.clone(), e.to.clone());
                let inside = fusions
                    .iter()
                    .find(|(_, h)| h.windows(2).any(|w| w[0] == e.from && w[1] == e.to))
                    .map(|(n, _)| n.clone());
                let from_host = self.dep.placement_of(&e.from).host;
                let to_host = self.dep.placement_of(&e.to).host;
                let rate = stats.edge_rate(&key, window);
                let p50 = stats.edge_p(&key, 0.5, window);
                let consumer = fusions
                    .iter()
                    .find(|(_, h)| h.first().is_some_and(|f| *f == e.to))
                    .map(|(n, _)| n.as_str())
                    .unwrap_or(e.to.as_str());
                let depth = if inside.is_some() {
                    Some(0)
                } else {
                    signals.get(consumer).map(|s| s.queue_depth)
                };
                json!({
                    "from": e.from,
                    "to": e.to,
                    "from_host": from_host,
                    "to_host": to_host,
                    "cross_host": from_host != to_host,
                    "inside_fused": inside,
                    "rate_eps": r1(rate),
                    "p50_us": r1(p50),
                    "p99_us": r1(stats.edge_p(&key, 0.99, window)),
                    "p50_trend_us_per_s": r1(stats.trend(&key, 0.5, window)),
                    "consumer_queue_depth": depth,
                })
            })
            .collect();

        let live = self.dep.live_stage_names();
        // Final status of each action that has one; an action still in
        // flight (only "accepted", or not yet seen) is absent.
        let finished_actions: HashMap<u64, bool> = self
            .dep
            .telemetry
            .lock()
            .map(|tel| {
                tel.action_events
                    .iter()
                    .filter(|e| matches!(e.status.as_str(), "committed" | "rejected" | "failed"))
                    .map(|e| (e.action_id, e.status == "committed"))
                    .collect()
            })
            .unwrap_or_default();

        // Prune `at_fuse` entries whose fuse was rejected or failed, or that
        // committed and has since been split. A fuse still in flight keeps
        // its entry: a view built mid-morph must not delete it.
        if let Ok(mut m) = self.at_fuse.lock() {
            m.retain(|k, (aid, _)| match finished_actions.get(aid) {
                None => true,
                Some(false) => false,
                Some(true) => fusions.iter().any(|(n, _)| n == k),
            });
        }

        let fusible: Vec<Value> = self
            .dep
            .config
            .fusible_pairs()
            .into_iter()
            .map(|(a, b)| {
                let name = crate::config::fused_stage_name(&a, &b);
                let host_a = self.dep.placement_of(&a).host;
                let host_b = self.dep.placement_of(&b).host;
                let colocated = host_a == host_b;
                let state = if fusions.iter().any(|(n, _)| *n == name) {
                    "fused"
                } else if live.contains(&a) && live.contains(&b) {
                    "unfused"
                } else {
                    "unavailable"
                };
                let capacity = match state {
                    "unfused" => pair_capacity(&stats, &signals, &a, &b, window).map(|mut cap| {
                        let contains_bn = bottleneck_name == Some(a.as_str())
                            || bottleneck_name == Some(b.as_str());
                        let pipeline_gain = bottleneck_info.as_ref().and_then(|(_, bn_cap)| {
                            if *bn_cap <= 0.0 {
                                return None;
                            }
                            if !contains_bn {
                                return Some(1.0);
                            }
                            let fused_eps = cap.get("fused_eps").and_then(Value::as_f64)?;
                            let other_min = stage_caps
                                .iter()
                                .filter(|(n, _)| *n != &a && *n != &b)
                                .filter_map(|(_, c)| *c)
                                .fold(f64::INFINITY, f64::min);
                            let new_bn = fused_eps.min(other_min);
                            Some(r2(new_bn / *bn_cap))
                        });
                        if let Some(obj) = cap.as_object_mut() {
                            obj.insert("contains_bottleneck".to_owned(), json!(contains_bn));
                            obj.insert("pipeline_gain".to_owned(), json!(pipeline_gain));
                        }
                        cap
                    }),
                    "fused" => {
                        let measured = signals.get(&name).and_then(|sig| {
                            work_us(&stats, &name, window).map(|w| {
                                json!({
                                    "max": sig.max,
                                    "work_us": r1(w),
                                    "fused_eps": capacity_eps(sig.max, w).map(|c| c.round()),
                                })
                            })
                        });
                        let before = self
                            .at_fuse
                            .lock()
                            .ok()
                            .and_then(|m| m.get(&name).map(|(_, v)| v.clone()));
                        Some(json!({"now_fused": measured, "at_fuse": before}))
                    }
                    _ => None,
                };
                json!({
                    "a": a,
                    "b": b,
                    "host_a": host_a,
                    "host_b": host_b,
                    "colocated": colocated,
                    "fused_name": name,
                    "state": state,
                    "illegal_reason": self.dep.live_fusion_illegal_reason(&a, &b),
                    "capacity": capacity,
                })
            })
            .collect();

        let live_instances = self.dep.live_instance_total();
        let last_morph_t_s = self.dep.telemetry.lock().ok().and_then(|tel| {
            tel.action_events
                .iter()
                .rev()
                .find(|e| e.status == "committed" && !e.action.starts_with("set-scaling"))
                .map(|e| e.t_s)
        });
        let bottleneck = bottleneck_info.as_ref().map(|(name, cap)| {
            let sig = &signals[name];
            let rate = stats.stage_rate(name, window);
            json!({
                "stage": name,
                "capacity_eps": cap.round(),
                "util": if *cap > 0.0 { Some(r2(rate / *cap)) } else { None },
                "at_max": sig.live >= sig.max,
            })
        });
        json!({
            "generation": self.dep.current_generation(),
            "t_s": round3(now_s),
            "window_s": window,
            "stats_age_s": round3((now_s - stats.t_s).max(0.0)),
            "morph_in_flight": morph_in_flight,
            "eos_in_progress": self.dep.eos_in_progress(),
            "attainment": self.overall_attainment(morph_in_flight),
            "since_last_morph_s": last_morph_t_s.map(|t| round3(now_s - t)),
            "topology_owner": self.topo.owner,
            "hosts": self.dep.known_hosts(),
            "bottleneck": bottleneck,
            "pool": {
                "total": self.topo.total_pool,
                "live": live_instances,
                "free": self.topo.total_pool.saturating_sub(live_instances),
            },
            "stages": stages,
            "edges": edges,
            "fusible": fusible,
        })
    }

    fn result(&self, action_id: u64) -> Value {
        let tel = match self.dep.telemetry.lock() {
            Ok(t) => t,
            Err(_) => {
                return json!({"error": "telemetry unavailable", "reason_code": "telemetry_unavailable"})
            }
        };
        match tel
            .action_events
            .iter()
            .rev()
            .find(|e| e.action_id == action_id)
        {
            Some(e) => {
                let code = if e.status == "rejected" || e.status == "failed" {
                    Some(reason_code_from_text(&e.reason))
                } else {
                    None
                };
                json!({
                    "status": e.status,
                    "reason": e.reason,
                    "reason_code": code,
                    "expected_generation": e.expected_generation,
                    "resulting_generation": e.resulting_generation,
                })
            }
            None => json!({"status": "pending", "reason": "", "reason_code": null}),
        }
    }
}
