//! Control socket (`<run_dir>/control.sock`, mode 0600) for external agents.
//!
//! One JSON object per line in, one per line out; mutating/non-quiet exchanges
//! are appended to `<run_dir>/control.jsonl`. Submissions feed into the same
//! `morph_tx` actuator channel as scheduled morphs and the heuristic controller.

use std::collections::HashMap;
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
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
use crate::intents::IntentState;
use crate::morph::{Deployer, MorphCommand, MorphRequest};
use crate::scaling::ScalingUpdate;
use crate::telemetry::live::{LiveStats, LiveStatsHandle, StageBucket, RETAIN};
use crate::telemetry::stats::round3;

const MAX_LINE: u64 = 64 * 1024;
const ACCEPT_POLL: Duration = Duration::from_millis(100);
const READ_TIMEOUT: Duration = Duration::from_secs(2);
const WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const DEFAULT_WINDOW_S: u64 = 5;

pub(crate) struct TopologyAccess {
    pub live_stats: Arc<LiveStatsHandle>,
    pub total_pool: usize,
    pub owner: Option<&'static str>,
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
    let listener = match UnixListener::bind(&path) {
        Ok(l) => l,
        Err(e) => {
            warn!(log, "control socket unavailable", path = path.display(), err = e);
            return None;
        }
    };
    if let Err(e) = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
        .and_then(|_| listener.set_nonblocking(true))
    {
        warn!(log, "control socket setup failed", path = path.display(), err = e);
        let _ = std::fs::remove_file(&path);
        return None;
    }
    let journal = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(run_dir.join("control.jsonl"))
        .ok()
        .map(|f| Mutex::new(BufWriter::new(f)));

    info!(log, "control socket bound", path = path.display());
    let server = Arc::new(Server {
        morph_tx,
        dep,
        intents,
        state,
        topo,
        log,
        journal,
        at_fuse: Mutex::new(HashMap::new()),
    });

    Some(std::thread::spawn(move || {
        while !crate::supervisor::SHUTDOWN.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((stream, _)) => {
                    // Handle each client on its own short-lived thread so one
                    // lingering client never blocks other callers or shutdown.
                    let srv = server.clone();
                    std::thread::spawn(move || srv.serve(stream));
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

impl Server {
    fn serve(&self, stream: UnixStream) {
        if stream
            .set_nonblocking(false)
            .and_then(|_| stream.set_read_timeout(Some(READ_TIMEOUT)))
            .and_then(|_| stream.set_write_timeout(Some(WRITE_TIMEOUT)))
            .is_err()
        {
            return;
        }
        let Ok(mut out) = stream.try_clone() else {
            return;
        };
        let mut reader = BufReader::new(stream);
        while !crate::supervisor::SHUTDOWN.load(Ordering::Acquire) {
            let mut buf = Vec::new();
            match (&mut reader).take(MAX_LINE + 1).read_until(b'\n', &mut buf) {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
            let too_large = buf.len() as u64 > MAX_LINE;
            let line = String::from_utf8_lossy(&buf).trim().to_owned();
            let (response, quiet) = if too_large {
                (json!({"error": "request too large"}), false)
            } else if line.is_empty() {
                continue;
            } else {
                self.handle(&line)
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

    fn handle(&self, line: &str) -> (Value, bool) {
        let req: Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(e) => return (json!({"error": format!("invalid json: {e}")}), false),
        };
        let quiet = req.get("quiet").and_then(Value::as_bool).unwrap_or(false);
        let resp = match req.get("cmd").and_then(Value::as_str) {
            Some("state") => match req.get("view").and_then(Value::as_str).unwrap_or("deployment") {
                "deployment" => self.state(),
                "topology" => self.topology(&req),
                other => json!({"error": format!("unknown view {other}")}),
            },
            Some("intents") => json!({
                "spec": self.intents,
                "status": self.state.as_ref().and_then(|s| s.current()),
            }),
            Some("submit") => return (self.submit(&req), false),
            Some("result") => match req.get("action_id").and_then(Value::as_u64) {
                Some(id) => self.result(id),
                None => json!({"error": "result needs an integer action_id"}),
            },
            Some(other) => json!({"error": format!("unknown cmd {other}")}),
            None => json!({"error": "missing cmd"}),
        };
        (resp, quiet)
    }

    fn state(&self) -> Value {
        let signals = self.dep.stage_signals();
        let pressure: HashMap<String, Option<bool>> = self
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
        let mut names: Vec<&String> = signals.keys().collect();
        names.sort();
        let mut sum_max = 0;
        let stages: Vec<Value> = names
            .into_iter()
            .map(|name| {
                let sig = &signals[name];
                let scaling = self.dep.scaling.get(name).map(|p| p.snapshot());
                sum_max += sig.max;
                json!({
                    "name": name,
                    "replicas": sig.live,
                    "queue_depth": sig.queue_depth,
                    "backpressured": pressure.get(name).copied().flatten(),
                    "scaling": scaling,
                })
            })
            .collect();
        json!({
            "generation": self.dep.current_generation(),
            "t_s": round3(self.dep.test_start.elapsed().as_secs_f64()),
            "stages": stages,
            "budget": {
                "max_instances": self.intents.as_ref().and_then(|i| i.budget.as_ref()).and_then(|b| b.max_instances),
                "sum_max": sum_max,
            },
        })
    }

    fn submit(&self, req: &Value) -> Value {
        let Some(expect_gen) = req.get("expect_gen").and_then(Value::as_u64) else {
            return json!({"accepted": false, "error": "missing expect_gen"});
        };
        let mut fuse_cap: Option<(String, Value)> = None;
        let request = match req.get("verb").and_then(Value::as_str) {
            Some("set-scaling") => self.set_scaling_request(req),
            Some(verb @ ("fuse" | "split")) => match self.topo.owner {
                Some(owner) => Err(format!(
                    "{verb} is owned by {owner} in this run; the socket may only set-scaling"
                )),
                None if verb == "fuse" => self.fuse_request(req, &mut fuse_cap),
                None => self.split_request(req),
            },
            _ => Err("verb must be set-scaling, fuse or split".to_owned()),
        };
        let request = match request {
            Ok(r) => r,
            Err(error) => return json!({"accepted": false, "error": error}),
        };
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
            Err(_) => json!({"accepted": false, "error": "actuator stopped"}),
        }
    }

    fn set_scaling_request(&self, req: &Value) -> Result<MorphRequest, String> {
        let Some(stage) = req.get("stage").and_then(Value::as_str) else {
            return Err("missing stage".to_owned());
        };
        let update: ScalingUpdate = serde_json::from_value(json!({
            "min": req.get("min"),
            "max": req.get("max"),
            "queue_up": req.get("queue_up"),
        }))
        .map_err(|e| format!("bad scaling fields: {e}"))?;
        Ok(MorphRequest::SetScaling {
            stage: stage.to_owned(),
            update,
        })
    }

    fn fuse_request(
        &self,
        req: &Value,
        fuse_cap: &mut Option<(String, Value)>,
    ) -> Result<MorphRequest, String> {
        let (Some(a), Some(b)) = (
            req.get("a").and_then(Value::as_str),
            req.get("b").and_then(Value::as_str),
        ) else {
            return Err("fuse needs a and b".to_owned());
        };
        if let Some(reason) = self.dep.config.fusion_illegal_reason(a, b) {
            return Err(format!("{a} -> {b} cannot be fused: {reason}"));
        }
        let live = self.dep.live_stage_names();
        for half in [a, b] {
            if !live.iter().any(|s| s == half) {
                return Err(format!("{half} is not a live stage (already fused?)"));
            }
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

    fn split_request(&self, req: &Value) -> Result<MorphRequest, String> {
        let Some(fused) = req.get("fused").and_then(Value::as_str) else {
            return Err("split needs fused".to_owned());
        };
        if !self.dep.live_fusions().iter().any(|(name, _)| name == fused) {
            return Err(format!("{fused} is not a live fused stage"));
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
                json!({
                    "name": name,
                    "fused_from": fused_from,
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
                    "fused_name": name,
                    "state": state,
                    "illegal_reason": self.dep.config.fusion_illegal_reason(&a, &b),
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
            "morph_in_flight": self.dep.morph_in_flight().load(Ordering::SeqCst),
            "since_last_morph_s": last_morph_t_s.map(|t| round3(now_s - t)),
            "topology_owner": self.topo.owner,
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
            Err(_) => return json!({"error": "telemetry unavailable"}),
        };
        match tel
            .action_events
            .iter()
            .rev()
            .find(|e| e.action_id == action_id)
        {
            Some(e) => json!({"status": e.status, "reason": e.reason}),
            None => json!({"status": "pending", "reason": ""}),
        }
    }
}
