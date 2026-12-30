//! Multi-host cluster data-plane pumps, Worker Node RPC, and Cluster Coordinator.
//!
//! Intra-node edges (`host(u) == host(v)`) flow over in-process MPMC/Sharded
//! rings (`OutRoute::LocalStage`). Cross-node edges (`host(u) != host(v)`) flow
//! over ZeroMQ TCP (`OutputSpec::Zmq` -> downstream `StageIngressPump` ->
//! downstream stage's in-process `Edge`).
//!
//! Every `Move(stage, target_host)` runs as a serialized 4-phase transaction:
//!   1. `Prepare`: spawn `stage` (and bind its `StageIngressPump` if needed) on `target_host`.
//!   2. `RewireUpstreams`: switch upstream producers (or `SourceForwarder`) to `target_host`,
//!      joining retiring producer workers so `zmq_ctx_term` flushes every frame to `src_host`.
//!   3. `DrainAndRetire`: drain `src_host`'s `StageIngressPump` into `src_host`'s `in_edge`,
//!      wait for `src_host`'s live workers to empty `in_edge`, then retire `stage` on `src_host`.
//!   4. `Cleanup & Commit`: stop unused pumps, update placement ledger, advance generation.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use epico_logger::{error, info, warn, Logger};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::config::fused_stage_name;
use crate::controller::StageSignal;
use crate::inproc::Edge;
use crate::morph::Deployer;
use crate::scaling::{ScalingSnapshot, ScalingUpdate};
use crate::spsc::{EdgeInSrc, EdgeOut};

const RPC_ACCEPT_POLL: Duration = Duration::from_millis(50);
const RPC_IO_TIMEOUT: Duration = Duration::from_secs(15);
// A worker can wait for both drain and replacement readiness. Leave room
// for compilation and cleanup beyond the individual transition deadlines.
const RPC_TRANSACTION_TIMEOUT: Duration = crate::morph::DEFAULT_TRANSITION_TIMEOUT.saturating_mul(3);
const TELEMETRY_POLL_INTERVAL: Duration = Duration::from_millis(200);
const MAX_RPC_LINE: u64 = 256 * 1024;

// ---------------------------------------------------------------------------
// Wire types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", content = "target", rename_all = "snake_case")]
pub(crate) enum OutRoute {
    LocalStage(String),
    LocalEgress,
    Zmq(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct RemoteStageStatus {
    pub name: String,
    pub fused_from: Vec<String>,
    pub live: usize,
    pub min: usize,
    pub max: usize,
    pub queue_up: f64,
    pub ceiling: Option<usize>,
    pub queue_depth: u64,
    pub backpressured: Option<bool>,
    pub events: u64,
    pub total_ns: u64,
    pub serde_ns: u64,
    pub input_wait_ns: u64,
    pub output_blocked_ns: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct NodeStatusSnapshot {
    pub host: String,
    pub live_instances: usize,
    pub cpu_pct: Option<f32>,
    pub rss_bytes: Option<u64>,
    pub stages: Vec<RemoteStageStatus>,
}

#[derive(Debug, Clone)]
struct HostedStageMeta {
    pub host: String,
    pub fused_from: Vec<String>,
    pub scaling: ScalingSnapshot,
    pub ceiling: Option<usize>,
}

impl HostedStageMeta {
    fn first_logical(&self, self_name: &str) -> String {
        self.fused_from
            .first()
            .cloned()
            .unwrap_or_else(|| self_name.to_owned())
    }

    fn last_logical(&self, self_name: &str) -> String {
        self.fused_from
            .last()
            .cloned()
            .unwrap_or_else(|| self_name.to_owned())
    }
}

// ---------------------------------------------------------------------------
// StageIngressPump (ZMQ PULL -> local EdgeOut)
// ---------------------------------------------------------------------------

pub(crate) struct StageIngressPump {
    uri: String,
    draining: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl StageIngressPump {
    pub(crate) fn bind(
        bind_ip: &str,
        advertise_host: &str,
        port: u16,
        out_edge: EdgeOut,
        label: &str,
        log: Logger,
    ) -> Result<Self, String> {
        let ctx = zmq::Context::new();
        let pull = ctx
            .socket(zmq::PULL)
            .map_err(|e| format!("pump {label}: PULL socket failed: {e}"))?;
        pull.set_rcvtimeo(20).ok();
        // Keep `rcvhwm = 0` (unbounded user-space ZMQ pipe) on internal cluster
        // ingress pumps so `libzmq` never mutes TCP `POLLIN` while an upstream
        // `ZMQ_PUSH` worker retires and closes its TCP socket during `Move`/`Fuse`.
        pull.set_rcvhwm(0).ok();
        let mon_ep = "inproc://pump-monitor";
        let mon_opt = if pull
            .monitor(
                mon_ep,
                (zmq::SocketEvent::ACCEPTED as i32) | (zmq::SocketEvent::DISCONNECTED as i32),
            )
            .is_ok()
        {
            ctx.socket(zmq::PAIR).ok().and_then(|s| {
                if s.connect(mon_ep).is_ok() {
                    Some(s)
                } else {
                    None
                }
            })
        } else {
            None
        };
        let bind_uri = format!("tcp://{bind_ip}:{port}");
        pull.bind(&bind_uri)
            .map_err(|e| format!("pump {label}: bind {bind_uri} failed: {e}"))?;
        let actual_ep = pull
            .get_last_endpoint()
            .map_err(|e| format!("pump {label}: get_last_endpoint failed: {e}"))?
            .map_err(|_| format!("pump {label}: non-utf8 endpoint"))?;
        let actual_port = actual_ep
            .rsplit(':')
            .next()
            .ok_or_else(|| format!("pump {label}: malformed endpoint {actual_ep}"))?;
        let uri = format!("tcp://{advertise_host}:{actual_port}");
        info!(log, "stage ingress pump bound", label = label, uri = uri.as_str());

        fn drain_monitor(
            mon: Option<&zmq::Socket>,
            accepted: &mut usize,
            disconnected: &mut usize,
        ) {
            let Some(m) = mon else { return };
            while let Ok(parts) = m.recv_multipart(zmq::DONTWAIT) {
                if let Some(first) = parts.first() {
                    if first.len() >= 2 {
                        let raw = u16::from_ne_bytes([first[0], first[1]]);
                        if raw == zmq::SocketEvent::ACCEPTED.to_raw() {
                            *accepted += 1;
                        } else if raw == zmq::SocketEvent::DISCONNECTED.to_raw() {
                            *disconnected += 1;
                        }
                    }
                }
            }
        }

        fn is_control_frame(b: &[u8]) -> bool {
            b.first() == Some(&epico_wire::CONTROL_DISCRIMINATOR)
                && matches!(
                    epico_wire::classify_control_frame(b),
                    Ok(epico_wire::ControlFrame::Control(_))
                )
        }

        let draining = Arc::new(AtomicBool::new(false));
        let draining_c = draining.clone();
        let label_owned = label.to_owned();
        let handle = std::thread::Builder::new()
            .name(format!("pump-{label_owned}"))
            .spawn(move || {
                let _keep_ctx = ctx;
                let mut accepted_peers: usize = 0;
                let mut disconnected_peers: usize = 0;
                let mut deferred_eos: Vec<(Bytes, std::time::Instant)> = Vec::new();
                while !draining_c.load(Ordering::Acquire)
                    && !crate::supervisor::SHUTDOWN.load(Ordering::Relaxed)
                {
                    match pull.recv_bytes(0) {
                        Ok(b) => {
                            if is_control_frame(&b) {
                                // Defer EOS control markers until sibling replica TCP pipes
                                // on `ZMQ_PULL`'s fair-queue have flushed every preceding
                                // data frame and closed (`disconnected >= accepted`).
                                if deferred_eos.is_empty() {
                                    let _ = pull.set_rcvtimeo(2);
                                }
                                deferred_eos.push((Bytes::from(b), std::time::Instant::now()));
                            } else if !out_edge.push(Bytes::from(b), &crate::supervisor::SHUTDOWN) {
                                break;
                            }
                        }
                        Err(zmq::Error::EAGAIN) => {
                            drain_monitor(
                                mon_opt.as_ref(),
                                &mut accepted_peers,
                                &mut disconnected_peers,
                            );
                            if !deferred_eos.is_empty() {
                                let all_closed = mon_opt.is_none()
                                    || (accepted_peers > 0 && disconnected_peers >= accepted_peers);
                                let timed_out = deferred_eos
                                    .first()
                                    .is_some_and(|(_, t0)| t0.elapsed() >= Duration::from_millis(500));
                                if all_closed || timed_out {
                                    // Final non-blocking sweep before releasing EOS downstream.
                                    let mut more_data = false;
                                    while let Ok(b) = pull.recv_bytes(zmq::DONTWAIT) {
                                        if is_control_frame(&b) {
                                            deferred_eos.push((Bytes::from(b), std::time::Instant::now()));
                                        } else {
                                            more_data = true;
                                            if !out_edge.push(Bytes::from(b), &crate::supervisor::SHUTDOWN) {
                                                break;
                                            }
                                        }
                                    }
                                    if !more_data {
                                        for (eos_bytes, _) in deferred_eos.drain(..) {
                                            if !out_edge.push(eos_bytes, &crate::supervisor::SHUTDOWN) {
                                                break;
                                            }
                                        }
                                        let _ = pull.set_rcvtimeo(20);
                                    }
                                }
                            }
                            continue;
                        }
                        Err(_) => break,
                    }
                }
                let drain_start = std::time::Instant::now();
                let mut idle_since: Option<std::time::Instant> = None;
                while !crate::supervisor::SHUTDOWN.load(Ordering::Relaxed)
                    && drain_start.elapsed() < Duration::from_secs(2)
                {
                    drain_monitor(
                        mon_opt.as_ref(),
                        &mut accepted_peers,
                        &mut disconnected_peers,
                    );
                    let mut got_any = false;
                    while !crate::supervisor::SHUTDOWN.load(Ordering::Relaxed) {
                        match pull.recv_bytes(zmq::DONTWAIT) {
                            Ok(b) => {
                                got_any = true;
                                if is_control_frame(&b) {
                                    deferred_eos.push((Bytes::from(b), std::time::Instant::now()));
                                } else if !out_edge.push(Bytes::from(b), &crate::supervisor::SHUTDOWN) {
                                    break;
                                }
                            }
                            Err(_) => break,
                        }
                    }
                    drain_monitor(
                        mon_opt.as_ref(),
                        &mut accepted_peers,
                        &mut disconnected_peers,
                    );
                    if got_any {
                        idle_since = None;
                        continue;
                    }
                    if mon_opt.is_none() || disconnected_peers >= accepted_peers {
                        let since = *idle_since.get_or_insert_with(std::time::Instant::now);
                        if since.elapsed() >= Duration::from_millis(3) {
                            break;
                        }
                    } else {
                        idle_since = None;
                    }
                    let _ = pull.poll(zmq::POLLIN, 1);
                }
                for (eos_bytes, _) in deferred_eos.drain(..) {
                    if !out_edge.push(eos_bytes, &crate::supervisor::SHUTDOWN) {
                        break;
                    }
                }
                drop(mon_opt);
                drop(pull);
            })
            .map_err(|e| format!("pump {label}: thread spawn failed: {e}"))?;

        Ok(Self {
            uri,
            draining,
            handle: Some(handle),
        })
    }

    pub(crate) fn uri(&self) -> &str {
        &self.uri
    }

    pub(crate) fn drain_and_stop(mut self) {
        self.draining.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for StageIngressPump {
    fn drop(&mut self) {
        self.draining.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

// ---------------------------------------------------------------------------
// SourceForwarder (Coordinator entry-stage EdgeIn -> remote Worker ZMQ PUSH)
// ---------------------------------------------------------------------------

pub(crate) struct SourceForwarder {
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl SourceForwarder {
    pub(crate) fn start(in_src: &EdgeInSrc, remote_uri: String, log: Logger) -> Result<Self, String> {
        let edge_in = in_src
            .try_for_replica(0, 0)
            .map_err(|e| format!("source forwarder edge error: {e}"))?
            .ok_or_else(|| "source forwarder requires an in-process entry edge".to_owned())?;

        let ctx = zmq::Context::new();
        let pusher = ctx
            .socket(zmq::PUSH)
            .map_err(|e| format!("source forwarder PUSH socket failed: {e}"))?;
        pusher.set_sndhwm(2_048).ok();
        pusher
            .connect(&remote_uri)
            .map_err(|e| format!("source forwarder connect {remote_uri} failed: {e}"))?;
        info!(log, "source forwarder connected to remote entry stage", uri = remote_uri.as_str());

        let stop = Arc::new(AtomicBool::new(false));
        let stop_c = stop.clone();
        let handle = std::thread::Builder::new()
            .name("source-forwarder".into())
            .spawn(move || {
                let _keep_ctx = ctx;
                while !stop_c.load(Ordering::Acquire)
                    && !crate::supervisor::SHUTDOWN.load(Ordering::Relaxed)
                {
                    let Some(bytes) = edge_in.pop(&stop_c, &stop_c, false) else {
                        break;
                    };
                    if pusher.send(bytes.as_ref(), 0).is_err() {
                        break;
                    }
                }
                // Dropping `pusher` then `_keep_ctx` blocks in `zmq_ctx_term`
                // until every sent frame is delivered to the remote PULL socket.
                drop(pusher);
            })
            .map_err(|e| format!("source forwarder thread failed: {e}"))?;

        Ok(Self {
            stop,
            handle: Some(handle),
        })
    }

    pub(crate) fn stop_and_flush(mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for SourceForwarder {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

// ---------------------------------------------------------------------------
// Worker Node RPC Server & Client (Coordinator <-> Worker Node)
// ---------------------------------------------------------------------------

struct WorkerRpcClient {
    host_name: String,
    rpc_addr: String,
    next_tx: AtomicU64,
}

impl WorkerRpcClient {
    fn call(&self, req: &Value) -> Result<Value, String> {
        self.check_reply(self.exchange(req, RPC_IO_TIMEOUT)?)
    }

    fn transaction(&self, dep: &Deployer, mut req: Value) -> Result<Value, String> {
        // A missing reply does not tell us whether the worker committed. Retry
        // the same operation ID, never a new spawn or an unconditional retire.
        let id = self.next_tx.fetch_add(1, Ordering::Relaxed);
        req["tx_id"] = json!(id);
        let reply = self.exchange(&req, RPC_TRANSACTION_TIMEOUT).or_else(|first| {
            warn!(dep.log, "retrying worker transaction", host = self.host_name.as_str(),
                  tx_id = id, reason = first.as_str());
            self.exchange(&req, RPC_TRANSACTION_TIMEOUT).map_err(|second| {
                let reason = format!("worker transaction {id} outcome unknown: {second}");
                crate::telemetry::fail_run(&dep.telemetry, &self.host_name, "cluster.rpc", &reason);
                reason
            })
        })?;
        self.check_reply(reply)
    }

    fn exchange(&self, req: &Value, read_timeout: Duration) -> Result<Value, String> {
        let mut stream = TcpStream::connect(&self.rpc_addr)
            .map_err(|e| format!("worker {:?} ({}) connect failed: {e}", self.host_name, self.rpc_addr))?;
        let _ = stream.set_nodelay(true);
        stream
            .set_read_timeout(Some(read_timeout))
            .and_then(|_| stream.set_write_timeout(Some(RPC_IO_TIMEOUT)))
            .map_err(|e| format!("worker {:?} socket timeout setup failed: {e}", self.host_name))?;
        writeln!(stream, "{req}")
            .and_then(|_| stream.flush())
            .map_err(|e| format!("worker {:?} write failed: {e}", self.host_name))?;
        let mut line = String::new();
        BufReader::new(&stream)
            .read_line(&mut line)
            .map_err(|e| format!("worker {:?} read failed: {e}", self.host_name))?;
        if line.trim().is_empty() {
            return Err(format!("worker {:?} closed connection without reply", self.host_name));
        }
        let val: Value = serde_json::from_str(line.trim())
            .map_err(|e| format!("worker {:?} invalid JSON: {e}", self.host_name))?;
        if val.get("ok").and_then(Value::as_bool).is_none() {
            return Err(format!("worker {:?} missing RPC status", self.host_name));
        }
        Ok(val)
    }

    fn check_reply(&self, val: Value) -> Result<Value, String> {
        if val["ok"] == false {
            let err = val
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("remote worker error");
            return Err(format!("worker {:?}: {err}", self.host_name));
        }
        Ok(val)
    }
}

// The coordinator serializes topology changes. Only the most recent reply
// can be retried. Hold the lock through execution so a retry that arrives
// before readiness waits for the original result. Status RPCs bypass it.
#[derive(Default)]
struct WorkerTransactions {
    last: Mutex<Option<(u64, Value, Value)>>,
}

impl WorkerTransactions {
    fn dispatch(&self, dep: &Deployer, req: &Value, log: &Logger) -> Value {
        let Some(id) = req.get("tx_id").and_then(Value::as_u64) else {
            return dispatch_worker_rpc(dep, req, log);
        };
        let mut last = self.last.lock().expect("worker transaction lock poisoned");
        if let Some((prev, request, reply)) = last.as_ref() {
            if id == *prev && req == request {
                return reply.clone();
            }
            if id <= *prev {
                return json!({"ok": false, "error": "stale or conflicting worker transaction"});
            }
        }
        // The coordinator's local budget guard cannot freeze this worker.
        let _budget = dep.budget.pause_scale_ups_for_morph();
        let reply = dispatch_worker_rpc(dep, req, log);
        *last = Some((id, req.clone(), reply.clone()));
        reply
    }
}

pub(crate) fn run_worker_rpc_server(
    dep: Arc<Deployer>,
    bind_addr: &str,
    run_dir: &Path,
    ready_file: Option<&Path>,
    log: Logger,
) -> Result<(), String> {
    let listener = TcpListener::bind(bind_addr)
        .map_err(|e| format!("worker RPC bind {bind_addr} failed: {e}"))?;
    listener
        .set_nonblocking(true)
        .map_err(|e| format!("worker RPC nonblocking failed: {e}"))?;
    let local_addr = listener
        .local_addr()
        .map_err(|e| format!("worker RPC local_addr failed: {e}"))?;
    let rpc_file = run_dir.join("worker.rpc");
    let _ = std::fs::write(&rpc_file, format!("{local_addr}\n"));
    info!(
        log,
        "cluster worker RPC bound",
        host = dep.config.this_host.as_str(),
        addr = local_addr.to_string()
    );
    if let Some(rf) = ready_file {
        let _ = std::fs::File::create(rf);
    }

    let transactions = Arc::new(WorkerTransactions::default());
    while !crate::supervisor::SHUTDOWN.load(Ordering::Acquire) {
        let failed = dep.unexpectedly_finished_stages();
        if !dep.morph_in_flight().load(Ordering::Relaxed) && !failed.is_empty() {
            let names = failed.join(",");
            error!(log, "worker stage exited unexpectedly", stages = names.as_str());
            crate::telemetry::fail_run(
                &dep.telemetry,
                "runtime",
                "supervision.autoscaler",
                format!("worker autoscaler exited unexpectedly: {names}"),
            );
            break;
        }
        match listener.accept() {
            Ok((stream, _)) => {
                let d = dep.clone();
                let l = log.clone();
                let tx = transactions.clone();
                std::thread::spawn(move || handle_worker_client(d, stream, l, &tx));
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(RPC_ACCEPT_POLL);
            }
            Err(e) => {
                warn!(log, "worker RPC accept error", err = e);
                std::thread::sleep(RPC_ACCEPT_POLL);
            }
        }
    }
    let _ = std::fs::remove_file(&rpc_file);
    Ok(())
}

fn handle_worker_client(
    dep: Arc<Deployer>,
    stream: TcpStream,
    log: Logger,
    transactions: &WorkerTransactions,
) {
    let _ = stream.set_nodelay(true);
    if stream
        .set_nonblocking(false)
        .and_then(|_| stream.set_read_timeout(Some(RPC_IO_TIMEOUT)))
        .and_then(|_| stream.set_write_timeout(Some(RPC_IO_TIMEOUT)))
        .is_err()
    {
        return;
    }
    let Ok(mut out) = stream.try_clone() else { return };
    let mut reader = BufReader::new(stream);
    let mut buf = Vec::new();
    if (&mut reader).take(MAX_RPC_LINE).read_until(b'\n', &mut buf).is_err() || buf.is_empty() {
        return;
    }
    let resp = match serde_json::from_slice::<Value>(&buf) {
        Ok(req) => transactions.dispatch(&dep, &req, &log),
        Err(e) => json!({"ok": false, "error": format!("invalid json: {e}")}),
    };
    let _ = writeln!(out, "{resp}");
    let _ = out.flush();
}

fn dispatch_worker_rpc(dep: &Deployer, req: &Value, log: &Logger) -> Value {
    match req.get("cmd").and_then(Value::as_str) {
        Some("ping") => json!({"ok": true, "host": dep.config.this_host}),
        Some("status") => match serde_json::to_value(dep.local_node_status()) {
            Ok(snap) => json!({"ok": true, "snapshot": snap}),
            Err(e) => json!({"ok": false, "error": e.to_string()}),
        },
        Some("ensure_pump") => {
            let Some(stage) = req.get("stage").and_then(Value::as_str) else {
                return json!({"ok": false, "error": "missing stage"});
            };
            match dep.ensure_local_pump(stage) {
                Ok(uri) => json!({"ok": true, "uri": uri}),
                Err(e) => json!({"ok": false, "error": e}),
            }
        }
        Some("stop_pump") => {
            if let Some(stage) = req.get("stage").and_then(Value::as_str) {
                dep.stop_local_pump(stage);
            }
            json!({"ok": true})
        }
        Some("spawn_stage") => {
            let Some(stage) = req.get("stage").and_then(Value::as_str) else {
                return json!({"ok": false, "error": "missing stage"});
            };
            let halves: Option<Vec<String>> = req
                .get("halves")
                .and_then(|v| serde_json::from_value(v.clone()).ok());
            let initial = req.get("initial_replicas").and_then(Value::as_u64).unwrap_or(1) as usize;
            let scaling: ScalingSnapshot = match req
                .get("scaling")
                .and_then(|v| serde_json::from_value(v.clone()).ok())
            {
                Some(s) => s,
                None => return json!({"ok": false, "error": "missing scaling"}),
            };
            let out_routes: Vec<OutRoute> = match req
                .get("out_routes")
                .and_then(|v| serde_json::from_value(v.clone()).ok())
            {
                Some(r) => r,
                None => return json!({"ok": false, "error": "missing out_routes"}),
            };
            let need_pump = req.get("need_pump").and_then(Value::as_bool).unwrap_or(false);
            let generation = req.get("generation").and_then(Value::as_u64).unwrap_or(0);
            match dep.hosted_spawn_stage(stage, halves, initial, scaling, out_routes, need_pump, generation) {
                Ok((pump_uri, started)) => {
                    json!({"ok": true, "pump_uri": pump_uri, "initial_replicas": started})
                }
                Err(e) => json!({"ok": false, "error": e}),
            }
        }
        Some("rewire_stage") => {
            let Some(stage) = req.get("stage").and_then(Value::as_str) else {
                return json!({"ok": false, "error": "missing stage"});
            };
            let out_routes: Vec<OutRoute> = match req
                .get("out_routes")
                .and_then(|v| serde_json::from_value(v.clone()).ok())
            {
                Some(r) => r,
                None => return json!({"ok": false, "error": "missing out_routes"}),
            };
            let generation = req.get("generation").and_then(Value::as_u64).unwrap_or(0);
            match dep.hosted_rewire_stage(stage, out_routes, generation) {
                Ok(()) => json!({"ok": true}),
                Err(e) => json!({"ok": false, "error": e}),
            }
        }
        Some("drain_retire") => {
            let Some(stage) = req.get("stage").and_then(Value::as_str) else {
                return json!({"ok": false, "error": "missing stage"});
            };
            match dep.hosted_drain_and_retire(stage) {
                Ok(()) => json!({"ok": true}),
                Err(e) => json!({"ok": false, "error": e}),
            }
        }
        Some("set_scaling") => {
            let Some(stage) = req.get("stage").and_then(Value::as_str) else {
                return json!({"ok": false, "error": "missing stage"});
            };
            let update: ScalingUpdate = match req
                .get("update")
                .and_then(|v| serde_json::from_value(v.clone()).ok())
            {
                Some(u) => u,
                None => return json!({"ok": false, "error": "missing update"}),
            };
            match dep.hosted_set_scaling(stage, &update) {
                Ok(snap) => json!({"ok": true, "snapshot": snap}),
                Err(e) => json!({"ok": false, "error": e}),
            }
        }
        Some("fuse") => {
            let (Some(a), Some(b)) = (
                req.get("a").and_then(Value::as_str),
                req.get("b").and_then(Value::as_str),
            ) else {
                return json!({"ok": false, "error": "missing a or b"});
            };
            let generation = req.get("generation").and_then(Value::as_u64).unwrap_or(1);
            dep.sync_worker_generation(generation.saturating_sub(1));
            match dep.hosted_fuse(a, b) {
                Ok(()) => {
                    dep.sync_worker_generation(generation);
                    json!({"ok": true})
                }
                Err(e) => json!({"ok": false, "error": e}),
            }
        }
        Some("split") => {
            let Some(fused) = req.get("fused").and_then(Value::as_str) else {
                return json!({"ok": false, "error": "missing fused"});
            };
            let b_out_routes: Vec<OutRoute> = match req
                .get("b_out_routes")
                .and_then(|v| serde_json::from_value(v.clone()).ok())
            {
                Some(r) => r,
                None => return json!({"ok": false, "error": "missing b_out_routes"}),
            };
            let generation = req.get("generation").and_then(Value::as_u64).unwrap_or(1);
            dep.sync_worker_generation(generation.saturating_sub(1));
            match dep.hosted_split(fused, b_out_routes) {
                Ok(()) => {
                    dep.sync_worker_generation(generation);
                    json!({"ok": true})
                }
                Err(e) => json!({"ok": false, "error": e}),
            }
        }
        Some("shutdown") => {
            info!(log, "worker received cluster shutdown RPC");
            crate::supervisor::SHUTDOWN.store(true, Ordering::Release);
            json!({"ok": true})
        }
        other => json!({"ok": false, "error": format!("unknown worker RPC {other:?}")}),
    }
}

// ---------------------------------------------------------------------------
// ClusterCoordinator
// ---------------------------------------------------------------------------

pub(crate) struct ClusterCoordinator {
    this_host: String,
    workers: HashMap<String, WorkerRpcClient>,
    collector_pump: Mutex<Option<StageIngressPump>>,
    collector_uri: String,
    entry_logical_stage: Option<String>,
    entry_source_edge: Option<EdgeInSrc>,
    source_forwarder: Mutex<Option<SourceForwarder>>,
    live_stages: Mutex<HashMap<String, HostedStageMeta>>,
    remote_snapshots: Mutex<HashMap<String, NodeStatusSnapshot>>,
    poller_stop: Arc<AtomicBool>,
    log: Logger,
}

pub(crate) fn parse_cluster_workers_env(raw: &str) -> Result<Vec<(String, String)>, String> {
    let mut out = Vec::new();
    for part in raw.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let Some((name, addr)) = part.split_once('=') else {
            return Err(format!(
                "invalid EPICO_CLUSTER_WORKERS entry {part:?}; expected host_name=ip:port"
            ));
        };
        let name = name.trim();
        let addr = addr.trim();
        if name.is_empty() || addr.is_empty() {
            return Err(format!("empty host or addr in EPICO_CLUSTER_WORKERS entry {part:?}"));
        }
        out.push((name.to_owned(), addr.to_owned()));
    }
    Ok(out)
}

impl ClusterCoordinator {
    pub(crate) fn bootstrap(
        dep: &Arc<Deployer>,
        workers_spec: &str,
        egress_edge: Edge,
        entry_source_edge: Option<EdgeInSrc>,
        log: Logger,
    ) -> Result<Arc<Self>, String> {
        let parsed = parse_cluster_workers_env(workers_spec)?;
        let mut workers = HashMap::new();
        let mut extra_hosts = Vec::new();
        for (name, addr) in parsed {
            if name == dep.config.this_host {
                return Err(format!(
                    "EPICO_CLUSTER_WORKERS lists coordinator host {:?} as a remote worker",
                    name
                ));
            }
            let client = WorkerRpcClient {
                host_name: name.clone(),
                rpc_addr: addr,
                next_tx: AtomicU64::new(1),
            };
            let pong = client.call(&json!({"cmd": "ping"}))?;
            info!(log, "connected to cluster worker", host = name.as_str(), reply = pong.to_string());
            extra_hosts.push(name.clone());
            workers.insert(name, client);
        }
        let mut auth_hosts = vec![dep.config.this_host.clone()];
        auth_hosts.extend(extra_hosts);
        dep.set_authoritative_hosts(&auth_hosts);

        let collector_pump = StageIngressPump::bind(
            "0.0.0.0",
            dep.advertise_host(),
            0,
            EdgeOut::Ring(egress_edge),
            "collector",
            log.with_component("cluster/collector-pump"),
        )?;
        let collector_uri = collector_pump.uri().to_owned();

        let entry_logical_stage = dep.config.sources().first().map(|s| s.name.clone());

        let mut initial_live = HashMap::new();
        for stage in &dep.config.pipeline {
            let host = dep.placement_of(&stage.name).host;
            if host != dep.config.this_host && !workers.contains_key(&host) {
                return Err(format!(
                    "stage {:?} is placed on {:?}, which has no worker in EPICO_CLUSTER_WORKERS",
                    stage.name, host
                ));
            }
            let snap = ScalingSnapshot {
                min: stage.slo.min_replicas,
                max: stage.slo.max_replicas,
                queue_up: stage.slo.queue_up.unwrap_or(50.0),
            };
            let ceiling = stage.state.as_ref().map(|st| st.shards);
            dep.sync_shadow_scaling(&stage.name, snap, ceiling);
            initial_live.insert(
                stage.name.clone(),
                HostedStageMeta {
                    host,
                    fused_from: Vec::new(),
                    scaling: snap,
                    ceiling,
                },
            );
        }

        let coord = Arc::new(Self {
            this_host: dep.config.this_host.clone(),
            workers,
            collector_pump: Mutex::new(Some(collector_pump)),
            collector_uri,
            entry_logical_stage,
            entry_source_edge,
            source_forwarder: Mutex::new(None),
            live_stages: Mutex::new(initial_live),
            remote_snapshots: Mutex::new(HashMap::new()),
            poller_stop: Arc::new(AtomicBool::new(false)),
            log: log.clone(),
        });

        // Boot initial stages in reverse topological order (sinks -> sources)
        // so every downstream ingress pump is bound before upstreams connect.
        let order = coord.reverse_topological_stages(dep);
        for stage_name in order {
            let meta = {
                let map = coord.live_stages.lock().expect("cluster live_stages poisoned");
                map.get(&stage_name).cloned().expect("stage in live_stages")
            };
            let out_routes = coord.compute_out_routes(dep, &stage_name, &meta.host)?;
            let need_pump = coord.stage_needs_pump(dep, &stage_name, &meta.host);
            let (pump_uri, _) = coord.node_spawn_stage(
                dep,
                &meta.host,
                &stage_name,
                None,
                0,
                meta.scaling,
                out_routes,
                need_pump,
                0,
            )?;
            if coord.is_entry_stage(&stage_name, &meta.fused_from) && meta.host != coord.this_host {
                let uri = pump_uri.ok_or_else(|| "remote entry stage missing pump URI".to_owned())?;
                coord.install_source_forwarder(uri)?;
            }
        }

        // Start 200 ms remote telemetry & TimingRegistry aggregator.
        coord.spawn_telemetry_poller(dep.clone());
        Ok(coord)
    }

    fn spawn_telemetry_poller(self: &Arc<Self>, dep: Arc<Deployer>) {
        let coord = self.clone();
        std::thread::Builder::new()
            .name("cluster-telemetry".into())
            .spawn(move || {
                let mut prev_totals: HashMap<(String, String), (u64, u64, u64, u64, u64)> =
                    HashMap::new();
                while !coord.poller_stop.load(Ordering::Acquire)
                    && !crate::supervisor::SHUTDOWN.load(Ordering::Acquire)
                {
                    for (host, client) in &coord.workers {
                        if let Ok(resp) = client.call(&json!({"cmd": "status"})) {
                            if let Some(snap_val) = resp.get("snapshot") {
                                if let Ok(snap) =
                                    serde_json::from_value::<NodeStatusSnapshot>(snap_val.clone())
                                {
                                    for st in &snap.stages {
                                        let key = (host.clone(), st.name.clone());
                                        let prev = prev_totals
                                            .get(&key)
                                            .copied()
                                            .unwrap_or((0, 0, 0, 0, 0));
                                        let d_ev = st.events.saturating_sub(prev.0);
                                        let d_tot = st.total_ns.saturating_sub(prev.1);
                                        let d_ser = st.serde_ns.saturating_sub(prev.2);
                                        let d_inw = st.input_wait_ns.saturating_sub(prev.3);
                                        let d_blk = st.output_blocked_ns.saturating_sub(prev.4);
                                        prev_totals.insert(
                                            key,
                                            (
                                                st.events,
                                                st.total_ns,
                                                st.serde_ns,
                                                st.input_wait_ns,
                                                st.output_blocked_ns,
                                            ),
                                        );
                                        if d_ev > 0 || d_tot > 0 {
                                            let timing = dep.timings.get_or_insert(&st.name);
                                            timing.events.fetch_add(d_ev, Ordering::Relaxed);
                                            timing.total_ns.fetch_add(d_tot, Ordering::Relaxed);
                                            timing.serde_ns.fetch_add(d_ser, Ordering::Relaxed);
                                            timing.input_wait_ns.fetch_add(d_inw, Ordering::Relaxed);
                                            timing
                                                .output_blocked_ns
                                                .fetch_add(d_blk, Ordering::Relaxed);
                                        }
                                    }
                                    if let Ok(mut map) = coord.remote_snapshots.lock() {
                                        map.insert(host.clone(), snap);
                                    }
                                }
                            }
                        }
                    }
                    std::thread::sleep(TELEMETRY_POLL_INTERVAL);
                }
            })
            .ok();
    }

    fn reverse_topological_stages(&self, dep: &Deployer) -> Vec<String> {
        let mut names: Vec<String> = dep.config.pipeline.iter().map(|s| s.name.clone()).collect();
        let mut indeg: HashMap<String, usize> = names
            .iter()
            .map(|n| (n.clone(), dep.config.preds(n).len()))
            .collect();
        let mut queue: Vec<String> = names
            .iter()
            .filter(|n| indeg.get(*n).copied().unwrap_or(0) == 0)
            .cloned()
            .collect();
        let mut topo = Vec::with_capacity(names.len());
        while let Some(u) = queue.pop() {
            topo.push(u.clone());
            for v in dep.config.succs(&u) {
                if let Some(d) = indeg.get_mut(v) {
                    *d = d.saturating_sub(1);
                    if *d == 0 {
                        queue.push(v.to_owned());
                    }
                }
            }
        }
        for n in names.drain(..) {
            if !topo.contains(&n) {
                topo.push(n);
            }
        }
        topo.reverse();
        topo
    }

    fn is_entry_stage(&self, stage_name: &str, fused_from: &[String]) -> bool {
        let Some(ref entry) = self.entry_logical_stage else {
            return false;
        };
        if fused_from.is_empty() {
            stage_name == entry
        } else {
            fused_from.first().is_some_and(|f| f == entry)
        }
    }

    fn install_source_forwarder(&self, remote_uri: String) -> Result<(), String> {
        let mut slot = self
            .source_forwarder
            .lock()
            .expect("source_forwarder mutex poisoned");
        if let Some(old) = slot.take() {
            old.stop_and_flush();
        }
        let Some(ref in_src) = self.entry_source_edge else {
            return Ok(());
        };
        let fwd = SourceForwarder::start(
            in_src,
            remote_uri,
            self.log.with_component("cluster/source-fwd"),
        )?;
        *slot = Some(fwd);
        Ok(())
    }

    fn stop_source_forwarder(&self) {
        let mut slot = self
            .source_forwarder
            .lock()
            .expect("source_forwarder mutex poisoned");
        if let Some(old) = slot.take() {
            old.stop_and_flush();
        }
    }

    fn physical_owner_of_logical(
        map: &HashMap<String, HostedStageMeta>,
        logical: &str,
    ) -> Option<(String, HostedStageMeta)> {
        if let Some(m) = map.get(logical) {
            return Some((logical.to_owned(), m.clone()));
        }
        for (name, m) in map {
            if m.fused_from.iter().any(|h| h == logical) {
                return Some((name.clone(), m.clone()));
            }
        }
        None
    }

    fn stage_needs_pump(&self, dep: &Deployer, stage: &str, target_host: &str) -> bool {
        let map = self.live_stages.lock().expect("cluster live_stages poisoned");
        let first_logical = map
            .get(stage)
            .map(|m| m.first_logical(stage))
            .unwrap_or_else(|| stage.to_owned());
        if self.entry_logical_stage.as_deref() == Some(first_logical.as_str())
            && target_host != self.this_host
        {
            return true;
        }
        for pred_logical in dep.config.preds(&first_logical) {
            if let Some((_, pred_meta)) = Self::physical_owner_of_logical(&map, pred_logical) {
                if pred_meta.host != target_host {
                    return true;
                }
            }
        }
        false
    }

    fn compute_out_routes(
        &self,
        dep: &Deployer,
        stage: &str,
        stage_host: &str,
    ) -> Result<Vec<OutRoute>, String> {
        let last_logical = {
            let map = self.live_stages.lock().expect("cluster live_stages poisoned");
            map.get(stage)
                .map(|m| m.last_logical(stage))
                .unwrap_or_else(|| stage.to_owned())
        };
        let succs = dep.config.succs(&last_logical);
        if succs.is_empty() {
            return Ok(vec![if stage_host == self.this_host {
                OutRoute::LocalEgress
            } else {
                OutRoute::Zmq(self.collector_uri.clone())
            }]);
        }

        let mut routes = Vec::with_capacity(succs.len());
        for succ_logical in succs {
            let (succ_phys, succ_meta) = {
                let map = self.live_stages.lock().expect("cluster live_stages poisoned");
                Self::physical_owner_of_logical(&map, succ_logical)
                    .ok_or_else(|| format!("missing downstream owner for {succ_logical}"))?
            };
            if succ_meta.host == stage_host {
                routes.push(OutRoute::LocalStage(succ_phys));
            } else {
                let uri = self.node_ensure_pump(dep, &succ_meta.host, &succ_phys)?;
                routes.push(OutRoute::Zmq(uri));
            }
        }
        Ok(routes)
    }

    // ── Uniform local / remote node dispatch ─────────────────────────────────

    fn node_ensure_pump(&self, dep: &Deployer, host: &str, stage: &str) -> Result<String, String> {
        if host == self.this_host {
            dep.ensure_local_pump(stage)
        } else {
            let client = self
                .workers
                .get(host)
                .ok_or_else(|| format!("unknown worker host {host:?}"))?;
            let resp = client.call(&json!({"cmd": "ensure_pump", "stage": stage}))?;
            resp.get("uri")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .ok_or_else(|| format!("worker {host:?} ensure_pump missing uri"))
        }
    }

    fn node_stop_pump(&self, dep: &Deployer, host: &str, stage: &str) {
        if host == self.this_host {
            dep.stop_local_pump(stage);
        } else if let Some(client) = self.workers.get(host) {
            let _ = client.call(&json!({"cmd": "stop_pump", "stage": stage}));
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn node_spawn_stage(
        &self,
        dep: &Deployer,
        host: &str,
        stage: &str,
        halves: Option<Vec<String>>,
        initial: usize,
        scaling: ScalingSnapshot,
        out_routes: Vec<OutRoute>,
        need_pump: bool,
        generation: u64,
    ) -> Result<(Option<String>, usize), String> {
        if host == self.this_host {
            dep.hosted_spawn_stage(
                stage,
                halves,
                initial,
                scaling,
                out_routes,
                need_pump,
                generation,
            )
        } else {
            let client = self
                .workers
                .get(host)
                .ok_or_else(|| format!("unknown worker host {host:?}"))?;
            let resp = client.transaction(dep, json!({
                "cmd": "spawn_stage",
                "stage": stage,
                "halves": halves,
                "initial_replicas": initial,
                "scaling": scaling,
                "out_routes": out_routes,
                "need_pump": need_pump,
                "generation": generation,
            }))?;
            let uri = resp.get("pump_uri").and_then(Value::as_str).map(str::to_owned);
            let started = resp.get("initial_replicas").and_then(Value::as_u64)
                .map_or(initial, |n| n as usize);
            Ok((uri, started))
        }
    }

    fn node_rewire_stage(
        &self,
        dep: &Deployer,
        host: &str,
        stage: &str,
        out_routes: Vec<OutRoute>,
        generation: u64,
    ) -> Result<(), String> {
        if host == self.this_host {
            dep.hosted_rewire_stage(stage, out_routes, generation)
        } else {
            let client = self
                .workers
                .get(host)
                .ok_or_else(|| format!("unknown worker host {host:?}"))?;
            client.transaction(dep, json!({
                "cmd": "rewire_stage",
                "stage": stage,
                "out_routes": out_routes,
                "generation": generation,
            }))?;
            Ok(())
        }
    }

    fn node_drain_retire(&self, dep: &Deployer, host: &str, stage: &str) -> Result<(), String> {
        if host == self.this_host {
            dep.hosted_drain_and_retire(stage)
        } else {
            let client = self
                .workers
                .get(host)
                .ok_or_else(|| format!("unknown worker host {host:?}"))?;
            client.transaction(dep, json!({"cmd": "drain_retire", "stage": stage}))?;
            Ok(())
        }
    }

    // ── Distributed Actuator Transactions ────────────────────────────────────

    pub(crate) fn apply_set_scaling(
        &self,
        dep: &Deployer,
        stage: &str,
        update: &ScalingUpdate,
    ) -> Result<ScalingSnapshot, String> {
        let host = {
            let map = self.live_stages.lock().expect("cluster live_stages poisoned");
            map.get(stage)
                .map(|m| m.host.clone())
                .ok_or_else(|| format!("unknown stage {stage}"))?
        };
        let snap = if host == self.this_host {
            dep.hosted_set_scaling(stage, update)?
        } else {
            let client = self
                .workers
                .get(&host)
                .ok_or_else(|| format!("unknown worker host {host:?}"))?;
            let resp = client.call(&json!({
                "cmd": "set_scaling",
                "stage": stage,
                "update": update,
            }))?;
            let s: ScalingSnapshot = serde_json::from_value(
                resp.get("snapshot").cloned().unwrap_or(Value::Null),
            )
            .map_err(|e| format!("bad remote scaling snapshot: {e}"))?;
            dep.sync_shadow_scaling(stage, s, None);
            s
        };
        if let Ok(mut map) = self.live_stages.lock() {
            if let Some(m) = map.get_mut(stage) {
                m.scaling = snap;
            }
        }
        Ok(snap)
    }

    pub(crate) fn apply_move(
        &self,
        dep: &Deployer,
        stage: &str,
        target_host: &str,
        next_gen: u64,
    ) -> Result<usize, String> {
        let meta = {
            let map = self.live_stages.lock().expect("cluster live_stages poisoned");
            map.get(stage)
                .cloned()
                .ok_or_else(|| format!("{stage} is not currently live"))?
        };
        let src_host = meta.host.clone();
        if src_host == target_host {
            return Err(format!("{stage} is already on {target_host:?}"));
        }
        if target_host != self.this_host && !self.workers.contains_key(target_host) {
            return Err(format!("unknown target host {target_host:?}"));
        }

        let live_now = self.live_replicas_of(dep, stage).max(1);
        let initial = live_now.clamp(meta.scaling.min.max(1), meta.scaling.max.max(1));
        let is_entry = self.is_entry_stage(stage, &meta.fused_from);
        let first_logical = meta.first_logical(stage);
        let last_logical = meta.last_logical(stage);

        // Identify upstream physical producers before mutating `live_stages`.
        let upstream_phys: Vec<(String, String)> = {
            let map = self.live_stages.lock().expect("cluster live_stages poisoned");
            let mut ups = Vec::new();
            for pred_l in dep.config.preds(&first_logical) {
                if let Some((p_name, p_meta)) = Self::physical_owner_of_logical(&map, pred_l) {
                    if !ups.iter().any(|(n, _)| n == &p_name) {
                        ups.push((p_name, p_meta.host));
                    }
                }
            }
            ups
        };

        // 1. Compute target `out_routes` & `need_pump` as if `stage` is on `target_host`.
        let out_routes = self.compute_out_routes(dep, stage, target_host)?;
        let need_pump = (is_entry && target_host != self.this_host)
            || upstream_phys.iter().any(|(_, h)| h != target_host);

        // Special entry-stage handoff when moving FROM coordinator (`this_host`):
        // retire local entry workers FIRST so unread events stay in `in_edge`,
        // then spawn on `target_host` and start `SourceForwarder`.
        let mut already_retired_src = false;
        if is_entry && src_host == self.this_host {
            self.node_drain_retire(dep, &src_host, stage)?;
            already_retired_src = true;
        }

        // 2. Prepare & spawn `stage` on `target_host`.
        let halves_opt = (!meta.fused_from.is_empty()).then(|| meta.fused_from.clone());
        let (pump_uri, started) = match self.node_spawn_stage(
            dep,
            target_host,
            stage,
            halves_opt.clone(),
            initial,
            meta.scaling,
            out_routes,
            need_pump,
            next_gen,
        ) {
            Ok(result) => result,
            Err(e) => {
                // The destination owns cleanup of a partially started stage.
                // A refusal (e.g. host_full) may have created nothing at all.
                if already_retired_src {
                    let src_routes = self.compute_out_routes(dep, stage, &src_host)?;
                    let src_need_pump = (is_entry && src_host != self.this_host)
                        || upstream_phys.iter().any(|(_, h)| *h != src_host);
                    if let Err(e2) = self.node_spawn_stage(
                        dep,
                        &src_host,
                        stage,
                        halves_opt,
                        initial,
                        meta.scaling,
                        src_routes,
                        src_need_pump,
                        dep.current_generation(),
                    ) {
                        return Err(format!(
                            "{e}; rollback respawn of {stage} on {src_host:?} also failed: {e2}"
                        ));
                    }
                }
                warn!(
                    self.log,
                    "cluster move rolled back",
                    stage = stage,
                    from = src_host.as_str(),
                    to = target_host,
                    reason = e.as_str()
                );
                return Err(e);
            }
        };

        // Update routing table to `target_host` so upstreams compute routes to `target_host`.
        {
            let mut map = self.live_stages.lock().expect("cluster live_stages poisoned");
            if let Some(m) = map.get_mut(stage) {
                m.host = target_host.to_owned();
            }
        }

        // 3. Switch entry `SourceForwarder` or rewire upstream stages.
        if is_entry {
            if target_host == self.this_host {
                // Moving remote -> coordinator: stop forwarder first, then drain remote!
                self.stop_source_forwarder();
            } else {
                let uri = pump_uri
                    .clone()
                    .ok_or_else(|| format!("moved remote entry {stage} missing pump URI"))?;
                self.install_source_forwarder(uri)?;
            }
        }

        for (up_stage, up_host) in &upstream_phys {
            let new_up_routes = self.compute_out_routes(dep, up_stage, up_host)?;
            self.node_rewire_stage(dep, up_host, up_stage, new_up_routes, next_gen)?;
        }

        // 4. Drain & retire `stage` on `src_host`.
        if !already_retired_src {
            self.node_drain_retire(dep, &src_host, stage)?;
        }

        // 5. Stop any downstream pumps on `target_host` that now have 100% local predecessors.
        for succ_l in dep.config.succs(&last_logical) {
            let succ_info = {
                let map = self.live_stages.lock().expect("cluster live_stages poisoned");
                Self::physical_owner_of_logical(&map, succ_l)
            };
            if let Some((succ_phys, succ_meta)) = succ_info {
                if succ_meta.host == target_host && !self.stage_needs_pump(dep, &succ_phys, target_host) {
                    self.node_stop_pump(dep, target_host, &succ_phys);
                }
            }
        }

        dep.commit_placement_move(stage, &meta.fused_from, target_host);
        info!(
            self.log,
            "cluster stage moved",
            stage = stage,
            from = src_host.as_str(),
            to = target_host,
            initial_replicas = started,
            generation = next_gen
        );
        Ok(started)
    }

    pub(crate) fn apply_fuse(
        &self,
        dep: &Deployer,
        a: &str,
        b: &str,
        next_gen: u64,
    ) -> Result<(), String> {
        if let Some(reason) = dep.live_fusion_illegal_reason(a, b) {
            return Err(reason);
        }
        let (meta_a, meta_b) = {
            let map = self.live_stages.lock().expect("cluster live_stages poisoned");
            let ma = map
                .get(a)
                .cloned()
                .ok_or_else(|| format!("{a} is not currently live"))?;
            let mb = map
                .get(b)
                .cloned()
                .ok_or_else(|| format!("{b} is not currently live"))?;
            (ma, mb)
        };
        if meta_a.host != meta_b.host {
            return Err(format!(
                "{a} is on {:?} and {b} is on {:?}; co-locate first",
                meta_a.host, meta_b.host
            ));
        }
        let host = meta_a.host.clone();
        if host == self.this_host {
            dep.hosted_fuse(a, b)?;
        } else {
            let client = self
                .workers
                .get(&host)
                .ok_or_else(|| format!("unknown worker host {host:?}"))?;
            client.transaction(dep, json!({
                "cmd": "fuse",
                "a": a,
                "b": b,
                "generation": next_gen,
            }))?;
        }

        let fused_name = fused_stage_name(a, b);
        let max_ab = meta_a.scaling.max.saturating_add(meta_b.scaling.max).max(1);
        let min_ab = (meta_a.scaling.min + meta_b.scaling.min).min(max_ab);
        let fused_snap = ScalingSnapshot {
            min: min_ab,
            max: max_ab,
            queue_up: meta_a.scaling.queue_up,
        };
        let ceiling = meta_a.ceiling.or(meta_b.ceiling);
        dep.sync_shadow_scaling(&fused_name, fused_snap, ceiling);
        dep.register_fused_placement(&fused_name, a, b, &host);

        {
            let mut map = self.live_stages.lock().expect("cluster live_stages poisoned");
            map.remove(a);
            map.remove(b);
            map.insert(
                fused_name,
                HostedStageMeta {
                    host,
                    fused_from: vec![a.to_owned(), b.to_owned()],
                    scaling: fused_snap,
                    ceiling,
                },
            );
        }
        Ok(())
    }

    pub(crate) fn apply_split(
        &self,
        dep: &Deployer,
        fused: &str,
        next_gen: u64,
    ) -> Result<(), String> {
        let meta = {
            let map = self.live_stages.lock().expect("cluster live_stages poisoned");
            map.get(fused)
                .cloned()
                .ok_or_else(|| format!("{fused} is not a live fused stage"))?
        };
        if meta.fused_from.len() != 2 {
            return Err(format!("{fused} is not a binary fused stage"));
        }
        let a = meta.fused_from[0].clone();
        let b = meta.fused_from[1].clone();
        let host = meta.host.clone();
        let b_out_routes = self.compute_out_routes(dep, &b, &host)?;

        if host == self.this_host {
            dep.hosted_split(fused, b_out_routes)?;
        } else {
            let client = self
                .workers
                .get(&host)
                .ok_or_else(|| format!("unknown worker host {host:?}"))?;
            client.transaction(dep, json!({
                "cmd": "split",
                "fused": fused,
                "b_out_routes": b_out_routes,
                "generation": next_gen,
            }))?;
        }

        let mut map = self.live_stages.lock().expect("cluster live_stages poisoned");
        map.remove(fused);
        for half in [&a, &b] {
            let tmpl = dep
                .templates
                .get(half)
                .ok_or_else(|| format!("missing template for {half}"))?;
            let snap = ScalingSnapshot {
                min: tmpl.stage.slo.min_replicas,
                max: tmpl.stage.slo.max_replicas,
                queue_up: tmpl.stage.slo.queue_up.unwrap_or(50.0),
            };
            let ceiling = tmpl.stage.state.as_ref().map(|st| st.shards);
            dep.sync_shadow_scaling(half, snap, ceiling);
            map.insert(
                half.clone(),
                HostedStageMeta {
                    host: host.clone(),
                    fused_from: Vec::new(),
                    scaling: snap,
                    ceiling,
                },
            );
        }
        Ok(())
    }

    // ── Cluster-wide state queries for Control API ───────────────────────────

    pub(crate) fn live_stage_names(&self) -> Vec<String> {
        let map = self.live_stages.lock().expect("cluster live_stages poisoned");
        let mut names: Vec<String> = map.keys().cloned().collect();
        names.sort();
        names
    }

    pub(crate) fn live_fusions(&self) -> Vec<(String, Vec<String>)> {
        let map = self.live_stages.lock().expect("cluster live_stages poisoned");
        let mut out: Vec<(String, Vec<String>)> = map
            .iter()
            .filter(|(_, m)| !m.fused_from.is_empty())
            .map(|(k, m)| (k.clone(), m.fused_from.clone()))
            .collect();
        out.sort();
        out
    }

    pub(crate) fn live_stage_slots(&self, dep: &Deployer) -> Vec<(String, usize)> {
        let map = self.live_stages.lock().expect("cluster live_stages poisoned");
        map.iter()
            .map(|(name, m)| {
                let slots = if m.fused_from.is_empty() {
                    1
                } else {
                    match dep.fuse_impl {
                        crate::config::FuseImpl::Composed => 3,
                        crate::config::FuseImpl::Chain => 2,
                    }
                };
                (name.clone(), slots)
            })
            .collect()
    }

    fn live_replicas_of(&self, dep: &Deployer, stage: &str) -> usize {
        let host = {
            let map = self.live_stages.lock().expect("cluster live_stages poisoned");
            let Some(m) = map.get(stage) else { return 0 };
            m.host.clone()
        };
        if host == self.this_host {
            dep.local_live_of(stage)
        } else {
            self.remote_snapshots
                .lock()
                .ok()
                .and_then(|snaps| {
                    snaps
                        .get(&host)
                        .and_then(|s| s.stages.iter().find(|st| st.name == stage))
                        .map(|st| st.live)
                })
                .unwrap_or(1)
        }
    }

    pub(crate) fn merged_stage_signals(&self, dep: &Deployer) -> HashMap<String, StageSignal> {
        let local = dep.local_stage_signals();
        let snaps = self
            .remote_snapshots
            .lock()
            .expect("remote_snapshots poisoned")
            .clone();
        let map = self.live_stages.lock().expect("cluster live_stages poisoned");
        let mut out = HashMap::with_capacity(map.len());
        for (name, meta) in map.iter() {
            if meta.host == self.this_host {
                if let Some(sig) = local.get(name) {
                    out.insert(name.clone(), sig.clone());
                    continue;
                }
            } else if let Some(node_snap) = snaps.get(&meta.host) {
                if let Some(rst) = node_snap.stages.iter().find(|s| &s.name == name) {
                    out.insert(
                        name.clone(),
                        StageSignal {
                            live: rst.live,
                            max: meta.scaling.max,
                            queue_depth: rst.queue_depth,
                            queue_depth_prev: 0,
                            queue_up: meta.scaling.queue_up,
                        },
                    );
                    continue;
                }
            }
            out.insert(
                name.clone(),
                StageSignal {
                    live: meta.scaling.min,
                    max: meta.scaling.max,
                    queue_depth: 0,
                    queue_depth_prev: 0,
                    queue_up: meta.scaling.queue_up,
                },
            );
        }
        out
    }

    pub(crate) fn total_live_instances(&self, dep: &Deployer) -> usize {
        let local = dep.local_live_instance_total();
        let remote: usize = self
            .remote_snapshots
            .lock()
            .map(|snaps| snaps.values().map(|s| s.live_instances).sum())
            .unwrap_or(0);
        local.saturating_add(remote)
    }

    pub(crate) fn host_resources(&self, host: &str) -> Option<(f32, f64)> {
        let snaps = self.remote_snapshots.lock().ok()?;
        let snap = snaps.get(host)?;
        let cpu = snap.cpu_pct?;
        let rss_mb = snap.rss_bytes? as f64 / (1024.0 * 1024.0);
        Some((cpu, rss_mb))
    }

    pub(crate) fn remote_backpressure(&self) -> HashMap<String, Option<bool>> {
        let mut out = HashMap::new();
        if let Ok(snaps) = self.remote_snapshots.lock() {
            for snap in snaps.values() {
                for st in &snap.stages {
                    out.insert(st.name.clone(), st.backpressured);
                }
            }
        }
        out
    }

    pub(crate) fn shutdown(&self) {
        self.poller_stop.store(true, Ordering::Release);
        self.stop_source_forwarder();
        for client in self.workers.values() {
            let _ = client.call(&json!({"cmd": "shutdown"}));
        }
        if let Ok(mut cp) = self.collector_pump.lock() {
            if let Some(p) = cp.take() {
                p.drain_and_stop();
            }
        }
    }
}
