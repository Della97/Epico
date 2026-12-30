//! `epico ctl`: a thin client for a running pipeline's control socket.
//!
//! Writes one JSON request line to `<run_dir>/control.sock`, reads one response
//! line and prints it. Exit code 75 means the socket is unreachable (no run, or
//! the run has ended), which is how an agent loop learns to stop; 1 is any
//! other failure (timeout, bad reply). clap's own usage errors exit 2.
//!
//! With no subcommand, `epico ctl` is a live screen instead: the stages with
//! their replicas and a few numbers, redrawn every second, plus the last lines
//! of the fuse agent's `agent.log`. It returns when the run ends.

#[cfg(unix)]
use std::io::{BufRead, BufReader, IsTerminal, Write};
use std::net::TcpStream;
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use clap::Subcommand;
use serde_json::{json, Value};

/// Action returned by [`LiveScreen::tick`] after polling keyboard input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScreenAction {
    Continue,
    Quit,
}

#[cfg(unix)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ViewMode {
    Dashboard,
    Logs,
}

/// RAII terminal guard for the live screen: enters the alternate screen buffer,
/// hides the cursor, and disables canonical line buffering + echo while keeping
/// `ISIG` enabled so Ctrl+C still delivers a normal `SIGINT`. Restores every
/// setting on drop, including early returns and panics.
#[cfg(unix)]
struct RawTermGuard {
    orig_termios: Option<libc::termios>,
    alt_screen: bool,
}

#[cfg(unix)]
impl RawTermGuard {
    fn enter() -> Self {
        let mut orig_termios = None;
        if std::io::stdin().is_terminal() {
            unsafe {
                let mut t: libc::termios = std::mem::zeroed();
                if libc::tcgetattr(libc::STDIN_FILENO, &mut t) == 0 {
                    let mut raw = t;
                    raw.c_lflag &= !(libc::ICANON | libc::ECHO);
                    raw.c_cc[libc::VMIN] = 0;
                    raw.c_cc[libc::VTIME] = 0;
                    if libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &raw) == 0 {
                        orig_termios = Some(t);
                    }
                }
            }
        }
        let alt_screen = std::io::stdout().is_terminal();
        if alt_screen {
            print!("\x1b[?1049h\x1b[?25l\x1b[H\x1b[2J");
            let _ = std::io::stdout().flush();
        }
        Self { orig_termios, alt_screen }
    }
}

#[cfg(unix)]
impl Drop for RawTermGuard {
    fn drop(&mut self) {
        if let Some(ref orig) = self.orig_termios {
            unsafe {
                let _ = libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, orig);
            }
        }
        if self.alt_screen {
            print!("\x1b[?25h\x1b[?1049l");
            let _ = std::io::stdout().flush();
        }
    }
}

/// Interactive live terminal view embedded in `epico run` (and reused by
/// standalone `epico ctl`). Press `l` to toggle between the topology dashboard
/// and a live tail of the run log; press `q` or `Ctrl+C` to stop/quit.
pub struct LiveScreen {
    #[cfg(unix)]
    dir: PathBuf,
    #[cfg(unix)]
    log_file: Option<PathBuf>,
    #[cfg(unix)]
    stop_verb: &'static str,
    #[cfg(unix)]
    mode: ViewMode,
    #[cfg(unix)]
    last_view: Option<Value>,
    #[cfg(unix)]
    last_state_poll: Option<Instant>,
    #[cfg(unix)]
    last_draw: Option<Instant>,
    #[cfg(unix)]
    _term: RawTermGuard,
}

impl LiveScreen {
    pub fn enter(dir: &Path, log_file: Option<PathBuf>, stop_verb: &'static str) -> Self {
        #[cfg(unix)]
        {
            Self {
                dir: dir.to_path_buf(),
                log_file,
                stop_verb,
                mode: ViewMode::Dashboard,
                last_view: None,
                last_state_poll: None,
                last_draw: None,
                _term: RawTermGuard::enter(),
            }
        }
        #[cfg(not(unix))]
        {
            let _ = (dir, log_file, stop_verb);
            Self {}
        }
    }

    /// Poll keyboard input (non-blocking) and redraw when due.
    /// Returns [`ScreenAction::Quit`] if the user pressed `q`.
    pub fn tick(&mut self, status_note: Option<&str>) -> ScreenAction {
        #[cfg(not(unix))]
        {
            let _ = status_note;
            ScreenAction::Continue
        }
        #[cfg(unix)]
        {
            let (action, toggled) = self.poll_keys();
            if action == ScreenAction::Quit {
                return ScreenAction::Quit;
            }
            let now = Instant::now();
            let mut dirty = toggled || self.last_draw.is_none();

            if self.mode == ViewMode::Dashboard {
                let due_poll = self
                    .last_state_poll
                    .map(|t| now.duration_since(t) >= Duration::from_secs(1))
                    .unwrap_or(true);
                if due_poll {
                    let req = json!({"cmd": "state", "view": "topology", "quiet": true});
                    if let Ok(view) = call(&self.dir, &req) {
                        self.last_view = Some(view);
                    }
                    self.last_state_poll = Some(now);
                    dirty = true;
                }
            } else {
                let due_log = self
                    .last_draw
                    .map(|t| now.duration_since(t) >= Duration::from_millis(250))
                    .unwrap_or(true);
                if due_log {
                    dirty = true;
                }
            }

            if dirty {
                let frame = match self.mode {
                    ViewMode::Dashboard => match &self.last_view {
                        Some(view) => render(&self.dir, view, status_note, self.stop_verb),
                        None => render_waiting(&self.dir, status_note, self.stop_verb),
                    },
                    ViewMode::Logs => render_logs(
                        &self.dir,
                        self.log_file.as_deref(),
                        status_note,
                        self.stop_verb,
                    ),
                };
                print!("\x1b[H\x1b[2J{frame}");
                let _ = std::io::stdout().flush();
                self.last_draw = Some(now);
            }
            ScreenAction::Continue
        }
    }

    #[cfg(unix)]
    fn poll_keys(&mut self) -> (ScreenAction, bool) {
        let mut toggled = false;
        loop {
            let mut pfd = libc::pollfd {
                fd: libc::STDIN_FILENO,
                events: libc::POLLIN,
                revents: 0,
            };
            let ready = unsafe { libc::poll(&mut pfd, 1, 0) };
            if ready <= 0 || (pfd.revents & libc::POLLIN) == 0 {
                break;
            }
            let mut buf = [0u8; 32];
            let n = unsafe {
                libc::read(
                    libc::STDIN_FILENO,
                    buf.as_mut_ptr() as *mut libc::c_void,
                    buf.len(),
                )
            };
            if n <= 0 {
                break;
            }
            for &b in &buf[..n as usize] {
                match b {
                    b'l' | b'L' => {
                        self.mode = match self.mode {
                            ViewMode::Dashboard => ViewMode::Logs,
                            ViewMode::Logs => ViewMode::Dashboard,
                        };
                        toggled = true;
                    }
                    b'q' | b'Q' => return (ScreenAction::Quit, toggled),
                    _ => {}
                }
            }
        }
        (ScreenAction::Continue, toggled)
    }
}

#[derive(Subcommand)]
pub enum CtlCmd {
    /// Live state. `--view deployment` (default): stages, replicas, queues and
    /// regulator parameters. `--view topology`: per-stage compute and per-edge
    /// transport cost, fusible pairs and their state, and the instance pool.
    State {
        #[arg(long, default_value = "deployment")]
        view: String,
        /// Seconds of history the topology view's quantiles cover.
        #[arg(long)]
        window_s: Option<u64>,
    },
    /// Declared intents and their current attainment.
    Intents,
    /// Submit an action: `set-scaling`, `move`, `fuse`, `split` or `hold`.
    Submit {
        /// Agent role (`logical` or `physical`) enforced against closed grammar.
        #[arg(long, global = true)]
        role: Option<String>,
        /// Client-chosen idempotency key for safe retries.
        #[arg(long, global = true)]
        request_id: Option<String>,
        /// Hint ID(s) that motivated this submission (recorded in control.jsonl).
        #[arg(long = "hint", global = true)]
        hints: Vec<String>,
        #[command(subcommand)]
        verb: SubmitVerb,
    },
    /// Outcome of a submitted action: pending, committed, rejected or failed.
    Result { action_id: u64 },
}

#[derive(Subcommand)]
pub enum SubmitVerb {
    /// Retune one stage's regulator.
    SetScaling {
        stage: String,
        #[arg(long)]
        min: Option<usize>,
        #[arg(long)]
        max: Option<usize>,
        #[arg(long)]
        queue_up: Option<f64>,
        /// Optional expected per-stage placement version.
        #[arg(long)]
        expect_placement_ver: Option<u64>,
        /// The generation the caller observed in `state`.
        #[arg(long)]
        expect_gen: u64,
    },
    /// Move a live stage (or fused stage) to another cluster host.
    Move {
        stage: String,
        target_host: String,
        /// The generation the caller observed in `state`.
        #[arg(long)]
        expect_gen: u64,
    },
    /// Contract the declared fusible edge `a -> b` into one stage `a_b`.
    Fuse {
        a: String,
        b: String,
        /// The generation the caller observed in `state`.
        #[arg(long)]
        expect_gen: u64,
    },
    /// Undo a fusion, restoring its halves as independent stages.
    Split {
        /// The fused stage's name, e.g. `normalize_detect`.
        fused: String,
        /// The generation the caller observed in `state`.
        #[arg(long)]
        expect_gen: u64,
    },
    /// Explicit no-op step recorded in the control journal.
    Hold {
        /// The generation the caller observed in `state`.
        #[arg(long)]
        expect_gen: u64,
    },
}

/// Exit code for "no run is reachable".
pub const UNREACHABLE: i32 = 75;

/// Returns the process exit code.
pub fn run(
    run_dir: Option<PathBuf>,
    addr: Option<String>,
    token: Option<String>,
    cmd: Option<CtlCmd>,
) -> i32 {
    #[cfg(not(unix))]
    {
        let _ = (run_dir, addr, token, cmd);
        eprintln!("epico ctl: Unix domain sockets are not supported on this platform");
        return 1;
    }
    #[cfg(unix)]
    run_unix(run_dir, addr, token, cmd)
}

#[cfg(unix)]
fn build_request(cmd: CtlCmd, token: Option<&str>) -> Value {
    let mut req = match cmd {
        CtlCmd::State { view, window_s } => {
            json!({"cmd": "state", "view": view, "window_s": window_s})
        }
        CtlCmd::Intents => json!({"cmd": "intents"}),
        CtlCmd::Submit {
            role,
            request_id,
            hints,
            verb,
        } => {
            let mut body = match verb {
                SubmitVerb::SetScaling {
                    stage,
                    min,
                    max,
                    queue_up,
                    expect_placement_ver,
                    expect_gen,
                } => json!({
                    "cmd": "submit",
                    "verb": "set-scaling",
                    "stage": stage,
                    "min": min,
                    "max": max,
                    "queue_up": queue_up,
                    "expect_placement_version": expect_placement_ver,
                    "expect_gen": expect_gen,
                }),
                SubmitVerb::Move {
                    stage,
                    target_host,
                    expect_gen,
                } => json!({
                    "cmd": "submit",
                    "verb": "move",
                    "stage": stage,
                    "target_host": target_host,
                    "expect_gen": expect_gen,
                }),
                SubmitVerb::Fuse { a, b, expect_gen } => json!({
                    "cmd": "submit",
                    "verb": "fuse",
                    "a": a,
                    "b": b,
                    "expect_gen": expect_gen,
                }),
                SubmitVerb::Split { fused, expect_gen } => json!({
                    "cmd": "submit",
                    "verb": "split",
                    "fused": fused,
                    "expect_gen": expect_gen,
                }),
                SubmitVerb::Hold { expect_gen } => json!({
                    "cmd": "submit",
                    "verb": "hold",
                    "expect_gen": expect_gen,
                }),
            };
            if let Some(obj) = body.as_object_mut() {
                if let Some(r) = role {
                    obj.insert("role".to_owned(), json!(r));
                }
                if let Some(rid) = request_id {
                    obj.insert("request_id".to_owned(), json!(rid));
                }
                if !hints.is_empty() {
                    obj.insert("triggered_by_hints".to_owned(), json!(hints));
                }
            }
            body
        }
        CtlCmd::Result { action_id } => json!({"cmd": "result", "action_id": action_id}),
    };
    if let Some(tok) = token {
        if let Some(obj) = req.as_object_mut() {
            obj.insert("token".to_owned(), json!(tok));
        }
    }
    req
}

#[cfg(unix)]
fn run_unix(
    run_dir: Option<PathBuf>,
    addr: Option<String>,
    token: Option<String>,
    cmd: Option<CtlCmd>,
) -> i32 {
    let resolved_addr = addr
        .or_else(|| std::env::var("EPICO_CONTROL_ADDR").ok())
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    let resolved_token = token
        .or_else(|| std::env::var("EPICO_CONTROL_TOKEN").ok())
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());

    if let Some(ref tcp_addr) = resolved_addr {
        let Some(cmd) = cmd else {
            eprintln!("epico ctl: live TUI watch requires a local --run-dir; pass a subcommand with --addr");
            return 2;
        };
        let request = build_request(cmd, resolved_token.as_deref());
        return match call_tcp(tcp_addr, &request) {
            Ok(response) => {
                println!("{response}");
                0
            }
            Err((code, msg)) => {
                eprintln!("epico ctl: {msg}");
                code
            }
        };
    }

    let Some(dir) = run_dir
        .or_else(|| std::env::var_os("EPICO_RUN_DIR").map(PathBuf::from))
        .or_else(newest_run_dir)
    else {
        eprintln!("epico ctl: no run directory (pass --run-dir, --addr, or set EPICO_RUN_DIR)");
        return UNREACHABLE;
    };
    let Some(cmd) = cmd else {
        return watch(&dir);
    };
    let request = build_request(cmd, resolved_token.as_deref());
    match call(&dir, &request) {
        Ok(response) => {
            println!("{response}");
            0
        }
        Err((code, msg)) => {
            eprintln!("epico ctl: {msg}");
            code
        }
    }
}

/// One request/response on a TCP control endpoint.
#[cfg(unix)]
fn call_tcp(addr: &str, request: &Value) -> Result<Value, (i32, String)> {
    let mut stream = TcpStream::connect(addr)
        .map_err(|e| (UNREACHABLE, format!("{addr}: {e}")))?;
    let _ = stream.set_nodelay(true);
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .and_then(|_| stream.set_write_timeout(Some(Duration::from_secs(10))))
        .map_err(|e| (1, format!("{addr}: {e}")))?;
    exchange_rw(&mut stream, request).map_err(|e| {
        use std::io::ErrorKind::{BrokenPipe, ConnectionReset, UnexpectedEof};
        let code = if matches!(e.kind(), UnexpectedEof | ConnectionReset | BrokenPipe) {
            UNREACHABLE
        } else {
            1
        };
        (code, format!("{addr}: {e}"))
    })
}

/// One request/response on the run's socket. The error carries the exit code.
#[cfg(unix)]
fn call(dir: &Path, request: &Value) -> Result<Value, (i32, String)> {
    let sock = dir.join("control.sock");
    let mut stream = UnixStream::connect(&sock)
        .map_err(|e| (UNREACHABLE, format!("{}: {e}", sock.display())))?;
    exchange(&mut stream, request).map_err(|e| {
        // A run that is shutting down closes the socket without answering:
        // that is "no run", not a failure.
        use std::io::ErrorKind::{BrokenPipe, ConnectionReset, UnexpectedEof};
        let code = if matches!(e.kind(), UnexpectedEof | ConnectionReset | BrokenPipe) { UNREACHABLE } else { 1 };
        (code, format!("{}: {e}", sock.display()))
    })
}

/// The live screen: redraw once a second until the run ends (or `q`/Ctrl+C).
#[cfg(unix)]
fn watch(dir: &Path) -> i32 {
    let request = json!({"cmd": "state", "view": "topology", "quiet": true});
    // Probe once before entering the alternate screen so unreachable runs fail
    // cleanly to stderr without flashing the terminal.
    let first_view = match call(dir, &request) {
        Ok(view) => view,
        Err((code, msg)) => {
            if code == UNREACHABLE && dir.is_dir() {
                eprintln!("epico ctl: {} is not running (finished, or not started yet)", dir.display());
            } else {
                eprintln!("epico ctl: {msg}");
            }
            return code;
        }
    };

    let mut screen = LiveScreen::enter(dir, Some(dir.join("run.log")), "quit");
    screen.last_view = Some(first_view);
    screen.last_state_poll = Some(Instant::now());
    let mut last_probe = Instant::now();

    loop {
        if screen.tick(None) == ScreenAction::Quit {
            drop(screen);
            return 0;
        }
        if last_probe.elapsed() >= Duration::from_secs(1) {
            last_probe = Instant::now();
            match call(dir, &request) {
                Ok(view) => {
                    screen.last_view = Some(view);
                    screen.last_state_poll = Some(last_probe);
                    screen.last_draw = None;
                }
                Err(_) => {
                    drop(screen);
                    println!("run ended.");
                    return 0;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[cfg(unix)]
fn terminal_size() -> (usize, usize) {
    unsafe {
        let mut ws: libc::winsize = std::mem::zeroed();
        if libc::ioctl(libc::STDOUT_FILENO, libc::TIOCGWINSZ, &mut ws) == 0
            && ws.ws_row > 0
            && ws.ws_col > 0
        {
            return (ws.ws_row as usize, ws.ws_col as usize);
        }
    }
    (36, 120)
}

#[cfg(unix)]
fn render_waiting(dir: &Path, status_note: Option<&str>, stop_verb: &str) -> String {
    let run = dir.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    let note = status_note.unwrap_or("waiting for control.sock...");
    format!(
        "epico · {run} · {note}\n\n  press `l` to view live logs\n\nl: logs   q / ctrl-c: {stop_verb}\n"
    )
}

#[cfg(unix)]
fn render_logs(
    dir: &Path,
    log_file: Option<&Path>,
    status_note: Option<&str>,
    stop_verb: &str,
) -> String {
    let (rows, cols) = terminal_size();
    let run = dir.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    let max_lines = rows.saturating_sub(4).max(5);
    let max_cols = cols.saturating_sub(1).max(40);

    let (source_label, lines) = read_log_tail(dir, log_file, max_lines);
    let status = status_note
        .map(|s| format!(" · {s}"))
        .unwrap_or_default();

    let mut out = format!("epico · {run} · LOGS ({source_label}){status}\n\n");
    if lines.is_empty() {
        out += "  (no log output yet)\n";
    } else {
        for line in lines {
            // Strip carriage returns and truncate to terminal width so wrapped
            // lines never scroll the header off the top of the screen.
            let clean = line.trim_end_matches('\r');
            let truncated: String = clean.chars().take(max_cols).collect();
            out.push_str(&truncated);
            out.push('\n');
        }
    }
    out += &format!("\nl: dashboard   q / ctrl-c: {stop_verb}\n");
    out
}

#[cfg(unix)]
fn read_log_tail(dir: &Path, log_file: Option<&Path>, max_lines: usize) -> (&'static str, Vec<String>) {
    if let Some(path) = log_file.filter(|p| p.is_file()) {
        if let Ok(text) = std::fs::read_to_string(path) {
            let all: Vec<&str> = text.lines().collect();
            let tail = all[all.len().saturating_sub(max_lines)..]
                .iter()
                .map(|s| (*s).to_string())
                .collect();
            return ("run.log", tail);
        }
    }
    // Fallback for standalone `epico ctl` on runs launched with --raw-logs:
    // render the tail of structured `master.jsonl`.
    let jsonl = dir.join("master.jsonl");
    if let Ok(text) = std::fs::read_to_string(&jsonl) {
        let all: Vec<&str> = text.lines().collect();
        let tail = all[all.len().saturating_sub(max_lines)..]
            .iter()
            .map(|raw| format_jsonl_line(raw))
            .collect();
        return ("master.jsonl", tail);
    }
    ("no log file", Vec::new())
}

#[cfg(unix)]
fn format_jsonl_line(raw: &str) -> String {
    let Ok(Value::Object(map)) = serde_json::from_str::<Value>(raw) else {
        return raw.to_string();
    };
    let level = map.get("level").and_then(Value::as_str).unwrap_or("INFO");
    let comp = map.get("component").and_then(Value::as_str).unwrap_or("");
    let msg = map.get("msg").and_then(Value::as_str).unwrap_or("");
    let mut extras = Vec::new();
    for (k, v) in &map {
        if matches!(k.as_str(), "ts" | "level" | "component" | "msg") {
            continue;
        }
        let val = match v {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        extras.push(format!("{k}={val}"));
    }
    if extras.is_empty() {
        format!("[{level:<5}] {comp:<20} {msg}")
    } else {
        format!("[{level:<5}] {comp:<20} {msg}  {}", extras.join("  "))
    }
}

#[cfg(unix)]
fn render(dir: &Path, view: &Value, status_note: Option<&str>, stop_verb: &str) -> String {
    let num = |v: &Value| v.as_f64().unwrap_or(0.0);
    let run = dir.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    let pool = &view["pool"];
    let mut out = String::new();
    let extra_status = status_note
        .map(|s| format!(" · {s}"))
        .unwrap_or_default();
    out += &format!(
        "epico · {run} · t={:.0}s · generation {} · replicas {}/{}{}{}\n\n",
        num(&view["t_s"]), view["generation"], pool["live"], pool["total"],
        if view["morph_in_flight"].as_bool() == Some(true) { " · FUSE/SPLIT IN PROGRESS" } else { "" },
        extra_status,
    );

    // Pipeline order: the logical stages in edge order, each shown as the
    // physical stage that runs it now (a fused stage stands for both halves).
    let stages: Vec<&Value> = view["stages"].as_array().map(|a| a.iter().collect()).unwrap_or_default();
    let edges: Vec<(&str, &str)> = view["edges"].as_array().map(|a| a.iter()
        .filter_map(|e| Some((e["from"].as_str()?, e["to"].as_str()?))).collect()).unwrap_or_default();
    let physical = |logical: &str| -> Option<&Value> {
        stages.iter().copied().find(|s| s["name"] == logical).or_else(|| stages.iter().copied()
            .find(|s| s["fused_from"].as_array().is_some_and(|h| h.iter().any(|x| x == logical))))
    };
    let mut order: Vec<&Value> = Vec::new();
    for name in logical_order(&edges) {
        if let Some(s) = physical(name) {
            if !order.iter().any(|o| o["name"] == s["name"]) {
                order.push(s);
            }
        }
    }
    for s in &stages {
        if !order.iter().any(|o| o["name"] == s["name"]) {
            order.push(s);
        }
    }

    let wait_ms: f64 = view["edges"].as_array().map(|a| a.iter()
        .filter(|e| e["inside_fused"].is_null()).map(|e| num(&e["p50_us"])).sum::<f64>() / 1000.0).unwrap_or(0.0);
    let (first, last) = (order.first().map(|s| num(&s["rate_eps"])), order.last().map(|s| num(&s["rate_eps"])));
    out += &format!(
        "  in {} ev/s   out {} ev/s   waiting in queues {:.1} ms (median, summed over edges)\n\n",
        thousands(first.unwrap_or(0.0)), thousands(last.unwrap_or(0.0)), wait_ms,
    );

    let width = order.iter().filter_map(|s| s["name"].as_str()).map(str::len).max().unwrap_or(5).max(5);
    out += &format!("  {:<width$}  {:<15}  {:>8}  {:>12}  {:>9}\n", "stage", "replicas", "queue", "ev/s", "work/ev");
    for s in &order {
        let (live, max) = (s["replicas"].as_u64().unwrap_or(0), s["max"].as_u64().unwrap_or(0));
        let dots: String = (0..max.min(10)).map(|i| if i < live { '●' } else { '○' }).collect();
        let work = s["work_us"].as_f64().map(|w| format!("{w:.0} µs")).unwrap_or_else(|| "-".into());
        let fused = s["fused_from"].as_array()
            .map(|h| format!("  fused: {}", h.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(" + ")))
            .unwrap_or_default();
        out += &format!(
            "  {:<width$}  {:<15}  {:>8}  {:>12}  {:>9}{fused}\n",
            s["name"].as_str().unwrap_or("?"), format!("{dots} {live}/{max}"),
            thousands(num(&s["queue_depth"])), thousands(num(&s["rate_eps"])), work,
        );
    }

    if let Some(pairs) = view["fusible"].as_array().filter(|p| !p.is_empty()) {
        out += "\n";
        for p in pairs {
            let cap = &p["capacity"];
            let note = match p["state"].as_str() {
                Some("unfused") => cap["gain"].as_f64()
                    .map(|g| format!("unfused, fusing would give ×{g:.2} capacity")).unwrap_or_else(|| "unfused".into()),
                Some("fused") => "fused".to_string(),
                Some(other) => other.to_string(),
                None => String::new(),
            };
            out += &format!("  fusible {} → {}: {note}\n", p["a"].as_str().unwrap_or("?"), p["b"].as_str().unwrap_or("?"));
        }
    }

    out += "\nagent\n";
    match std::fs::read_to_string(dir.join("agent.log")) {
        Ok(log) => {
            let lines: Vec<&str> = log.lines().collect();
            for line in &lines[lines.len().saturating_sub(10)..] {
                out += &format!("  {}\n", line.chars().take(150).collect::<String>());
            }
        }
        Err(_) => out += "  no agent attached (agents/fuse/loop.py writes agent.log here)\n",
    }
    out += &format!("\nl: logs   q / ctrl-c: {stop_verb}\n");
    out
}

/// Logical stages in topological order of `edges`, depth-first (a stage's
/// successors come right after it once ready), so each branch of a DAG prints
/// as one run of lines, source to sink.
fn logical_order<'a>(edges: &[(&'a str, &'a str)]) -> Vec<&'a str> {
    let mut names: Vec<&str> = Vec::new();
    for (a, b) in edges {
        for n in [*a, *b] {
            if !names.contains(&n) {
                names.push(n);
            }
        }
    }
    let mut indeg: Vec<usize> = names.iter().map(|n| edges.iter().filter(|(_, b)| b == n).count()).collect();
    let mut stack: Vec<usize> = (0..names.len()).filter(|&i| indeg[i] == 0).rev().collect();
    let mut order = Vec::new();
    while let Some(i) = stack.pop() {
        order.push(names[i]);
        let mut ready = Vec::new();
        for (a, b) in edges {
            if *a == names[i] {
                if let Some(j) = names.iter().position(|n| n == b) {
                    indeg[j] -= 1;
                    if indeg[j] == 0 {
                        ready.push(j);
                    }
                }
            }
        }
        stack.extend(ready.into_iter().rev());
    }
    order
}

fn thousands(x: f64) -> String {
    let digits = format!("{:.0}", x.max(0.0));
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i) % 3 == 0 {
            out.push(',');
        }
        out.push(c);
    }
    out
}

#[cfg(unix)]
fn exchange(stream: &mut UnixStream, request: &Value) -> std::io::Result<Value> {
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    stream.set_write_timeout(Some(Duration::from_secs(10)))?;
    exchange_rw(stream, request)
}

#[cfg(unix)]
fn exchange_rw<S: std::io::Read + Write>(stream: &mut S, request: &Value) -> std::io::Result<Value> {
    writeln!(stream, "{request}")?;
    stream.flush()?;
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line)?;
    if line.is_empty() {
        return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "no response"));
    }
    serde_json::from_str(&line).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

/// The newest `logs/run_*` under the current directory.
#[cfg(unix)]
fn newest_run_dir() -> Option<PathBuf> {
    std::fs::read_dir("logs")
        .ok()?
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with("run_"))
        .max_by_key(|e| e.metadata().and_then(|m| m.modified()).ok())
        .map(|e| e.path())
}
