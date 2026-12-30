//! Live, in-run statistics — the telemetry a *controller* reads, as opposed to
//! the summary telemetry an *analysis* reads.
//!
//! The distinction is the whole reason this module exists. Everything in
//! [`super::RunTelemetry`] is written to be read once, at shutdown, by
//! [`super::summary::build_summary`]: unbounded `Vec`s, a reservoir sample of
//! per-event rows that is uniform over the *whole run*, and quantiles computed
//! by sorting at the end. None of that answers "what is this edge doing right
//! now", which is the only question a morphing controller ever asks.
//!
//! Two consumers share one schema here, deliberately:
//!
//! * the cost-model controller ([`crate::controller`]), which reads the most
//!   recent few seconds every tick;
//! * a later LLM proposer, which reads the same fields *plus retained trend* —
//!   "this edge's p99 has been climbing for four minutes" is a different
//!   proposal from "this edge's p99 is high".
//!
//! The retained history is the part that is easy to skip and expensive to
//! retrofit, so the windows are rings from day one even though today's only
//! consumer looks exclusively at the newest bucket.
//!
//! # Who writes what
//!
//! | Structure | Writer | Cadence |
//! |---|---|---|
//! | [`StageTiming`] | every worker of that stage | one batched flush per ~64 events or ~50 ms |
//! | [`LiveStats::edges`] | the collector thread, single-threaded | per event (fold), per second (seal) |
//! | [`LiveStats::stages`] | the collector thread, from [`StageTiming`] deltas | per second |
//!
//! The collector owns [`LiveStats`] outright — it is the only place the whole
//! hop chain exists, so it is the only place a per-edge gap can be computed at
//! all (a worker knows its own exit but never the downstream enter). It
//! publishes a snapshot once per second through a plain `Mutex<Arc<LiveStats>>`;
//! contention is two uncontended acquisitions per second, which is not worth an
//! `arc_swap` dependency. That mutex is deliberately *not*
//! `Arc<Mutex<RunTelemetry>>`, whose writer discipline (see `mod.rs`) depends on
//! the collector never touching it while running.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

// ─────────────────────────────────────────────────────────────────────────────
// Histogram
// ─────────────────────────────────────────────────────────────────────────────

/// Number of buckets in a [`Hist`]: 24 octaves × [`SUB`] sub-buckets.
pub(crate) const HIST_BUCKETS: usize = 96;
/// Sub-buckets per octave. 4 gives a worst-case relative error of
/// `2^(1/4) - 1` ≈ 19 % on any reported quantile.
const SUB: u32 = 4;
const SUB_SHIFT: u32 = 2; // log2(SUB)
/// Octaves covered, starting at 1 µs.
const OCTAVES: u32 = (HIST_BUCKETS as u32) / SUB;

/// Log-spaced fixed-bucket histogram over **microseconds**, covering
/// 1 µs … 2^24 µs ≈ 16.8 s with a saturating top bucket.
///
/// Bounded, allocation-free, mergeable by element-wise add, and quantiles are a
/// cumulative scan. Chosen over a t-digest because merge-across-windows must be
/// exact and cheap: a trend query asks for p99 over the last four minutes,
/// which is 240 bucket merges and must not cost an allocation.
///
/// # Bucket layout
///
/// The design note specified "96 buckets, 1 µs … 100 s, ~1.47× per step", which
/// does not close: 1.47^95 ≈ 8e15, some eight orders of magnitude past 100 s.
/// A geometric layout that actually spans 1 µs → 100 s in 96 buckets needs
/// `10^(8/95)` ≈ 1.214× per step, and computing that index costs a float
/// logarithm per observation. The octave-and-sub-bucket layout used here gives
/// essentially the same resolution (1.189× per step) for two integer ops via
/// `leading_zeros`, and trades the unused 16.8 s … 100 s tail for it — every
/// quantity measured through this type (per-edge transport gaps, per-event wasm
/// and overhead) is µs-to-ms scale, and anything past 16.8 s saturates into the
/// top bucket rather than being lost.
#[derive(Clone)]
pub(crate) struct Hist {
    counts: [u32; HIST_BUCKETS],
}

impl Default for Hist {
    fn default() -> Self {
        Hist { counts: [0; HIST_BUCKETS] }
    }
}

/// Bucket index for a microsecond value. `0` for everything under 1 µs (which
/// is a real measurement, not an error — a contracted in-process edge reports
/// sub-µs gaps, and that is the entire point of fusing it).
#[inline]
pub(crate) fn bucket_of(us: u64) -> usize {
    if us < 1 {
        return 0;
    }
    let octave = 63 - us.leading_zeros() as u32; // floor(log2(us))
    if octave >= OCTAVES {
        return HIST_BUCKETS - 1;
    }
    // Top SUB_SHIFT bits below the leading one select the sub-bucket.
    let sub = if octave >= SUB_SHIFT {
        ((us >> (octave - SUB_SHIFT)) as u32) & (SUB - 1)
    } else {
        0
    };
    (octave * SUB + sub) as usize
}

/// Representative (geometric-midpoint) microsecond value for a bucket. Used
/// when a quantile lands in this bucket.
fn bucket_value(idx: usize) -> f64 {
    let octave = (idx as u32) / SUB;
    let sub = (idx as u32) % SUB;
    if octave < SUB_SHIFT {
        // Below 4 µs an integer microsecond count has no bits left under the
        // leading one, so a whole octave collapses into its first sub-bucket
        // and genuinely covers `[2^o, 2^(o+1))`. Reporting the sub-bucket's
        // narrow midpoint here would understate those values by ~25 %.
        //
        // Bucket 0 additionally absorbs everything under 1 µs. That is not a
        // defect to work around: a contracted in-process edge legitimately
        // reports a sub-microsecond gap, and ~1 µs is the honest answer for it
        // — which is also what the M2 measurements report post-fusion.
        let lower = if octave == 0 { 0.0 } else { (1u64 << octave) as f64 };
        let upper = (1u64 << (octave + 1)) as f64;
        return (lower + upper) * 0.5;
    }
    // Lower edge is 2^octave * (1 + sub/SUB); take the midpoint of the step.
    let lower = (1u64 << octave) as f64 * (1.0 + sub as f64 / SUB as f64);
    let upper = (1u64 << octave) as f64 * (1.0 + (sub + 1) as f64 / SUB as f64);
    (lower + upper) * 0.5
}

impl Hist {
    #[inline]
    pub(crate) fn observe_us(&mut self, us: u64) {
        self.counts[bucket_of(us)] += 1;
    }

    pub(crate) fn total(&self) -> u64 {
        self.counts.iter().map(|c| *c as u64).sum()
    }

    pub(crate) fn clear(&mut self) {
        self.counts = [0; HIST_BUCKETS];
    }

    /// Element-wise add. This is what makes a multi-second window query cheap:
    /// merge the buckets, then scan once.
    pub(crate) fn merge(&mut self, other: &Hist) {
        for (a, b) in self.counts.iter_mut().zip(other.counts.iter()) {
            *a = a.saturating_add(*b);
        }
    }

    /// Quantile in microseconds. Returns 0.0 for an empty histogram — callers
    /// treat "no observations" and "zero cost" the same way, and both mean
    /// "this edge is not evidence for a morph".
    pub(crate) fn quantile_us(&self, q: f64) -> f64 {
        let total = self.total();
        if total == 0 {
            return 0.0;
        }
        let target = (q.clamp(0.0, 1.0) * total as f64).ceil().max(1.0) as u64;
        let mut cum = 0u64;
        for (i, c) in self.counts.iter().enumerate() {
            cum += *c as u64;
            if cum >= target {
                return bucket_value(i);
            }
        }
        bucket_value(HIST_BUCKETS - 1)
    }
}

/// The atomic mirror of [`Hist`], written by worker threads and sampled by the
/// collector. Counters are monotonic for the life of the stage; a reader takes
/// deltas against its own previous snapshot, so multiple independent readers
/// (the autoscaler for the summary, the collector for live stats) never
/// interfere.
pub(crate) struct AtomicHist {
    counts: [AtomicU32; HIST_BUCKETS],
}

impl Default for AtomicHist {
    // `[T; N]: Default` only reaches N = 32, and HIST_BUCKETS is 96.
    fn default() -> Self {
        AtomicHist { counts: std::array::from_fn(|_| AtomicU32::new(0)) }
    }
}

impl AtomicHist {
    /// Fold a thread-local histogram in, touching only the non-empty buckets.
    /// A worker's flush window typically spans three or four buckets, so this
    /// is a handful of relaxed `fetch_add`s per *window* rather than one per
    /// event.
    pub(crate) fn merge_from(&self, local: &Hist) {
        for (slot, c) in self.counts.iter().zip(local.counts.iter()) {
            if *c != 0 {
                slot.fetch_add(*c, Ordering::Relaxed);
            }
        }
    }

    pub(crate) fn snapshot(&self) -> Hist {
        let mut out = Hist::default();
        for (dst, src) in out.counts.iter_mut().zip(self.counts.iter()) {
            *dst = src.load(Ordering::Relaxed);
        }
        out
    }
}

/// `cur - prev`, per bucket, saturating. The delta of two snapshots of a
/// monotonic [`AtomicHist`] is exactly the observations that landed between
/// them.
pub(crate) fn hist_delta(cur: &Hist, prev: &Hist) -> Hist {
    let mut out = Hist::default();
    for i in 0..HIST_BUCKETS {
        out.counts[i] = cur.counts[i].saturating_sub(prev.counts[i]);
    }
    out
}

// ─────────────────────────────────────────────────────────────────────────────
// Per-stage timing — the D7 fix
// ─────────────────────────────────────────────────────────────────────────────

/// Per-stage worker timing, shared by every replica of one stage.
///
/// # Why this exists
///
/// The controller's first question is *diagnostic*, not actuating: an expensive
/// edge is a reason to fuse only when the stages it joins are **not**
/// compute-bound. Fusion deletes an edge; if the cost is in the wasm call, it
/// deletes the wrong thing and the remedy is replicas or nothing.
///
/// Answering that needs `total_ns` and `serde_ns` per stage. The worker has
/// computed both per event since before M2 — but shipped them *only* inside the
/// zmq credit-refill message, and [`crate::autoscaler`] only reads them via
/// `fetch_dispatcher_metrics`, which runs solely when the stage has no in-proc
/// input edge. In-proc stages have no dispatcher, so on `spsc`/`mpmc` — the
/// transports M2 actually measures — `total_us_samples` and `serde_us_samples`
/// were empty and every `worker_timing.*.total_us` field in the phase-4
/// summaries reads `0.0`.
///
/// This mirrors the `live_replicas` pattern that already works: one shared
/// counter block per stage, written by its workers, sampled by readers that
/// keep their own previous values.
///
/// # Hot-path cost
///
/// Workers accumulate into plain locals and flush on a window boundary (see
/// `worker.rs`), so the event loop pays four relaxed `fetch_add`s plus a
/// handful of histogram buckets per *window*, not per event.
#[derive(Default)]
pub(crate) struct StageTiming {
    pub total_ns: AtomicU64,
    pub serde_ns: AtomicU64,
    pub input_wait_ns: AtomicU64,
    pub output_blocked_ns: AtomicU64,
    pub events: AtomicU64,
    pub wasm_hist: AtomicHist,
    pub overhead_hist: AtomicHist,
}

#[derive(Default)]
pub(crate) struct TimingAccum {
    pub total_ns: u64,
    pub serde_ns: u64,
    pub input_wait_ns: u64,
    pub output_blocked_ns: u64,
    pub events: u64,
    pub wasm: Hist,
    pub overhead: Hist,
}

impl TimingAccum {
    #[inline]
    pub(crate) fn observe(
        &mut self,
        total_ns: u64,
        serde_ns: u64,
        wasm_ns: u64,
        input_wait_ns: u64,
        output_blocked_ns: u64,
    ) {
        self.total_ns += total_ns;
        self.serde_ns += serde_ns;
        self.input_wait_ns += input_wait_ns;
        self.output_blocked_ns += output_blocked_ns;
        self.events += 1;
        self.wasm.observe_us(wasm_ns / 1_000);
        self.overhead.observe_us(total_ns.saturating_sub(wasm_ns) / 1_000);
    }

    pub(crate) fn flush_into(&mut self, shared: &StageTiming) {
        if self.events == 0 {
            return;
        }
        shared.total_ns.fetch_add(self.total_ns, Ordering::Relaxed);
        shared.serde_ns.fetch_add(self.serde_ns, Ordering::Relaxed);
        shared.input_wait_ns.fetch_add(self.input_wait_ns, Ordering::Relaxed);
        shared.output_blocked_ns.fetch_add(self.output_blocked_ns, Ordering::Relaxed);
        shared.wasm_hist.merge_from(&self.wasm);
        shared.overhead_hist.merge_from(&self.overhead);
        // Publish `events` with Release AFTER the sums and histograms so
        // readers acquiring `events` observe the corresponding counters.
        shared.events.fetch_add(self.events, Ordering::Release);
        self.total_ns = 0;
        self.serde_ns = 0;
        self.input_wait_ns = 0;
        self.output_blocked_ns = 0;
        self.events = 0;
        self.wasm.clear();
        self.overhead.clear();
    }
}

#[derive(Default, Clone)]
pub(crate) struct TimingCursor {
    pub total_ns: u64,
    pub serde_ns: u64,
    pub input_wait_ns: u64,
    pub output_blocked_ns: u64,
    pub events: u64,
    pub wasm: Hist,
    pub overhead: Hist,
}

pub(crate) struct TimingDelta {
    pub events: u64,
    pub total_ns: u64,
    pub serde_ns: u64,
    pub input_wait_ns: u64,
    pub output_blocked_ns: u64,
    pub total_ns_per_event: u64,
    pub serde_ns_per_event: u64,
    pub input_wait_ns_per_event: u64,
    pub output_blocked_ns_per_event: u64,
    pub wasm: Hist,
    pub overhead: Hist,
}

impl TimingCursor {
    pub(crate) fn advance(&mut self, shared: &StageTiming) -> Option<TimingDelta> {
        let events = shared.events.load(Ordering::Acquire);
        let d_events = events.saturating_sub(self.events);
        if d_events == 0 {
            return None;
        }
        let total_ns = shared.total_ns.load(Ordering::Relaxed);
        let serde_ns = shared.serde_ns.load(Ordering::Relaxed);
        let input_wait_ns = shared.input_wait_ns.load(Ordering::Relaxed);
        let output_blocked_ns = shared.output_blocked_ns.load(Ordering::Relaxed);
        let wasm_snap = shared.wasm_hist.snapshot();
        let overhead_snap = shared.overhead_hist.snapshot();

        let d_total_ns = total_ns.saturating_sub(self.total_ns);
        let d_serde_ns = serde_ns.saturating_sub(self.serde_ns);
        let d_input_wait_ns = input_wait_ns.saturating_sub(self.input_wait_ns);
        let d_output_blocked_ns = output_blocked_ns.saturating_sub(self.output_blocked_ns);

        let delta = TimingDelta {
            events: d_events,
            total_ns: d_total_ns,
            serde_ns: d_serde_ns,
            input_wait_ns: d_input_wait_ns,
            output_blocked_ns: d_output_blocked_ns,
            total_ns_per_event: d_total_ns / d_events,
            serde_ns_per_event: d_serde_ns / d_events,
            input_wait_ns_per_event: d_input_wait_ns / d_events,
            output_blocked_ns_per_event: d_output_blocked_ns / d_events,
            wasm: hist_delta(&wasm_snap, &self.wasm),
            overhead: hist_delta(&overhead_snap, &self.overhead),
        };

        self.events = events;
        self.total_ns = total_ns;
        self.serde_ns = serde_ns;
        self.input_wait_ns = input_wait_ns;
        self.output_blocked_ns = output_blocked_ns;
        self.wasm = wasm_snap;
        self.overhead = overhead_snap;
        Some(delta)
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Registry
// ─────────────────────────────────────────────────────────────────────────────

/// The per-stage timing blocks, keyed by *physical* stage name.
///
/// A morph creates and retires physical stages, so this has to be a live
/// registry rather than a boot-time map: `fn-a+fn-b` does not exist until the
/// fusion that creates it. [`crate::morph::Deployer::spawn_stage`] registers a
/// stage on the way up; entries are kept after a stage retires so a reader that
/// samples across the switch boundary sees the counters stop rather than
/// vanish.
#[derive(Default)]
pub(crate) struct TimingRegistry {
    stages: Mutex<HashMap<String, Arc<StageTiming>>>,
}

impl TimingRegistry {
    /// The timing block for `stage`, creating it on first use. Re-registering
    /// an existing name (a split-then-refuse, an identity morph) returns the
    /// same block, so its counters stay monotonic across a redeploy and every
    /// cursor holding it stays valid.
    pub(crate) fn get_or_insert(&self, stage: &str) -> Arc<StageTiming> {
        let mut stages = self.stages.lock().expect("timing registry poisoned");
        stages
            .entry(stage.to_string())
            .or_insert_with(|| Arc::new(StageTiming::default()))
            .clone()
    }

    /// Every registered stage, for a reader that has to discover stages created
    /// after it started (which is every reader, since morphs create stages).
    pub(crate) fn snapshot(&self) -> Vec<(String, Arc<StageTiming>)> {
        let stages = self.stages.lock().expect("timing registry poisoned");
        stages.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
    }

    /// Observed mean service time (`total_ns / events`) for `stage` if it has
    /// processed at least one event. Entries persist after retirement, so a
    /// `split` can size restored halves proportionally to their real work.
    pub(crate) fn mean_total_ns(&self, stage: &str) -> Option<u64> {
        let timing = {
            let stages = self.stages.lock().expect("timing registry poisoned");
            stages.get(stage).cloned()?
        };
        let events = timing.events.load(Ordering::Acquire);
        if events == 0 {
            return None;
        }
        let total_ns = timing.total_ns.load(Ordering::Relaxed);
        Some((total_ns / events).max(1))
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Rolling windows
// ─────────────────────────────────────────────────────────────────────────────

/// One sealed second of an edge's traffic.
#[derive(Clone, Default)]
pub(crate) struct EdgeBucket {
    pub count: u64,
    /// Per-event transport cost in µs: `next.enter_ts - prev.exit_ts`.
    pub gap: Hist,
}

impl EdgeBucket {
    fn reset(&mut self) {
        self.count = 0;
        self.gap.clear();
    }
}

/// One sealed second of terminal arrivals and end-to-end latency (replaces the
/// old per-event-mutex `TerminalWindow` in `intents.rs`).
#[derive(Clone, Default)]
pub(crate) struct TerminalBucket {
    pub count: u64,
    pub e2e: Hist,
}

impl TerminalBucket {
    fn reset(&mut self) {
        self.count = 0;
        self.e2e.clear();
    }
}

/// One sealed second of a stage's compute.
#[derive(Clone, Default)]
pub(crate) struct StageBucket {
    pub events: u64,
    pub wasm: Hist,
    pub overhead: Hist,
    pub total_ns: u64,
    pub serde_ns: u64,
    pub output_blocked_ns: u64,
    pub input_wait_ns: u64,
}

impl StageBucket {
    fn reset(&mut self) {
        self.events = 0;
        self.wasm.clear();
        self.overhead.clear();
        self.total_ns = 0;
        self.serde_ns = 0;
        self.output_blocked_ns = 0;
        self.input_wait_ns = 0;
    }
}

pub(crate) const RETAIN: usize = 300;

/// A fixed-size ring of sealed buckets plus the open `head` bucket.
/// `filled` saturates at `RETAIN - 1` so `recent()` never yields `head`.
#[derive(Clone)]
pub(crate) struct Window<B> {
    ring: Vec<B>,
    head: usize,
    filled: usize,
}

impl<B: Default + Clone> Default for Window<B> {
    fn default() -> Self {
        Window {
            ring: vec![B::default(); RETAIN],
            head: 0,
            filled: 0,
        }
    }
}

impl<B: Default + Clone> Window<B> {
    #[inline]
    pub(crate) fn current_mut(&mut self) -> &mut B {
        &mut self.ring[self.head]
    }

    fn advance(&mut self) -> usize {
        let sealed = self.head;
        self.head = (self.head + 1) % RETAIN;
        self.filled = (self.filled + 1).min(RETAIN - 1);
        sealed
    }

    pub(crate) fn recent(&self, n: usize) -> impl Iterator<Item = &B> {
        let take = n.min(self.filled);
        (1..=take).map(move |back| &self.ring[(self.head + RETAIN - back) % RETAIN])
    }

    pub(crate) fn filled(&self) -> usize {
        self.filled
    }
}

pub(crate) type EdgeWindow = Window<EdgeBucket>;
pub(crate) type StageWindow = Window<StageBucket>;
pub(crate) type TerminalWindow = Window<TerminalBucket>;
pub(crate) type EdgeKey = (String, String);

#[derive(Default, Clone)]
pub(crate) struct LiveStats {
    pub edges: HashMap<EdgeKey, EdgeWindow>,
    pub stages: HashMap<String, StageWindow>,
    pub terminal: TerminalWindow,
    pub t_s: f64,
}

impl LiveStats {
    fn edge(&self, e: &EdgeKey) -> Option<&EdgeWindow> {
        self.edges.get(e)
    }

    pub(crate) fn edge_p(&self, e: &EdgeKey, q: f64, window_s: u64) -> f64 {
        let Some(w) = self.edge(e) else { return 0.0 };
        let mut merged = Hist::default();
        for b in w.recent(window_s as usize) {
            merged.merge(&b.gap);
        }
        merged.quantile_us(q)
    }

    pub(crate) fn edge_rate(&self, e: &EdgeKey, window_s: u64) -> f64 {
        let Some(w) = self.edge(e) else { return 0.0 };
        let n = (window_s as usize).min(w.filled());
        if n == 0 {
            return 0.0;
        }
        w.recent(n).map(|b| b.count).sum::<u64>() as f64 / n as f64
    }

    /// Terminal end-to-end latency quantile in ms over the last `window_s`
    /// sealed seconds. `None` when fewer than `min_samples` arrivals occurred.
    pub(crate) fn terminal_p99_ms(&self, window_s: u64, min_samples: u64) -> Option<f64> {
        let mut merged = Hist::default();
        let mut n = 0u64;
        for b in self.terminal.recent(window_s as usize) {
            merged.merge(&b.e2e);
            n += b.count;
        }
        (n >= min_samples).then(|| merged.quantile_us(0.99) / 1000.0)
    }

    /// Terminal arrival rate (ev/s) over `window_s` sealed seconds. `None`
    /// unless all `window_s` seconds are filled and non-empty.
    pub(crate) fn terminal_rate_eps(&self, window_s: u64) -> Option<f64> {
        let want = window_s as usize;
        if want == 0 || self.terminal.filled() < want {
            return None;
        }
        let mut n = 0u64;
        let mut active = 0usize;
        for b in self.terminal.recent(want) {
            n += b.count;
            active += usize::from(b.count > 0);
        }
        (active == want).then(|| n as f64 / want as f64)
    }

    fn stage(&self, s: &str) -> Option<&StageWindow> {
        self.stages.get(s)
    }

    /// Quantile of per-event wasm cost on `s`, in µs. The compute half of the
    /// diagnosis: when this dominates the edge, fusing deletes a cost that was
    /// not the problem.
    pub(crate) fn stage_wasm_p(&self, s: &str, q: f64, window_s: u64) -> f64 {
        let Some(w) = self.stage(s) else { return 0.0 };
        let mut merged = Hist::default();
        for b in w.recent(window_s as usize) {
            merged.merge(&b.wasm);
        }
        merged.quantile_us(q)
    }

    /// Quantile of per-event non-wasm cost on `s`, in µs.
    pub(crate) fn stage_overhead_p(&self, s: &str, q: f64, window_s: u64) -> f64 {
        let Some(w) = self.stage(s) else { return 0.0 };
        let mut merged = Hist::default();
        for b in w.recent(window_s as usize) {
            merged.merge(&b.overhead);
        }
        merged.quantile_us(q)
    }

    /// Per-event mean of one of a stage's measured time components over the
    /// window, in µs: the component's summed ns divided by the events that
    /// produced it. `None` when the stage processed nothing in the window.
    pub(crate) fn stage_mean_us(
        &self,
        s: &str,
        window_s: u64,
        component: fn(&StageBucket) -> u64,
    ) -> Option<f64> {
        let w = self.stage(s)?;
        let (mut ns, mut events) = (0u64, 0u64);
        for b in w.recent(window_s as usize) {
            ns = ns.saturating_add(component(b));
            events += b.events;
        }
        (events > 0).then(|| ns as f64 / events as f64 / 1000.0)
    }

    pub(crate) fn stage_rate(&self, s: &str, window_s: u64) -> f64 {
        let Some(w) = self.stage(s) else { return 0.0 };
        let n = (window_s as usize).min(w.filled());
        if n == 0 {
            return 0.0;
        }
        w.recent(n).map(|b| b.events).sum::<u64>() as f64 / n as f64
    }

    /// Slope of `e`'s quantile over the window, in µs per second.
    ///
    /// Nothing in the M2 controller reads this — it is here because it is the
    /// field a slower, reasoning proposer needs and the one that cannot be
    /// recovered after the fact. Least squares over the per-second quantiles,
    /// oldest to newest; 0.0 when there are fewer than two sealed buckets.
    pub(crate) fn trend(&self, e: &EdgeKey, q: f64, window_s: u64) -> f64 {
        let Some(w) = self.edge(e) else { return 0.0 };
        let n = (window_s as usize).min(w.filled());
        if n < 2 {
            return 0.0;
        }
        // `recent` is newest-first; x runs forward in time so a rising p99
        // yields a positive slope.
        let ys: Vec<f64> = w
            .recent(n)
            .map(|b| b.gap.quantile_us(q))
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        let n_f = ys.len() as f64;
        let mean_x = (n_f - 1.0) / 2.0;
        let mean_y = ys.iter().sum::<f64>() / n_f;
        let mut num = 0.0;
        let mut den = 0.0;
        for (i, y) in ys.iter().enumerate() {
            let dx = i as f64 - mean_x;
            num += dx * (y - mean_y);
            den += dx * dx;
        }
        if den == 0.0 { 0.0 } else { num / den }
    }
}

/// The publication point. One `Mutex<Arc<LiveStats>>` swapped once per second
/// by the collector and read once per tick by a consumer: two uncontended
/// acquisitions per second, which is not worth pulling in an `arc_swap`
/// dependency for.
#[derive(Default)]
pub(crate) struct LiveStatsHandle {
    inner: Mutex<Arc<LiveStats>>,
}

impl LiveStatsHandle {
    pub(crate) fn load(&self) -> Arc<LiveStats> {
        self.inner.lock().expect("live stats mutex poisoned").clone()
    }

    fn publish(&self, stats: Arc<LiveStats>) {
        *self.inner.lock().expect("live stats mutex poisoned") = stats;
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// The collector-side folder
// ─────────────────────────────────────────────────────────────────────────────

const BUCKET_S: f64 = 1.0;

/// Owned by the collector thread; folds each finished event into the open
/// bucket and publishes a snapshot once a second.
///
/// # Why here and not in a worker
///
/// A per-edge gap is `next.enter_ts - prev.exit_ts`. A worker knows its own
/// exit but never the downstream enter, so no worker can compute one. The
/// collector sees the complete hop list on every finished event, already
/// decodes it header-only, and is single-threaded — so it can own a mutable
/// structure with no synchronisation on the hot path at all.
///
/// # Why not at summary time
///
/// That is what `inter_stage` does today, and it reads `per_event_log`, which
/// is a *reservoir sample* (Algorithm R, `EVENTS_LIVE_CAP`) — uniform over the
/// whole run and therefore structurally unable to answer "what is this edge
/// doing right now".
pub(crate) struct LiveCollector {
    /// Stored as a small Vec instead of HashMap so `observe()` looks up edges
    /// by borrowed `(&str, &str)` with ZERO heap allocations per event.
    edges: Vec<(EdgeKey, EdgeWindow)>,
    stages: HashMap<String, StageWindow>,
    terminal: TerminalWindow,
    cursors: HashMap<String, TimingCursor>,
    timings: Arc<TimingRegistry>,
    handle: Arc<LiveStatsHandle>,
    next_seal_t_s: f64,
}

impl LiveCollector {
    pub(crate) fn new(timings: Arc<TimingRegistry>, handle: Arc<LiveStatsHandle>) -> Self {
        LiveCollector {
            edges: Vec::new(),
            stages: HashMap::new(),
            terminal: TerminalWindow::default(),
            cursors: HashMap::new(),
            timings,
            handle,
            next_seal_t_s: BUCKET_S,
        }
    }

    /// Fold one finished event (allocation-free after the first event per edge).
    pub(crate) fn observe(
        &mut self,
        mono_t_s: f64,
        hops: &[(String, f64, f64)],
        e2e_ms: Option<f64>,
    ) {
        self.seal_if_due(mono_t_s);

        if let Some(lat_ms) = e2e_ms {
            if lat_ms.is_finite() && lat_ms >= 0.0 {
                let tb = self.terminal.current_mut();
                tb.count += 1;
                tb.e2e.observe_us((lat_ms * 1000.0) as u64);
            }
        }

        for pair in hops.windows(2) {
            let (ref from, _, exit) = pair[0];
            let (ref to, enter, _) = pair[1];
            let from = from.split('#').next().unwrap_or(from);
            let to = to.split('#').next().unwrap_or(to);
            let gap_us = ((enter - exit) * 1e6).max(0.0) as u64;

            let w = if let Some((_, w)) = self
                .edges
                .iter_mut()
                .find(|((f, t), _)| f == from && t == to)
            {
                w
            } else {
                self.edges
                    .push(((from.to_string(), to.to_string()), EdgeWindow::default()));
                &mut self.edges.last_mut().unwrap().1
            };
            let b = w.current_mut();
            b.count += 1;
            b.gap.observe_us(gap_us);
        }
    }

    pub(crate) fn seal_if_due(&mut self, now_t_s: f64) {
        if now_t_s < self.next_seal_t_s {
            return;
        }
        let behind = (((now_t_s - self.next_seal_t_s) / BUCKET_S).floor() as usize + 1).min(RETAIN);
        for i in 0..behind {
            // On multi-second catch-up, pull worker `StageTiming` deltas only
            // on the most recent sealed second so recent work is not stamped
            // into stale idle buckets.
            let pull_stages = i + 1 == behind;
            self.seal_one(pull_stages);
        }
        self.next_seal_t_s = (now_t_s / BUCKET_S).floor() * BUCKET_S + BUCKET_S;
        self.publish(now_t_s);
    }

    fn seal_one(&mut self, pull_stages: bool) {
        for (_, w) in &mut self.edges {
            w.advance();
            let head = w.head;
            w.ring[head].reset();
        }
        self.terminal.advance();
        let thead = self.terminal.head;
        self.terminal.ring[thead].reset();

        if pull_stages {
            for (name, timing) in self.timings.snapshot() {
                let cursor = self.cursors.entry(name.clone()).or_default();
                let delta = cursor.advance(&timing);
                let w = self.stages.entry(name).or_default();
                let sealed_head = w.head;
                if let Some(d) = delta {
                    let b = &mut w.ring[sealed_head];
                    b.events = d.events;
                    b.wasm = d.wasm;
                    b.overhead = d.overhead;
                    b.total_ns = d.total_ns;
                    b.serde_ns = d.serde_ns;
                    b.output_blocked_ns = d.output_blocked_ns;
                    b.input_wait_ns = d.input_wait_ns;
                }
                w.advance();
                let head = w.head;
                w.ring[head].reset();
            }
        } else {
            for w in self.stages.values_mut() {
                w.advance();
                let head = w.head;
                w.ring[head].reset();
            }
        }
    }

    fn publish(&self, t_s: f64) {
        let edges: HashMap<EdgeKey, EdgeWindow> = self
            .edges
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        self.handle.publish(Arc::new(LiveStats {
            edges,
            stages: self.stages.clone(),
            terminal: self.terminal.clone(),
            t_s,
        }));
    }
}
