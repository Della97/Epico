# Epico Multi-Metric Optimizer Sandbox (`epico-optimizer/mmo`)

Self-contained, detached Python module (stdlib only, zero runtime modifications) for experimenting with **runtime multi-metric optimization** over Epico's `control.sock`.

Optimizes across:
- **Latency** (`intents.status.latency.observed` p99 ms vs. `latency.p99_ms`)
- **Throughput** (`intents.status.throughput.observed` / terminal `rate_eps` vs. `throughput.min_eps`)
- **Cost / Resources** (`cores` from `intents` or active compute estimate `sum(work_us * rate_eps)/1e6`, `pool.live / max_instances`, and `core_us_per_ev`)
- **Energy (optional)** (auto-detects readable Linux `/sys/class/powercap/intel-rapl:*/energy_uj` package domains for Watts & `J/event`; gracefully inactive when kernel permissions deny access)

Controls both actuation tiers over `<run_dir>/control.sock`:
- **Fast tier (zero downtime):** `set-scaling` (`min`, `max`, `queue_up`), with automatic learning of SPSC boot-time `ceiling` rejections
- **Structural tier (stop-the-world):** `fuse` and `split`

## Structure

- `client.py`: Direct Unix-socket client for `control.sock` (`topology` + `deployment` + `intents` + `submit` + `result`) and optional `RaplSensor`.
- `state.py`: Merges all views into one normalized multi-metric snapshot with unitless headroom (`*_slack`) and `Action` definitions.
- `policies.py`: Pure, replayable decision policies (`decide(snapshot, history, tracker, cfg) -> Decision`):
  - `constrained`: Two-timescale lexicographic slack controller (tries `set-scaling` / budget reallocation first, escalates to `fuse`/`split` when pinned or edge-dominated, reclaims resources when slack is comfortably positive).
  - `pareto`: Physical Model-Predictive Pareto Optimizer predicting `(T_hat [ev/s], L_hat [ms], C_hat [slots])` over horizon `H` with morph switch pause `S`, filtering to the true Pareto frontier.
  - `jev` (`jev_policy.py`): Queries Jev over legal multi-metric candidates (`hold`, `set-scaling`, `fuse`, `split`) plus judgment predicates (`is_sustained_shift`, `thrash_risk`, `policy_aligned`). Pass `--raw` to strip precomputed bottleneck/`pipeline_gain` hints and expose the full unfiltered candidate menu for raw-vs-guided ablations.
- `runner.py`: CLI supporting live dry-run, live `--apply`, JSONL trace recording, and offline `--replay`.
- `compare.py`: Multi-run aggregator and table generator (`markdown`, `latex`, `csv`, `json`) combining `master_summary.json` and `mmo_trace.jsonl` (supports Per-Event CDF SLA, rolling-window SLA, morph `switch_ms`/`cutover_ms`, `--campaign` manifests, and multi-rep `median [IQR]`).
- `campaign.py`: Interleaved multi-repetition evaluation runner (`--preset stateful-feasibility` or `--preset morph-ab`) that auto-builds AOT artifacts, runs shuffled reps, verifies bit-exact oracle parity, and emits Markdown/LaTeX/CSV tables plus PDF/PNG figures.
- `plot_feasibility.py`: Publication-grade vector PDF + 300-DPI PNG plotter for multi-arm latency, throughput, and CPU cores.

## Quick Usage

### 1. Live dry-run (default, non-mutating) + trace recording
```bash
python3 epico-optimizer/mmo/runner.py --record-auto --strategy constrained --regime balanced
```

### 2. Live apply (submits `set-scaling` + `fuse`/`split`)
```bash
python3 epico-optimizer/mmo/runner.py --apply --record-auto --strategy constrained --regime latency_first
```

### 3. Ablations (scaling-only or morph-only, custom targets)
```bash
# Scaling only (parallelism + queue_up, no stop-the-world morphs)
python3 epico-optimizer/mmo/runner.py --apply --no-morph --target-p99-ms 80 --target-max-cores 32

# Pareto frontier strategy with live candidate display
python3 epico-optimizer/mmo/runner.py --strategy pareto --regime cost_first --show-frontier
```

### 4. Offline deterministic replay on a recorded trace
Compare strategies and regimes on the exact same recorded run in milliseconds:
```bash
python3 epico-optimizer/mmo/runner.py --replay logs/run_<ts>/mmo_trace.jsonl --strategy constrained --regime balanced
python3 epico-optimizer/mmo/runner.py --replay logs/run_<ts>/mmo_trace.jsonl --strategy pareto --regime cost_first --show-frontier
```

### 5. Paper Evaluation Campaigns (Interleaved Multi-Rep)
```bash
# Full N=5 stateful feasibility campaign (static baselines vs constrained, pareto fluid, pareto STW, jev):
python3 epico-optimizer/mmo/campaign.py \
  --preset stateful-feasibility --reps 5 --shuffle \
  --arms static-unfused,static-ash_elm,static-maple_ash,constrained,pareto,pareto-stw,jev,jev-raw

# Surgical N=5 STW vs Zero-STW Fluid Cutover A/B:
python3 epico-optimizer/mmo/campaign.py --preset morph-ab --reps 5 --shuffle

# Re-render LaTeX / Markdown table from any completed campaign directory:
python3 epico-optimizer/mmo/compare.py --campaign epico-optimizer/mmo/campaigns/<camp_dir> --format latex
```
