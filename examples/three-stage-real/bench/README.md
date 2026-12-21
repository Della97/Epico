# three-stage-real — A/B for IMPROVEMENTS 1.1 / 1.2 / 1.6

Measures three runtime-overhead changes against a real stateless workload:

| # | change | what it removes |
|---|--------|-----------------|
| 1.1 | adaptive autoscaler tick | 1 kHz poll per stage → a tick sized to the live cooldown (idle 20 ms) |
| 1.2 | coarser epoch ticker | 1 kHz process-lifetime wakeup → 250 Hz |
| 1.6 | auto-tuned timing flush | fixed 64-event flush → window sized to the observed rate (~20 flushes/s) |
| 1.3 | O(1) queue depth | per-slot scan of every ring → two monotonic counters per ring |

## Protocol

Both arms run from **one binary**, selected by env knobs, and reps are
**interleaved** (`A B A B A B`). That is deliberate: on a fan-cooled laptop the
thermal drift across a multi-minute session is larger than the effect being
measured, so running all of arm A and then all of arm B would alias that drift
straight into the delta.

```
before:     EPICO_AUTOSCALER_IDLE_TICK_MS=1 EPICO_EPOCH_TICK_MS=1
            EPICO_TIMING_FLUSH_AUTOTUNE=0 EPICO_SPSC_EXACT_LEN=1
before_13:  as `before`, but with the O(1) queue depth — isolates 1.3 from 1.1
after :     (defaults — idle tick 20 ms, epoch tick 4 ms, autotune on, O(1) len)
```

The `before` arm reproduces pre-change behaviour exactly, which is also why the
same script produces the pre-change baseline when run against a HEAD binary
that does not read the knobs at all.

## Two operating points

```bash
./bench/ab_ticks.sh                                    # saturated
CONFIG=pipeline_lowrate.yaml ./bench/ab_ticks.sh       # 4k ev/s
```

- **saturated** (`pipeline.yaml`, native blast source) — ~285k ev/s at ~90% of
  10 cores. Answers "does the freed CPU convert into throughput?"
- **low rate** (`pipeline_lowrate.yaml`, paced 4k ev/s loadgen) — ~3% CPU.
  Answers "what do the always-on threads actually cost?" At 90% CPU their share
  is a rounding error; this is the regime IMPROVEMENTS 1.1 is really about
  ("20 stages, most ticks find nothing to do").

## Results (Apple M4, 10 cores, 2026-08-07)

**Low rate — 3 reps/arm.** Median, `[min..max]` across reps.

| metric | before | after | delta |
|---|---|---|---|
| agent CPU steady | 2.99% `[2.99..3.00]` | **2.62%** `[2.61..2.62]` | **−12.3%** |
| agent CPU p95 | 5.08% `[5.05..5.08]` | **4.68%** `[4.67..4.69]` | **−7.9%** |
| cold start e2e | 0.106 ms | 0.115 ms | +8.5% (noise) |
| e2e p50 | 0.41 ms | 0.41 ms | −0.7% |
| throughput | 1844 ev/s | 1856 ev/s | rate-limited |

The CPU ranges do not overlap, across either metric. That is the result: **an
eighth of the agent's total CPU at low load was going to polling.**

**Saturated — 5 reps/arm.** Every metric lands inside the reps' own spread:
throughput −0.4% (spread ±4%), CPU −0.0%. No effect is detectable here, and
none should be — the reclaimed ~0.04 cores is under 0.5% of the 8.9 cores the
pipeline is using, well beneath the noise floor of a laptop.

Reported honestly rather than dressed up: `report.py` marks any delta smaller
than the arms' own spread with `~`, so a null result cannot read as a win.

### 1.3 in isolation — a null result, and why

`before` vs `before_13` differs *only* in the `len()` implementation, so it
isolates 1.3 from the tick change:

| | throughput | agent CPU |
|---|---|---|
| low rate, flat 1 kHz tick | +0.2% ~ | 2.95% → 2.94% (−0.3% ~) |
| saturated, flat 1 kHz tick | +0.2% ~ | −0.0% ~ |

Nothing, either way. The microbenchmark says the O(1) form is 291× faster at
3×3×256 (2591 ns → 8.9 ns), so the interesting part is why that does not reach
the end-to-end numbers: **the expensive geometry and the high call rate never
coincide.** At low load each stage runs one replica, so the mesh is 1×1 and the
scan is only 188 ns; at saturation the mesh really is 3×3 and the scan really
does cost 2.6 µs, but 1.1 has by then dropped the tick from 1 kHz to 50 Hz.

The saturated row is also the check that the two added hot-path stores are free:
+0.2% throughput, −0.0% CPU.

## Verifying the tick actually changed

The queue-depth series is sampled on a 50 ms deadline that can only be
serviced on a tick boundary, so its cadence is a direct fingerprint of the tick
in effect — 51 ms under the 1 ms tick, ~64 ms under the 20 ms idle tick:

```bash
python3 - <<'PY'
import json, glob, statistics
for arm in ("before", "after"):
    p = glob.glob(f"logs/ab_sat/{arm}_rep1/run_*/master_summary.json")[0]
    for st, series in sorted(json.load(open(p))["queue_depth"].items()):
        ts = [t for t, _ in series]
        gaps = [(b - a) * 1000 for a, b in zip(ts, ts[1:])]
        print(arm, st, f"{statistics.median(gaps):.0f} ms")
PY
```

Worth doing before trusting any null result from this harness: it distinguishes
"the change had no measurable effect" from "the change was never active".

## Files

- `ab_ticks.sh` — the harness
- `parse.py` — one `master_summary.json` → one CSV row
- `report.py` — medians per arm, spread, and a noise-flagged delta
- `results/` — recorded CSVs (`saturated/`, `lowrate/`, `baseline_head/`)
