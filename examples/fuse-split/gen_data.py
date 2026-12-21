#!/usr/bin/env python3
"""Generate the fuse-split workload: a rate trace and an ordered payload file.

The dataset source replays payload row `seq % n_rows` at the scheduled time
`v_t` of event `seq`, and that schedule depends only on the rate trace. So the
phase of an event is fixed by its row index, even when backpressure delays it.
This script replays the same `v_t` accumulation as `dataset_source.rs` to find
the row where phase 2 begins, then writes exactly one row per scheduled event.

  phase 1 (t <  T1): rate = BASE * P1_NORM, ANOM1 anomalies -> calibrate-bound
  phase 2 (t >= T1): rate = BASE * P2_NORM, ANOM2 anomalies -> seal-bound

Usage: python3 gen_data.py [--base 24000] [--t1 60] [--t2 120] ...
"""
import argparse
import os
import random


def rate_at(base, norms, t):
    # Same interpolation as dataset_source.rs::rate_at (pace: trace).
    n = len(norms)
    pos = max(t, 0.0)
    i0 = int(pos) % n
    i1 = (i0 + 1) % n
    frac = pos - int(pos)
    return max(base * (norms[i0] * (1.0 - frac) + norms[i1] * frac), 1.0)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", type=float, default=24000.0)
    ap.add_argument("--t1", type=int, default=60, help="phase-2 start (s)")
    ap.add_argument("--t2", type=int, default=120, help="trace end (s)")
    ap.add_argument("--p1", type=float, default=1.0, help="phase-1 rate norm")
    ap.add_argument("--p2", type=float, default=0.27, help="phase-2 rate norm")
    ap.add_argument("--anom1", type=float, default=0.02)
    ap.add_argument("--anom2", type=float, default=0.80)
    ap.add_argument("--sensors", type=int, default=200)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--out", default=os.path.join(os.path.dirname(__file__), "data"))
    a = ap.parse_args()

    # One point per second; the source interpolates linearly between points,
    # so the step lands in [t1-1, t1]. The trace wraps, so keep the last point
    # at phase 2 as well.
    norms = [a.p1 if s < a.t1 else a.p2 for s in range(a.t2 + 1)]
    os.makedirs(a.out, exist_ok=True)
    with open(os.path.join(a.out, "rates.csv"), "w") as f:
        f.write("sec,norm_rate\n")
        for s, v in enumerate(norms):
            f.write(f"{s},{v}\n")

    # Replay the schedule: event seq is emitted when v_t (after the increment)
    # is <= duration. Its phase is decided by its scheduled time.
    v_t, phases = 0.0, []
    while True:
        v_t += 1.0 / rate_at(a.base, norms, v_t)
        if v_t > a.t2:
            break
        phases.append(1 if v_t < a.t1 else 2)

    rng = random.Random(a.seed)
    n1 = phases.count(1)
    with open(os.path.join(a.out, "payloads.csv"), "w") as f:
        f.write("sensor_id,value,anomaly\n")
        for ph in phases:
            p = a.anom1 if ph == 1 else a.anom2
            sid = rng.randrange(a.sensors)
            val = round(rng.uniform(10.0, 90.0), 3)
            f.write(f"s{sid:04d},{val},{1 if rng.random() < p else 0}\n")
    print(f"rows={len(phases)} phase1={n1} (first row of phase 2 = {n1}) "
          f"phase2={len(phases) - n1} duration={a.t2}s")


if __name__ == "__main__":
    main()
