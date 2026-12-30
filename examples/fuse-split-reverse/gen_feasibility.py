#!/usr/bin/env python3
"""Generate the 3-phase feasibility-gap dataset for `examples/fuse-split-reverse`.

Proves that under a fixed 32-replica SPSC budget (`ingest=2, maple=8, ash=12,
elm=8, sink=2`), NO static topology can satisfy `p99 <= 100 ms` across all
phases, whereas runtime optimization (`fuse`/`split` + `set-scaling`) can:

  - Phase 1 [  0,  50): 50k ev/s,  2% anom (elm-bound)
      unfused elm (max=8): ~36k < 50k (DIVERGES)
      fused maple_ash:     ~36k < 50k (DIVERGES)
      fused ash_elm (20):  ~82k > 50k (+64% headroom -> p99 < 25 ms)

  - Phase 2 [ 50, 100): 14k ev/s, 80% anom (maple-bound)
      unfused maple (max=8): ~9.1k < 14k (DIVERGES)
      fused ash_elm:         ~9.1k < 14k (DIVERGES)
      fused maple_ash (20):  ~22.5k > 14k (+60% headroom -> p99 < 25 ms)

  - Phase 3 [100, 130]: 12k ev/s,  2% anom (off-peak, shows cost/replica drop)

Usage:
  python3 examples/fuse-split-reverse/gen_feasibility.py
"""

from __future__ import annotations

import argparse
import os
import random


def segment_at(t: float) -> tuple[str, float, float]:
    """Return `(label, norm_rate, anomaly_prob)` at timestamp `t` (seconds)."""
    if t < 50.0:
        return "phase1_elm", 1.00, 0.02
    if t < 100.0:
        return "phase2_maple", 0.28, 0.80
    return "phase3_offpeak", 0.24, 0.02


def rate_at(base: float, norms: list[float], t: float) -> float:
    n = len(norms)
    pos = max(t, 0.0)
    i0 = int(pos) % n
    i1 = (i0 + 1) % n
    frac = pos - int(pos)
    return max(base * (norms[i0] * (1.0 - frac) + norms[i1] * frac), 1.0)


def main() -> None:
    ap = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    ap.add_argument("--base", type=float, default=50000.0)
    ap.add_argument("--duration", type=int, default=130)
    ap.add_argument("--sensors", type=int, default=200)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument(
        "--out",
        default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "data_feasibility"),
    )
    args = ap.parse_args()

    norms = [segment_at(float(s))[1] for s in range(args.duration + 1)]
    os.makedirs(args.out, exist_ok=True)

    rates_path = os.path.join(args.out, "rates.csv")
    with open(rates_path, "w", encoding="utf-8") as fh:
        fh.write("sec,norm_rate\n")
        for sec, val in enumerate(norms):
            fh.write(f"{sec},{val}\n")

    v_t = 0.0
    schedule: list[tuple[str, float]] = []
    counts: dict[str, int] = {}
    while True:
        v_t += 1.0 / rate_at(args.base, norms, v_t)
        if v_t > args.duration:
            break
        label, _, anom_p = segment_at(v_t)
        schedule.append((label, anom_p))
        counts[label] = counts.get(label, 0) + 1

    rng = random.Random(args.seed)
    payloads_path = os.path.join(args.out, "payloads.csv")
    with open(payloads_path, "w", encoding="utf-8") as fh:
        fh.write("sensor_id,value,anomaly\n")
        for _, anom_p in schedule:
            sid = rng.randrange(args.sensors)
            val = round(rng.uniform(10.0, 90.0), 3)
            fh.write(f"s{sid:04d},{val},{1 if rng.random() < anom_p else 0}\n")

    print(f"wrote {rates_path} and {payloads_path}")
    print(f"rows={len(schedule)} duration={args.duration}s base={args.base:.0f} ev/s")
    for label, cnt in counts.items():
        print(f"  {label:18s} {cnt:9d} rows")


if __name__ == "__main__":
    main()
