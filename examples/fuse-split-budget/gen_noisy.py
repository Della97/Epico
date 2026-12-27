#!/usr/bin/env python3
"""Generate a noisy multi-regime workload based on fuse-split-budget.

Mirrors the exact `v_t` accumulation and CSV formats of `examples/fuse-split/gen_data.py`
and `dataset_source.rs` (`pace: trace`), but injects three traps between sustained phases:

  [  0,  40)  Phase A   : norm=1.00, anom=0.02  (sustained, calibrate-bound)
  [ 40,  44)  Trap t1   : norm=0.35, anom=0.80  (4s micro-burst anomaly storm)
  [ 44,  80)  Phase B   : norm=0.27, anom=0.80  (sustained 36s, seal-bound)
  [ 80,  92)  Trap t2   : alternating 2s blocks: (0.55, 0.10) <-> (0.65, 0.35)
  [ 92, 128)  Phase A2  : norm=1.00, anom=0.02  (sustained 36s, calibrate-bound)
  [128, 133)  Trap t3   : norm=1.15, anom=0.02  (5s brief ingress surge)
  [133, 140]  Phase A3  : norm=1.00, anom=0.02  (steady tail)

Usage:
  python3 examples/fuse-split-budget/gen_noisy.py
  python3 examples/fuse-split-budget/gen_noisy.py --base 20000 --out examples/fuse-split-budget/data_noisy
"""
import argparse
import os
import random


def segment_at(t: float) -> tuple[str, float, float]:
    """Return (label, norm_rate, anomaly_prob) for time t in seconds."""
    if t < 40.0:
        return "phase_a", 1.00, 0.02
    if t < 44.0:
        return "trap_t1_microburst", 0.35, 0.80
    if t < 80.0:
        return "phase_b_storm", 0.27, 0.80
    if t < 92.0:
        # Flip every 2 seconds to create borderline oscillation around gain ~1.05
        block = int((t - 80.0) // 2.0)
        if block % 2 == 0:
            return "trap_t2_osc_low", 0.55, 0.10
        return "trap_t2_osc_high", 0.65, 0.35
    if t < 128.0:
        return "phase_a2_recovery", 1.00, 0.02
    if t < 133.0:
        return "trap_t3_surge", 1.15, 0.02
    return "phase_a3_tail", 1.00, 0.02


def rate_at(base: float, norms: list[float], t: float) -> float:
    # Same linear interpolation as dataset_source.rs::rate_at (pace: trace).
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
    ap.add_argument("--base", type=float, default=20000.0)
    ap.add_argument("--duration", type=int, default=140, help="trace end (s)")
    ap.add_argument("--sensors", type=int, default=200)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument(
        "--out",
        default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "data_noisy"),
    )
    a = ap.parse_args()

    # One point per second; keep the final point equal to the tail segment.
    norms = [segment_at(float(s))[1] for s in range(a.duration + 1)]
    os.makedirs(a.out, exist_ok=True)

    rates_path = os.path.join(a.out, "rates.csv")
    with open(rates_path, "w") as f:
        f.write("sec,norm_rate\n")
        for s, v in enumerate(norms):
            f.write(f"{s},{v}\n")

    # Replay dataset_source.rs v_t accumulation so each row's anomaly probability
    # matches its scheduled timestamp even under backpressure.
    v_t = 0.0
    schedule: list[tuple[str, float]] = []
    counts: dict[str, int] = {}
    while True:
        v_t += 1.0 / rate_at(a.base, norms, v_t)
        if v_t > a.duration:
            break
        label, _, anom_p = segment_at(v_t)
        schedule.append((label, anom_p))
        counts[label] = counts.get(label, 0) + 1

    rng = random.Random(a.seed)
    payloads_path = os.path.join(a.out, "payloads.csv")
    with open(payloads_path, "w") as f:
        f.write("sensor_id,value,anomaly\n")
        for _, anom_p in schedule:
            sid = rng.randrange(a.sensors)
            val = round(rng.uniform(10.0, 90.0), 3)
            f.write(f"s{sid:04d},{val},{1 if rng.random() < anom_p else 0}\n")

    print(f"wrote {rates_path} and {payloads_path}")
    print(f"rows={len(schedule)} duration={a.duration}s base={a.base:.0f} ev/s")
    for label, cnt in counts.items():
        print(f"  {label:20s} {cnt:8d} rows")


if __name__ == "__main__":
    main()
