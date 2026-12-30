#!/usr/bin/env python3
"""Generate a titanic-sized noisy multi-regime trace for fuse-split (MPMC, 32-replica budget).

Reuses the exact `v_t` accumulation and CSV formats of `gen_data.py` / `dataset_source.rs`
(`pace: trace`), combining under-loaded calm periods, sustained bottlenecks, a 6 s micro-burst
trap, and a 14 s crossover oscillation trap:

  [  0,  20) calm_start        : norm=0.20, anom=0.02  (under-loaded: optimal = hold)
  [ 20,  55) phase1_calibrate  : norm=1.00, anom=0.02  (35 s sustained, calibrate-bound)
  [ 55,  61) trap1_microburst  : norm=0.30, anom=0.80  (6 s fake seal burst: fools 1s & 3s rules)
  [ 61,  75) phase1_resume     : norm=1.00, anom=0.02  (14 s calibrate-bound resume)
  [ 75, 115) phase2_seal       : norm=0.27, anom=0.80  (40 s sustained, seal-bound)
  [115, 129) trap2_oscillation : 3.5 s flips across crossover ((0.70, 0.05) <-> (0.45, 0.45))
  [129, 145] calm_tail         : norm=0.20, anom=0.02  (under-loaded tail: optimal = hold)

Usage:
  python3 examples/fuse-split/gen_noisy_titanic.py
  python3 examples/fuse-split/gen_noisy_titanic.py --base 80000 --out examples/fuse-split/data_noisy_80k
"""
import argparse
import os
import random


def segment_at(t: float) -> tuple[str, float, float]:
    """Return (label, norm_rate, anomaly_prob) for timestamp t in seconds."""
    if t < 20.0:
        return "calm_start", 0.20, 0.02
    if t < 55.0:
        return "phase1_calibrate", 1.00, 0.02
    if t < 61.0:
        return "trap1_microburst", 0.30, 0.80
    if t < 75.0:
        return "phase1_resume", 1.00, 0.02
    if t < 115.0:
        return "phase2_seal", 0.27, 0.80
    if t < 129.0:
        block = int((t - 115.0) // 3.5)
        if block % 2 == 0:
            return "trap2_osc_cal", 0.70, 0.05
        return "trap2_osc_seal", 0.45, 0.45
    return "calm_tail", 0.20, 0.02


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
    ap.add_argument("--base", type=float, default=80000.0)
    ap.add_argument("--duration", type=int, default=145, help="trace end (s)")
    ap.add_argument("--sensors", type=int, default=200)
    ap.add_argument("--seed", type=int, default=17)
    ap.add_argument(
        "--out",
        default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "data_noisy_80k"),
    )
    a = ap.parse_args()

    norms = [segment_at(float(s))[1] for s in range(a.duration + 1)]
    os.makedirs(a.out, exist_ok=True)

    rates_path = os.path.join(a.out, "rates.csv")
    with open(rates_path, "w") as f:
        f.write("sec,norm_rate\n")
        for s, v in enumerate(norms):
            f.write(f"{s},{v}\n")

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
