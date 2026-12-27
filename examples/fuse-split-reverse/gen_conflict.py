#!/usr/bin/env python3
"""Generate a reversible conflict workload based on `examples/fuse-split-reverse`.

In `fuse-split-reverse`, both fusible pairs (`maple -> ash` and `ash -> elm`)
share `ash`, so switching requires a `split` followed by a `fuse`:
  - Low anomaly  (anom < ~0.16): `elm` dominates  -> optimal pair is `ash -> elm`
  - High anomaly (anom > ~0.16): `maple` dominates -> optimal pair is `maple -> ash`

Timeline (145 s):
  [  0,  35)  phase_a_elm        : norm=1.00, anom=0.02  (sustained, elm-bound)
  [ 35,  41)  trap_t1_fake_maple : norm=0.30, anom=0.80  (6s fake reversal)
  [ 41,  50)  phase_a_resume     : norm=1.00, anom=0.02  (resume elm-bound)
  [ 50,  90)  phase_b_maple      : norm=0.27, anom=0.80  (40s sustained, maple-bound)
  [ 90, 102)  trap_t2_osc        : 2s flips across crossover (0.08 <-> 0.30 anom)
  [102, 132)  phase_a2_elm       : norm=1.00, anom=0.02  (30s sustained recovery)
  [132, 137)  trap_t3_fake_maple : norm=0.35, anom=0.80  (5s fake reversal)
  [137, 145]  phase_a3_tail      : norm=1.00, anom=0.02  (steady tail)

Usage:
  python3 examples/fuse-split-reverse/gen_conflict.py
  python3 examples/fuse-split-reverse/gen_conflict.py --base 2500 --out examples/fuse-split-reverse/data_conflict
"""
import argparse
import os
import random


def segment_at(t: float) -> tuple[str, float, float]:
    """Return (label, norm_rate, anomaly_prob) for timestamp t in seconds."""
    if t < 35.0:
        return "phase_a_elm", 1.00, 0.02
    if t < 41.0:
        return "trap_t1_fake_maple", 0.30, 0.80
    if t < 50.0:
        return "phase_a_resume", 1.00, 0.02
    if t < 90.0:
        return "phase_b_maple", 0.27, 0.80
    if t < 102.0:
        block = int((t - 90.0) // 2.0)
        if block % 2 == 0:
            return "trap_t2_osc_elm", 0.55, 0.08
        return "trap_t2_osc_maple", 0.45, 0.30
    if t < 132.0:
        return "phase_a2_elm", 1.00, 0.02
    if t < 137.0:
        return "trap_t3_fake_maple", 0.35, 0.80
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
    ap.add_argument("--base", type=float, default=2500.0)
    ap.add_argument("--duration", type=int, default=145, help="trace end (s)")
    ap.add_argument("--sensors", type=int, default=200)
    ap.add_argument("--seed", type=int, default=41)
    ap.add_argument(
        "--out",
        default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "data_conflict"),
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
