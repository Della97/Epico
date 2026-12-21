#!/usr/bin/env python3
"""Extract a compact, reproducible replay slice from Marconi100 PM100 (job_table.parquet).

Source dataset:
  PM100: A Job Power Consumption Dataset of a Large-Scale HPC System
  CINECA Marconi100 Tier-0 supercomputer (DOI: 10.5281/zenodo.10127767)

Produces two compact CSVs inside examples/m100-telemetry/data/:
  1. m100_rates.csv    — 180-second arrival-rate curve derived from 30 hours of
                         real concurrent Marconi100 jobs (2020-06-25 12:56 UTC ->
                         2020-06-26 18:56 UTC, 600x time-compressed: 10 min -> 1 s).
  2. m100_payloads.csv — 50,000 real chronological 20-second node/CPU/memory
                         power telemetry samples from the jobs running in that
                         exact 30-hour window.
"""

import csv
import datetime
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
DATA_DIR = HERE / "data"
PARQUET_PATH = DATA_DIR / "job_table.parquet"

# 30-hour production window starting 2020-06-25 12:56:00 UTC (180 x 10-min bins).
# Selected for organic multi-burst HPC workload behavior: two distinct peaks
# (~295 concurrent jobs), one sustained plateau (~220 jobs), and two calm troughs
# (~121-140 jobs).
WINDOW_START_UTC = datetime.datetime(2020, 6, 25, 12, 56, 0, tzinfo=datetime.timezone.utc)
BIN_SECONDS = 600  # 10 real minutes -> 1 replay second (600x time compression)
NUM_BINS = 180
MAX_PAYLOADS = 50_000


def main() -> None:
    if not PARQUET_PATH.is_file():
        raise SystemExit(f"Missing {PARQUET_PATH}; download PM100 job_table.parquet first.")

    cols = [
        "job_id",
        "start_time",
        "end_time",
        "partition",
        "job_state",
        "num_nodes_alloc",
        "num_gpus_alloc",
        "nodes",
        "node_power_consumption",
        "cpu_power_consumption",
        "mem_power_consumption",
    ]
    table = pq.read_table(PARQUET_PATH, columns=cols)

    starts = table["start_time"].cast("int64").to_numpy() // 1_000_000
    ends = table["end_time"].cast("int64").to_numpy() // 1_000_000

    t0 = int(WINDOW_START_UTC.timestamp())
    t1 = t0 + NUM_BINS * BIN_SECONDS

    # 1. Compute real concurrent active jobs per 10-minute bin in [t0, t1).
    in_window = (ends >= t0) & (starts < t1)
    idxs = np.flatnonzero(in_window)

    diff = np.zeros(NUM_BINS + 2, dtype=np.int64)
    b0 = np.clip((starts[idxs] - t0) // BIN_SECONDS, 0, NUM_BINS - 1)
    b1 = np.clip((ends[idxs] - t0) // BIN_SECONDS, 0, NUM_BINS - 1)
    np.add.at(diff, b0, 1)
    np.add.at(diff, b1 + 1, -1)
    active_jobs = np.cumsum(diff[:NUM_BINS])
    peak_jobs = int(active_jobs.max())

    rates_path = DATA_DIR / "m100_rates.csv"
    with rates_path.open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["sec", "active_jobs", "norm_rate"])
        for sec in range(NUM_BINS):
            aj = int(active_jobs[sec])
            w.writerow([sec, aj, f"{aj / peak_jobs:.6f}"])

    # 2. Extract real chronological 20-second power telemetry samples from jobs
    #    overlapping the exact same 30-hour window.
    sub = table.take(idxs)
    job_ids = sub["job_id"].to_pylist()
    s_times = starts[idxs]
    partitions = sub["partition"].to_pylist()
    states = sub["job_state"].to_pylist()
    n_nodes_list = sub["num_nodes_alloc"].to_pylist()
    n_gpus_list = sub["num_gpus_alloc"].to_pylist()
    node_lists = sub["nodes"].to_pylist()
    npow_list = sub["node_power_consumption"].to_pylist()
    cpow_list = sub["cpu_power_consumption"].to_pylist()
    mpow_list = sub["mem_power_consumption"].to_pylist()

    samples = []
    for i in range(len(idxs)):
        npow = npow_list[i]
        if not npow:
            continue
        cpow = cpow_list[i] or []
        mpow = mpow_list[i] or []
        nnodes = max(1, int(n_nodes_list[i] or 1))
        ngpus = int(n_gpus_list[i] or 0)
        nodes = node_lists[i] or [0]
        jid = int(job_ids[i])
        part = str(partitions[i] or "1")
        st = str(states[i] or "COMPLETED")
        st_time = int(s_times[i])

        # Take evenly spaced 20s ticks falling inside [t0, t1) so every job in
        # the window is represented without letting one huge job dominate.
        stride = max(1, len(npow) // 40)
        for k in range(0, len(npow), stride):
            ts = st_time + k * 20
            if ts < t0 or ts >= t1:
                continue
            nw = float(npow[k])
            cw = float(cpow[k]) if k < len(cpow) else nw * 0.22
            mw = float(mpow[k]) if k < len(mpow) else nw * 0.09
            if nw <= 0:
                continue
            per_node_w = round(nw / nnodes, 2)
            cpu_per_node_w = round(cw / nnodes, 2)
            mem_per_node_w = round(mw / nnodes, 2)
            node_num = int(nodes[k % len(nodes)])
            is_anom = (st in ("FAILED", "OUT_OF_MEMORY", "NODE_FAIL", "TIMEOUT")) or (per_node_w > 1100.0)
            samples.append((
                ts,
                f"m100-n{node_num:04d}",
                f"part-{part}",
                st,
                jid,
                nnodes,
                ngpus,
                per_node_w,
                cpu_per_node_w,
                mem_per_node_w,
                1 if is_anom else 0,
            ))

    samples.sort(key=lambda r: r[0])
    if len(samples) > MAX_PAYLOADS:
        step = len(samples) / MAX_PAYLOADS
        samples = [samples[int(i * step)] for i in range(MAX_PAYLOADS)]

    payloads_path = DATA_DIR / "m100_payloads.csv"
    with payloads_path.open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow([
            "node_id",
            "partition",
            "job_state",
            "job_id",
            "num_nodes",
            "num_gpus",
            "node_power_w",
            "cpu_power_w",
            "mem_power_w",
            "is_anomaly",
        ])
        for row in samples:
            w.writerow(row[1:])

    anoms = sum(r[-1] for r in samples)
    pw = [r[7] for r in samples]
    print(f"Wrote {rates_path} ({NUM_BINS}s, active_jobs min={active_jobs.min()} med={int(np.median(active_jobs))} max={peak_jobs})")
    print(f"Wrote {payloads_path} ({len(samples)} real M100 samples, anomalies={anoms} ({100*anoms/len(samples):.1f}%), per-node W: p50={np.median(pw):.1f} p99={np.percentile(pw,99):.1f} max={max(pw):.1f})")


if __name__ == "__main__":
    main()
