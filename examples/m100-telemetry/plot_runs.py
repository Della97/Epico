#!/usr/bin/env python3
"""Plot publication-quality comparison figures for Marconi100 telemetry runs.

Usage:
  python3 examples/m100-telemetry/plot_runs.py \
    --out examples/m100-telemetry/figures/m100_comparison \
    "No Agent=logs/run_20261219_134557" \
    "LLM Agent (Guided)=logs/run_20261219_134951"

Supports 2+ labeled runs (e.g. No Agent, Heuristic, LLM Guided, LLM Blinded)
and writes both `<out>.png` (300 DPI) and `<out>.pdf` (vector for LaTeX/poster).
"""

import argparse
import csv
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np


PALETTE = [
    "#D62728",  # red    — Baseline (No Agent)
    "#1F77B4",  # blue   — LLM Agent (Guided)
    "#2CA02C",  # green  — LLM Agent (Blinded)
    "#FF7F0E",  # orange — Heuristic / 4th arm
    "#9467BD",  # purple — 5th arm
]


def load_run(label: str, run_dir: Path) -> dict:
    with (run_dir / "master_summary.json").open() as fh:
        summary = json.load(fh)

    # Extract exact morph commit timestamps relative to agent `running` start
    # (matching the `t_s` axis of `events.rows` and `queue_depth`).
    morphs = []
    mj = run_dir / "master.jsonl"
    if mj.is_file():
        t_first = None
        t_running = None
        with mj.open() as fh:
            for line in fh:
                if not line.strip():
                    continue
                obj = json.loads(line)
                if t_first is None and "ts" in obj:
                    t_first = float(obj["ts"])
                if obj.get("msg") == "running" and t_running is None:
                    t_running = float(obj["ts"])
                if obj.get("msg") == "morph end":
                    base_t = t_running if t_running is not None else (t_first or float(obj["ts"]))
                    morphs.append({
                        "t_s": float(obj["ts"]) - base_t,
                        "request": obj.get("request", ""),
                        "verb": obj.get("verb", ""),
                        "switch_ms": float(obj.get("switch_ms", 0.0)),
                    })

    # Peak rate & trace file from config.yaml (if present)
    peak_rate = None
    cfg = run_dir / "config.yaml"
    if cfg.is_file():
        for line in cfg.read_text().splitlines():
            s = line.strip()
            if s.startswith("rate:"):
                try:
                    peak_rate = float(s.split(":", 1)[1].strip())
                except ValueError:
                    pass
                break

    # Bin reservoir events into 2-second buckets for clean curves
    rows = summary.get("events", {}).get("rows", [])
    max_t = int(np.ceil(summary.get("duration", 180.0)))
    bin_w = 2
    n_bins = max(1, max_t // bin_w)
    buckets = [[] for _ in range(n_bins)]
    for row in rows:
        b = min(n_bins - 1, max(0, int(row[0] // bin_w)))
        buckets[b].append(float(row[1]))

    t_lat, p50, p95, p99 = [], [], [], []
    for b, vals in enumerate(buckets):
        if len(vals) < 5:
            continue
        arr = np.sort(vals)
        t_lat.append(b * bin_w + bin_w / 2.0)
        p50.append(float(np.percentile(arr, 50)))
        p95.append(float(np.percentile(arr, 95)))
        p99.append(float(np.percentile(arr, 99)))

    # Delivered rate (input-equivalent = terminal recv_per_second / 2 for diamond DAG)
    rps = summary.get("recv_per_second", [])
    rps_t = np.arange(len(rps), dtype=float)
    rps_v = np.array([x[1] if isinstance(x, list) else x for x in rps], dtype=float) / 2.0

    # Branch A + ingest queue depth (per-second average per active stage, summed)
    qd = summary.get("queue_depth", {})
    stage_series = []
    for st in ("calibrate", "anomaly_seal", "calibrate_anomaly_seal", "ingest"):
        pts = qd.get(st, [])
        if not pts:
            continue
        s_sum = np.zeros(max_t + 1, dtype=float)
        s_cnt = np.zeros(max_t + 1, dtype=float)
        for t_s, val in pts:
            sec = min(max_t, max(0, int(round(t_s))))
            s_sum[sec] += val
            s_cnt[sec] += 1.0
        stage_series.append(np.divide(s_sum, s_cnt, out=np.zeros_like(s_sum), where=s_cnt > 0))
    total_qd = np.sum(stage_series, axis=0) if stage_series else np.zeros(max_t + 1)

    return {
        "label": label,
        "summary": summary,
        "morphs": morphs,
        "peak_rate": peak_rate,
        "t_lat": np.array(t_lat),
        "p50": np.array(p50),
        "p95": np.array(p95),
        "p99": np.array(p99),
        "rps_t": rps_t,
        "rps_v": rps_v,
        "qd_t": np.arange(len(total_qd), dtype=float),
        "qd_v": total_qd,
    }


def load_offered_trace(trace_csv: Path, peak_rate: float) -> tuple[np.ndarray, np.ndarray]:
    secs, vals = [], []
    with trace_csv.open() as fh:
        r = csv.reader(fh)
        next(r, None)
        for row in r:
            if len(row) < 2:
                continue
            secs.append(float(row[0]))
            vals.append(float(row[-1]) * peak_rate)
    return np.array(secs), np.array(vals)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", type=Path, required=True, help="Output path prefix (without extension)")
    ap.add_argument(
        "--trace",
        type=Path,
        default=Path(__file__).resolve().parent / "data" / "m100_rates.csv",
        help="Normalized Marconi100 rate CSV",
    )
    ap.add_argument("runs", nargs="+", help="Pairs of 'Label=/path/to/run_dir'")
    args = ap.parse_args()

    parsed = []
    for item in args.runs:
        if "=" not in item:
            raise SystemExit(f"Expected Label=Path, got: {item}")
        lbl, p = item.split("=", 1)
        parsed.append(load_run(lbl, Path(p)))

    peak_rate = next((r["peak_rate"] for r in parsed if r["peak_rate"]), 25000.0)
    tr_t, tr_eps = load_offered_trace(args.trace, peak_rate)

    plt.rcParams.update({
        "font.size": 10.5,
        "axes.titlesize": 11.5,
        "axes.titleweight": "bold",
        "axes.labelsize": 10.5,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "legend.frameon": True,
        "legend.framealpha": 0.92,
    })

    fig, (ax_tp, ax_lat, ax_qd) = plt.subplots(
        3, 1, figsize=(10.5, 8.6), sharex=True,
        gridspec_kw={"height_ratios": [1.0, 1.45, 0.95], "hspace": 0.18},
    )

    # ── Panel A: Real Marconi100 Arrival Curve vs Delivered Throughput ────────
    ax_tp.fill_between(tr_t, 0, tr_eps / 1000.0, color="#E5E7EB", alpha=0.85, label="Offered M100 trace")
    ax_tp.plot(tr_t, tr_eps / 1000.0, color="#6B7280", lw=1.2, ls="--")
    for idx, r in enumerate(parsed):
        col = PALETTE[idx % len(PALETTE)]
        # Exclude partial final second
        end = min(len(r["rps_t"]), 180)
        ax_tp.plot(r["rps_t"][:end], r["rps_v"][:end] / 1000.0, color=col, lw=1.8, label=r["label"])
    ax_tp.axhline(19.0, color="#991B1B", ls=":", lw=1.2, alpha=0.8)
    ax_tp.text(
        143.0, 20.0, "unfused Branch A ceiling (~19k)",
        ha="right", va="bottom", fontsize=8.5, color="#991B1B",
        bbox=dict(boxstyle="round,pad=0.12", fc="white", ec="none", alpha=0.78),
    )
    ax_tp.set_ylabel("Rate (k ev/s)")
    ax_tp.set_title("Marconi100 Real HPC Telemetry Trace (30h compressed 600× to 180s) — Throughput, E2E Latency & Backlog")
    ax_tp.set_ylim(0, max(32.0, float(tr_eps.max() / 1000.0) * 1.28))
    ax_tp.grid(axis="y", alpha=0.25)
    ax_tp.legend(loc="upper right", ncol=3, fontsize=9)

    # ── Panel B: E2E Latency (log scale) — Hero Plot ──────────────────────────
    morph_callouts = []
    for idx, r in enumerate(parsed):
        col = PALETTE[idx % len(PALETTE)]
        ax_lat.plot(r["t_lat"], r["p50"], color=col, lw=2.0, label=f"{r['label']} (p50)")
        ax_lat.fill_between(r["t_lat"], r["p50"], r["p99"], color=col, alpha=0.16, label=f"{r['label']} (p50–p99)")
        ax_lat.plot(r["t_lat"], r["p99"], color=col, lw=0.9, ls="--", alpha=0.75)

        for m in r["morphs"]:
            ax_lat.axvline(m["t_s"], color=col, ls="-.", lw=1.4, alpha=0.85)
            morph_callouts.append((m["t_s"], r["label"], m["switch_ms"], col))

    # Stagger callout boxes vertically so concurrent agent arms never overlap.
    morph_callouts.sort(key=lambda x: x[0])
    y_anchors = [42.0, 5.2, 260.0, 1.8]
    y_targets = [22.0, 2.2, 120.0, 0.9]
    for ci, (t_s, lbl, sw_ms, col) in enumerate(morph_callouts):
        short_lbl = lbl.replace("LLM Agent ", "").strip("()")
        ya = y_anchors[ci % len(y_anchors)]
        yt = y_targets[ci % len(y_targets)]
        ax_lat.annotate(
            f"{short_lbl}: fuse @ {t_s:.1f}s ({sw_ms:.0f} ms)",
            xy=(t_s, yt),
            xytext=(t_s + 16.0, ya),
            fontsize=8.6,
            fontweight="bold",
            color=col,
            bbox=dict(boxstyle="round,pad=0.28", fc="white", ec=col, alpha=0.94),
            arrowprops=dict(arrowstyle="->", color=col, lw=1.2),
        )

    max_p99 = max((float(r["p99"].max()) for r in parsed if len(r["p99"])), default=2500.0)
    ax_lat.set_yscale("log")
    ax_lat.set_ylim(0.35, max(5000.0, max_p99 * 1.6))
    ax_lat.set_ylabel("E2E Latency (ms, log)")
    ax_lat.grid(True, which="major", axis="y", alpha=0.3)
    ax_lat.grid(True, which="minor", axis="y", alpha=0.12)
    ax_lat.legend(loc="upper right", ncol=2, fontsize=8.8)

    # ── Panel C: Bottleneck Queue Depth (Branch A + Ingest) ──────────────────
    for idx, r in enumerate(parsed):
        col = PALETTE[idx % len(PALETTE)]
        end = min(len(r["qd_t"]), 180)
        ax_qd.plot(r["qd_t"][:end], r["qd_v"][:end], color=col, lw=1.7, label=r["label"])
        for m in r["morphs"]:
            ax_qd.axvline(m["t_s"], color=col, ls="-.", lw=1.2, alpha=0.7)
    ax_qd.set_ylabel("Queued Events\n(Branch A + Ingest)")
    ax_qd.set_xlabel("Time (s)  [1 s = 10 min of Marconi100 operation, starting 2020-06-25 12:56 UTC]")
    ax_qd.set_xlim(0, 180)
    ax_qd.grid(axis="y", alpha=0.25)
    ax_qd.legend(loc="upper right", ncol=2, fontsize=9)

    args.out.parent.mkdir(parents=True, exist_ok=True)
    png_path = args.out.with_suffix(".png")
    pdf_path = args.out.with_suffix(".pdf")
    fig.savefig(png_path, dpi=300, bbox_inches="tight")
    fig.savefig(pdf_path, bbox_inches="tight")
    print(f"Wrote {png_path} and {pdf_path}")


if __name__ == "__main__":
    main()
