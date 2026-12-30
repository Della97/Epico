#!/usr/bin/env python3
"""Render a publication-grade multi-arm time-series figure from Epico runs.

Reads `<run_dir>/master_summary.json` (and `mmo_trace.jsonl` for arm labels)
and plots:
  - Panel A: Rolling terminal p99 latency (ms, log scale) vs. the declared SLA
    threshold, with vertical phase shading and morph markers.
  - Panel B: Live throughput (k ev/s) or active CPU cores over time.

Writes both vector PDF (for LaTeX) and 300-DPI PNG.

Example:
  python3 epico-optimizer/mmo/plot_feasibility.py \
    --out epico-optimizer/mmo/figs/feasibility \
    logs/run_20261228_134959 logs/run_20261228_135258 logs/run_20261228_135537 \
    logs/run_20261228_135828 logs/run_20261228_140104 logs/run_20261228_140340
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker


# Colorblind-safe Okabe-Ito-inspired styles: muted/dashed for static baselines,
# bold/solid for runtime-optimized arms.
ARM_STYLES: dict[str, dict[str, Any]] = {
    "static-unfused": {
        "label": "Static unfused (+ autoscaler)",
        "color": "#6B7280",
        "ls": ":",
        "lw": 1.8,
        "zorder": 2,
        "is_opt": False,
    },
    "static-ash_elm": {
        "label": "Static fused (ash_elm)",
        "color": "#D97706",
        "ls": "--",
        "lw": 1.6,
        "zorder": 3,
        "is_opt": False,
    },
    "static-maple_ash": {
        "label": "Static fused (maple_ash)",
        "color": "#9333EA",
        "ls": "-.",
        "lw": 1.6,
        "zorder": 3,
        "is_opt": False,
    },
    "mmo-constrained": {
        "label": "MMO: constrained",
        "color": "#0072B2",
        "ls": "-",
        "lw": 2.2,
        "zorder": 5,
        "is_opt": True,
    },
    "mmo-pareto": {
        "label": "MMO: pareto (MPC, fluid)",
        "color": "#009E73",
        "ls": "-",
        "lw": 2.2,
        "zorder": 6,
        "is_opt": True,
    },
    "mmo-pareto-stw": {
        "label": "MMO: pareto (MPC, STW)",
        "color": "#0F766E",
        "ls": "--",
        "lw": 1.9,
        "zorder": 5,
        "is_opt": True,
    },
    "mmo-jev": {
        "label": "MMO: jev",
        "color": "#D55E00",
        "ls": "-",
        "lw": 2.1,
        "zorder": 5,
        "is_opt": True,
    },
    "mmo-jev(raw)": {
        "label": "MMO: jev (raw)",
        "color": "#CC79A7",
        "ls": "-",
        "lw": 1.9,
        "zorder": 4,
        "is_opt": True,
    },
}

FALLBACK_COLORS = ["#1F77B4", "#FF7F0E", "#2CA02C", "#D62728", "#9467BD", "#8C564B"]


def _detect_arm(run_dir: Path, ms: dict[str, Any]) -> str:
    tr = run_dir / "mmo_trace.jsonl"
    if not tr.is_file():
        acts = [a.get("action", "") for a in (ms.get("actions") or []) if a.get("status") == "committed"]
        if any("ash -> elm" in a for a in acts):
            return "static-ash_elm"
        if any("maple -> ash" in a for a in acts):
            return "static-maple_ash"
        return "static-unfused"
    for line in tr.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        row = json.loads(line)
        meta = row.get("meta")
        if isinstance(meta, dict) and meta.get("strategy"):
            strat = str(meta["strategy"])
            if meta.get("raw"):
                return f"mmo-{strat}(raw)"
            return f"mmo-{strat}"
        break
    return run_dir.name


def _load_series(run_dir: Path, label_override: str | None = None) -> dict[str, Any]:
    ms = json.loads((run_dir / "master_summary.json").read_text(encoding="utf-8"))
    arm = label_override or _detect_arm(run_dir, ms)
    hist = (ms.get("intents") or {}).get("history") or []
    spec = (ms.get("intents") or {}).get("spec") or {}

    t_lat: list[float] = []
    v_lat: list[float] = []
    t_cores: list[float] = []
    v_cores: list[float] = []
    for h in hist:
        t = float(h.get("t_s") or 0.0)
        lat = (h.get("latency") or {}).get("observed")
        if lat is not None:
            t_lat.append(t)
            v_lat.append(max(0.5, float(lat)))
        c = (h.get("cores") or {}).get("observed")
        if c is not None:
            t_cores.append(t)
            v_cores.append(float(c))

    # Per-second received throughput from master_summary (`recv_per_second`).
    recv = ms.get("recv_per_second") or []
    t_tp: list[float] = []
    v_tp: list[float] = []
    for i, val in enumerate(recv):
        if isinstance(val, (int, float)):
            t_tp.append(float(i + 1))
            v_tp.append(float(val) / 1000.0)  # k ev/s

    morph_ts = [
        float(a["t_s"])
        for a in (ms.get("actions") or [])
        if a.get("status") == "committed"
        and (str(a.get("action") or "").startswith("fuse") or str(a.get("action") or "").startswith("split"))
    ]

    sla_ms = (spec.get("latency") or {}).get("p99_ms")
    return {
        "arm": arm,
        "run_id": run_dir.name,
        "t_lat": t_lat,
        "v_lat": v_lat,
        "t_tp": t_tp,
        "v_tp": v_tp,
        "t_cores": t_cores,
        "v_cores": v_cores,
        "morph_ts": morph_ts,
        "sla_ms": float(sla_ms) if sla_ms is not None else 100.0,
        "duration": float(ms.get("duration") or 130.0),
    }


def _interp_y(xs: list[float], ys: list[float], x: float) -> float | None:
    if not xs:
        return None
    best_i = min(range(len(xs)), key=lambda i: abs(xs[i] - x))
    return ys[best_i]


def plot_runs(
    series: list[dict[str, Any]],
    out_prefix: Path,
    *,
    bottom: str = "throughput",
    x_max: float = 135.0,
    title: str | None = None,
    phase_bounds: tuple[float, float, float] = (50.0, 100.0, 130.0),
    phase_rates: tuple[int, int, int] = (50000, 14000, 12000),
) -> tuple[Path, Path]:
    plt.rcParams.update({
        "font.family": "sans-serif",
        "font.size": 9.5,
        "axes.labelsize": 10,
        "axes.titlesize": 10.5,
        "legend.fontsize": 8.5,
        "xtick.labelsize": 9,
        "ytick.labelsize": 9,
        "axes.spines.top": False,
        "axes.spines.right": False,
    })

    fig, (ax_lat, ax_bot) = plt.subplots(
        2,
        1,
        figsize=(8.6, 5.4),
        sharex=True,
        gridspec_kw={"height_ratios": [2.2, 1.1], "hspace": 0.12},
    )

    p1_end, p2_end, _p3_end = phase_bounds
    r1k, r2k, r3k = phase_rates[0] / 1000.0, phase_rates[1] / 1000.0, phase_rates[2] / 1000.0
    phases = [
        (0.0, p1_end, "#EEF2FF", f"Phase 1: elm-bound\n({r1k:g}k ev/s, 2% anom)"),
        (p1_end, p2_end, "#FEF3C7", f"Phase 2: maple-bound\n({r2k:g}k ev/s, 80% anom)"),
        (p2_end, x_max, "#ECFDF5", f"Phase 3: off-peak\n({r3k:g}k ev/s)"),
    ]
    for x0, x1, bg, _ in phases:
        ax_lat.axvspan(x0, x1, color=bg, alpha=0.45, zorder=0)
        ax_bot.axvspan(x0, x1, color=bg, alpha=0.45, zorder=0)
    for boundary in (p1_end, p2_end):
        ax_lat.axvline(boundary, color="#9CA3AF", ls=":", lw=0.9, zorder=1)
        ax_bot.axvline(boundary, color="#9CA3AF", ls=":", lw=0.9, zorder=1)

    sla_ms = series[0]["sla_ms"] if series else 100.0
    ax_lat.axhline(
        sla_ms,
        color="#DC2626",
        ls="--",
        lw=1.3,
        zorder=4,
        label=f"Latency SLA ({sla_ms:.0f} ms)",
    )

    for idx, s in enumerate(series):
        arm = s["arm"]
        st = ARM_STYLES.get(
            arm,
            {
                "label": arm,
                "color": FALLBACK_COLORS[idx % len(FALLBACK_COLORS)],
                "ls": "-",
                "lw": 1.8,
                "zorder": 4,
                "is_opt": True,
            },
        )
        # Filter to visible x range.
        pts_lat = [(t, y) for t, y in zip(s["t_lat"], s["v_lat"]) if t <= x_max]
        if pts_lat:
            xs, ys = zip(*pts_lat)
            ax_lat.plot(
                xs,
                ys,
                label=st["label"],
                color=st["color"],
                linestyle=st["ls"],
                linewidth=st["lw"],
                zorder=st["zorder"],
            )
            # Mark committed fuse/split transitions on optimized curves.
            if st.get("is_opt") and s["morph_ts"]:
                mx = [t for t in s["morph_ts"] if t <= x_max]
                my = [_interp_y(list(xs), list(ys), t) for t in mx]
                valid = [(x, y) for x, y in zip(mx, my) if y is not None]
                if valid:
                    vx, vy = zip(*valid)
                    ax_lat.scatter(
                        vx,
                        vy,
                        marker="^",
                        s=34,
                        color=st["color"],
                        edgecolor="white",
                        linewidth=0.6,
                        zorder=st["zorder"] + 2,
                    )

        if bottom == "cores":
            pts_b = [(t, y) for t, y in zip(s["t_cores"], s["v_cores"]) if t <= x_max]
        else:
            pts_b = [(t, y) for t, y in zip(s["t_tp"], s["v_tp"]) if t <= x_max]
        if pts_b:
            bx, by = zip(*pts_b)
            ax_bot.plot(
                bx,
                by,
                color=st["color"],
                linestyle=st["ls"],
                linewidth=st["lw"] * 0.9,
                alpha=0.92,
                zorder=st["zorder"],
            )

    all_lat_ys = [y for s in series for t, y in zip(s["t_lat"], s["v_lat"]) if t <= x_max]
    data_max_y = max(all_lat_ys) if all_lat_ys else 1000.0
    y_top = 130000.0 if data_max_y > 10000.0 else max(3000.0, 10 ** (int(math.ceil(math.log10(data_max_y * 3.5)))))

    ax_lat.set_yscale("log")
    ax_lat.set_ylim(0.7, y_top)
    ax_lat.yaxis.set_major_locator(mticker.LogLocator(base=10.0, numticks=8))
    ax_lat.yaxis.set_major_formatter(
        mticker.FuncFormatter(
            lambda y, _: f"{y:.0f}" if y >= 1 else f"{y:.1f}"
        )
    )
    ax_lat.set_ylabel("Rolling p99 latency (ms, log)")
    ax_lat.grid(True, which="major", axis="y", color="#E5E7EB", lw=0.7)

    # Phase captions near top of latency panel.
    caption_y = y_top * 0.78
    for x0, x1, _, lbl in phases:
        ax_lat.text(
            0.5 * (x0 + x1),
            caption_y,
            lbl,
            ha="center",
            va="top",
            fontsize=8.0,
            color="#374151",
            bbox={"boxstyle": "round,pad=0.22", "fc": "white", "ec": "none", "alpha": 0.78},
        )

    ax_lat.legend(
        loc="upper center",
        bbox_to_anchor=(0.5, 1.24),
        ncol=4,
        frameon=False,
        handlelength=2.1,
        columnspacing=1.1,
    )

    if bottom == "cores":
        ax_bot.set_ylabel("Active CPU cores")
        ax_bot.set_ylim(bottom=0)
    else:
        ax_bot.set_ylabel("Throughput (k ev/s)")
        ax_bot.set_ylim(0, 62)
    ax_bot.set_xlabel("Time (s)")
    ax_bot.set_xlim(0.0, x_max)
    ax_bot.grid(True, which="major", axis="y", color="#E5E7EB", lw=0.7)

    if title:
        fig.suptitle(title, y=0.995, fontsize=11, fontweight="bold")

    out_prefix.parent.mkdir(parents=True, exist_ok=True)
    pdf_path = out_prefix.with_suffix(".pdf")
    png_path = out_prefix.with_suffix(".png")
    fig.savefig(pdf_path, bbox_inches="tight")
    fig.savefig(png_path, dpi=300, bbox_inches="tight")
    plt.close(fig)
    return pdf_path, png_path


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Plot Epico feasibility-gap p99 & throughput/cores figure.")
    p.add_argument("runs", nargs="+", help="Run directories (e.g. logs/run_*) or `label=logs/run_*`.")
    p.add_argument("--out", default="epico-optimizer/mmo/figs/feasibility", help="Output path prefix (writes .pdf and .png).")
    p.add_argument("--bottom", choices=("throughput", "cores"), default="throughput", help="Bottom panel metric (default: throughput).")
    p.add_argument("--x-max", type=float, default=135.0, help="Max x-axis time in seconds (default: 135.0).")
    p.add_argument("--title", default=None, help="Optional figure suptitle.")
    return p.parse_args()


def main() -> int:
    args = parse_args()
    series: list[dict[str, Any]] = []
    for item in args.runs:
        if "=" in item:
            lbl, path_s = item.split("=", 1)
            rdir = Path(path_s.strip())
            series.append(_load_series(rdir, label_override=lbl.strip()))
        else:
            rdir = Path(item.strip())
            series.append(_load_series(rdir))
    pdf_path, png_path = plot_runs(
        series,
        Path(args.out),
        bottom=args.bottom,
        x_max=args.x_max,
        title=args.title,
    )
    print(f"wrote {pdf_path}")
    print(f"wrote {png_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
