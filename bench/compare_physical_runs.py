#!/usr/bin/env python3
"""Compare 2+ Epico Physical Agent runs (e.g. heuristic vs LLM no-think vs LLM think).

Usage:
  .venv/bin/python bench/compare_physical_runs.py \
    --run heuristic=logs/run_YYYYMMDD_HHMMSS \
    --run llm_nothink=logs/run_YYYYMMDD_HHMMSS \
    --run llm_think=logs/run_YYYYMMDD_HHMMSS \
    --out logs/compare_physical
"""

from __future__ import annotations

import argparse
import csv
import json
from collections import Counter
from pathlib import Path
from typing import Any


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    out: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return out


def _percentile(values: list[float], q: float) -> float | None:
    if not values:
        return None
    s = sorted(values)
    if len(s) == 1:
        return float(s[0])
    pos = (len(s) - 1) * (q / 100.0)
    lo = int(pos)
    hi = min(lo + 1, len(s) - 1)
    frac = pos - lo
    return float(s[lo] + frac * (s[hi] - s[lo]))


def _mean(values: list[float]) -> float | None:
    if not values:
        return None
    return float(sum(values) / len(values))


def load_run(label: str, run_dir: Path) -> dict[str, Any]:
    summary_path = run_dir / "master_summary.json"
    if not summary_path.is_file():
        raise FileNotFoundError(f"Missing {summary_path}")
    summary = json.loads(summary_path.read_text(encoding="utf-8"))

    phys_ticks = _read_jsonl(run_dir / "physical_agent.jsonl")
    log_ticks = _read_jsonl(run_dir / "logical_agent.jsonl")
    hints = _read_jsonl(run_dir / "hints_bus.jsonl")

    e2e = (summary.get("latency_ms") or {}).get("e2e") or {}
    counters = summary.get("counters") or {}
    intents = summary.get("intents") or {}
    spec = intents.get("spec") or {}
    slo_p99 = (spec.get("latency") or {}).get("p99_ms")
    history = intents.get("history") or []
    slo_status = Counter((h.get("latency") or {}).get("status", "unknown") for h in history if isinstance(h, dict))
    met_cnt = slo_status.get("met", 0) + slo_status.get("satisfied", 0)
    viol_cnt = slo_status.get("violated", 0)
    eval_windows = met_cnt + viol_cnt
    slo_sat_pct = (100.0 * met_cnt / eval_windows) if eval_windows > 0 else None

    # Physical agent metrics
    phys_verbs = Counter()
    phys_committed = Counter()
    phys_rejected = Counter()
    decision_ms: list[float] = []
    llm_lat_ms: list[float] = []
    prompt_toks: list[float] = []
    comp_toks: list[float] = []
    reasoning_chars: list[float] = []
    llm_calls = 0
    llm_parse_err = 0
    llm_val_err = 0
    llm_http_err = 0

    for rec in phys_ticks:
        act = rec.get("action") or {}
        verb = str(act.get("verb") or "hold")
        phys_verbs[verb] += 1
        if rec.get("decision_ms") is not None:
            decision_ms.append(float(rec["decision_ms"]))
        outcome = rec.get("outcome") or {}
        submit = rec.get("submit_response") or {}
        if verb != "hold":
            if outcome.get("status") == "committed":
                phys_committed[verb] += 1
            elif submit.get("accepted") is False or (outcome and outcome.get("status") != "committed"):
                phys_rejected[verb] += 1
        llm = rec.get("llm")
        if isinstance(llm, dict):
            llm_calls += 1
            if llm.get("latency_ms") is not None:
                llm_lat_ms.append(float(llm["latency_ms"]))
            if llm.get("prompt_tokens") is not None:
                prompt_toks.append(float(llm["prompt_tokens"]))
            if llm.get("completion_tokens") is not None:
                comp_toks.append(float(llm["completion_tokens"]))
            if llm.get("reasoning_chars") is not None:
                reasoning_chars.append(float(llm["reasoning_chars"]))
            if llm.get("error"):
                if "parse" in str(llm["error"]) or "empty_content" in str(llm["error"]):
                    llm_parse_err += 1
                else:
                    llm_http_err += 1
            elif llm.get("parsed_ok") and not llm.get("validation_ok"):
                llm_val_err += 1

    # Logical agent metrics
    log_committed = Counter()
    for rec in log_ticks:
        act = rec.get("action") or {}
        verb = str(act.get("verb") or "hold")
        outcome = rec.get("outcome") or {}
        if verb != "hold" and outcome.get("status") == "committed":
            log_committed[verb] += 1

    hint_kinds = Counter(str(h.get("kind") or "unknown") for h in hints if isinstance(h, dict))

    duration = float(summary.get("duration") or 0.0)
    tp_raw = summary.get("throughput")
    if isinstance(tp_raw, dict):
        throughput = float(tp_raw.get("sustained_eps") or 0.0)
    else:
        throughput = float(tp_raw or 0.0)
    if throughput == 0.0 and duration > 0 and counters.get("sink_accepted"):
        throughput = float(counters["sink_accepted"]) / duration

    metrics = {
        "label": label,
        "run_dir": str(run_dir),
        "duration_s": round(duration, 2),
        "throughput_eps": round(throughput, 1),
        "source_admitted": int(counters.get("source_admitted") or 0),
        "sink_accepted": int(counters.get("sink_accepted") or 0),
        "source_dropped": int(counters.get("source_dropped") or 0),
        "failed": int(counters.get("failed") or 0),
        "slo_target_p99_ms": slo_p99,
        "e2e_p50_ms": e2e.get("p50", summary.get("p50")),
        "e2e_p95_ms": e2e.get("p95"),
        "e2e_p99_ms": e2e.get("p99", summary.get("p99")),
        "e2e_p999_ms": e2e.get("p999", summary.get("p999")),
        "e2e_max_ms": e2e.get("max", summary.get("max")),
        "slo_satisfied_windows": met_cnt,
        "slo_violated_windows": viol_cnt,
        "slo_satisfied_pct": round(slo_sat_pct, 1) if slo_sat_pct is not None else None,
        "phys_ticks": len(phys_ticks),
        "phys_moves_committed": phys_committed.get("move", 0),
        "phys_moves_rejected": phys_rejected.get("move", 0),
        "phys_scales_committed": phys_committed.get("set-scaling", 0),
        "phys_scales_rejected": phys_rejected.get("set-scaling", 0),
        "phys_holds": phys_verbs.get("hold", 0),
        "phys_decision_p50_ms": round(_percentile(decision_ms, 50) or 0.0, 2),
        "phys_decision_p95_ms": round(_percentile(decision_ms, 95) or 0.0, 2),
        "phys_decision_max_ms": round(max(decision_ms) if decision_ms else 0.0, 2),
        "llm_calls": llm_calls,
        "llm_http_errors": llm_http_err,
        "llm_parse_errors": llm_parse_err,
        "llm_validation_errors": llm_val_err,
        "llm_mean_prompt_tokens": round(_mean(prompt_toks) or 0.0, 1) if prompt_toks else None,
        "llm_mean_completion_tokens": round(_mean(comp_toks) or 0.0, 1) if comp_toks else None,
        "llm_total_completion_tokens": int(sum(comp_toks)) if comp_toks else None,
        "llm_mean_reasoning_chars": round(_mean(reasoning_chars) or 0.0, 1) if reasoning_chars else None,
        "logical_fuses_committed": log_committed.get("fuse", 0),
        "logical_splits_committed": log_committed.get("split", 0),
        "hints_total": len(hints),
        "hints_by_kind": dict(hint_kinds),
    }

    series = {
        "lat_ts_labels": summary.get("lat_ts_labels") or [],
        "lat_ts_p50": summary.get("lat_ts_p50") or [],
        "lat_ts_p99": summary.get("lat_ts_p99") or [],
        "recv_per_second": summary.get("recv_per_second") or [],
        "decision_ms": decision_ms,
    }
    return {"metrics": metrics, "series": series}


def _fmt(v: Any, digits: int = 1) -> str:
    if v is None:
        return "-"
    if isinstance(v, float):
        return f"{v:.{digits}f}"
    return str(v)


def print_table(runs: list[dict[str, Any]]) -> None:
    rows = [
        ("Throughput (ev/s)", "throughput_eps", 1),
        ("Dropped events", "source_dropped", 0),
        ("E2E p50 (ms)", "e2e_p50_ms", 2),
        ("E2E p95 (ms)", "e2e_p95_ms", 2),
        ("E2E p99 (ms)", "e2e_p99_ms", 2),
        ("E2E max (ms)", "e2e_max_ms", 2),
        ("SLO satisfied (%)", "slo_satisfied_pct", 1),
        ("Phys ticks", "phys_ticks", 0),
        ("Moves committed / rej", None, 0),
        ("Scales committed / rej", None, 0),
        ("Logical fuse / split", None, 0),
        ("Phys decision p50 (ms)", "phys_decision_p50_ms", 1),
        ("Phys decision p95 (ms)", "phys_decision_p95_ms", 1),
        ("Phys decision max (ms)", "phys_decision_max_ms", 1),
        ("LLM calls", "llm_calls", 0),
        ("LLM err (http/parse/val)", None, 0),
        ("LLM mean comp tokens", "llm_mean_completion_tokens", 1),
        ("LLM mean think chars", "llm_mean_reasoning_chars", 0),
    ]
    labels = [r["metrics"]["label"] for r in runs]
    col_w = max(16, *(len(l) + 2 for l in labels))
    header = f"{'Metric':<26}" + "".join(f"{l:>{col_w}}" for l in labels)
    print("\n" + header)
    print("-" * len(header))
    for title, key, digits in rows:
        vals: list[str] = []
        for r in runs:
            m = r["metrics"]
            if key is not None:
                vals.append(_fmt(m.get(key), digits))
            elif title == "Moves committed / rej":
                vals.append(f"{m['phys_moves_committed']} / {m['phys_moves_rejected']}")
            elif title == "Scales committed / rej":
                vals.append(f"{m['phys_scales_committed']} / {m['phys_scales_rejected']}")
            elif title == "Logical fuse / split":
                vals.append(f"{m['logical_fuses_committed']} / {m['logical_splits_committed']}")
            elif title == "LLM err (http/parse/val)":
                vals.append(f"{m['llm_http_errors']}/{m['llm_parse_errors']}/{m['llm_validation_errors']}")
        print(f"{title:<26}" + "".join(f"{v:>{col_w}}" for v in vals))
    print()


def plot_comparison(runs: list[dict[str, Any]], out_dir: Path) -> bool:
    try:
        import matplotlib as mpl

        mpl.use("Agg")
        import matplotlib.pyplot as plt
        import numpy as np
    except ImportError:
        print("matplotlib/numpy not available; skipping plot generation (JSON/CSV written).")
        return False

    colors = ["#1f77b4", "#ff7f0e", "#2ca02c", "#d62728", "#9467bd"]
    fig, axes = plt.subplots(2, 2, figsize=(14, 9), constrained_layout=True)

    # Panel 1: E2E p99 over time
    ax = axes[0, 0]
    slo_target = None
    for i, r in enumerate(runs):
        s = r["series"]
        m = r["metrics"]
        if m.get("slo_target_p99_ms") is not None:
            slo_target = float(m["slo_target_p99_ms"])
        xs = s["lat_ts_labels"]
        ys = s["lat_ts_p99"]
        n = min(len(xs), len(ys))
        if n > 0:
            ax.plot(xs[:n], ys[:n], label=m["label"], color=colors[i % len(colors)], linewidth=1.6)
    if slo_target is not None:
        ax.axhline(slo_target, color="crimson", linestyle="--", linewidth=1.2, label=f"SLO p99={slo_target:.0f}ms")
    ax.set_title("E2E p99 Latency Over Time")
    ax.set_xlabel("Time (s)")
    ax.set_ylabel("Latency (ms)")
    ax.grid(True, alpha=0.3)
    ax.legend()

    # Panel 2: Throughput over time
    ax = axes[0, 1]
    for i, r in enumerate(runs):
        s = r["series"]
        m = r["metrics"]
        xs = s["lat_ts_labels"]
        ys = s["recv_per_second"]
        n = min(len(xs), len(ys))
        if n > 0:
            ax.plot(xs[:n], ys[:n], label=m["label"], color=colors[i % len(colors)], linewidth=1.6)
    ax.set_title("Throughput (events/s)")
    ax.set_xlabel("Time (s)")
    ax.set_ylabel("Events / s")
    ax.grid(True, alpha=0.3)
    ax.legend()

    # Panel 3: Summary E2E quantiles + SLO satisfied %
    ax = axes[1, 0]
    labels = [r["metrics"]["label"] for r in runs]
    x = np.arange(len(labels))
    w = 0.25
    p50s = [float(r["metrics"]["e2e_p50_ms"] or 0.0) for r in runs]
    p95s = [float(r["metrics"]["e2e_p95_ms"] or 0.0) for r in runs]
    p99s = [float(r["metrics"]["e2e_p99_ms"] or 0.0) for r in runs]
    ax.bar(x - w, p50s, width=w, label="p50", color="#4c78a8")
    ax.bar(x, p95s, width=w, label="p95", color="#f58518")
    ax.bar(x + w, p99s, width=w, label="p99", color="#e45756")
    if slo_target is not None:
        ax.axhline(slo_target, color="crimson", linestyle="--", linewidth=1.0)
    ax.set_xticks(x)
    ax.set_xticklabels(labels)
    ax.set_ylabel("E2E Latency (ms)")
    ax.set_title("Overall E2E Latency Quantiles")
    ax.grid(True, axis="y", alpha=0.3)
    ax.legend()

    # Panel 4: Decision latency (log scale) & committed actions
    ax = axes[1, 1]
    dec_p50 = [max(0.01, float(r["metrics"]["phys_decision_p50_ms"] or 0.01)) for r in runs]
    dec_p95 = [max(0.01, float(r["metrics"]["phys_decision_p95_ms"] or 0.01)) for r in runs]
    ax.bar(x - 0.18, dec_p50, width=0.34, label="decision p50 (ms)", color="#72b7b2")
    ax.bar(x + 0.18, dec_p95, width=0.34, label="decision p95 (ms)", color="#b279a2")
    ax.set_yscale("log")
    ax.set_xticks(x)
    ax.set_xticklabels(
        [
            f"{r['metrics']['label']}\n(mv={r['metrics']['phys_moves_committed']}, sc={r['metrics']['phys_scales_committed']})"
            for r in runs
        ]
    )
    ax.set_ylabel("Decision Latency (ms, log scale)")
    ax.set_title("Physical Agent Decision Latency & Committed Actions")
    ax.grid(True, axis="y", alpha=0.3)
    ax.legend()

    fig.suptitle("Epico Physical Agent Comparison: Heuristic vs LLM", fontsize=14, fontweight="bold")
    fig.savefig(out_dir / "comparison.png", dpi=160)
    fig.savefig(out_dir / "comparison.pdf")
    plt.close(fig)
    return True


def parse_run_arg(raw: str) -> tuple[str, Path]:
    if "=" in raw:
        label, path_s = raw.split("=", 1)
        return label.strip(), Path(path_s.strip())
    p = Path(raw.strip())
    return p.name, p


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--run",
        action="append",
        required=True,
        help="Run spec as `label=/path/to/run_dir` or `/path/to/run_dir` (repeat for each run)",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=Path("logs/compare_physical"),
        help="Output directory for summary JSON, CSV, and comparison plots",
    )
    args = parser.parse_args(argv)

    runs = [load_run(*parse_run_arg(spec)) for spec in args.run]
    args.out.mkdir(parents=True, exist_ok=True)

    print_table(runs)

    summary_json = [r["metrics"] for r in runs]
    (args.out / "comparison_summary.json").write_text(
        json.dumps(summary_json, indent=2) + "\n", encoding="utf-8"
    )

    csv_fields = [k for k in summary_json[0].keys() if k != "hints_by_kind"]
    with (args.out / "comparison_summary.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=csv_fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(summary_json)

    plotted = plot_comparison(runs, args.out)
    print(f"Saved summary to {args.out / 'comparison_summary.json'} and {args.out / 'comparison_summary.csv'}")
    if plotted:
        print(f"Saved plots to {args.out / 'comparison.png'} and {args.out / 'comparison.pdf'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
