#!/usr/bin/env python3
"""Multi-run analyzer and paper-table generator for Epico MMO experiments.

Combines authoritative runtime metrics from `<run_dir>/master_summary.json`
(exact duration, full-run e2e latency quantiles, sustained throughput, CPU/RSS,
intent attainment, and count-exactness invariants) with decision-plane telemetry
from `<run_dir>/mmo_trace.jsonl` (when present; static / autoscaler-only runs
without `mmo_trace.jsonl` are supported automatically).

Outputs Markdown (default), LaTeX (`booktabs`), CSV, or JSON—aggregating
multiple repetitions per arm as `median [IQR]`.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import math
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any


def _quantile(vals: list[float], q: float) -> float:
    s = sorted(vals)
    if not s:
        return math.nan
    if len(s) == 1:
        return s[0]
    pos = (len(s) - 1) * q
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return s[lo]
    return s[lo] + (s[hi] - s[lo]) * (pos - lo)


def _median_iqr(vals: list[float | None]) -> tuple[float | None, float | None]:
    clean = [float(v) for v in vals if v is not None and math.isfinite(float(v))]
    if not clean:
        return None, None
    med = _quantile(clean, 0.50)
    if len(clean) < 2:
        return med, None
    iqr = _quantile(clean, 0.75) - _quantile(clean, 0.25)
    return med, iqr


def _resolve_run_dir(raw_path: str) -> Path:
    p = Path(raw_path)
    if p.is_file() and p.name in ("master_summary.json", "mmo_trace.jsonl"):
        return p.parent
    return p


def _infer_arm_name(run_dir: Path, trace_rows: list[dict[str, Any]], ms: dict[str, Any]) -> str:
    if not trace_rows:
        acts = ms.get("actions") or []
        return "static" if not acts else "external"
    # Prefer explicit `meta` recorded by newer runner.py versions.
    for row in trace_rows:
        meta = row.get("meta")
        if isinstance(meta, dict) and meta.get("strategy"):
            strat = str(meta["strategy"])
            if meta.get("raw"):
                strat += "(raw)"
            if not meta.get("allow_morph", True):
                strat += "+scale-only"
            elif not meta.get("allow_scaling", True):
                strat += "+morph-only"
            reg = meta.get("regime")
            return f"{strat}/{reg}" if reg else strat

    # Infer from legacy trace rows.
    reasons = [str((r.get("decision") or {}).get("reason") or "") for r in trace_rows]
    act_reasons = [
        str(((r.get("decision") or {}).get("action") or {}).get("reason") or "")
        for r in trace_rows
    ]
    frontiers = [
        (r.get("decision") or {}).get("frontier") or []
        for r in trace_rows
        if (r.get("decision") or {}).get("frontier")
    ]
    if any("jev(raw)" in a for a in act_reasons):
        return "jev(raw)"
    if any(r.startswith("jev ") for r in reasons):
        return "jev(guided)"
    if frontiers and any("pred_tp_eps" in f[0] for f in frontiers if f):
        return "pareto(phys)"
    if frontiers:
        return "pareto"
    return "constrained"


def _extract_per_event_sla(ms: dict[str, Any], threshold_ms: float | None = None) -> float | None:
    """Compute exact per-event latency SLA attainment (%) from the e2e CDF."""
    spec = (ms.get("intents") or {}).get("spec") or {}
    thr = threshold_ms
    if thr is None:
        raw_thr = (spec.get("latency") or {}).get("p99_ms")
        thr = float(raw_thr) if raw_thr is not None else 100.0
    cx = ms.get("cdf_x") or []
    cy = ms.get("cdf_y") or []
    if not cx or not cy or len(cx) != len(cy):
        return None
    # Normalize CDF y-axis (0..1 or 0..100).
    scale = 100.0 if max(float(y) for y in cy) <= 1.0001 else 1.0
    if thr < float(cx[0]):
        return 0.0
    if thr >= float(cx[-1]):
        return float(cy[-1]) * scale
    for i in range(1, len(cx)):
        x0, x1 = float(cx[i - 1]), float(cx[i])
        if x0 <= thr <= x1:
            y0, y1 = float(cy[i - 1]) * scale, float(cy[i]) * scale
            if x1 <= x0:
                return y1
            return y0 + (y1 - y0) * ((thr - x0) / (x1 - x0))
    return None


def _extract_switch_ms(run_dir: Path) -> tuple[float | None, float | None]:
    """Extract median morph control-plane `switch_ms` and fluid `cutover_ms` from master.jsonl."""
    jl = run_dir / "master.jsonl"
    if not jl.is_file():
        return None, None
    switches: list[float] = []
    cutovers: list[float] = []
    try:
        with jl.open("r", encoding="utf-8", errors="ignore") as f:
            for line in f:
                if "switch_ms" not in line and "cutover_ms" not in line:
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                fields = rec.get("fields") if isinstance(rec.get("fields"), dict) else rec
                if "switch_ms" in fields:
                    try:
                        switches.append(float(fields["switch_ms"]))
                    except (TypeError, ValueError):
                        pass
                if "cutover_ms" in fields:
                    try:
                        cutovers.append(float(fields["cutover_ms"]))
                    except (TypeError, ValueError):
                        pass
    except OSError:
        return None, None
    sw = _quantile(switches, 0.50) if switches else None
    cu = _quantile(cutovers, 0.50) if cutovers else None
    return sw, cu


def _check_counts_exact(ms: dict[str, Any], run_dir: Path | None = None) -> bool | None:
    if run_dir is not None:
        log_path = run_dir / "run.log"
        if log_path.is_file():
            try:
                txt = log_path.read_text(encoding="utf-8", errors="ignore")
                if "[oracle-sink] FAIL:" in txt:
                    return False
            except OSError:
                pass
    counters = ms.get("counters") or {}
    per_stage = counters.get("per_stage_count")
    e2e_count = ms.get("e2e_count")
    if not isinstance(per_stage, dict) or not e2e_count:
        return None
    nonzero = [int(v) for v in per_stage.values() if int(v) > 0]
    if not nonzero:
        return False
    return all(v == int(e2e_count) for v in nonzero)


def _extract_intents_sla(ms: dict[str, Any], trace_rows: list[dict[str, Any]]) -> tuple[float | None, float | None, float | None]:
    hist = (ms.get("intents") or {}).get("history") or []
    if hist:
        def pct(key: str) -> float | None:
            readings = [
                (h.get(key) or {}).get("status")
                for h in hist
                if isinstance(h.get(key), dict) and (h.get(key) or {}).get("status") in ("met", "violated")
            ]
            if not readings:
                return None
            return 100.0 * sum(1 for s in readings if s == "met") / len(readings)

        return pct("latency"), pct("throughput"), pct("cores")

    # Fallback to mmo_trace.jsonl slacks if master_summary intents history absent.
    def pct_trace(slack_key: str) -> float | None:
        vals = [
            float((r["snapshot"].get("objectives") or {})[slack_key])
            for r in trace_rows
            if (r.get("snapshot", {}).get("objectives") or {}).get(slack_key) is not None
        ]
        if not vals:
            return None
        return 100.0 * sum(1 for v in vals if v >= 0.0) / len(vals)

    return pct_trace("latency_slack"), pct_trace("throughput_slack"), pct_trace("cores_slack")


def extract_run_metrics(
    run_dir: Path,
    arm_override: str | None = None,
    sla_ms_override: float | None = None,
) -> dict[str, Any]:
    ms_path = run_dir / "master_summary.json"
    tr_path = run_dir / "mmo_trace.jsonl"

    ms: dict[str, Any] = json.loads(ms_path.read_text(encoding="utf-8")) if ms_path.is_file() else {}
    trace_rows: list[dict[str, Any]] = (
        [json.loads(l) for l in tr_path.read_text(encoding="utf-8").splitlines() if l.strip()]
        if tr_path.is_file()
        else []
    )
    if not ms and not trace_rows:
        raise FileNotFoundError(f"neither master_summary.json nor mmo_trace.jsonl found in {run_dir}")

    arm = arm_override or _infer_arm_name(run_dir, trace_rows, ms)
    outcome = (ms.get("lifecycle") or {}).get("outcome") or ("unknown" if not ms else "missing")
    counts_exact = _check_counts_exact(ms, run_dir)

    # Authoritative duration, throughput, and e2e latency from master_summary.json.
    duration_s = ms.get("duration")
    if duration_s is None and trace_rows:
        duration_s = trace_rows[-1]["snapshot"].get("t_s")

    tp_block = ms.get("throughput") or {}
    sustained_eps = tp_block.get("sustained_eps")
    trimmed_eps = tp_block.get("sustained_eps_warmup_trimmed")
    if sustained_eps is None and trace_rows:
        tps = [
            float(r["snapshot"]["objectives"]["throughput_eps"])
            for r in trace_rows
            if r["snapshot"]["objectives"].get("throughput_eps") is not None
        ]
        sustained_eps = sum(tps) / len(tps) if tps else None

    e2e_p50_ms = ms.get("p50")
    e2e_p99_ms = ms.get("p99")
    e2e_mean_ms = ms.get("mean")
    if e2e_p99_ms is None and trace_rows:
        p99s = [
            float(r["snapshot"]["objectives"]["latency_p99_ms"])
            for r in trace_rows
            if r["snapshot"]["objectives"].get("latency_p99_ms") is not None
        ]
        if p99s:
            e2e_p99_ms = _quantile(p99s, 0.50)

    # Resource utilization: prefer master_summary cpu_pct_samples (full run), else trace cores.
    res = ms.get("resources") or {}
    env = ms.get("environment") or {}
    cpu_samples = res.get("cpu_pct_samples") or []
    logical_cpus = env.get("cpu_cores_logical")
    cores_avg: float | None = None
    if cpu_samples and logical_cpus:
        vals = [
            float(s[1] if isinstance(s, list) else s.get("cpu_pct", s))
            for s in cpu_samples
            if isinstance(s, (int, float, list, dict))
        ]
        if vals:
            cores_avg = (sum(vals) / len(vals)) / 100.0 * float(logical_cpus)
    if cores_avg is None and trace_rows:
        cs = [
            float(r["snapshot"]["objectives"]["cores_used"])
            for r in trace_rows
            if r["snapshot"]["objectives"].get("cores_used") is not None
        ]
        cores_avg = sum(cs) / len(cs) if cs else None

    rss_peak_mb = res.get("rss_mb_sampled_peak")
    core_us_per_ev = (
        (cores_avg * 1e6) / float(sustained_eps)
        if (cores_avg is not None and sustained_eps and float(sustained_eps) > 0.0)
        else None
    )

    pool_avg: float | None = None
    if trace_rows:
        pools = [
            float(r["snapshot"]["objectives"]["instances_live"])
            for r in trace_rows
            if r["snapshot"]["objectives"].get("instances_live") is not None
        ]
        if pools:
            pool_avg = sum(pools) / len(pools)

    lat_sla_pct, tp_sla_pct, cores_sla_pct = _extract_intents_sla(ms, trace_rows)
    ev_sla_pct = _extract_per_event_sla(ms, sla_ms_override)
    switch_med_ms, cutover_med_ms = _extract_switch_ms(run_dir)
    e2e_max_ms = ms.get("max")

    # Committed action counts (prefer master_summary.actions for authoritative commits).
    n_scale = n_fuse = n_split = 0
    ms_actions = ms.get("actions") or []
    if ms_actions:
        for a in ms_actions:
            if a.get("status") != "committed":
                continue
            txt = str(a.get("action") or "")
            if txt.startswith("set-scaling"):
                n_scale += 1
            elif txt.startswith("fuse"):
                n_fuse += 1
            elif txt.startswith("split"):
                n_split += 1
    elif trace_rows:
        for r in trace_rows:
            a = (r.get("decision") or {}).get("action")
            out = r.get("outcome") or {}
            if a and out.get("status") == "committed":
                if a["verb"] == "set-scaling":
                    n_scale += 1
                elif a["verb"] == "fuse":
                    n_fuse += 1
                elif a["verb"] == "split":
                    n_split += 1

    # Decision-plane latency & API call counts (for Jev / LLM arms).
    api_calls = 0
    dec_lats: list[float] = []
    for r in trace_rows:
        dec = r.get("decision") or {}
        reason_txt = str(dec.get("reason") or "")
        act = dec.get("action")
        pred = (act or {}).get("predicted") or {}
        if "jev_latency_ms" in pred:
            api_calls += 1
            dec_lats.append(float(pred["jev_latency_ms"]))
        elif reason_txt.startswith("jev ") and "skipped" not in reason_txt:
            fr = dec.get("frontier") or []
            if fr and "stability" in fr[0]:
                api_calls += 1
                dec_lats.append(float(fr[0]["stability"]))

    return {
        "run_id": run_dir.name,
        "arm": arm,
        "outcome": outcome,
        "counts_exact": counts_exact,
        "duration_s": float(duration_s) if duration_s is not None else None,
        "e2e_p50_ms": float(e2e_p50_ms) if e2e_p50_ms is not None else None,
        "e2e_p99_ms": float(e2e_p99_ms) if e2e_p99_ms is not None else None,
        "e2e_max_ms": float(e2e_max_ms) if e2e_max_ms is not None else None,
        "e2e_mean_ms": float(e2e_mean_ms) if e2e_mean_ms is not None else None,
        "sustained_eps": float(sustained_eps) if sustained_eps is not None else None,
        "trimmed_eps": float(trimmed_eps) if trimmed_eps is not None else None,
        "ev_sla_pct": ev_sla_pct,
        "lat_sla_pct": lat_sla_pct,
        "tp_sla_pct": tp_sla_pct,
        "cores_sla_pct": cores_sla_pct,
        "cores_avg": cores_avg,
        "core_us_per_ev": core_us_per_ev,
        "pool_avg": pool_avg,
        "rss_peak_mb": float(rss_peak_mb) if rss_peak_mb is not None else None,
        "n_scale": float(n_scale),
        "n_fuse": float(n_fuse),
        "n_split": float(n_split),
        "n_morphs": float(n_fuse + n_split),
        "switch_med_ms": switch_med_ms,
        "cutover_med_ms": cutover_med_ms,
        "api_calls": float(api_calls),
        "dec_lat_med_ms": _quantile(dec_lats, 0.50) if dec_lats else None,
    }


def aggregate_by_arm(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    by_arm: dict[str, list[dict[str, Any]]] = defaultdict(list)
    order: list[str] = []
    for r in rows:
        arm = str(r["arm"])
        if arm not in by_arm:
            order.append(arm)
        by_arm[arm].append(r)

    numeric_keys = (
        "duration_s",
        "e2e_p50_ms",
        "e2e_p99_ms",
        "e2e_max_ms",
        "sustained_eps",
        "ev_sla_pct",
        "lat_sla_pct",
        "cores_avg",
        "core_us_per_ev",
        "pool_avg",
        "rss_peak_mb",
        "n_scale",
        "n_morphs",
        "switch_med_ms",
        "cutover_med_ms",
        "api_calls",
        "dec_lat_med_ms",
    )

    summary: list[dict[str, Any]] = []
    for arm in order:
        grp = by_arm[arm]
        n = len(grp)
        ok_count = sum(1 for r in grp if r["outcome"] == "finished" and r["counts_exact"] is not False)
        entry: dict[str, Any] = {
            "arm": arm,
            "n": n,
            "exact": f"{ok_count}/{n}",
            "runs": [r["run_id"] for r in grp],
        }
        for k in numeric_keys:
            med, iqr = _median_iqr([r[k] for r in grp])
            entry[k] = med
            entry[f"{k}_iqr"] = iqr
        summary.append(entry)
    return summary


COLUMNS = [
    ("arm", "Arm", None),
    ("n", "n", "int"),
    ("exact", "Exact", None),
    ("duration_s", "Dur (s)", "1f"),
    ("e2e_p50_ms", "e2e p50 (ms)", "1f"),
    ("e2e_p99_ms", "e2e p99 (ms)", "1f"),
    ("ev_sla_pct", "Ev SLA (%)", "1f"),
    ("lat_sla_pct", "Win SLA (%)", "1f"),
    ("sustained_eps", "Sust. ev/s", "0f"),
    ("cores_avg", "Cores", "2f"),
    ("core_us_per_ev", "us/ev", "0f"),
    ("n_scale", "Scale", "0f"),
    ("n_morphs", "Morphs", "0f"),
    ("switch_med_ms", "Sw (ms)", "1f"),
    ("cutover_med_ms", "Cut (ms)", "1f"),
    ("api_calls", "Calls", "0f"),
]


def _fmt_cell(row: dict[str, Any], key: str, fmt: str | None, latex: bool = False) -> str:
    val = row.get(key)
    if val is None:
        return "--" if latex else "-"
    if fmt is None:
        return str(val)
    if fmt == "int":
        return str(int(val))
    iqr = row.get(f"{key}_iqr")
    s_med = f"{float(val):.{fmt}}"
    if iqr is not None and row.get("n", 1) > 1:
        s_iqr = f"{float(iqr):.{fmt}}"
        return f"{s_med} [{s_iqr}]"
    return s_med


def render_markdown(summary: list[dict[str, Any]]) -> str:
    headers = [title for _, title, _ in COLUMNS]
    rows = [[_fmt_cell(r, k, f) for k, _, f in COLUMNS] for r in summary]
    widths = [max(3, len(headers[i]), *(len(row[i]) for row in rows)) for i in range(len(headers))]
    aligns = ["-" * widths[0]] + ["-" * (widths[i] - 1) + ":" for i in range(1, len(widths))]
    lines = [
        "| " + " | ".join(headers[i].ljust(widths[i]) for i in range(len(headers))) + " |",
        "| " + " | ".join(aligns) + " |",
    ]
    for row in rows:
        cells = [row[0].ljust(widths[0])] + [row[i].rjust(widths[i]) for i in range(1, len(row))]
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


def render_latex(summary: list[dict[str, Any]], caption: str, label: str) -> str:
    def esc(s: str) -> str:
        return s.replace("_", "\\_").replace("%", "\\%")

    cols = "l" + "r" * (len(COLUMNS) - 1)
    headers = " & ".join(esc(title) for _, title, _ in COLUMNS) + r" \\"
    lines = [
        r"\begin{table*}[t]",
        r"\centering",
        r"\small",
        f"\\begin{{tabular}}{{{cols}}}",
        r"\toprule",
        headers,
        r"\midrule",
    ]
    for r in summary:
        cells = " & ".join(esc(_fmt_cell(r, k, f, latex=True)) for k, _, f in COLUMNS)
        lines.append(f"{cells} \\\\")
    lines += [
        r"\bottomrule",
        r"\end{tabular}",
        f"\\caption{{{esc(caption)}}}",
        f"\\label{{{label}}}",
        r"\end{table*}",
    ]
    return "\n".join(lines)


def render_csv(summary: list[dict[str, Any]]) -> str:
    buf = io.StringIO()
    keys = [k for k, _, _ in COLUMNS] + [f"{k}_iqr" for k, _, f in COLUMNS if f not in (None, "int")]
    w = csv.DictWriter(buf, fieldnames=keys, extrasaction="ignore")
    w.writeheader()
    for r in summary:
        w.writerow(r)
    return buf.getvalue().rstrip()


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="epico-mmo-compare",
        description="Aggregate Epico MMO runs (master_summary.json + mmo_trace.jsonl) into Markdown/LaTeX/CSV/JSON tables.",
    )
    p.add_argument("runs", nargs="*", help="Run directories (e.g. logs/run_*) or trace files.")
    p.add_argument(
        "--group",
        action="append",
        default=[],
        help="Named multi-rep group: `label=dir1,dir2,...` (repeatable).",
    )
    p.add_argument("--campaign", default=None, help="Load arm/run groups from a campaign_manifest.json or campaign directory.")
    p.add_argument("--sla-ms", type=float, default=None, help="Override latency SLA threshold (ms) for Per-Event SLA (defaults to intents.spec.latency.p99_ms or 100 ms).")
    p.add_argument("--latest", type=int, default=0, help="Include the latest N run_* directories under logs/.")
    p.add_argument("--format", choices=("markdown", "latex", "csv", "json"), default="markdown", help="Output table format.")
    p.add_argument("--per-run", action="store_true", help="Show one row per run instead of aggregating by arm.")
    p.add_argument("--caption", default="Runtime multi-metric optimization comparison (median [IQR]).", help="LaTeX caption.")
    p.add_argument("--label", default="tab:mmo-comparison", help="LaTeX table label.")
    return p.parse_args()


def main() -> int:
    args = parse_args()
    items: list[tuple[str | None, Path]] = []

    for g in args.group:
        if "=" not in g:
            print(f"error: --group must be `label=path1,path2`: got {g}", file=sys.stderr)
            return 2
        lbl, raw_paths = g.split("=", 1)
        for rp in raw_paths.split(","):
            rp = rp.strip()
            if rp:
                items.append((lbl.strip(), _resolve_run_dir(rp)))

    if args.campaign:
        cp = Path(args.campaign)
        mf = cp / "campaign_manifest.json" if cp.is_dir() else cp
        manifest = json.loads(mf.read_text(encoding="utf-8"))
        for entry in manifest.get("runs") or []:
            rpath = Path(entry["run_dir"])
            if not rpath.is_absolute():
                rpath = mf.parent / rpath
            items.append((entry.get("arm"), rpath))

    for r in args.runs:
        items.append((None, _resolve_run_dir(r)))

    if args.latest > 0:
        logs_dir = Path("logs")
        if logs_dir.is_dir():
            latest_dirs = sorted(
                (p for p in logs_dir.iterdir() if p.is_dir() and p.name.startswith("run_")),
                key=lambda p: p.name,
                reverse=True,
            )[: args.latest]
            for d in reversed(latest_dirs):
                items.append((None, d))

    if not items:
        print("error: specify run directories, --group, or --latest N", file=sys.stderr)
        return 2

    rows: list[dict[str, Any]] = []
    for arm_override, rdir in items:
        try:
            m = extract_run_metrics(rdir, arm_override=arm_override, sla_ms_override=args.sla_ms)
            if args.per_run:
                m["arm"] = f"{m['arm']} ({m['run_id']})"
            rows.append(m)
        except Exception as exc:
            print(f"warning: skipping {rdir}: {exc}", file=sys.stderr)

    if not rows:
        print("error: no readable runs found", file=sys.stderr)
        return 1

    summary = aggregate_by_arm(rows)

    if args.format == "json":
        print(json.dumps({"summary": summary, "runs": rows}, indent=2))
    elif args.format == "csv":
        print(render_csv(summary))
    elif args.format == "latex":
        print(render_latex(summary, args.caption, args.label))
    else:
        print(render_markdown(summary))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
