#!/usr/bin/env python3
"""Interleaved multi-repetition evaluation campaign runner for Epico MMO.

Runs reproducible, interleaved A/B and multi-arm campaigns on Epico pipelines
(e.g. `examples/stateful-feasibility`), automatically managing:
  - One-time AOT build (`epico build --aot`)
  - Short `/tmp` Unix-socket staging (immune to Linux `SUN_LEN` 108-byte limit)
  - Interleaved repetitions (`rep = 0..N-1`) with optional per-rep shuffling
  - Live `mmo.runner --apply` attachment and clean teardown
  - Static baseline initial fusions (`static-ash_elm`, `static-maple_ash`)
  - Direct STW vs Zero-STW Fluid Cutover ablations (`EPICO_FLUID_CUTOVER=0/1`)
  - Publication-ready outputs: `campaign_manifest.json`, `table.{md,tex,csv}`,
    `results.json`, and vector PDF + 300-DPI PNG figures.

Example (full N=5 paper campaign):
  python3 epico-optimizer/mmo/campaign.py \
    --preset stateful-feasibility --reps 5 --shuffle \
    --arms static-unfused,static-ash_elm,static-maple_ash,constrained,pareto,pareto-stw

Example (surgical 4-morph STW vs Fluid A/B):
  python3 epico-optimizer/mmo/campaign.py --preset morph-ab --reps 5 --shuffle
"""

from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import signal
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

# Allow running both as `python3 -m mmo.campaign` and `python3 epico-optimizer/mmo/campaign.py`.
_PKG_ROOT = Path(__file__).resolve().parent.parent
if str(_PKG_ROOT) not in sys.path:
    sys.path.insert(0, str(_PKG_ROOT))

from mmo.compare import (  # noqa: E402
    aggregate_by_arm,
    extract_run_metrics,
    render_csv,
    render_latex,
    render_markdown,
)
from mmo.plot_feasibility import _load_series, plot_runs  # noqa: E402


REPO_ROOT = Path(__file__).resolve().parents[2]
EPICO_BIN = REPO_ROOT / "target" / "release" / "epico"
AGENT_BIN = REPO_ROOT / "target" / "epico" / "agent" / "target" / "release" / "epico-agent"
RUNTIME_YAML = REPO_ROOT / "target" / "epico" / "runtime.yaml"


def _wait_for_socket(stage_dir: Path, timeout_s: float = 20.0) -> Path | None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        for sock in stage_dir.glob("run_*/control.sock"):
            if sock.exists():
                return sock.parent
        time.sleep(0.05)
    return None


def _submit_ctl(run_dir: Path, *ctl_args: str) -> subprocess.CompletedProcess[str]:
    cmd = [str(EPICO_BIN), "ctl", "--run-dir", str(run_dir), *ctl_args]
    return subprocess.run(cmd, capture_output=True, text=True, check=False)


def _terminate_proc(proc: subprocess.Popen[Any] | None, grace_s: float = 5.0) -> None:
    if proc is None or proc.poll() is not None:
        return
    try:
        proc.send_signal(signal.SIGTERM)
        proc.wait(timeout=grace_s)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
    except OSError:
        pass


def _arm_config(arm: str, preset: str) -> dict[str, Any]:
    """Resolve runtime env vars, initial morphs, and MMO runner flags for an arm."""
    if preset == "morph-ab":
        if arm == "stw":
            return {"env": {"EPICO_FLUID_CUTOVER": "0"}, "scripted_morphs": True, "mmo": None}
        if arm == "fluid":
            return {"env": {"EPICO_FLUID_CUTOVER": "1"}, "scripted_morphs": True, "mmo": None}
        raise ValueError(f"unknown morph-ab arm: {arm!r} (expected 'stw' or 'fluid')")

    # `stateful-feasibility` arms
    if arm == "static-unfused":
        return {"env": {"EPICO_FLUID_CUTOVER": "1"}, "init_fuse": None, "mmo": None}
    if arm == "static-ash_elm":
        return {"env": {"EPICO_FLUID_CUTOVER": "1"}, "init_fuse": ("ash", "elm"), "mmo": None}
    if arm == "static-maple_ash":
        return {"env": {"EPICO_FLUID_CUTOVER": "1"}, "init_fuse": ("maple", "ash"), "mmo": None}
    if arm == "constrained":
        return {
            "env": {"EPICO_FLUID_CUTOVER": "1"},
            "init_fuse": None,
            "mmo": ["--strategy", "constrained", "--regime", "balanced", "--apply"],
        }
    if arm == "pareto":
        return {
            "env": {"EPICO_FLUID_CUTOVER": "1"},
            "init_fuse": None,
            "mmo": ["--strategy", "pareto", "--regime", "balanced", "--apply"],
        }
    if arm == "pareto-stw":
        return {
            "env": {"EPICO_FLUID_CUTOVER": "0"},
            "init_fuse": None,
            "mmo": ["--strategy", "pareto", "--regime", "balanced", "--apply"],
        }
    if arm == "jev":
        return {
            "env": {"EPICO_FLUID_CUTOVER": "1"},
            "init_fuse": None,
            "mmo": ["--strategy", "jev", "--regime", "balanced", "--apply"],
        }
    if arm == "jev-raw":
        return {
            "env": {"EPICO_FLUID_CUTOVER": "1"},
            "init_fuse": None,
            "mmo": ["--strategy", "jev", "--raw", "--regime", "balanced", "--apply"],
        }
    raise ValueError(f"unknown stateful-feasibility arm: {arm!r}")


def _run_single(
    *,
    preset: str,
    arm: str,
    rep: int,
    dest_dir: Path,
    base_env: dict[str, str],
    interval_s: float,
    morph_ab_rate: int,
) -> dict[str, Any]:
    cfg = _arm_config(arm, preset)
    stage_root = Path(f"/tmp/epico_camp_{os.getpid()}")
    shutil.rmtree(stage_root, ignore_errors=True)
    stage_root.mkdir(parents=True, exist_ok=True)

    env = os.environ.copy()
    env.update(base_env)
    env.update(cfg["env"])
    if preset == "morph-ab":
        env["EPICO_PHASE1_S"] = "16"
        env["EPICO_PHASE2_S"] = "0"
        env["EPICO_PHASE3_S"] = "0"
        env["EPICO_RATE1"] = str(morph_ab_rate)

    run_log_path = stage_root / "run.log"
    mmo_log_path = stage_root / "mmo.log"
    t0 = time.monotonic()
    mmo_proc: subprocess.Popen[Any] | None = None

    with run_log_path.open("w", encoding="utf-8") as run_log:
        agent_proc = subprocess.Popen(
            [str(AGENT_BIN), str(RUNTIME_YAML), "--log-dir", str(stage_root)],
            stdout=run_log,
            stderr=subprocess.STDOUT,
            env=env,
        )
        sock_dir = _wait_for_socket(stage_root, timeout_s=25.0)
        if sock_dir is None:
            _terminate_proc(agent_proc)
            raise RuntimeError(f"control.sock did not appear for rep={rep} arm={arm}")

        # 1. Scripted 4-morph sequence for `morph-ab` preset.
        if cfg.get("scripted_morphs"):
            time.sleep(3.0)
            _submit_ctl(sock_dir, "submit", "fuse", "--expect-gen", "0", "ash", "elm")
            time.sleep(3.0)
            _submit_ctl(sock_dir, "submit", "split", "--expect-gen", "1", "ash_elm")
            time.sleep(3.0)
            _submit_ctl(sock_dir, "submit", "fuse", "--expect-gen", "2", "maple", "ash")
            time.sleep(3.0)
            _submit_ctl(sock_dir, "submit", "split", "--expect-gen", "3", "maple_ash")

        # 2. Static fused baselines: apply one initial fuse right after startup.
        if cfg.get("init_fuse"):
            a, b = cfg["init_fuse"]
            time.sleep(0.5)
            _submit_ctl(sock_dir, "submit", "fuse", "--expect-gen", "0", a, b)

        # 3. Live MMO optimizer arms.
        if cfg.get("mmo"):
            mmo_env = os.environ.copy()
            mmo_env["PYTHONPATH"] = str(_PKG_ROOT) + (
                ":" + mmo_env["PYTHONPATH"] if mmo_env.get("PYTHONPATH") else ""
            )
            mmo_cmd = [
                sys.executable,
                "-m",
                "mmo.runner",
                "--run-dir",
                str(sock_dir),
                "--interval",
                f"{interval_s}",
                "--record-auto",
                *cfg["mmo"],
            ]
            mmo_f = mmo_log_path.open("w", encoding="utf-8")
            mmo_proc = subprocess.Popen(
                mmo_cmd,
                stdout=mmo_f,
                stderr=subprocess.STDOUT,
                env=mmo_env,
            )
        else:
            mmo_f = None

        exit_code = agent_proc.wait()
        _terminate_proc(mmo_proc)
        if mmo_f is not None:
            mmo_f.close()

    wall_s = round(time.monotonic() - t0, 2)

    # Move completed run artifacts into `dest_dir`.
    if dest_dir.exists():
        shutil.rmtree(dest_dir)
    shutil.move(str(sock_dir), str(dest_dir))
    shutil.copy2(run_log_path, dest_dir / "run.log")
    if mmo_log_path.is_file():
        shutil.copy2(mmo_log_path, dest_dir / "mmo.log")
    shutil.rmtree(stage_root, ignore_errors=True)

    run_log_text = (dest_dir / "run.log").read_text(encoding="utf-8", errors="ignore")
    oracle_pass = "[oracle-sink] BIT-EXACT PASS:" in run_log_text and "[oracle-sink] FAIL:" not in run_log_text

    return {
        "rep": rep,
        "arm": arm,
        "run_dir": str(dest_dir),
        "exit_code": exit_code,
        "oracle_pass": oracle_pass,
        "wall_s": wall_s,
    }


def _select_median_runs(manifest_runs: list[dict[str, Any]], sla_ms: float | None) -> list[tuple[str, Path]]:
    """Pick the median-p99 representative run per arm for clean figure plotting."""
    by_arm: dict[str, list[tuple[float, Path]]] = {}
    order: list[str] = []
    for entry in manifest_runs:
        arm = entry["arm"]
        if arm not in by_arm:
            by_arm[arm] = []
            order.append(arm)
        rdir = Path(entry["run_dir"])
        try:
            m = extract_run_metrics(rdir, arm_override=arm, sla_ms_override=sla_ms)
            p99 = m.get("e2e_p99_ms")
            by_arm[arm].append((float(p99) if p99 is not None else float("inf"), rdir))
        except Exception:
            continue

    picked: list[tuple[str, Path]] = []
    for arm in order:
        cands = sorted(by_arm[arm], key=lambda item: item[0])
        if cands:
            picked.append((arm, cands[len(cands) // 2][1]))
    return picked


def _plot_arm_label(arm: str) -> str:
    mapping = {
        "static-unfused": "static-unfused",
        "static-ash_elm": "static-ash_elm",
        "static-maple_ash": "static-maple_ash",
        "constrained": "mmo-constrained",
        "pareto": "mmo-pareto",
        "pareto-stw": "mmo-pareto-stw",
        "jev": "mmo-jev",
        "jev-raw": "mmo-jev(raw)",
    }
    return mapping.get(arm, arm)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="epico-mmo-campaign",
        description="Interleaved multi-rep paper evaluation runner for Epico MMO.",
    )
    p.add_argument(
        "--preset",
        choices=("stateful-feasibility", "morph-ab"),
        default="stateful-feasibility",
        help="Workload preset to execute.",
    )
    p.add_argument(
        "--arms",
        default=None,
        help="Comma-separated arms to run (defaults depend on --preset).",
    )
    p.add_argument("--reps", type=int, default=3, help="Number of interleaved repetitions per arm (default: 3).")
    p.add_argument("--shuffle", action="store_true", help="Randomize arm order inside each repetition.")
    p.add_argument("--seed", type=int, default=42, help="RNG seed for --shuffle (default: 42).")
    p.add_argument("--interval", type=float, default=2.0, help="MMO control loop interval in seconds (default: 2.0).")
    p.add_argument("--cooldown-s", type=float, default=1.5, help="Pause between runs in seconds (default: 1.5).")
    p.add_argument("--no-build", action="store_true", help="Skip `epico build --aot` before starting.")
    p.add_argument("--phase1-s", type=float, default=50.0, help="Phase 1 duration in seconds (default: 50).")
    p.add_argument("--phase2-s", type=float, default=50.0, help="Phase 2 duration in seconds (default: 50).")
    p.add_argument("--phase3-s", type=float, default=30.0, help="Phase 3 duration in seconds (default: 30).")
    p.add_argument("--rate1", type=int, default=42000, help="Phase 1 target rate ev/s (default: 42000).")
    p.add_argument("--rate2", type=int, default=13500, help="Phase 2 target rate ev/s (default: 13500).")
    p.add_argument("--rate3", type=int, default=9000, help="Phase 3 target rate ev/s (default: 9000).")
    p.add_argument("--sensors", type=int, default=128, help="Distinct sensor keys (default: 128).")
    p.add_argument("--morph-ab-rate", type=int, default=22000, help="Steady rate for morph-ab preset (default: 22000).")
    p.add_argument("--sla-ms", type=float, default=None, help="Override latency SLA threshold (ms) for Per-Event SLA.")
    p.add_argument("--out-dir", default=None, help="Output directory for campaign artifacts.")
    return p.parse_args()


def main() -> int:
    args = parse_args()
    if args.arms:
        arms = [a.strip() for a in args.arms.split(",") if a.strip()]
    elif args.preset == "morph-ab":
        arms = ["stw", "fluid"]
    else:
        arms = ["static-unfused", "static-ash_elm", "static-maple_ash", "constrained", "pareto", "pareto-stw"]

    # Validate all arm names upfront before spending time building or running.
    for arm in arms:
        _arm_config(arm, args.preset)

    pipeline_dir = REPO_ROOT / "examples" / "stateful-feasibility"
    if not args.no_build:
        print(f"==> Building AOT artifacts in {pipeline_dir} ...", flush=True)
        subprocess.run([str(EPICO_BIN), "build", "--aot"], cwd=str(pipeline_dir), check=True)

    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_dir = Path(args.out_dir) if args.out_dir else (REPO_ROOT / "epico-optimizer" / "mmo" / "campaigns" / f"{args.preset}_{ts}")
    out_dir.mkdir(parents=True, exist_ok=True)
    runs_root = out_dir / "runs"
    runs_root.mkdir(parents=True, exist_ok=True)

    base_env = {
        "EPICO_PHASE1_S": str(args.phase1_s),
        "EPICO_PHASE2_S": str(args.phase2_s),
        "EPICO_PHASE3_S": str(args.phase3_s),
        "EPICO_RATE1": str(args.rate1),
        "EPICO_RATE2": str(args.rate2),
        "EPICO_RATE3": str(args.rate3),
        "EPICO_SENSORS": str(args.sensors),
    }

    rng = random.Random(args.seed)
    manifest: dict[str, Any] = {
        "preset": args.preset,
        "created_at": datetime.now().isoformat(),
        "arms": arms,
        "reps": args.reps,
        "shuffle": args.shuffle,
        "seed": args.seed,
        "interval_s": args.interval,
        "workload": base_env if args.preset == "stateful-feasibility" else {"morph_ab_rate": args.morph_ab_rate},
        "runs": [],
    }

    total_runs = args.reps * len(arms)
    done = 0
    for rep in range(args.reps):
        rep_arms = list(arms)
        if args.shuffle:
            rng.shuffle(rep_arms)
        for arm in rep_arms:
            done += 1
            dest = runs_root / f"rep{rep}_{arm}"
            print(f"[{done}/{total_runs}] rep={rep} arm={arm} ...", flush=True)
            rec = _run_single(
                preset=args.preset,
                arm=arm,
                rep=rep,
                dest_dir=dest,
                base_env=base_env,
                interval_s=args.interval,
                morph_ab_rate=args.morph_ab_rate,
            )
            manifest["runs"].append(rec)
            # Persist manifest incrementally so interrupted campaigns remain analyzable.
            (out_dir / "campaign_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
            print(
                f"    done in {rec['wall_s']:.1f}s  exit={rec['exit_code']}  oracle={'PASS' if rec['oracle_pass'] else 'FAIL'}",
                flush=True,
            )
            if done < total_runs and args.cooldown_s > 0:
                time.sleep(args.cooldown_s)

    # Aggregate into Markdown, LaTeX, CSV, JSON.
    rows = [
        extract_run_metrics(Path(r["run_dir"]), arm_override=r["arm"], sla_ms_override=args.sla_ms)
        for r in manifest["runs"]
    ]
    summary = aggregate_by_arm(rows)
    md = render_markdown(summary)
    tex = render_latex(
        summary,
        caption=f"Epico {args.preset} comparison across N={args.reps} interleaved reps (median [IQR]).",
        label=f"tab:{args.preset.replace('-', '_')}",
    )
    csv_txt = render_csv(summary)

    (out_dir / "table.md").write_text(md + "\n", encoding="utf-8")
    (out_dir / "table.tex").write_text(tex + "\n", encoding="utf-8")
    (out_dir / "table.csv").write_text(csv_txt + "\n", encoding="utf-8")
    (out_dir / "results.json").write_text(json.dumps({"summary": summary, "runs": rows}, indent=2), encoding="utf-8")

    # Render publication figures for `stateful-feasibility` using each arm's median-p99 rep.
    if args.preset == "stateful-feasibility":
        picked = _select_median_runs(manifest["runs"], args.sla_ms)
        series = [_load_series(rdir, label_override=_plot_arm_label(arm)) for arm, rdir in picked]
        if series:
            p1, p2, p3 = args.phase1_s, args.phase2_s, args.phase3_s
            total_s = p1 + p2 + p3
            phases = (p1, p1 + p2, total_s)
            plot_runs(
                series,
                out_dir / "fig_feasibility",
                bottom="throughput",
                x_max=total_s + 2.0,
                phase_bounds=phases,
                phase_rates=(args.rate1, args.rate2, args.rate3),
            )
            plot_runs(
                series,
                out_dir / "fig_cores",
                bottom="cores",
                x_max=total_s + 2.0,
                phase_bounds=phases,
                phase_rates=(args.rate1, args.rate2, args.rate3),
            )

    print("\n" + md)
    print(f"\n==> Campaign artifacts written to {out_dir}")
    all_ok = all(r["exit_code"] == 0 and r["oracle_pass"] for r in manifest["runs"])
    return 0 if all_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
