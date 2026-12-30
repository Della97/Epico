#!/usr/bin/env python3
"""Minimal detached optimizer that polls `epico ctl state --view topology`
and dynamically loads entity modules (jev.py, gemini.py, rule.py).

By default it only prints suggestions and latency. Pass --apply to submit
primary fuse/split actions via `epico ctl submit`.
"""

from __future__ import annotations

import argparse
import importlib
import json
import subprocess
import sys
import time
from collections import deque
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from common import (  # noqa: E402
    EntityResult,
    compact_history_entry,
    resolve_policy,
    strip_precomputed,
)

DEFAULT_THRESHOLD = 0.5
ENTITY_NAMES = ("jev", "gemini", "openjev", "rule", "rule_cooldown")


def fetch_topology(run_dir: str | None, window_s: int | None) -> tuple[int, dict[str, Any] | None, str]:
    """Call `epico ctl state --view topology` and return (exit_code, json_or_none, stderr)."""
    cmd = ["epico", "ctl"]
    if run_dir:
        cmd += ["--run-dir", run_dir]
    cmd += ["state", "--view", "topology"]
    if window_s is not None:
        cmd += ["--window-s", str(window_s)]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
    except FileNotFoundError:
        return 1, None, "`epico` binary not found in PATH"
    except subprocess.TimeoutExpired:
        return 1, None, "`epico ctl` timed out"
    if proc.returncode != 0:
        return proc.returncode, None, proc.stderr.strip() or proc.stdout.strip()
    try:
        return 0, json.loads(proc.stdout), ""
    except json.JSONDecodeError as exc:
        return 1, None, f"invalid JSON from epico ctl: {exc}"


def submit_action(
    run_dir: str | None,
    action: str,
    topo: dict[str, Any],
) -> tuple[bool, dict[str, Any]]:
    """Submit a fuse or split action via `epico ctl submit`."""
    gen = topo.get("generation")
    if gen is None:
        return False, {"error": "missing generation"}
    cmd = ["epico", "ctl"]
    if run_dir:
        cmd += ["--run-dir", run_dir]
    if action.startswith("fuse "):
        parts = action[5:].split(" -> ")
        if len(parts) != 2:
            return False, {"error": f"bad fuse action: {action}"}
        cmd += ["submit", "fuse", parts[0].strip(), parts[1].strip(), "--expect-gen", str(gen)]
    elif action.startswith("split "):
        rest = action[6:].strip()
        if " -> " in rest:
            a, b = rest.split(" -> ", 1)
            fused_name = f"{a.strip()}_{b.strip()}"
        else:
            fused_name = rest
        cmd += ["submit", "split", fused_name, "--expect-gen", str(gen)]
    else:
        return False, {"skipped": True, "reason": f"unsupported action: {action}"}
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
    except Exception as exc:
        return False, {"error": str(exc)}
    raw = (proc.stdout or proc.stderr).strip()
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        data = {"raw": raw, "returncode": proc.returncode}
    return bool(data.get("accepted")) and proc.returncode == 0, data


def print_result(topo: dict[str, Any], res: EntityResult) -> None:
    ts = time.strftime("%H:%M:%S")
    gen = topo.get("generation", "?")
    t_s = topo.get("t_s", 0.0)
    pool = topo.get("pool") or {}
    live = pool.get("live", "?")
    total = pool.get("total", "?")
    print(
        f"[{ts}] gen={gen}  t={t_s:.1f}s  pool={live}/{total}  "
        f"entity={res.entity} ({res.model})  latency={res.latency_ms:.1f} ms"
    )
    if res.judgments:
        j_parts = [f"{k}={v:.2f}" for k, v in res.judgments.items()]
        print("  judgments: " + "  ".join(j_parts))
    if not res.suggestions:
        print("  - hold (no optimizations suggested)")
    else:
        for s in res.suggestions:
            tag = "  [primary]" if s.primary else ""
            print(f"  - {s.action:<32} (p={s.probability:.2f}){tag}")
    sys.stdout.flush()


def is_split_followup(recent_morphs: deque[dict[str, Any]], action: str) -> bool:
    """Return True when `action` completes a two-step switch (`split A_B` -> `fuse`
    on a different pair) rather than reversing or starting a fresh transition."""
    if not recent_morphs or not action.startswith("fuse "):
        return False
    last = recent_morphs[-1]
    if not last.get("ok"):
        return False
    last_action = str(last.get("action") or "")
    if not last_action.startswith("split "):
        return False
    split_name = last_action[6:].strip()
    parts = action[5:].split(" -> ")
    if len(parts) != 2:
        return False
    fuse_name = f"{parts[0].strip()}_{parts[1].strip()}"
    return fuse_name != split_name


def check_judgment_gates(
    judgments: dict[str, float],
    min_sustained: float,
    max_thrash: float,
    min_policy_aligned: float,
    split_followup: bool = False,
) -> str | None:
    """Return a block reason string if judgment gates reject a morph, else None."""
    if not judgments:
        return None
    sustained = judgments.get("is_sustained_shift")
    if sustained is not None and sustained < min_sustained:
        return f"is_sustained_shift={sustained:.2f} < {min_sustained:.2f}"
    if not split_followup:
        thrash = judgments.get("thrash_risk")
        if thrash is not None and thrash > max_thrash:
            return f"thrash_risk={thrash:.2f} > {max_thrash:.2f}"
        aligned = judgments.get("policy_aligned")
        if aligned is not None and aligned < min_policy_aligned:
            return f"policy_aligned={aligned:.2f} < {min_policy_aligned:.2f}"
    return None


def load_entities(names: list[str]) -> dict[str, Any]:
    """Dynamically load only the requested entity modules (`<name>.py`)."""
    loaded: dict[str, Any] = {}
    for name in names:
        loaded[name] = importlib.import_module(name)
    return loaded


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="epico optimizer",
        description="Poll `epico ctl state --view topology` and run selected entity module(s).",
    )
    p.add_argument("--jev", action="store_true", help="Load jev.py (prompts/JEV.md).")
    p.add_argument("--gemini", action="store_true", help="Load gemini.py (prompts/GEMINI.md).")
    p.add_argument("--openjev", action="store_true", help="Load openjev.py (local MLX /score server at OPENJEV_ENDPOINT).")
    p.add_argument("--rule", action="store_true", help="Load rule.py (deterministic baseline).")
    p.add_argument("--rule-cooldown", action="store_true", help="Load rule_cooldown.py (greedy + persistence + cooldown).")
    p.add_argument("--policy", default=None, help="Policy preset (throughput, slo_safe, budget_strict) or custom text.")
    p.add_argument("--history-len", type=int, default=6, help="Rolling history snapshots sent to entities (0 to disable, default: 6).")
    p.add_argument("--min-sustained", type=float, default=0.65, help="Min is_sustained_shift prob to apply morph (default: 0.65).")
    p.add_argument("--max-thrash", type=float, default=0.55, help="Max thrash_risk prob to apply morph (default: 0.55).")
    p.add_argument("--min-policy-aligned", type=float, default=0.55, help="Min policy_aligned prob to apply morph (default: 0.55).")
    p.add_argument("--raw-snapshot", action="store_true", help="Strip precomputed bottleneck and fusion-gain fields before sending to any arm.")
    p.add_argument("--run-dir", default=None, help="Run directory passed to `epico ctl`.")
    p.add_argument("--window-s", type=int, default=None, help="Topology stats window in seconds.")
    p.add_argument("--interval", type=float, default=1.0, help="Poll interval in seconds (default: 3).")
    p.add_argument("--threshold", type=float, default=DEFAULT_THRESHOLD, help="Min probability to display/apply (default: 0.5).")
    p.add_argument("--timeout", type=float, default=15.0, help="Entity HTTP timeout in seconds (default: 15).")
    p.add_argument("--apply", action="store_true", help="Submit primary fuse/split action via `epico ctl submit`.")
    p.add_argument("--settle-s", type=float, default=1.0, help="Min seconds after last morph before applying (default: 1).")
    p.add_argument("--once", action="store_true", help="Run a single poll and exit.")
    return p.parse_args()


def main() -> int:
    args = parse_args()
    selected = [name for name in ENTITY_NAMES if getattr(args, name, False)]
    if not selected:
        print("error: select at least one entity (--jev, --gemini, --openjev, --rule, or --rule-cooldown)", file=sys.stderr)
        return 2

    entities = load_entities(selected)
    policy_text = resolve_policy(args.policy)
    history: deque[dict[str, Any]] = deque(maxlen=max(0, args.history_len))
    recent_morphs: deque[dict[str, Any]] = deque(maxlen=10)

    try:
        while True:
            rc, topo, err = fetch_topology(args.run_dir, args.window_s)
            if rc != 0 or topo is None:
                if rc == 75:
                    print(f"[{time.strftime('%H:%M:%S')}] no running pipeline ({err})", file=sys.stderr)
                    if args.once:
                        return 75
                    time.sleep(args.interval)
                    continue
                print(f"[{time.strftime('%H:%M:%S')}] epico ctl error: {err}", file=sys.stderr)
                if args.once:
                    return 1
                time.sleep(args.interval)
                continue

            entity_topo = strip_precomputed(topo) if args.raw_snapshot else topo

            if args.history_len > 0:
                history.append(compact_history_entry(entity_topo, raw=args.raw_snapshot))

            context: dict[str, Any] | None = None
            if policy_text or args.history_len > 0 or args.raw_snapshot:
                context = {
                    "policy_name": args.policy,
                    "policy": policy_text,
                    "history": list(history) if args.history_len > 0 else None,
                    "recent_morphs": list(recent_morphs),
                    "raw": args.raw_snapshot,
                }

            for name, mod in entities.items():
                try:
                    res = mod.query(entity_topo, args.threshold, args.timeout, context=context)
                    print_result(topo, res)
                    if args.apply and len(entities) == 1:
                        in_flight = bool(topo.get("morph_in_flight"))
                        since = topo.get("since_last_morph_s")
                        settled = since is None or float(since) >= args.settle_s
                        primary = next((s for s in res.suggestions if s.primary), None)
                        if primary and not in_flight and settled and primary.probability >= args.threshold:
                            followup = is_split_followup(recent_morphs, primary.action)
                            gate_err = check_judgment_gates(
                                res.judgments,
                                args.min_sustained,
                                args.max_thrash,
                                args.min_policy_aligned,
                                split_followup=followup,
                            )
                            if gate_err:
                                print(f"    -> gated {primary.action}: {gate_err}")
                                sys.stdout.flush()
                            else:
                                ok, reply = submit_action(args.run_dir, primary.action, topo)
                                recent_morphs.append({
                                    "t_s": round(float(topo.get("t_s") or 0.0), 1),
                                    "action": primary.action,
                                    "ok": ok,
                                })
                                print(f"    -> apply {primary.action}: ok={ok} {reply}")
                                sys.stdout.flush()
                except Exception as exc:
                    print(f"[{time.strftime('%H:%M:%S')}] {name} error: {exc}", file=sys.stderr)
                    if args.once:
                        return 1

            if args.once:
                return 0
            time.sleep(args.interval)
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
