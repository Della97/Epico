#!/usr/bin/env python3
"""Sandboxed detached multi-metric optimizer CLI for Epico.

Modes:
  - Live dry-run (default): polls `<run_dir>/control.sock`, prints unified
    latency/throughput/cost/energy state + proposed actions without mutating.
  - Live apply (`--apply`): submits `set-scaling`, `fuse`, and `split` actions
    over `control.sock`, checks commit/rejection outcomes, and feeds learned
    constraints (such as SPSC ceilings) back into the policy.
  - Offline replay (`--replay trace.jsonl`): replays a recorded snapshot trace
    deterministically against any strategy/regime without a running pipeline.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import Counter, deque
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from client import ControlClient, ControlError, RaplSensor, UnreachableError  # noqa: E402
from policies import (  # noqa: E402
    REGIMES,
    STRATEGIES,
    ActionTracker,
    Decision,
    PolicyConfig,
    decide,
)
from state import Action, TargetOverrides, build_snapshot  # noqa: E402


def _fmt_slack(val: float | None) -> str:
    if val is None:
        return "-"
    return f"{val:+.0%}"


def _format_tick(snap: dict[str, Any], dec: Decision, show_frontier: bool = False) -> str:
    obj = snap.get("objectives") or {}
    bn = (snap.get("bottleneck") or {}).get("stage") or "-"
    bn_u = (snap.get("bottleneck") or {}).get("util")
    bn_str = f"{bn}({bn_u:.2f})" if bn_u is not None else bn

    lat = obj.get("latency_p99_ms")
    lat_s = f"{lat:.1f}ms({_fmt_slack(obj.get('latency_slack'))})" if lat is not None else "-"
    tp = obj.get("throughput_eps")
    tp_s = f"{tp:.0f}ev/s({_fmt_slack(obj.get('throughput_slack'))})" if tp is not None else "-"

    cores = obj.get("cores_used")
    csrc = "e" if obj.get("cores_source") == "work_est" else ""
    cores_s = f"{cores:.1f}{csrc}c" if cores is not None else "-"
    pool_s = f"{obj.get('instances_live', '?')}/{obj.get('instances_budget', '?')}"
    eff = obj.get("core_us_per_ev")
    eff_s = f"{eff:.0f}us/ev" if eff is not None else "-"
    watts = obj.get("watts")
    power_s = f"  P={watts:.1f}W" if watts is not None else ""

    header = (
        f"[t={snap.get('t_s', 0.0):6.1f}s g={snap.get('generation', 0)}] "
        f"p99={lat_s}  tp={tp_s}  cores={cores_s}  pool={pool_s}  "
        f"eff={eff_s}{power_s}  bn={bn_str}  [{dec.regime_state}]"
    )
    lines = [header]
    if dec.action is not None:
        lines.append(f"  -> {dec.action.label()}  [{dec.action.tier}]  ({dec.action.reason})")
    else:
        lines.append(f"  -> hold ({dec.reason})")
    if show_frontier and dec.frontier:
        top = dec.frontier[:4]
        bits = []
        for c in top:
            star = "*" if c.get("pareto") else ""
            if "pred_tp_eps" in c:
                feas = "" if c.get("sla_feasible", True) else "!"
                bits.append(
                    f"{c['action']}{star}{feas}:u={c['utility']:+.2f}"
                    f"(T={c['pred_tp_eps']:.0f},L={c['pred_lat_ms']:.0f}ms,C={c['pred_cost']:.1f})"
                )
            else:
                bits.append(
                    f"{c['action']}{star}:u={c['utility']:+.2f}"
                    f"(T={c['throughput']:+.2f},L={c['latency']:+.2f},C={c['cost']:+.2f})"
                )
        lines.append("     frontier: " + " | ".join(bits))
    return "\n".join(lines)


def _submit_action(
    client: ControlClient,
    action: Action,
    expect_gen: int,
    wait_result: bool = True,
) -> tuple[bool, str, str]:
    """Submit action to control.sock and return (accepted, status, reason)."""
    if action.verb == "set-scaling":
        reply = client.submit_set_scaling(
            stage=str(action.params["stage"]),
            expect_gen=expect_gen,
            min_replicas=action.params.get("min"),
            max_replicas=action.params.get("max"),
            queue_up=action.params.get("queue_up"),
        )
    elif action.verb == "fuse":
        reply = client.submit_fuse(
            a=str(action.params["a"]),
            b=str(action.params["b"]),
            expect_gen=expect_gen,
        )
    elif action.verb == "split":
        reply = client.submit_split(
            fused=str(action.params["fused"]),
            expect_gen=expect_gen,
        )
    else:
        return False, "rejected", f"unsupported verb: {action.verb}"

    accepted = bool(reply.get("accepted"))
    if not accepted:
        return False, "rejected", str(reply.get("error") or reply)
    action_id = reply.get("action_id")
    if wait_result and isinstance(action_id, int):
        res = client.wait_result(action_id, timeout_s=3.0)
        return True, str(res.get("status") or "pending"), str(res.get("reason") or "")
    return True, "accepted", ""


def _build_overrides(args: argparse.Namespace) -> TargetOverrides:
    return TargetOverrides(
        latency_p99_ms=args.target_p99_ms,
        throughput_min_eps=args.target_min_eps,
        max_cores=args.target_max_cores,
        max_instances=args.target_max_instances,
        max_watts=args.target_max_watts,
    )


def _apply_overrides_to_snapshot(snap: dict[str, Any], ov: TargetOverrides) -> dict[str, Any]:
    """Recompute target/slack fields when replaying with CLI overrides."""
    if all(
        v is None
        for v in (ov.latency_p99_ms, ov.throughput_min_eps, ov.max_cores, ov.max_instances, ov.max_watts)
    ):
        return snap
    snap = json.loads(json.dumps(snap))
    obj = snap.get("objectives") or {}
    if ov.latency_p99_ms is not None and ov.latency_p99_ms > 0:
        obj["latency_target_ms"] = ov.latency_p99_ms
        obs = obj.get("latency_p99_ms")
        obj["latency_slack"] = round((ov.latency_p99_ms - obs) / ov.latency_p99_ms, 3) if obs is not None else None
    if ov.throughput_min_eps is not None and ov.throughput_min_eps > 0:
        obj["throughput_target_eps"] = ov.throughput_min_eps
        obs = obj.get("throughput_eps")
        obj["throughput_slack"] = round((obs - ov.throughput_min_eps) / ov.throughput_min_eps, 3) if obs is not None else None
    if ov.max_cores is not None and ov.max_cores > 0:
        obj["cores_target"] = ov.max_cores
        obs = obj.get("cores_used")
        obj["cores_slack"] = round((ov.max_cores - obs) / ov.max_cores, 3) if obs is not None else None
    if ov.max_instances is not None and ov.max_instances > 0:
        obj["instances_budget"] = ov.max_instances
        live = obj.get("instances_live")
        obj["instances_slack"] = round((ov.max_instances - live) / ov.max_instances, 3) if live is not None else None
    if ov.max_watts is not None and ov.max_watts > 0:
        obj["power_target_w"] = ov.max_watts
        obs = obj.get("watts")
        obj["power_slack"] = round((ov.max_watts - obs) / ov.max_watts, 3) if obs is not None else None
    snap["objectives"] = obj
    return snap


def _prev_stage_info(snap: dict[str, Any], action: Action) -> tuple[int | None, float | None]:
    if action.verb != "set-scaling":
        return None, None
    target = action.params.get("stage")
    for st in snap.get("stages") or []:
        if st.get("name") == target:
            val = st.get("max")
            rate = st.get("rate_eps")
            return (
                int(val) if val is not None else None,
                float(rate) if rate is not None else None,
            )
    return None, None


def run_replay(args: argparse.Namespace, cfg: PolicyConfig, overrides: TargetOverrides) -> int:
    path = Path(args.replay)
    if not path.is_file():
        print(f"error: replay file not found: {path}", file=sys.stderr)
        return 2

    history: deque[dict[str, Any]] = deque(maxlen=max(1, args.history_len))
    tracker = ActionTracker()
    counts: Counter[str] = Counter()
    ticks = 0

    print(
        f"[mmo replay] file={path}  strategy={cfg.strategy}{'(raw)' if cfg.raw_mode else ''}  "
        f"regime={cfg.regime}  scaling={cfg.allow_scaling}  morph={cfg.allow_morph}"
    )

    with path.open(encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            row = json.loads(line)
            snap = row.get("snapshot", row)
            snap = _apply_overrides_to_snapshot(snap, overrides)
            dec = decide(snap, list(history), tracker, cfg)
            ticks += 1
            if dec.action is not None:
                counts[dec.action.verb] += 1
                prev_max, stage_rate = _prev_stage_info(snap, dec.action)
                tracker.record_outcome(
                    float(snap.get("t_s") or 0.0),
                    dec.action,
                    accepted=True,
                    status="dry_run",
                    reason="replay",
                    prev_max=prev_max,
                    stage_rate_eps=stage_rate,
                )
            else:
                counts["hold"] += 1

            if args.verbose or dec.action is not None:
                print(_format_tick(snap, dec, show_frontier=args.show_frontier))
            history.append(snap)

    print(
        f"[mmo replay summary] ticks={ticks}  "
        f"hold={counts['hold']}  set-scaling={counts['set-scaling']}  "
        f"fuse={counts['fuse']}  split={counts['split']}"
    )
    return 0


def run_live(args: argparse.Namespace, cfg: PolicyConfig, overrides: TargetOverrides) -> int:
    client = ControlClient(run_dir=args.run_dir, timeout_s=args.timeout)
    rapl = RaplSensor(enabled=not args.no_rapl)
    history: deque[dict[str, Any]] = deque(maxlen=max(1, args.history_len))
    tracker = ActionTracker()

    record_fh = None
    record_path: Path | None = Path(args.record) if args.record else None
    if record_path is not None:
        record_path.parent.mkdir(parents=True, exist_ok=True)
        record_fh = record_path.open("a", encoding="utf-8")

    mode = "APPLY" if args.apply else "DRY-RUN"
    print(
        f"[mmo live:{mode}] strategy={cfg.strategy}{'(raw)' if cfg.raw_mode else ''}  "
        f"regime={cfg.regime}  scaling={cfg.allow_scaling}  morph={cfg.allow_morph}  "
        f"rapl={rapl.status}"
    )
    sys.stdout.flush()

    try:
        while True:
            try:
                topo, deploy, intents = client.fetch_all(window_s=args.window_s)
            except UnreachableError as exc:
                print(f"[{time.strftime('%H:%M:%S')}] no running pipeline ({exc})", file=sys.stderr)
                if args.once:
                    return 75
                time.sleep(args.interval)
                continue
            except ControlError as exc:
                print(f"[{time.strftime('%H:%M:%S')}] control error: {exc}", file=sys.stderr)
                if args.once:
                    return 1
                time.sleep(args.interval)
                continue

            # Lazily open `<run_dir>/mmo_trace.jsonl` when `--record-auto` is enabled.
            if args.record_auto and record_fh is None and client.last_run_dir is not None:
                record_path = client.last_run_dir / "mmo_trace.jsonl"
                record_fh = record_path.open("a", encoding="utf-8")
                print(f"[mmo] recording trace to {record_path}")

            watts = rapl.sample_watts()
            snap = build_snapshot(topo, deploy, intents, watts=watts, overrides=overrides)
            dec = decide(snap, list(history), tracker, cfg)

            print(_format_tick(snap, dec, show_frontier=args.show_frontier))

            outcome: dict[str, Any] | None = None
            if dec.action is not None:
                if args.apply:
                    try:
                        accepted, status, reason = _submit_action(
                            client,
                            dec.action,
                            expect_gen=int(snap.get("generation") or 0),
                            wait_result=not args.no_wait_result,
                        )
                    except ControlError as exc:
                        accepted, status, reason = False, "error", str(exc)
                    prev_max, stage_rate = _prev_stage_info(snap, dec.action)
                    tracker.record_outcome(
                        float(snap.get("t_s") or 0.0),
                        dec.action,
                        accepted=accepted,
                        status=status,
                        reason=reason,
                        prev_max=prev_max,
                        stage_rate_eps=stage_rate,
                    )
                    outcome = {"accepted": accepted, "status": status, "reason": reason}
                    extra = f" ({reason})" if reason else ""
                    print(f"     => submit: accepted={accepted} status={status}{extra}")
                else:
                    prev_max, stage_rate = _prev_stage_info(snap, dec.action)
                    tracker.record_outcome(
                        float(snap.get("t_s") or 0.0),
                        dec.action,
                        accepted=True,
                        status="dry_run",
                        reason="dry-run",
                        prev_max=prev_max,
                        stage_rate_eps=stage_rate,
                    )
                    outcome = {"accepted": True, "status": "dry_run", "reason": ""}

            if record_fh is not None:
                row = {
                    "wall_ts": round(time.time(), 3),
                    "meta": {
                        "strategy": cfg.strategy,
                        "regime": cfg.regime,
                        "raw": cfg.raw_mode,
                        "allow_scaling": cfg.allow_scaling,
                        "allow_morph": cfg.allow_morph,
                    },
                    "snapshot": snap,
                    "decision": {
                        "regime_state": dec.regime_state,
                        "reason": dec.reason,
                        "action": dec.action.to_dict() if dec.action else None,
                        "frontier": dec.frontier,
                    },
                    "outcome": outcome,
                }
                record_fh.write(json.dumps(row, separators=(",", ":")) + "\n")
                record_fh.flush()

            sys.stdout.flush()
            history.append(snap)
            if args.once:
                return 0
            time.sleep(args.interval)
    except KeyboardInterrupt:
        return 0
    finally:
        if record_fh is not None:
            record_fh.close()


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="epico-mmo",
        description="Sandboxed detached multi-metric optimizer (latency, throughput, cost/energy, parallelism & fusion).",
    )
    p.add_argument("--strategy", choices=STRATEGIES, default="constrained", help="Optimization strategy (default: constrained).")
    p.add_argument("--regime", choices=REGIMES, default="balanced", help="Trade-off regime (default: balanced).")
    p.add_argument("--apply", action="store_true", help="Submit actions via control.sock (default is dry-run).")
    p.add_argument("--no-scaling", action="store_true", help="Disable set-scaling actions (morph-only ablation).")
    p.add_argument("--no-morph", action="store_true", help="Disable fuse/split actions (scaling-only ablation).")
    p.add_argument("--no-rapl", action="store_true", help="Disable Linux RAPL power sampling.")
    p.add_argument("--no-wait-result", action="store_true", help="Do not wait for action commit/reject confirmation.")

    p.add_argument("--run-dir", default=None, help="Epico run directory (defaults to EPICO_RUN_DIR or newest logs/run_*).")
    p.add_argument("--window-s", type=int, default=5, help="Topology stats window in seconds (default: 5).")
    p.add_argument("--interval", type=float, default=1.0, help="Polling interval in seconds (default: 1.0).")
    p.add_argument("--timeout", type=float, default=2.5, help="Control socket timeout in seconds (default: 2.5).")
    p.add_argument("--history-len", type=int, default=12, help="Rolling snapshot history length (default: 12).")
    p.add_argument("--once", action="store_true", help="Poll once and exit.")

    # Tuning knobs
    p.add_argument("--persist-ticks", type=int, default=3, help="Consecutive bottleneck ticks before morphing (default: 3).")
    p.add_argument("--reclaim-ticks", type=int, default=5, help="Consecutive healthy ticks before reclaiming cost (default: 5).")
    p.add_argument("--scale-step", type=int, default=None, help="Override replica max step size (default: 1 for cost_first, 2 otherwise).")
    p.add_argument("--scale-cooldown-s", type=float, default=None, help="Override fast scaling cooldown in seconds.")
    p.add_argument("--morph-cooldown-s", type=float, default=None, help="Override structural morph cooldown in seconds.")
    p.add_argument("--horizon-s", type=float, default=15.0, help="Lookahead horizon H (s) for physical Pareto model (default: 15.0).")
    p.add_argument("--morph-switch-s", type=float, default=1.5, help="Estimated stop-the-world morph pause S (s) for physical Pareto model (default: 1.5).")

    # SLA / budget overrides (optional; fall back to pipeline `intents:`)
    p.add_argument("--target-p99-ms", type=float, default=None, help="Override latency p99 target in ms.")
    p.add_argument("--target-min-eps", type=float, default=None, help="Override minimum throughput target in ev/s.")
    p.add_argument("--target-max-cores", type=float, default=None, help="Override max cores budget.")
    p.add_argument("--target-max-instances", type=int, default=None, help="Override max live replicas budget.")
    p.add_argument("--target-max-watts", type=float, default=None, help="Optional power cap target in Watts (requires RAPL).")

    # Jev-specific knobs (only used with --strategy jev)
    p.add_argument("--jev-timeout", type=float, default=10.0, help="Jev HTTP timeout in seconds (default: 10.0).")
    p.add_argument("--jev-min-prob", type=float, default=0.45, help="Minimum choice probability for Jev action (default: 0.45).")
    p.add_argument("--raw", action="store_true", help="Strip precomputed bottleneck/gain hints and expose full unfiltered candidate set (for jev raw ablation).")

    # Recording / Replay / Diagnostics
    p.add_argument("--record", default=None, help="Append merged snapshots and decisions to this JSONL file.")
    p.add_argument("--record-auto", action="store_true", help="Automatically record trace to <run_dir>/mmo_trace.jsonl.")
    p.add_argument("--replay", default=None, help="Replay a recorded JSONL trace offline.")
    p.add_argument("--show-frontier", action="store_true", help="Print top Pareto candidates on each tick (pareto strategy).")
    p.add_argument("--verbose", action="store_true", help="In replay mode, print hold ticks too.")
    return p.parse_args()


def main() -> int:
    args = parse_args()
    cfg = PolicyConfig(
        strategy=args.strategy,
        regime=args.regime,
        allow_scaling=not args.no_scaling,
        allow_morph=not args.no_morph,
        persist_ticks=max(1, args.persist_ticks),
        reclaim_persist_ticks=max(1, args.reclaim_ticks),
        scale_step=max(1, args.scale_step) if args.scale_step is not None else None,
        scale_cooldown_s=args.scale_cooldown_s,
        morph_cooldown_s=args.morph_cooldown_s,
        horizon_s=max(2.0, args.horizon_s),
        morph_switch_s=max(0.0, args.morph_switch_s),
        jev_timeout_s=args.jev_timeout,
        jev_min_prob=args.jev_min_prob,
        raw_mode=args.raw,
    )
    overrides = _build_overrides(args)
    if args.replay:
        return run_replay(args, cfg, overrides)
    return run_live(args, cfg, overrides)


if __name__ == "__main__":
    raise SystemExit(main())
