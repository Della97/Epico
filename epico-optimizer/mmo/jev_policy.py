"""Jev decision-model multi-metric strategy for the Epico MMO sandbox.

Builds a bounded, legal set of multi-metric candidate actions (`hold`,
fast `set-scaling` moves, and structural `fuse`/`split` moves) from the
unified snapshot, queries Jev in a single parallel request (choice +
judgment predicates), applies judgment gates, and returns a standard
`Decision` for `runner.py`.
"""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

from policies import (
    ActionTracker,
    Decision,
    PolicyConfig,
    _bottleneck_name,
    _can_raise_max,
    _donor_trim_target,
    _edge_dominated,
    _find_cost_probe_stage,
    _find_donor_stage,
    _pressure_signals,
    _reclaim_ready,
    _stages_by_name,
)
from state import Action

REGIME_INSTRUCTIONS: dict[str, str] = {
    "balanced": (
        "balanced: Keep p99 latency under target and throughput above minimum while avoiding "
        "unnecessary replica waste or stop-the-world thrashing. Prefer zero-downtime set-scaling "
        "for moderate adjustments; use fuse/split when bottlenecked at capacity or edge-dominated."
    ),
    "latency_first": (
        "latency_first: Strongly prioritize p99 latency below target. Scale up bottleneck max "
        "or tighten queue_up promptly when latency_slack is low or negative. Avoid stop-the-world "
        "fuse/split on short spikes or oscillations; only morph on clearly sustained shifts with strong gain."
    ),
    "throughput_first": (
        "throughput_first: Maximize end-to-end throughput. Scale up bottlenecks and fuse/split "
        "aggressively when sustained bottleneck shifts appear, accepting brief stop-the-world pauses "
        "if net pipeline capacity rises meaningfully."
    ),
    "cost_first": (
        "cost_first: Minimize live replicas, CPU cores, and energy while keeping p99 latency "
        "and throughput safely within target. Scale up conservatively (+1) only under real pressure; "
        "when latency_slack and throughput_slack are comfortably positive and queues are empty, "
        "prefer gentle cost reclamation (trimming excess max/min or relaxing queue_up)."
    ),
}


def _read_gateway_key_file() -> str:
    path = Path.home() / ".config/epico/gateway.key"
    try:
        return path.read_text(encoding="utf-8").strip()
    except OSError:
        return ""


def resolve_jev_config() -> tuple[str, str, str, str]:
    """Return `(provider, endpoint_url, api_key, model)` matching `epico-optimizer/jev.py`."""
    gateway_key = os.environ.get("AI_GATEWAY_API_KEY", "").strip()
    typesafe_key = os.environ.get("TYPESAFE_API_KEY", "").strip()
    openrouter_key = os.environ.get("OPENROUTER_API_KEY", "").strip()
    custom_endpoint = os.environ.get("JEV_ENDPOINT", "").strip()
    custom_model = os.environ.get("JEV_MODEL", "").strip()

    if not gateway_key and typesafe_key.startswith("vck_"):
        gateway_key = typesafe_key
        typesafe_key = ""
    if not (gateway_key or typesafe_key or openrouter_key):
        file_key = _read_gateway_key_file()
        if file_key.startswith("vck_"):
            gateway_key = file_key
        elif file_key:
            typesafe_key = file_key

    if gateway_key:
        return (
            "vercel",
            custom_endpoint or "https://ai-gateway.vercel.sh/v1/decisions",
            gateway_key,
            custom_model or "typesafe-ai/jev",
        )
    if typesafe_key:
        return (
            "typesafe",
            custom_endpoint or "https://api.typesafe.ai/v1/systemone",
            typesafe_key,
            custom_model or "jev-1.16.0",
        )
    if openrouter_key:
        return (
            "openrouter",
            custom_endpoint or "https://openrouter.ai/api/v1/decisions",
            openrouter_key,
            custom_model or "typesafe/jev-1.16",
        )
    raise RuntimeError(
        "Missing Jev API key. Set AI_GATEWAY_API_KEY, TYPESAFE_API_KEY, or OPENROUTER_API_KEY "
        "(or place your key in ~/.config/epico/gateway.key)."
    )


def _compact_history(
    history: list[dict[str, Any]],
    max_items: int = 6,
    *,
    raw: bool = False,
) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for h in history[-max_items:]:
        obj = h.get("objectives") or {}
        entry: dict[str, Any] = {
            "t_s": h.get("t_s"),
            "gen": h.get("generation"),
            "p99_ms": obj.get("latency_p99_ms"),
            "lat_slack": obj.get("latency_slack"),
            "tp_eps": obj.get("throughput_eps"),
            "cores": obj.get("cores_used"),
            "pool": f"{obj.get('instances_live')}/{obj.get('instances_budget')}",
        }
        if raw:
            entry["stages"] = {
                str(s.get("name")): {
                    "r": f"{s.get('replicas')}/{s.get('max')}",
                    "q": s.get("queue_depth"),
                    "w_us": s.get("work_us"),
                    "bp": bool(s.get("backpressured")),
                }
                for s in h.get("stages") or []
                if isinstance(s, dict)
            }
        else:
            bn_name = _bottleneck_name(h)
            bn_st = _stages_by_name(h).get(bn_name) if bn_name else None
            entry["bn"] = bn_name
            entry["bn_u"] = bn_st.get("util") if bn_st else None
            entry["bn_q"] = bn_st.get("queue_depth") if bn_st else None
            entry["bn_r"] = f"{bn_st.get('replicas')}/{bn_st.get('max')}" if bn_st else None
        out.append(entry)
    return out


def _compact_state(
    snap: dict[str, Any],
    history: list[dict[str, Any]],
    tracker: ActionTracker,
    cfg: PolicyConfig,
) -> dict[str, Any]:
    raw = cfg.raw_mode
    bn_name = None if raw else _bottleneck_name(snap)
    if raw:
        stages = [
            {
                "name": s.get("name"),
                "replicas": s.get("replicas"),
                "min": s.get("min"),
                "max": s.get("max"),
                "q": s.get("queue_depth"),
                "q_up": s.get("queue_up"),
                "rate_eps": s.get("rate_eps"),
                "bp": s.get("backpressured"),
                "work_us": s.get("work_us"),
            }
            for s in snap.get("stages") or []
        ]
        fusible = [
            {
                "pair": f"{p.get('a')}->{p.get('b')}",
                "fused_name": p.get("fused_name"),
                "state": p.get("state"),
            }
            for p in snap.get("fusible") or []
            if not p.get("illegal_reason")
        ]
    else:
        stages = [
            {
                "name": s.get("name"),
                "replicas": s.get("replicas"),
                "min": s.get("min"),
                "max": s.get("max"),
                "q": s.get("queue_depth"),
                "q_up": s.get("queue_up"),
                "util": s.get("util"),
                "rate_eps": s.get("rate_eps"),
                "cap_eps": s.get("capacity_eps"),
                "bp": s.get("backpressured"),
                "work_us": s.get("work_us"),
            }
            for s in snap.get("stages") or []
        ]
        fusible = [
            {
                "pair": f"{p.get('a')}->{p.get('b')}",
                "fused_name": p.get("fused_name"),
                "state": p.get("state"),
                "pipeline_gain": (p.get("capacity") or {}).get("pipeline_gain"),
                "contains_bn": bn_name in (p.get("a"), p.get("b")),
            }
            for p in snap.get("fusible") or []
            if not p.get("illegal_reason")
        ]
    recent_morphs = [a for a in tracker.recent_actions if a.get("tier") == "structural"][-6:]
    recent_scalings = [a for a in tracker.recent_actions if a.get("tier") == "fast"][-4:]
    current_block: dict[str, Any] = {
        "t_s": snap.get("t_s"),
        "gen": snap.get("generation"),
        "since_last_morph_s": snap.get("since_last_morph_s"),
        "objectives": snap.get("objectives"),
        "stages": stages,
        "fusible": fusible,
    }
    if not raw:
        current_block["bottleneck"] = bn_name
    return {
        "regime": REGIME_INSTRUCTIONS.get(cfg.regime, REGIME_INSTRUCTIONS["balanced"]),
        "current": current_block,
        "history": _compact_history(history, raw=raw),
        "recent_morphs": recent_morphs,
        "recent_scalings": recent_scalings,
        "known_ceilings": tracker.known_ceilings,
        "learned_floors": {k: v[0] for k, v in tracker.learned_min_max.items()},
    }


def _build_candidates(
    snap: dict[str, Any],
    history: list[dict[str, Any]],
    tracker: ActionTracker,
    cfg: PolicyConfig,
    rcfg: dict[str, Any],
) -> tuple[dict[str, Action], dict[str, str]]:
    """Build legal `(choice_key -> Action, choice_key -> description)` pairs."""
    now_t_s = float(snap.get("t_s") or 0.0)
    obj = snap.get("objectives") or {}
    since_morph = tracker.since_morph_s(snap)
    since_scale = tracker.since_scale_s(now_t_s)

    scale_ready = (
        cfg.allow_scaling
        and since_scale >= rcfg["scale_cooldown_s"]
        and since_morph >= cfg.post_morph_scale_freeze_s
    )
    morph_ready = cfg.allow_morph and since_morph >= rcfg["morph_cooldown_s"]
    under_pressure, pressure_why = _pressure_signals(snap, history, rcfg)

    bn_name = _bottleneck_name(snap)
    stages = _stages_by_name(snap)
    bn = stages.get(bn_name) if bn_name else None
    budget = obj.get("instances_budget")
    sum_max = int(obj.get("sum_max") or 0)
    lat_slack = obj.get("latency_slack")
    tp_slack = obj.get("throughput_slack")
    tp_short = tp_slack is not None and float(tp_slack) < 0.0
    step_cfg = int(rcfg["scale_step"])

    actions: dict[str, Action] = {}
    criteria: dict[str, str] = {
        "hold": (
            "Keep current scaling and topology unchanged when SLAs are healthy with no clear "
            "cost win, when pressure is a brief transient/oscillation, or while recent actions settle."
        )
    }

    # ── Fast tier: `set-scaling` candidates ─────────────────────────────────
    if scale_ready and bn is not None and bn_name is not None:
        cur_max = int(bn.get("max") or 1)
        cur_rep = int(bn.get("replicas") or 0)
        cur_q = int(bn.get("queue_depth") or 0)
        cur_q_up = float(bn.get("queue_up") or 50.0)
        bn_util = float(bn.get("util") or 0.0)
        bn_needs = (
            cur_q > cur_q_up
            or bn_util >= rcfg["util_high"]
            or (cur_rep >= cur_max and (cur_q > 0.5 * cur_q_up or tp_short))
        )

        if bn_needs and _can_raise_max(bn, tracker):
            if budget is None or sum_max < int(budget):
                step = step_cfg if budget is None else min(step_cfg, max(1, int(budget) - sum_max))
                new_max = cur_max + step
                key = f"scale_up:{bn_name}"
                actions[key] = Action(
                    verb="set-scaling",
                    params={"stage": bn_name, "max": new_max},
                    tier="fast",
                    reason=f"jev: scale max on '{bn_name}' ({cur_max}->{new_max})",
                )
                criteria[key] = (
                    f"Zero-downtime scale-up: raise '{bn_name}' max {cur_max}->{new_max} "
                    f"(currently {cur_rep}/{cur_max}, q={cur_q}, util={bn_util:.2f}) to relieve "
                    f"bottleneck pressure ({', '.join(pressure_why) or 'high load'})."
                )
            else:
                donor = _find_donor_stage(snap, exclude=bn_name, tracker=tracker)
                if donor is not None:
                    d_name = str(donor["name"])
                    d_max = int(donor["max"])
                    d_min = int(donor["min"])
                    new_d_max = _donor_trim_target(donor, sum_max, budget, step_cfg)
                    if new_d_max < d_max:
                        params: dict[str, Any] = {"stage": d_name, "max": new_d_max}
                        if d_min > new_d_max:
                            params["min"] = new_d_max
                        key = f"donor_trim:{d_name}"
                        actions[key] = Action(
                            verb="set-scaling",
                            params=params,
                            tier="fast",
                            reason=f"jev: trim idle '{d_name}' max ({d_max}->{new_d_max}) to free budget for '{bn_name}'",
                        )
                        criteria[key] = (
                            f"Incremental zero-downtime reallocation: trim unused max on idle stage "
                            f"'{d_name}' ({d_max}->{new_d_max}, live={donor['replicas']}, frees {d_max - new_d_max} slots) "
                            f"so '{bn_name}' (max={cur_max}) can scale up next tick. Good for fine-tuning "
                            f"within the current topology; slow if '{bn_name}' needs a large (>4 replica) shift."
                        )

        if (
            under_pressure
            and lat_slack is not None
            and float(lat_slack) < rcfg["latency_pressure_slack"]
            and cur_rep < cur_max
            and cur_q > 0.25 * cur_q_up
            and cur_q_up > cfg.min_queue_up * 1.25
        ):
            new_q = max(cfg.min_queue_up, round(cur_q_up * 0.65, 1))
            key = f"tighten_q:{bn_name}"
            actions[key] = Action(
                verb="set-scaling",
                params={"stage": bn_name, "queue_up": new_q},
                tier="fast",
                reason=f"jev: tighten queue_up on '{bn_name}' ({cur_q_up:.0f}->{new_q:.0f})",
            )
            criteria[key] = (
                f"Zero-downtime latency relief: lower queue_up on '{bn_name}' "
                f"({cur_q_up:.0f}->{new_q:.0f}) so autoscaler adds replicas earlier (live {cur_rep}/{cur_max})."
            )

        # Cost / energy reclamation candidates when healthy and surplus slack persists.
        if not under_pressure and _reclaim_ready(snap, history, cfg, rcfg):
            donor = _find_donor_stage(snap, exclude="", tracker=tracker)
            if donor is not None:
                d_name = str(donor["name"])
                d_max = int(donor["max"])
                d_rep = int(donor["replicas"])
                needed = int(donor["needed_replicas"])
                if d_max > max(1, d_rep, needed):
                    new_max = max(d_rep, needed, d_max - step_cfg)
                    key = f"reclaim_max:{d_name}"
                    actions[key] = Action(
                        verb="set-scaling",
                        params={"stage": d_name, "max": new_max},
                        tier="fast",
                        reason=f"jev: reclaim unused max on '{d_name}' ({d_max}->{new_max})",
                    )
                    criteria[key] = (
                        f"Cost/resource reclamation: trim unused max on '{d_name}' ({d_max}->{new_max}, "
                        f"live={d_rep}) while latency/throughput have large surplus slack."
                    )
            elif cfg.regime == "cost_first" and since_scale >= cfg.cost_probe_cooldown_s:
                probe = _find_cost_probe_stage(snap, tracker)
                if probe is not None:
                    p_name = str(probe["name"])
                    p_max = int(probe["max"])
                    p_min = int(probe["min"])
                    new_max = p_max - 1
                    params = {"stage": p_name, "max": new_max}
                    if p_min > new_max:
                        params["min"] = new_max
                    key = f"reclaim_probe:{p_name}"
                    actions[key] = Action(
                        verb="set-scaling",
                        params=params,
                        tier="fast",
                        reason=f"jev cost_first probe: trim '{p_name}' max ({p_max}->{new_max})",
                    )
                    criteria[key] = (
                        f"Cost-first probe: gently trim '{p_name}' max by -1 ({p_max}->{new_max}, "
                        f"util={probe['util']}) to save replicas/cost while p99 latency has large surplus slack."
                    )

    # ── Structural tier: `fuse` / `split` candidates ────────────────────────
    if cfg.allow_morph and not snap.get("topology_owner"):
        for pair in snap.get("fusible") or []:
            if pair.get("illegal_reason"):
                continue
            state = pair.get("state")
            a, b = str(pair.get("a") or ""), str(pair.get("b") or "")
            fused_name = str(pair.get("fused_name") or f"{a}_{b}")
            if state == "unfused":
                cap = pair.get("capacity") or {}
                pg = float(cap.get("pipeline_gain") or 1.0)
                act = Action(
                    verb="fuse",
                    params={"a": a, "b": b},
                    tier="structural",
                    reason=f"jev: fuse {a} -> {b} (pipeline_gain={pg:.2f}x)",
                    predicted={"pipeline_gain": pg},
                )
                followup = tracker.is_split_followup(act)
                if not (morph_ready or followup):
                    continue
                if pg < rcfg["min_pipeline_gain"] and not followup:
                    continue
                edge_dom = _edge_dominated(snap, a, b, cfg.edge_alpha, cfg.edge_floor_us)
                sa_max = int((stages.get(a) or {}).get("max") or 0)
                sb_max = int((stages.get(b) or {}).get("max") or 0)
                key = f"fuse:{a}->{b}"
                actions[key] = act
                extra = " [completes split->fuse switch]" if followup else ""
                ed_txt = ", edge-dominated" if edge_dom else ""
                criteria[key] = (
                    f"Structural morph (~1-2s pause): fuse {a} (max={sa_max}) -> {b} (max={sb_max}) "
                    f"into {fused_name} (pooled max={sa_max + sb_max}, pipeline_gain={pg:.2f}x{ed_txt}) "
                    f"to immediately pool replicas behind bottleneck '{bn_name}' and remove inter-stage overhead{extra}."
                )
            elif state == "fused" and morph_ready:
                halves = {a, b}
                unlocks = [
                    f"{q.get('a')}->{q.get('b')}"
                    for q in snap.get("fusible") or []
                    if q.get("state") == "unavailable"
                    and not q.get("illegal_reason")
                    and (q.get("a") in halves or q.get("b") in halves)
                ]
                if bn_name and bn_name != fused_name and unlocks:
                    fused_st = stages.get(fused_name) or {}
                    fused_max = int(fused_st.get("max") or 0)
                    bn_max = int((stages.get(bn_name) or {}).get("max") or 0)
                    key = f"split:{fused_name}"
                    actions[key] = Action(
                        verb="split",
                        params={"fused": fused_name},
                        tier="structural",
                        reason=f"jev: split {fused_name} to unlock {', '.join(unlocks)} for '{bn_name}'",
                    )
                    criteria[key] = (
                        f"Structural phase-shift morph (~1-2s pause): split '{fused_name}' "
                        f"(currently holding max={fused_max}) back into {a} and {b} to unlock "
                        f"{', '.join(unlocks)} for sustained bottleneck '{bn_name}' (currently max={bn_max}). "
                        f"Prefer this over slow incremental donor_trim/scale_up when '{bn_name}' is heavily "
                        f"backlogged across history and needs a large immediate capacity shift."
                    )

    return actions, criteria


def _to_decisions_questions(questions: dict[str, Any]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for name, q in questions.items():
        if q["type"] == "noul":
            out.append({"type": "predicate", "name": name, "instructions": q["instructions"]})
        elif q["type"] == "choice":
            out.append({
                "type": "choice",
                "name": name,
                "instructions": q["instructions"],
                "choices": [{"value": k, "description": v} for k, v in q["criteria"].items()],
            })
    return out


def _normalize_answers(raw: Any) -> dict[str, dict[str, Any]]:
    if isinstance(raw, dict):
        return raw
    out: dict[str, dict[str, Any]] = {}
    if isinstance(raw, list):
        for item in raw:
            if isinstance(item, dict) and "name" in item:
                out[item["name"]] = item
    return out


def _choice_probs(answer: dict[str, Any]) -> dict[str, float]:
    probs = answer.get("probabilities")
    if isinstance(probs, dict):
        return {str(k): float(v) for k, v in probs.items()}
    if isinstance(probs, list):
        return {
            str(item["value"]): float(item.get("probability", 0.0))
            for item in probs
            if isinstance(item, dict) and "value" in item
        }
    chosen = answer.get("choice")
    if isinstance(chosen, str):
        return {chosen: float(answer.get("confidence", 1.0))}
    return {}


def _predicate_prob(answers: dict[str, dict[str, Any]], key: str) -> float | None:
    ans = answers.get(key)
    if not isinstance(ans, dict):
        return None
    val = ans.get("noul", ans.get("probability"))
    return float(val) if val is not None else None


def _post_json(
    endpoint: str,
    headers: dict[str, str],
    payload: dict[str, Any],
    timeout_s: float,
) -> tuple[dict[str, Any], float]:
    req = urllib.request.Request(
        endpoint,
        data=json.dumps(payload).encode("utf-8"),
        method="POST",
        headers=headers,
    )
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            body = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"Jev HTTP {exc.code}: {detail}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"Jev request failed: {exc.reason}") from exc
    return body, (time.perf_counter() - t0) * 1000.0


def _build_candidates_raw(
    snap: dict[str, Any],
    tracker: ActionTracker,
    cfg: PolicyConfig,
    rcfg: dict[str, Any],
) -> tuple[dict[str, Action], dict[str, str]]:
    """Unfiltered legal candidate set for `--raw` ablation (no bottleneck/gain hints)."""
    now_t_s = float(snap.get("t_s") or 0.0)
    obj = snap.get("objectives") or {}
    since_morph = tracker.since_morph_s(snap)
    since_scale = tracker.since_scale_s(now_t_s)

    scale_ready = (
        cfg.allow_scaling
        and since_scale >= rcfg["scale_cooldown_s"]
        and since_morph >= cfg.post_morph_scale_freeze_s
    )
    morph_ready = cfg.allow_morph and since_morph >= rcfg["morph_cooldown_s"]

    stages = _stages_by_name(snap)
    budget = obj.get("instances_budget")
    sum_max = int(obj.get("sum_max") or 0)
    step_cfg = int(rcfg["scale_step"])

    actions: dict[str, Action] = {}
    criteria: dict[str, str] = {
        "hold": (
            "Keep current scaling and topology unchanged when SLAs are healthy with no clear "
            "cost win, when load shifts look brief/oscillating, or while recent changes settle."
        )
    }

    if scale_ready:
        has_budget = budget is None or sum_max < int(budget)
        for name, st in stages.items():
            cur_max = int(st.get("max") or 1)
            cur_min = int(st.get("min") or 1)
            cur_rep = int(st.get("replicas") or 0)
            rate_eps = float(st.get("rate_eps") or 0.0)
            # Offer scale_up for every live stage below known SPSC ceiling when budget permits.
            if has_budget and _can_raise_max(st, tracker):
                step = step_cfg if budget is None else min(step_cfg, max(1, int(budget) - sum_max))
                new_max = cur_max + step
                key = f"scale_up:{name}"
                actions[key] = Action(
                    verb="set-scaling",
                    params={"stage": name, "max": new_max},
                    tier="fast",
                    reason=f"jev(raw): scale max on '{name}' ({cur_max}->{new_max})",
                )
                criteria[key] = (
                    f"Raise stage '{name}' max {cur_max}->{new_max} (zero-downtime; "
                    f"live={cur_rep}/{cur_max}, q={st.get('queue_depth')}, work_us={st.get('work_us')})."
                )

            # Offer scale_down for stages with reducible max (respecting learned floor & recent scale-ups).
            floor = max(1, tracker.learned_floor(name, rate_eps))
            can_trim_unused = cur_rep < cur_max and cur_max > max(floor, cur_rep)
            can_probe_cost = (
                cfg.regime == "cost_first"
                and since_scale >= cfg.cost_probe_cooldown_s
                and cur_max > floor
            )
            if not tracker.recently_scaled_up(name, now_t_s, window_s=20.0) and (can_trim_unused or can_probe_cost):
                if can_trim_unused:
                    new_max = _donor_trim_target(st, sum_max, budget, step_cfg)
                    new_max = max(floor, new_max)
                else:
                    new_max = cur_max - 1
                if new_max < cur_max:
                    params: dict[str, Any] = {"stage": name, "max": new_max}
                    if cur_min > new_max:
                        params["min"] = new_max
                    key = f"scale_down:{name}"
                    actions[key] = Action(
                        verb="set-scaling",
                        params=params,
                        tier="fast",
                        reason=f"jev(raw): trim max on '{name}' ({cur_max}->{new_max})",
                    )
                    criteria[key] = (
                        f"Lower stage '{name}' max {cur_max}->{new_max} (zero-downtime; "
                        f"live={cur_rep}/{cur_max}, q={st.get('queue_depth')}) to free budget or save cost."
                    )

    if cfg.allow_morph and not snap.get("topology_owner"):
        for pair in snap.get("fusible") or []:
            if pair.get("illegal_reason"):
                continue
            state = pair.get("state")
            a, b = str(pair.get("a") or ""), str(pair.get("b") or "")
            fused_name = str(pair.get("fused_name") or f"{a}_{b}")
            if state == "unfused":
                act = Action(
                    verb="fuse",
                    params={"a": a, "b": b},
                    tier="structural",
                    reason=f"jev(raw): fuse {a} -> {b}",
                )
                followup = tracker.is_split_followup(act)
                if not (morph_ready or followup):
                    continue
                sa_max = int((stages.get(a) or {}).get("max") or 0)
                sb_max = int((stages.get(b) or {}).get("max") or 0)
                key = f"fuse:{a}->{b}"
                actions[key] = act
                extra = " [completes split->fuse switch]" if followup else ""
                criteria[key] = (
                    f"Structural morph (~1-2s pause): fuse '{a}' (max={sa_max}) and '{b}' (max={sb_max}) "
                    f"into '{fused_name}' (pooled max={sa_max + sb_max}) to pool replicas and remove edge {a}->{b}{extra}."
                )
            elif state == "fused" and morph_ready:
                halves = {a, b}
                unlocks = [
                    f"{q.get('a')}->{q.get('b')}"
                    for q in snap.get("fusible") or []
                    if q.get("state") == "unavailable"
                    and not q.get("illegal_reason")
                    and (q.get("a") in halves or q.get("b") in halves)
                ]
                fused_max = int((stages.get(fused_name) or {}).get("max") or 0)
                unlock_txt = f" (unlocks {', '.join(unlocks)})" if unlocks else ""
                key = f"split:{fused_name}"
                actions[key] = Action(
                    verb="split",
                    params={"fused": fused_name},
                    tier="structural",
                    reason=f"jev(raw): split {fused_name}",
                )
                criteria[key] = (
                    f"Structural morph (~1-2s pause): split '{fused_name}' (max={fused_max}) back into "
                    f"'{a}' and '{b}'{unlock_txt} to enable fusing another pair or independent scaling."
                )

    return actions, criteria


def decide_jev(
    snap: dict[str, Any],
    history: list[dict[str, Any]],
    tracker: ActionTracker,
    cfg: PolicyConfig,
    rcfg: dict[str, Any],
) -> Decision:
    """Query Jev over legal multi-metric candidates and gate with judgments."""
    if cfg.raw_mode:
        actions, criteria = _build_candidates_raw(snap, tracker, cfg, rcfg)
    else:
        actions, criteria = _build_candidates(snap, history, tracker, cfg, rcfg)
    if not actions:
        return Decision(
            action=None,
            reason="jev skipped (no eligible scaling/morph candidates this tick)",
            regime_state="healthy",
        )

    provider, endpoint, api_key, model = resolve_jev_config()
    state_json = json.dumps(_compact_state(snap, history, tracker, cfg), separators=(",", ":"))
    regime_text = REGIME_INSTRUCTIONS.get(cfg.regime, REGIME_INSTRUCTIONS["balanced"])

    raw_hint = (
        "First infer the true bottleneck stage yourself from raw stage stats: look for the "
        "non-backpressured (`bp: false`) stage pinned near `max` with high queue `q` and/or high "
        "`work_us` (ignore queues on `bp: true` stages, which are blocked downstream). "
        if cfg.raw_mode
        else ""
    )

    questions: dict[str, Any] = {
        "primary_action": {
            "type": "choice",
            "instructions": (
                f"{raw_hint}"
                f"Select the single best runtime action for this streaming pipeline under the active "
                f"multi-metric regime ({cfg.regime}). Balance latency_slack, throughput_slack, "
                f"cores/replica budget, and switching cost. "
                f"Use zero-downtime set-scaling (scale_up / scale_down / donor_trim / tighten_q / reclaim) for "
                f"fine-tuning (1-4 replicas) or when the current fused topology already covers the bottleneck. "
                f"Use structural fuse/split when a sustained bottleneck shift needs a large immediate "
                f"capacity jump (e.g. a different stage outside the current fused stage is heavily saturated "
                f"across history while the fused stage holds most of the replica budget — one split->fuse "
                f"switch beats many slow incremental trims). "
                f"Choose 'hold' if objectives are healthy or a shift looks brief/oscillating."
            ),
            "criteria": criteria,
        },
        "is_sustained_shift": {
            "type": "noul",
            "instructions": (
                "Using `history` and `current`, has the bottleneck stage and load/slack regime "
                "remained consistent across multiple recent polls rather than being a brand-new "
                "spike, short burst, or oscillating bottleneck?"
            ),
        },
        "thrash_risk": {
            "type": "noul",
            "instructions": (
                "Assess the risk of **topology thrashing** from triggering a fuse/split right now, "
                "using `since_last_morph_s`, `recent_morphs`, and `history`. "
                "Risk is HIGH when a fuse/split morph happened very recently (small `since_last_morph_s`) "
                "and the next morph would undo it, or when the bottleneck stage has been flipping back "
                "and forth in `history`. "
                "Risk is LOW when `history` shows a steady, non-oscillating bottleneck under heavy load "
                "AND either `recent_morphs` is empty, `since_last_morph_s` is large (> 20s), or the action "
                "completes a `split -> fuse` switch to a new pair. "
                "Routine `recent_scalings` (`set-scaling`) adjustments are normal scaling, NOT topology thrashing."
            ),
        },
        "policy_aligned": {
            "type": "noul",
            "instructions": (
                f"Active regime: {regime_text} Does taking a non-hold optimization action right now "
                f"align with this regime given current objectives, slacks, and history?"
            ),
        },
    }

    if provider == "vercel":
        payload = {"model": model, "input": state_json, "questions": _to_decisions_questions(questions)}
    else:
        payload = {"model": model, "state": state_json, "questions": questions}

    try:
        body, latency_ms = _post_json(
            endpoint,
            headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
            payload=payload,
            timeout_s=cfg.jev_timeout_s,
        )
    except Exception as exc:
        return Decision(
            action=None,
            reason=f"jev error (holding safely): {exc}",
            regime_state="blocked",
        )

    answers = _normalize_answers(body.get("answers"))
    primary = answers.get("primary_action") or {}
    chosen_key = str(primary.get("choice") or "hold")
    probs = _choice_probs(primary)
    chosen_prob = probs.get(chosen_key, 0.0)

    sustained = _predicate_prob(answers, "is_sustained_shift")
    thrash = _predicate_prob(answers, "thrash_risk")
    aligned = _predicate_prob(answers, "policy_aligned")

    # Surface Jev choice probabilities + judgments in `frontier` for logging & `--show-frontier`.
    frontier = [
        {
            "action": k,
            "throughput": round(sustained or 0.0, 2),
            "latency": round(aligned or 0.0, 2),
            "cost": round(-(thrash or 0.0), 2),
            "stability": round(latency_ms, 1),
            "utility": round(p, 3),
            "pareto": k == chosen_key,
        }
        for k, p in sorted(probs.items(), key=lambda kv: -kv[1])
    ]

    j_str = (
        f"lat={latency_ms:.0f}ms p={chosen_prob:.2f} "
        f"sust={sustained if sustained is not None else -1:.2f} "
        f"thrash={thrash if thrash is not None else -1:.2f} "
        f"align={aligned if aligned is not None else -1:.2f}"
    )

    under_pressure, _ = _pressure_signals(snap, history, rcfg)
    regime_state = "pressure" if under_pressure else "reclaim"

    if chosen_key == "hold" or chosen_key not in actions:
        return Decision(
            action=None,
            reason=f"jev hold ({j_str})",
            regime_state="pressure" if under_pressure else "healthy",
            frontier=frontier,
        )

    act = actions[chosen_key]
    if chosen_prob < cfg.jev_min_prob:
        return Decision(
            action=None,
            reason=f"jev gated '{act.label()}': p={chosen_prob:.2f} < {cfg.jev_min_prob:.2f} ({j_str})",
            regime_state=regime_state,
            frontier=frontier,
        )

    # Apply judgment gates (stricter for stop-the-world morphs, lighter for fast scaling).
    followup = tracker.is_split_followup(act)
    is_initial_morph = (
        act.tier == "structural"
        and int(snap.get("generation") or 0) == 0
        and tracker.last_morph_t_s is None
    )
    if act.tier == "structural" and not followup:
        min_sust = 0.45 if is_initial_morph else cfg.jev_min_sustained
        if sustained is not None and sustained < min_sust:
            return Decision(
                action=None,
                reason=f"jev gated '{act.label()}': sustained={sustained:.2f} < {min_sust:.2f} ({j_str})",
                regime_state=regime_state,
                frontier=frontier,
            )
        if thrash is not None and thrash > cfg.jev_max_thrash:
            return Decision(
                action=None,
                reason=f"jev gated '{act.label()}': thrash={thrash:.2f} > {cfg.jev_max_thrash:.2f} ({j_str})",
                regime_state=regime_state,
                frontier=frontier,
            )
        if aligned is not None and aligned < cfg.jev_min_aligned:
            return Decision(
                action=None,
                reason=f"jev gated '{act.label()}': aligned={aligned:.2f} < {cfg.jev_min_aligned:.2f} ({j_str})",
                regime_state=regime_state,
                frontier=frontier,
            )
    elif act.tier == "fast":
        if thrash is not None and thrash > 0.70:
            return Decision(
                action=None,
                reason=f"jev gated '{act.label()}': thrash={thrash:.2f} > 0.70 ({j_str})",
                regime_state=regime_state,
                frontier=frontier,
            )
        if aligned is not None and aligned < 0.45:
            return Decision(
                action=None,
                reason=f"jev gated '{act.label()}': aligned={aligned:.2f} < 0.45 ({j_str})",
                regime_state=regime_state,
                frontier=frontier,
            )

    chosen = Action(
        verb=act.verb,
        params=act.params,
        tier=act.tier,
        reason=f"{act.reason} [{j_str}]",
        score=chosen_prob,
        predicted={
            "jev_model": body.get("model", model),
            "jev_latency_ms": round(latency_ms, 1),
            "probability": round(chosen_prob, 3),
            "is_sustained_shift": sustained,
            "thrash_risk": thrash,
            "policy_aligned": aligned,
        },
    )
    return Decision(
        action=chosen,
        reason=f"jev selected '{chosen.label()}' ({j_str})",
        regime_state=regime_state,
        frontier=frontier,
    )
