"""Deterministic greedy rule baseline over `epico ctl state --view topology`."""

from __future__ import annotations

import time
from typing import Any

from common import EntityResult, Suggestion

MIN_PIPELINE_GAIN = 1.05


def _infer_bottleneck(topo: dict[str, Any]) -> str | None:
    """Use precomputed bottleneck if present, otherwise infer from raw stage stats."""
    bn = (topo.get("bottleneck") or {}).get("stage")
    if bn:
        return bn
    stages = [s for s in (topo.get("stages") or []) if isinstance(s, dict)]
    if not stages:
        return None
    # Prefer non-backpressured stages ranked by util, at_max, queue_depth.
    best = max(
        stages,
        key=lambda s: (
            not bool(s.get("backpressured")),
            float(s.get("util") or 0.0),
            int(s.get("replicas") or 0) >= max(1, int(s.get("max") or 1)),
            int(s.get("queue_depth") or 0),
        ),
    )
    return best.get("name") or None


def _decide(topo: dict[str, Any]) -> str:
    bn = _infer_bottleneck(topo)
    if not bn:
        return "hold"
    fusible = topo.get("fusible") or []
    stages_by_name = {
        s.get("name"): s for s in (topo.get("stages") or []) if isinstance(s, dict)
    }

    # 1. If a fused stage is not the bottleneck and splitting it unlocks an
    #    unavailable pair containing the bottleneck, split it.
    for p in fusible:
        if p.get("state") != "fused":
            continue
        fused_name = p.get("fused_name", "")
        if fused_name == bn:
            continue
        halves = {p.get("a"), p.get("b")}
        unlocks_bn = any(
            q.get("state") == "unavailable"
            and (q.get("a") in halves or q.get("b") in halves)
            and (q.get("a") == bn or q.get("b") == bn)
            for q in fusible
        )
        if unlocks_bn:
            return f"split {fused_name}"

    # 2. If precomputed capacity is present, use highest pipeline_gain > 1.05.
    has_precomputed = any(
        (p.get("capacity") or {}).get("pipeline_gain") is not None
        for p in fusible
        if p.get("state") == "unfused" and not p.get("illegal_reason")
    )
    if has_precomputed:
        best_action = "hold"
        best_gain = MIN_PIPELINE_GAIN
        for p in fusible:
            if p.get("state") != "unfused" or p.get("illegal_reason"):
                continue
            cap = p.get("capacity") or {}
            gain = float(cap.get("pipeline_gain") or 0.0)
            if cap.get("contains_bottleneck") and gain > best_gain:
                best_gain = gain
                best_action = f"fuse {p.get('a')} -> {p.get('b')}"
        return best_action

    # 3. Raw snapshot mode: pick the unfused pair containing `bn` whose partner
    #    has the lowest utilization (most spare capacity to donate).
    candidates: list[tuple[float, int, str]] = []
    for p in fusible:
        if p.get("state") != "unfused" or p.get("illegal_reason"):
            continue
        a, b = p.get("a"), p.get("b")
        if bn not in (a, b):
            continue
        partner = b if a == bn else a
        ps = stages_by_name.get(partner) or {}
        partner_util = float(ps.get("util") or 1.0)
        partner_max = int(ps.get("max") or 0)
        candidates.append((partner_util, -partner_max, f"fuse {a} -> {b}"))
    if not candidates:
        return "hold"
    candidates.sort()
    return candidates[0][2]


def query(
    topo: dict[str, Any],
    threshold: float,
    timeout_s: float,
    context: dict[str, Any] | None = None,
) -> EntityResult:
    _ = (threshold, timeout_s, context)
    t0 = time.perf_counter()
    action = _decide(topo)
    latency_ms = (time.perf_counter() - t0) * 1000.0
    suggestions = [] if action == "hold" else [Suggestion(action=action, probability=1.0, primary=True)]
    return EntityResult(
        entity="rule",
        model="deterministic-greedy",
        latency_ms=latency_ms,
        suggestions=suggestions,
    )
