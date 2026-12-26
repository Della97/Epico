"""Deterministic greedy rule baseline over `epico ctl state --view topology`."""

from __future__ import annotations

import time
from typing import Any

from common import EntityResult, Suggestion

MIN_PIPELINE_GAIN = 1.05


def _decide(topo: dict[str, Any]) -> str:
    bn = (topo.get("bottleneck") or {}).get("stage")
    if not bn:
        return "hold"
    fusible = topo.get("fusible") or []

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

    # 2. Otherwise fuse the unfused pair with the highest pipeline_gain > 1.05.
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


def query(topo: dict[str, Any], threshold: float, timeout_s: float) -> EntityResult:
    _ = (threshold, timeout_s)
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
