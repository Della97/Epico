"""Fair deterministic baseline: greedy rule + persistence window + cooldown."""

from __future__ import annotations

import time
from typing import Any

from common import EntityResult, Suggestion
from rule import _decide, _infer_bottleneck

COOLDOWN_BY_POLICY = {
    "throughput": 5.0,
    "slo_safe": 15.0,
    "budget_strict": 10.0,
}
DEFAULT_COOLDOWN_S = 10.0
PERSIST_TICKS = 3


def query(
    topo: dict[str, Any],
    threshold: float,
    timeout_s: float,
    context: dict[str, Any] | None = None,
) -> EntityResult:
    _ = (threshold, timeout_s)
    t0 = time.perf_counter()
    action = _decide(topo)

    policy_name = str((context or {}).get("policy_name") or "")
    cooldown_s = COOLDOWN_BY_POLICY.get(policy_name, DEFAULT_COOLDOWN_S)
    since = topo.get("since_last_morph_s")
    cooled_down = since is None or float(since) >= cooldown_s

    history = (context or {}).get("history") or []
    bn = _infer_bottleneck(topo)
    if (context or {}).get("raw"):
        recent_bns = []
        for h in history[-PERSIST_TICKS:]:
            st = h.get("stages") or {}
            if st:
                recent_bns.append(max(st.items(), key=lambda kv: float((kv[1] or {}).get("u") or 0.0))[0])
            else:
                recent_bns.append(None)
    else:
        recent_bns = [h.get("bn") for h in history[-PERSIST_TICKS:]]
    sustained = len(recent_bns) >= PERSIST_TICKS and all(b == bn for b in recent_bns)

    judgments = {
        "is_sustained_shift": 1.0 if sustained else 0.0,
        "thrash_risk": 0.0 if cooled_down else 1.0,
        "policy_aligned": 1.0 if (cooled_down and sustained) else 0.0,
    }
    latency_ms = (time.perf_counter() - t0) * 1000.0
    if action == "hold":
        suggestions = []
    else:
        suggestions = [Suggestion(action=action, probability=1.0, primary=True)]
    return EntityResult(
        entity="rule_cooldown",
        model=f"greedy+persist{PERSIST_TICKS}+cd{cooldown_s:.0f}s",
        latency_ms=latency_ms,
        suggestions=suggestions,
        judgments=judgments,
    )
