"""Unified multi-metric snapshot representation and slack calculations."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class TargetOverrides:
    """Optional user-supplied SLA/budget targets overriding or filling `intents`."""

    latency_p99_ms: float | None = None
    throughput_min_eps: float | None = None
    max_cores: float | None = None
    max_instances: int | None = None
    max_watts: float | None = None


@dataclass(frozen=True)
class Action:
    """A concrete control-plane action proposed by a multi-metric policy."""

    verb: str  # "set-scaling" | "fuse" | "split"
    params: dict[str, Any]
    tier: str  # "fast" | "structural"
    reason: str
    score: float = 0.0
    predicted: dict[str, Any] = field(default_factory=dict)

    def label(self) -> str:
        if self.verb == "set-scaling":
            stage = self.params.get("stage", "?")
            bits = []
            for key in ("min", "max", "queue_up"):
                if self.params.get(key) is not None:
                    bits.append(f"{key}={self.params[key]}")
            return f"set-scaling {stage} ({', '.join(bits)})"
        if self.verb == "fuse":
            return f"fuse {self.params.get('a')} -> {self.params.get('b')}"
        if self.verb == "split":
            return f"split {self.params.get('fused')}"
        return f"{self.verb} {self.params}"

    def to_dict(self) -> dict[str, Any]:
        return {
            "verb": self.verb,
            "params": self.params,
            "tier": self.tier,
            "reason": self.reason,
            "score": round(self.score, 4),
            "predicted": self.predicted,
        }


def _safe_float(v: Any) -> float | None:
    if v is None:
        return None
    try:
        f = float(v)
        return f if math.isfinite(f) else None
    except (TypeError, ValueError):
        return None


def _safe_int(v: Any) -> int | None:
    if v is None:
        return None
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def _r(v: float | None, ndigits: int = 3) -> float | None:
    return None if v is None else round(v, ndigits)


def _upper_slack(target: float | None, observed: float | None) -> float | None:
    """Normalized headroom for an upper-bounded metric (latency, cores, watts).

    Positive means within target; negative means violating target.
    """
    if target is None or observed is None or target <= 0.0:
        return None
    return (target - observed) / target


def _lower_slack(target: float | None, observed: float | None) -> float | None:
    """Normalized headroom for a lower-bounded metric (throughput).

    Positive means above minimum; negative means below minimum.
    """
    if target is None or observed is None or target <= 0.0:
        return None
    return (observed - target) / target


def build_snapshot(
    topo: dict[str, Any],
    deploy: dict[str, Any] | None = None,
    intents: dict[str, Any] | None = None,
    *,
    watts: float | None = None,
    overrides: TargetOverrides | None = None,
) -> dict[str, Any]:
    """Merge topology, deployment, intents, and optional power into one snapshot."""
    deploy = deploy or {}
    intents = intents or {}
    ov = overrides or TargetOverrides()

    # Index deployment scaling params (`min`, `max`, `queue_up`) by stage name.
    deploy_scaling: dict[str, dict[str, Any]] = {}
    for st in deploy.get("stages") or []:
        if isinstance(st, dict) and st.get("name"):
            deploy_scaling[str(st["name"])] = st.get("scaling") or {}

    stages_out: list[dict[str, Any]] = []
    active_cores_est = 0.0
    terminal_rate_fallback: float | None = None
    sum_max = 0

    for st in topo.get("stages") or []:
        if not isinstance(st, dict):
            continue
        name = str(st.get("name") or "")
        sc = deploy_scaling.get(name) or {}
        replicas = _safe_int(st.get("replicas")) or 0
        max_r = _safe_int(st.get("max")) or _safe_int(sc.get("max")) or 1
        min_r = _safe_int(sc.get("min"))
        if min_r is None:
            min_r = min(1, max_r)
        queue_up = _safe_float(st.get("queue_up"))
        if queue_up is None:
            queue_up = _safe_float(sc.get("queue_up")) or 50.0
        work_us = _safe_float(st.get("work_us"))
        rate_eps = _safe_float(st.get("rate_eps")) or 0.0
        cap_eps = _safe_float(st.get("capacity_eps"))
        util = _safe_float(st.get("util"))

        single_rep_eps = (1e6 / work_us) if (work_us is not None and work_us > 0.0) else None
        needed_replicas = (
            max(1, math.ceil(rate_eps / single_rep_eps))
            if (single_rep_eps is not None and single_rep_eps > 0.0 and rate_eps > 0.0)
            else 1
        )
        if work_us is not None and rate_eps > 0.0:
            active_cores_est += (work_us * rate_eps) / 1e6
        if rate_eps > 0.0:
            terminal_rate_fallback = rate_eps  # stages are topologically ordered source -> sink
        sum_max += max_r

        stages_out.append({
            "name": name,
            "fused_from": st.get("fused_from"),
            "replicas": replicas,
            "min": min_r,
            "max": max_r,
            "queue_depth": _safe_int(st.get("queue_depth")) or 0,
            "queue_up": queue_up,
            "rate_eps": _r(rate_eps, 1),
            "capacity_eps": _r(cap_eps, 1),
            "single_replica_eps": _r(single_rep_eps, 1),
            "needed_replicas": needed_replicas,
            "util": _r(util, 3),
            "backpressured": bool(st.get("backpressured")),
            "is_bottleneck": bool(st.get("is_bottleneck")),
            "work_us": _r(work_us, 1),
            "wasm_p50_us": _r(_safe_float(st.get("wasm_p50_us")), 1),
            "wasm_p99_us": _r(_safe_float(st.get("wasm_p99_us")), 1),
            "overhead_p50_us": _r(_safe_float(st.get("overhead_p50_us")), 1),
            "send_us": _r(_safe_float(st.get("send_us")), 1),
        })

    # Extract intents spec and live observed readings.
    intent_spec = intents.get("spec") or {}
    intent_status = intents.get("status") or {}

    target_p99 = (
        ov.latency_p99_ms
        if ov.latency_p99_ms is not None
        else _safe_float((intent_spec.get("latency") or {}).get("p99_ms"))
    )
    target_eps = (
        ov.throughput_min_eps
        if ov.throughput_min_eps is not None
        else _safe_float((intent_spec.get("throughput") or {}).get("min_eps"))
    )
    budget_spec = intent_spec.get("budget") or {}
    target_cores = (
        ov.max_cores
        if ov.max_cores is not None
        else _safe_float(budget_spec.get("max_cores"))
    )
    deploy_budget = deploy.get("budget") or {}
    pool = topo.get("pool") or {}
    instances_budget = (
        ov.max_instances
        if ov.max_instances is not None
        else _safe_int(deploy_budget.get("max_instances"))
        or _safe_int(budget_spec.get("max_instances"))
        or _safe_int(pool.get("total"))
    )
    instances_live = _safe_int(pool.get("live"))
    if instances_live is None:
        instances_live = sum(s["replicas"] for s in stages_out)
    instances_free = _safe_int(pool.get("free"))
    if instances_free is None and instances_budget is not None:
        instances_free = max(0, instances_budget - instances_live)

    obs_p99 = _safe_float((intent_status.get("latency") or {}).get("observed"))
    obs_eps = _safe_float((intent_status.get("throughput") or {}).get("observed"))
    if obs_eps is None:
        obs_eps = terminal_rate_fallback
    obs_cores_intents = _safe_float((intent_status.get("cores") or {}).get("observed"))
    if obs_cores_intents is not None:
        obs_cores = obs_cores_intents
        cores_source = "intents"
    elif active_cores_est > 0.0:
        obs_cores = active_cores_est
        cores_source = "work_est"
    else:
        obs_cores = None
        cores_source = "unavailable"

    core_us_per_ev = (
        (obs_cores * 1e6) / obs_eps
        if (obs_cores is not None and obs_eps is not None and obs_eps > 0.0)
        else None
    )
    j_per_ev = (
        watts / obs_eps
        if (watts is not None and obs_eps is not None and obs_eps > 0.0)
        else None
    )

    objectives = {
        "latency_p99_ms": _r(obs_p99, 2),
        "latency_target_ms": _r(target_p99, 2),
        "latency_slack": _r(_upper_slack(target_p99, obs_p99), 3),
        "latency_status": (intent_status.get("latency") or {}).get("status"),
        "throughput_eps": _r(obs_eps, 1),
        "throughput_target_eps": _r(target_eps, 1),
        "throughput_slack": _r(_lower_slack(target_eps, obs_eps), 3),
        "throughput_status": (intent_status.get("throughput") or {}).get("status"),
        "cores_used": _r(obs_cores, 2),
        "cores_source": cores_source,
        "cores_target": _r(target_cores, 2),
        "cores_slack": _r(_upper_slack(target_cores, obs_cores), 3),
        "instances_live": instances_live,
        "instances_budget": instances_budget,
        "instances_free": instances_free,
        "sum_max": _safe_int(deploy_budget.get("sum_max")) or sum_max,
        "instances_slack": _r(
            _upper_slack(float(instances_budget) if instances_budget else None, float(instances_live)),
            3,
        ),
        "core_us_per_ev": _r(core_us_per_ev, 1),
        "watts": _r(watts, 2),
        "power_target_w": _r(ov.max_watts, 2),
        "power_slack": _r(_upper_slack(ov.max_watts, watts), 3),
        "j_per_ev": _r(j_per_ev, 6),
    }

    bottleneck = topo.get("bottleneck")
    if not bottleneck and stages_out:
        non_bp = [s for s in stages_out if not s["backpressured"]] or stages_out
        bn_st = max(
            non_bp,
            key=lambda s: (
                s["util"] or 0.0,
                1 if s["replicas"] >= s["max"] else 0,
                s["queue_depth"],
            ),
        )
        bottleneck = {
            "stage": bn_st["name"],
            "capacity_eps": bn_st["capacity_eps"],
            "util": bn_st["util"],
            "at_max": bn_st["replicas"] >= bn_st["max"],
        }

    return {
        "t_s": _r(_safe_float(topo.get("t_s")) or 0.0, 2),
        "generation": _safe_int(topo.get("generation")) or 0,
        "stats_age_s": _r(_safe_float(topo.get("stats_age_s")) or 0.0, 2),
        "morph_in_flight": bool(topo.get("morph_in_flight")),
        "since_last_morph_s": _r(_safe_float(topo.get("since_last_morph_s")), 2),
        "topology_owner": topo.get("topology_owner"),
        "objectives": objectives,
        "bottleneck": bottleneck,
        "stages": stages_out,
        "edges": topo.get("edges") or [],
        "fusible": topo.get("fusible") or [],
    }
