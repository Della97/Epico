"""Schemas and local closed-grammar validators for Logical & Physical Agents."""

from __future__ import annotations

import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any

ROLE_LOGICAL = "logical"
ROLE_PHYSICAL = "physical"

LOGICAL_VERBS = frozenset({"fuse", "split", "hold"})
PHYSICAL_VERBS = frozenset({"set-scaling", "move", "hold"})

LOGICAL_TO_PHYSICAL_HINTS = frozenset({
    "prefer_colocate",
    "prefer_keep_apart",
    "fusion_plan",
    "unscalable_bottleneck",
})

PHYSICAL_TO_LOGICAL_HINTS = frozenset({
    "pressure_split_candidate",
    "colocate_feedback",
    "scale_ceiling_hit",
    "host_drain_notice",
    "cluster_slack",
})

PRIORITY_RANK = {"high": 3, "normal": 2, "low": 1}


@dataclass
class Hint:
    kind: str
    from_agent: str
    to_agent: str
    gen: int
    dedupe_key: str
    payload: dict[str, Any] = field(default_factory=dict)
    ttl_s: float = 30.0
    priority: str = "normal"
    created_at_s: float = field(default_factory=time.time)
    hint_id: str = field(default_factory=lambda: f"h-{uuid.uuid4().hex[:8]}")

    def to_wire(self) -> dict[str, Any]:
        return {
            "hint_id": self.hint_id,
            "from": self.from_agent,
            "to": self.to_agent,
            "kind": self.kind,
            "gen": int(self.gen),
            "created_at_s": round(float(self.created_at_s), 3),
            "ttl_s": float(self.ttl_s),
            "priority": self.priority,
            "dedupe_key": self.dedupe_key,
            "payload": self.payload,
        }

    @classmethod
    def from_wire(cls, raw: dict[str, Any]) -> Hint | None:
        if not isinstance(raw, dict):
            return None
        try:
            kind = str(raw["kind"])
            from_agent = str(raw["from"])
            to_agent = str(raw["to"])
            gen = int(raw["gen"])
            dedupe_key = str(raw["dedupe_key"])
            created_at_s = float(raw["created_at_s"])
            ttl_s = float(raw.get("ttl_s", 30.0))
            priority = str(raw.get("priority", "normal"))
            hint_id = str(raw.get("hint_id") or f"h-{uuid.uuid4().hex[:8]}")
            payload = raw.get("payload")
            if not isinstance(payload, dict):
                payload = {}
        except (KeyError, TypeError, ValueError):
            return None

        if priority not in PRIORITY_RANK or ttl_s <= 0.0:
            return None
        if from_agent == ROLE_LOGICAL and to_agent == ROLE_PHYSICAL:
            if kind not in LOGICAL_TO_PHYSICAL_HINTS:
                return None
        elif from_agent == ROLE_PHYSICAL and to_agent == ROLE_LOGICAL:
            if kind not in PHYSICAL_TO_LOGICAL_HINTS:
                return None
        else:
            return None

        return cls(
            kind=kind,
            from_agent=from_agent,
            to_agent=to_agent,
            gen=gen,
            dedupe_key=dedupe_key,
            payload=payload,
            ttl_s=ttl_s,
            priority=priority,
            created_at_s=created_at_s,
            hint_id=hint_id,
        )


@dataclass
class LogicalAction:
    verb: str  # "fuse" | "split" | "hold"
    a: str | None = None
    b: str | None = None
    fused: str | None = None
    reason: str = ""
    confidence: float = 1.0
    score: float = 0.0
    triggered_by_hints: list[str] = field(default_factory=list)

    @classmethod
    def hold(cls, reason: str = "no profitable structural change") -> LogicalAction:
        return cls(verb="hold", reason=reason)

    def key(self) -> str:
        if self.verb == "fuse":
            return f"fuse:{self.a}->{self.b}"
        if self.verb == "split":
            return f"split:{self.fused}"
        return "hold"

    def edge_key(self) -> str | None:
        if self.verb == "fuse" and self.a and self.b:
            return f"{self.a}->{self.b}"
        if self.verb == "split" and self.fused:
            return self.fused
        return None

    def to_submit_fields(self) -> dict[str, Any]:
        if self.verb == "fuse":
            return {"a": self.a, "b": self.b}
        if self.verb == "split":
            return {"fused": self.fused}
        return {}

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class PhysicalAction:
    verb: str  # "set-scaling" | "move" | "hold"
    stage: str | None = None
    min_replicas: int | None = None
    max_replicas: int | None = None
    queue_up: float | None = None
    expect_placement_version: int | None = None
    target_host: str | None = None
    reason: str = ""
    score: float = 0.0
    triggered_by_hints: list[str] = field(default_factory=list)

    @classmethod
    def hold(cls, reason: str = "cluster balanced") -> PhysicalAction:
        return cls(verb="hold", reason=reason)

    def key(self) -> str:
        if self.verb == "set-scaling":
            return f"set-scaling:{self.stage}:min={self.min_replicas},max={self.max_replicas},q={self.queue_up}"
        if self.verb == "move":
            return f"move:{self.stage}->{self.target_host}"
        return "hold"

    def to_submit_fields(self) -> dict[str, Any]:
        if self.verb == "set-scaling":
            fields: dict[str, Any] = {"stage": self.stage}
            if self.min_replicas is not None:
                fields["min"] = int(self.min_replicas)
            if self.max_replicas is not None:
                fields["max"] = int(self.max_replicas)
            if self.queue_up is not None:
                fields["queue_up"] = float(self.queue_up)
            if self.expect_placement_version is not None:
                fields["expect_placement_version"] = int(self.expect_placement_version)
            return fields
        if self.verb == "move":
            return {"stage": self.stage, "target_host": self.target_host}
        return {}

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def validate_logical_action(action: LogicalAction, topo: dict[str, Any]) -> tuple[bool, str]:
    """Local pre-submit closed-grammar & topological validation for Logical Agent."""
    if action.verb not in LOGICAL_VERBS:
        return False, f"grammar_violation: logical agent cannot emit {action.verb!r}"
    if action.verb == "hold":
        return True, "ok"
    if topo.get("morph_in_flight"):
        return False, "transition_in_progress"
    if topo.get("topology_owner"):
        return False, f"topology_owned by {topo.get('topology_owner')}"

    fusible = topo.get("fusible") or []
    if action.verb == "fuse":
        if not action.a or not action.b:
            return False, "fuse requires a and b"
        pair = next(
            (p for p in fusible if p.get("a") == action.a and p.get("b") == action.b),
            None,
        )
        if pair is None:
            return False, f"pair {action.a}->{action.b} is not declared fusible"
        if pair.get("state") != "unfused":
            return False, f"pair {action.a}->{action.b} is in state {pair.get('state')!r}"
        if pair.get("colocated") is False:
            return False, "colocation_required"
        if pair.get("illegal_reason"):
            return False, f"illegal_fusion: {pair.get('illegal_reason')}"
        return True, "ok"

    if action.verb == "split":
        if not action.fused:
            return False, "split requires fused stage name"
        pair = next(
            (p for p in fusible if p.get("fused_name") == action.fused and p.get("state") == "fused"),
            None,
        )
        if pair is None:
            return False, f"{action.fused!r} is not a live fused stage"
        return True, "ok"

    return False, "unreachable"


def stage_active_demand(stage: dict[str, Any]) -> int:
    """Active replica slot demand of a stage on its host (live replicas floored by min and 1)."""
    sc = stage.get("scaling") or {}
    live = int(stage.get("replicas") or 0)
    s_min = int(sc.get("min") or 0)
    return max(live, s_min, 1)


def stage_min_slots(stage: dict[str, Any]) -> int:
    """Minimum guaranteed replica slots needed to boot a stage on a host."""
    sc = stage.get("scaling") or {}
    return max(int(sc.get("min") or 0), 1)


def validate_physical_action(
    action: PhysicalAction,
    deploy: dict[str, Any],
    host_caps: dict[str, int] | None = None,
    fusion_partner: str | None = None,
) -> tuple[bool, str]:
    """Local pre-submit closed-grammar & budget/ceiling validation for Physical Agent."""
    if action.verb not in PHYSICAL_VERBS:
        return False, f"grammar_violation: physical agent cannot emit {action.verb!r}"
    if action.verb == "hold":
        return True, "ok"
    if deploy.get("morph_in_flight"):
        return False, "transition_in_progress"

    stages = {s["name"]: s for s in (deploy.get("stages") or []) if isinstance(s, dict) and "name" in s}
    if not action.stage or action.stage not in stages:
        return False, f"not_live: stage {action.stage!r} is not live"
    st = stages[action.stage]
    sc = st.get("scaling") or {}

    if action.verb == "set-scaling":
        cur_min = int(sc.get("min", 1))
        cur_max = int(sc.get("max", 1))
        cur_q = float(sc.get("queue_up", 50.0))
        next_min = cur_min if action.min_replicas is None else int(action.min_replicas)
        next_max = cur_max if action.max_replicas is None else int(action.max_replicas)
        next_q = cur_q if action.queue_up is None else float(action.queue_up)
        if next_max < 1 or next_min > next_max or next_q <= 0.0:
            return False, f"invalid bounds min={next_min} max={next_max} queue_up={next_q}"
        ceiling = sc.get("ceiling")
        if ceiling is not None and next_max > int(ceiling):
            return False, f"ceiling_exceeded: max {next_max} > ceiling {ceiling}"

        budget = deploy.get("budget") or {}
        sum_max = int(budget.get("sum_max", 0))
        new_sum_max = sum_max - cur_max + next_max
        max_inst = budget.get("max_instances")
        pool_total = budget.get("pool_total")
        cap = int(max_inst) if max_inst is not None else (int(pool_total) if pool_total is not None else None)
        if cap is not None and next_max > cur_max and new_sum_max > cap:
            return False, f"over_budget: sum_max {new_sum_max} > cap {cap}"

        if host_caps:
            host = str(st.get("host") or "")
            if host in host_caps and next_max > cur_max and next_max > host_caps[host]:
                return False, f"host_full: stage max {next_max} > host {host!r} cap {host_caps[host]}"
        return True, "ok"

    if action.verb == "move":
        hosts = [h.get("name") for h in (deploy.get("hosts") or []) if isinstance(h, dict)]
        if not action.target_host or action.target_host not in hosts:
            return False, f"unknown_host: {action.target_host!r} not in {hosts}"
        cur_host = st.get("host")
        if cur_host == action.target_host:
            return False, f"already_on_host: {action.stage} already on {cur_host!r}"
        if host_caps and action.target_host in host_caps:
            cap = host_caps[action.target_host]
            demand = stage_active_demand(st)
            on_target = [s for s in stages.values() if s.get("host") == action.target_host]
            target_used = sum(stage_active_demand(s) for s in on_target)
            if (
                fusion_partner
                and fusion_partner in stages
                and stages[fusion_partner].get("host") == action.target_host
            ):
                p_demand = stage_active_demand(stages[fusion_partner])
                other_used = target_used - p_demand
                min_needed = sum(stage_min_slots(s) for s in on_target) + stage_min_slots(st)
                projected = max(min_needed, other_used + max(demand, p_demand))
            else:
                projected = target_used + demand
            if projected > cap:
                return False, f"host_full: target {action.target_host!r} cap {cap} exceeded (projected {projected})"
        return True, "ok"

    return False, "unreachable"
