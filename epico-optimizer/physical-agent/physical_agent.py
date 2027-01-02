#!/usr/bin/env python3
"""Physical Agent (`role="physical"`): fast `set-scaling` loop + slow `move` planner + hints."""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
PARENT = HERE.parent
if str(PARENT) not in sys.path:
    sys.path.insert(0, str(PARENT))

from common.agent_log import AgentLogger  # noqa: E402
from common.control_client import ControlError, RoleControlClient, UnreachableError  # noqa: E402
from common.hints import HintBus, build_hint_bus  # noqa: E402
from common.history import CooldownTracker, RollingHistory  # noqa: E402
from common.schemas import (  # noqa: E402
    PHYSICAL_TO_LOGICAL_HINTS,
    ROLE_PHYSICAL,
    Hint,
    PhysicalAction,
    stage_active_demand,
    validate_physical_action,
)


def parse_host_caps(raw: str | None) -> dict[str, int]:
    """Parse `hostA:16,hostB:16` into `{host: max_replica_slots}`."""
    if not raw:
        return {}
    out: dict[str, int] = {}
    for item in raw.split(","):
        item = item.strip()
        if not item or ":" not in item:
            continue
        host, cap_s = item.split(":", 1)
        host = host.strip()
        try:
            cap = int(cap_s.strip())
        except ValueError:
            continue
        if host and cap > 0:
            out[host] = cap
    return out


def _parse_bool(raw: str | None, default: bool = False) -> bool:
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _extract_thinking_and_json(
    content: str,
    reasoning_content: str | None = None,
) -> tuple[dict[str, Any] | None, str, str | None]:
    """Strip optional `<think>...</think>` blocks and extract the first JSON object."""
    reasoning_parts: list[str] = []
    if reasoning_content:
        reasoning_parts.append(str(reasoning_content).strip())

    cleaned = content or ""
    think_matches = re.findall(r"<think>(.*?)</think>", cleaned, flags=re.DOTALL | re.IGNORECASE)
    for m in think_matches:
        if m.strip():
            reasoning_parts.append(m.strip())
    cleaned = re.sub(r"<think>.*?</think>", "", cleaned, flags=re.DOTALL | re.IGNORECASE).strip()

    # Handle truncated unclosed <think> block (e.g., max_tokens hit mid-thought)
    if "<think>" in cleaned.lower():
        idx = cleaned.lower().find("<think>")
        reasoning_parts.append(cleaned[idx + 7 :].strip())
        cleaned = cleaned[:idx].strip()

    reasoning = "\n".join(p for p in reasoning_parts if p)

    if not cleaned:
        return None, reasoning, "empty_content"

    # Strip markdown code fences if present.
    fence = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", cleaned, flags=re.DOTALL | re.IGNORECASE)
    candidate_str = fence.group(1) if fence else cleaned

    try:
        obj = json.loads(candidate_str)
        if isinstance(obj, dict):
            return obj, reasoning, None
    except json.JSONDecodeError:
        pass

    # Fallback: locate the first balanced JSON object in the text.
    start = candidate_str.find("{")
    if start != -1:
        depth = 0
        in_str = False
        esc = False
        for i in range(start, len(candidate_str)):
            ch = candidate_str[i]
            if in_str:
                if esc:
                    esc = False
                elif ch == "\\":
                    esc = True
                elif ch == '"':
                    in_str = False
            else:
                if ch == '"':
                    in_str = True
                elif ch == "{":
                    depth += 1
                elif ch == "}":
                    depth -= 1
                    if depth == 0:
                        try:
                            obj = json.loads(candidate_str[start : i + 1])
                            if isinstance(obj, dict):
                                return obj, reasoning, None
                        except json.JSONDecodeError:
                            break
    return None, reasoning, "json_parse_error"


PHYSICAL_LLM_SYSTEM_PROMPT = """You are Epico's Physical Agent controlling replica scaling and cross-host stage placement in a live distributed stream-processing cluster.

Closed action grammar — choose EXACTLY ONE verb per tick:
1. "set-scaling": adjust a stage's scaling bounds (`stage`, `min_replicas`, `max_replicas`, `queue_up`).
2. "move": migrate a live stage to another host (`stage`, `target_host`).
3. "hold": make no change this tick.

Hard rules (violating any rule causes rejection):
- `stage` must be a live stage name from `stages`.
- For `set-scaling`:
  - `scale_ready` must be true for that stage.
  - `1 <= min_replicas <= max_replicas`, `queue_up > 0`.
  - If `ceiling` is not null, `max_replicas <= ceiling`.
  - Increasing `max_replicas` requires `budget.free_budget >= (max_replicas - current_max)` AND `max_replicas <= host.cap`. If `budget.free_budget == 0`, you may first reclaim slots from an idle stage (low util, low queue_depth, `max > max(min, replicas, 1)`).
- For `move`:
  - `move_ready` must be true and `locked_by_fusion_plan` must be false.
  - `target_host` must be in `hosts`, differ from `stage.host`, have `saturated == false`, and have `free_slots >= stage.active_demand` (unless `free_slots` is null).
  - Moving `stage` to `target_host` must NOT co-locate any pair listed in `keep_apart_pairs`.

Optimization priorities:
1. Relieve pressured stages (`pinned_at_max`, `at_max` with high `util`/`queue_depth`, or `attainment == "violated"`) via `set-scaling` or `move` off saturated hosts.
2. Satisfy `prefer_colocate` hints from the Logical Agent by moving one endpoint onto the other's host when capacity allows (enables fusion and removes cross-host traffic).
3. Reduce cross-host traffic on high-rate edges without saturating hosts.
4. Hold when balanced, cooling down, or no safe improvement exists.

Optional advisory hints (`emit_hints` list, may be empty):
- `{"kind": "pressure_split_candidate", "payload": {"fused_stage": "<name>", "halves": ["<a>","<b>"], "host_id": "<host>", "reason": "binpack_blocked"}}` when a fused stage on a tight/saturated host cannot fit on any other host as a whole.
- `{"kind": "scale_ceiling_hit", "payload": {"stage": "<name>", "current_replicas": <int>, "limit_type": "spsc_boot_max"|"host_full"|"budget"}}` when a pressured stage cannot scale further.
- `{"kind": "colocate_feedback", "payload": {"edge": ["<a>","<b>"], "status": "rejected", "reason": "no_headroom"|"cooldown"}}` when a `prefer_colocate` hint cannot be satisfied.

Reply ONLY with a single JSON object matching this exact schema:
{"verb":"set-scaling"|"move"|"hold","stage":null|"<name>","min_replicas":null|<int>,"max_replicas":null|<int>,"queue_up":null|<float>,"target_host":null|"<host>","triggered_by_hints":["<hint_id>"],"emit_hints":[],"reason":"<concise reason>"}"""


@dataclass
class PhysicalConfig:
    fast_tick_s: float = 1.5
    slow_tick_s: float = 6.0
    scale_step: int = 2
    scale_cooldown_s: float = 3.0
    move_cooldown_s: float = 12.0
    move_settle_s: float = 4.0
    move_threshold: float = 1.0
    cpu_high_watermark: float = 85.0
    mode: str = "rule"  # "rule" | "llm"
    llm_base_url: str = "http://127.0.0.1:8080/v1"
    llm_api_key: str = "local"
    llm_model: str = "qwen"
    llm_thinking: bool = False
    llm_timeout_s: float = 30.0
    llm_max_tokens: int | None = None
    llm_temperature: float | None = None
    llm_fallback_to_rule: bool = False
    apply: bool = True
    submit_hold: bool = False
    window_s: int = 5


class PhysicalPolicy:
    """Two-timescale Physical Agent decision engine (Scaling Loop + Placement Planner)."""

    def __init__(
        self,
        cfg: PhysicalConfig,
        host_caps: dict[str, int] | None = None,
    ) -> None:
        self.cfg = cfg
        self.host_caps = dict(host_caps or {})
        self.scale_cd = CooldownTracker(flip_window_s=60.0)
        self.move_cd = CooldownTracker(flip_window_s=180.0)
        self._last_slow_t_s: float = -1e9
        self._last_slack_t_s: float = -1e9
        self.last_llm_meta: dict[str, Any] | None = None

    @staticmethod
    def _logical_to_physical(stage_name: str, stages: dict[str, dict[str, Any]]) -> str | None:
        if stage_name in stages:
            return stage_name
        for name, st in stages.items():
            halves = st.get("fused_from") or []
            if stage_name in halves:
                return name
        return None

    @staticmethod
    def _logical_members(stage: dict[str, Any]) -> set[str]:
        halves = stage.get("fused_from") or []
        return set(halves) if halves else {str(stage.get("name", ""))}

    def _host_headroom(
        self,
        deploy: dict[str, Any],
        stages: dict[str, dict[str, Any]],
    ) -> tuple[dict[str, int | None], dict[str, bool], list[str]]:
        hosts = [h for h in (deploy.get("hosts") or []) if isinstance(h, dict) and h.get("name")]
        used_by_host: dict[str, int] = {}
        for st in stages.values():
            hname = str(st.get("host") or "")
            used_by_host[hname] = used_by_host.get(hname, 0) + stage_active_demand(st)

        free_slots: dict[str, int | None] = {}
        saturated: dict[str, bool] = {}
        tight: list[str] = []
        for h in hosts:
            name = str(h["name"])
            used = used_by_host.get(name, int(h.get("live_replicas") or 0))
            cpu = h.get("cpu_pct")
            cap = self.host_caps.get(name)
            free = (cap - used) if cap is not None else None
            is_sat = (cpu is not None and float(cpu) >= self.cfg.cpu_high_watermark) or (
                free is not None and free <= 0
            )
            free_slots[name] = free
            saturated[name] = is_sat
            if is_sat or (free is not None and free <= 1):
                tight.append(name)
        return free_slots, saturated, tight

    def decide(
        self,
        deploy: dict[str, Any],
        intents: dict[str, Any],
        active_hints: list[Hint],
        bus: HintBus,
        history: RollingHistory | None = None,
    ) -> tuple[PhysicalAction, list[Hint], list[ tuple[list[str], int] ]]:
        """Return `(chosen_action, emitted_hints, completed_colocate_edges_on_commit)`."""
        self.last_llm_meta = None
        gen = int(deploy.get("generation") or 0)
        t_s = float(deploy.get("t_s") or 0.0)
        attainment = str(deploy.get("attainment") or "unavailable")
        emitted: list[Hint] = []
        pending_colocate_completions: list[tuple[list[str], int]] = []

        if deploy.get("morph_in_flight"):
            return PhysicalAction.hold("morph_in_flight"), emitted, pending_colocate_completions

        stages = {
            str(s["name"]): s
            for s in (deploy.get("stages") or [])
            if isinstance(s, dict) and s.get("name")
        }
        hosts = [str(h["name"]) for h in (deploy.get("hosts") or []) if isinstance(h, dict) and h.get("name")]
        free_slots, saturated, tight_hosts = self._host_headroom(deploy, stages)
        budget = deploy.get("budget") or {}
        sum_max = int(budget.get("sum_max") or 0)
        max_inst = budget.get("max_instances")
        pool_total = budget.get("pool_total")
        eff_cap = int(max_inst) if max_inst is not None else (int(pool_total) if pool_total is not None else None)
        free_budget = (eff_cap - sum_max) if eff_cap is not None else 999_999

        # Periodic cluster_slack summary to Logical Agent.
        if (t_s - self._last_slack_t_s) >= 6.0:
            self._last_slack_t_s = t_s
            free_hosts_cnt = sum(1 for h in hosts if not saturated.get(h, False))
            h_slack = bus.emit(
                kind="cluster_slack",
                gen=gen,
                dedupe_key="cluster_slack",
                payload={
                    "free_hosts_count": free_hosts_cnt,
                    "tight_hosts": tight_hosts,
                    "budget_remaining": None if eff_cap is None else max(0, free_budget),
                },
                ttl_s=15.0,
                priority="low",
            )
            if h_slack:
                emitted.append(h_slack)

        if self.cfg.mode == "llm":
            llm_action = self._decide_llm(
                deploy=deploy,
                intents=intents,
                stages=stages,
                hosts=hosts,
                free_slots=free_slots,
                saturated=saturated,
                sum_max=sum_max,
                eff_cap=eff_cap,
                free_budget=free_budget,
                active_hints=active_hints,
                history=history,
                gen=gen,
                t_s=t_s,
                attainment=attainment,
                bus=bus,
                emitted=emitted,
                pending_colocate_completions=pending_colocate_completions,
            )
            if llm_action is not None:
                return llm_action, emitted, pending_colocate_completions
            if not self.cfg.llm_fallback_to_rule:
                return PhysicalAction.hold("llm_hold_on_error"), emitted, pending_colocate_completions

        # ── Loop A: Fast Scaling Loop ────────────────────────────────────────
        scale_action, wake_placement = self._decide_scaling(
            deploy=deploy,
            intents=intents,
            stages=stages,
            free_slots=free_slots,
            saturated=saturated,
            free_budget=free_budget,
            gen=gen,
            t_s=t_s,
            attainment=attainment,
            bus=bus,
            emitted=emitted,
        )
        if scale_action is not None:
            return scale_action, emitted, pending_colocate_completions

        # ── Loop B: Slow Placement Planner (`move`) ──────────────────────────
        has_urgent_hint = any(
            h.kind in ("prefer_colocate", "unscalable_bottleneck") and h.priority == "high"
            for h in active_hints
        ) or any(h.kind == "prefer_colocate" for h in active_hints)
        due_slow = (t_s - self._last_slow_t_s) >= self.cfg.slow_tick_s
        if not (due_slow or wake_placement or has_urgent_hint):
            return PhysicalAction.hold("fast tick balanced"), emitted, pending_colocate_completions

        self._last_slow_t_s = t_s
        move_action = self._decide_placement(
            deploy=deploy,
            stages=stages,
            hosts=hosts,
            free_slots=free_slots,
            saturated=saturated,
            active_hints=active_hints,
            gen=gen,
            t_s=t_s,
            attainment=attainment,
            bus=bus,
            emitted=emitted,
            pending_colocate_completions=pending_colocate_completions,
        )
        if move_action is not None:
            return move_action, emitted, pending_colocate_completions

        return PhysicalAction.hold("no profitable scaling or placement change"), emitted, pending_colocate_completions

    def _decide_scaling(
        self,
        *,
        deploy: dict[str, Any],
        intents: dict[str, Any],
        stages: dict[str, dict[str, Any]],
        free_slots: dict[str, int | None],
        saturated: dict[str, bool],
        free_budget: int,
        gen: int,
        t_s: float,
        attainment: str,
        bus: HintBus,
        emitted: list[Hint],
    ) -> tuple[PhysicalAction | None, bool]:
        _ = intents
        wake_placement = False

        pressured: list[dict[str, Any]] = []
        for st in stages.values():
            pinned = bool(st.get("pinned_at_max"))
            at_max = bool(st.get("at_max"))
            util = float(st.get("util") or 0.0)
            qd = int(st.get("queue_depth") or 0)
            sc = st.get("scaling") or {}
            q_up = float(sc.get("queue_up") or 50.0)
            if pinned or (at_max and (util >= 0.85 or qd >= q_up or attainment == "violated")):
                pressured.append(st)

        pressured.sort(
            key=lambda s: (
                not bool(s.get("backpressured")),
                bool(s.get("pinned_at_max")),
                float(s.get("util") or 0.0),
                int(s.get("queue_depth") or 0),
            ),
            reverse=True,
        )

        for st in pressured:
            name = str(st["name"])
            host = str(st.get("host") or "")
            sc = st.get("scaling") or {}
            cur_min = int(sc.get("min") or 1)
            cur_max = int(sc.get("max") or 1)
            cur_q = float(sc.get("queue_up") or 50.0)
            ceiling = sc.get("ceiling")
            live = int(st.get("replicas") or 0)
            pv = st.get("placement_version")

            ready, _ = self.scale_cd.is_ready(f"scale:{name}", self.cfg.scale_cooldown_s, t_s)
            if not ready:
                continue

            # 1. Check SPSC boot-time mesh ceiling.
            if ceiling is not None and cur_max >= int(ceiling):
                h = bus.emit(
                    kind="scale_ceiling_hit",
                    gen=gen,
                    dedupe_key=f"ceiling:{name}",
                    payload={
                        "stage": name,
                        "current_replicas": live,
                        "limit_type": "spsc_boot_max",
                    },
                    ttl_s=20.0,
                    priority="high" if attainment == "violated" else "normal",
                )
                if h:
                    emitted.append(h)
                continue

            # 2. Check host capacity / saturation.
            h_free = free_slots.get(host)
            if saturated.get(host, False) or (h_free is not None and h_free <= 0):
                wake_placement = True
                h = bus.emit(
                    kind="scale_ceiling_hit",
                    gen=gen,
                    dedupe_key=f"ceiling:{name}",
                    payload={
                        "stage": name,
                        "current_replicas": live,
                        "limit_type": "host_full",
                    },
                    ttl_s=20.0,
                    priority="high",
                )
                if h:
                    emitted.append(h)
                continue

            # 3. Check cluster replica budget; try donor reclamation if full.
            if free_budget <= 0:
                donor = self._find_budget_donor(stages, exclude=name, t_s=t_s)
                if donor is not None:
                    d_name, next_d_max = donor
                    d_st = stages[d_name]
                    d_sc = d_st.get("scaling") or {}
                    cand = PhysicalAction(
                        verb="set-scaling",
                        stage=d_name,
                        min_replicas=int(d_sc.get("min") or 1),
                        max_replicas=next_d_max,
                        queue_up=float(d_sc.get("queue_up") or 50.0),
                        expect_placement_version=d_st.get("placement_version"),
                        reason=f"reclaim budget from idle {d_name} for pressured {name}",
                    )
                    ok, _ = validate_physical_action(cand, deploy, self.host_caps)
                    if ok:
                        return cand, wake_placement

                h = bus.emit(
                    kind="scale_ceiling_hit",
                    gen=gen,
                    dedupe_key=f"ceiling:{name}",
                    payload={
                        "stage": name,
                        "current_replicas": live,
                        "limit_type": "budget",
                    },
                    ttl_s=20.0,
                    priority="high",
                )
                if h:
                    emitted.append(h)
                continue

            # 4. Compute safe scale-up target within ceiling, host, and budget.
            step = max(1, self.cfg.scale_step)
            add = min(step, free_budget)
            if h_free is not None:
                add = min(add, h_free)
            if ceiling is not None:
                add = min(add, int(ceiling) - cur_max)
            if add <= 0:
                continue

            next_max = cur_max + add
            cand = PhysicalAction(
                verb="set-scaling",
                stage=name,
                min_replicas=cur_min,
                max_replicas=next_max,
                queue_up=cur_q,
                expect_placement_version=int(pv) if pv is not None else None,
                reason=f"stage {name} pinned/at_max ({live}/{cur_max}, q={st.get('queue_depth')})",
            )
            ok, _ = validate_physical_action(cand, deploy, self.host_caps)
            if ok:
                return cand, wake_placement

        return None, wake_placement

    def _find_budget_donor(
        self,
        stages: dict[str, dict[str, Any]],
        exclude: str,
        t_s: float,
    ) -> tuple[str, int] | None:
        donors: list[tuple[int, float, str, int]] = []
        for name, st in stages.items():
            if name == exclude:
                continue
            ready, _ = self.scale_cd.is_ready(f"scale:{name}", self.cfg.scale_cooldown_s, t_s)
            if not ready:
                continue
            sc = st.get("scaling") or {}
            cur_min = int(sc.get("min") or 1)
            cur_max = int(sc.get("max") or 1)
            q_up = float(sc.get("queue_up") or 50.0)
            live = int(st.get("replicas") or 0)
            qd = int(st.get("queue_depth") or 0)
            util = float(st.get("util") or 0.0)
            floor = max(1, cur_min, live)
            slack = cur_max - floor
            if slack > 0 and qd < 0.25 * q_up and not st.get("backpressured"):
                give = min(self.cfg.scale_step, slack)
                donors.append((slack, -util, name, cur_max - give))
        if not donors:
            return None
        donors.sort(reverse=True)
        _, _, d_name, new_max = donors[0]
        return d_name, new_max

    def _decide_placement(
        self,
        *,
        deploy: dict[str, Any],
        stages: dict[str, dict[str, Any]],
        hosts: list[str],
        free_slots: dict[str, int | None],
        saturated: dict[str, bool],
        active_hints: list[Hint],
        gen: int,
        t_s: float,
        attainment: str,
        bus: HintBus,
        emitted: list[Hint],
        pending_colocate_completions: list[tuple[list[str], int]],
    ) -> PhysicalAction | None:
        now_wall = time.time()

        # 1. Extract soft locks (`fusion_plan`) and `prefer_keep_apart` constraints.
        locked_stages: set[str] = set()
        keep_apart: list[set[str]] = []
        colocate_hints: list[Hint] = []

        for h in active_hints:
            if h.kind == "fusion_plan" and h.gen == gen:
                for st_name in h.payload.get("stages") or []:
                    phys = self._logical_to_physical(str(st_name), stages)
                    if phys:
                        locked_stages.add(phys)
            elif h.kind == "prefer_keep_apart":
                until = float(h.payload.get("avoid_until_s") or (h.created_at_s + h.ttl_s))
                if now_wall <= until:
                    pair_set = {str(x) for x in (h.payload.get("stages") or []) if x}
                    if len(pair_set) >= 2:
                        keep_apart.append(pair_set)
            elif h.kind == "prefer_colocate":
                colocate_hints.append(h)

        # 2. Check fused stages for `binpack_blocked` -> emit `pressure_split_candidate`.
        for name, st in stages.items():
            halves = st.get("fused_from") or []
            if len(halves) < 2:
                continue
            cur_host = str(st.get("host") or "")
            st_demand = stage_active_demand(st)
            host_is_tight = saturated.get(cur_host, False) or (
                free_slots.get(cur_host) is not None and (free_slots[cur_host] or 0) <= 0
            )
            stage_hot = bool(st.get("at_max")) or bool(st.get("pinned_at_max")) or attainment == "violated" or saturated.get(cur_host, False)
            if not (host_is_tight and stage_hot):
                continue

            other_hosts = [h for h in hosts if h != cur_host]
            any_single_fits = any(
                not saturated.get(oh, False)
                and (free_slots.get(oh) is None or (free_slots[oh] or 0) >= st_demand)
                for oh in other_hosts
            )
            half_need = max(1, math.ceil(st_demand / 2))
            any_half_fits = any(
                not saturated.get(oh, False)
                and (free_slots.get(oh) is None or (free_slots[oh] or 0) >= half_need)
                for oh in other_hosts
            )
            if not any_single_fits and (any_half_fits or not other_hosts):
                host_obj = next((x for x in (deploy.get("hosts") or []) if x.get("name") == cur_host), {})
                h_split = bus.emit(
                    kind="pressure_split_candidate",
                    gen=gen,
                    dedupe_key=f"split_pressure:{name}",
                    payload={
                        "fused_stage": name,
                        "halves": halves,
                        "host_id": cur_host,
                        "cpu_util": host_obj.get("cpu_pct"),
                        "stage_max": st_demand,
                        "reason": "binpack_blocked",
                    },
                    ttl_s=40.0,
                    priority="high",
                )
                if h_split:
                    emitted.append(h_split)

        if len(hosts) <= 1:
            for ch in colocate_hints:
                edge = ch.payload.get("edge") or []
                if len(edge) == 2:
                    pa = self._logical_to_physical(str(edge[0]), stages)
                    pb = self._logical_to_physical(str(edge[1]), stages)
                    if pa and pb and stages[pa].get("host") == stages[pb].get("host"):
                        fb = bus.emit(
                            kind="colocate_feedback",
                            gen=gen,
                            dedupe_key=f"coloc_fb:{edge[0]}->{edge[1]}",
                            payload={"edge": edge, "status": "completed", "reason": "done"},
                            ttl_s=20.0,
                        )
                        if fb:
                            emitted.append(fb)
            return None

        # 3. Acknowledge already-colocated hints & evaluate feasible co-locations.
        active_coloc_targets: list[tuple[str, str, Hint]] = []
        for ch in colocate_hints:
            edge = ch.payload.get("edge") or []
            if len(edge) != 2:
                continue
            pa = self._logical_to_physical(str(edge[0]), stages)
            pb = self._logical_to_physical(str(edge[1]), stages)
            if not pa or not pb:
                continue
            ha = str(stages[pa].get("host") or "")
            hb = str(stages[pb].get("host") or "")
            if ha == hb:
                fb = bus.emit(
                    kind="colocate_feedback",
                    gen=gen,
                    dedupe_key=f"coloc_fb:{edge[0]}->{edge[1]}",
                    payload={"edge": edge, "status": "completed", "reason": "done"},
                    ttl_s=20.0,
                )
                if fb:
                    emitted.append(fb)
            else:
                active_coloc_targets.append((pa, pb, ch))

        # 4. Score all feasible `(stage -> target_host)` moves.
        edges = [e for e in (deploy.get("edges") or []) if isinstance(e, dict) and not e.get("inside_fused")]
        max_edge_rate = max([float(e.get("rate_eps") or 0.0) for e in edges] + [1.0])

        def violates_keep_apart(moving_stage: str, dst_host: str) -> bool:
            moving_members = self._logical_members(stages[moving_stage])
            dst_members: set[str] = set()
            for other_name, other_st in stages.items():
                if other_name == moving_stage:
                    continue
                if other_st.get("host") == dst_host:
                    dst_members |= self._logical_members(other_st)
            combined = moving_members | dst_members
            return any(pair.issubset(combined) for pair in keep_apart)

        best_score = self.cfg.move_threshold
        best_action: PhysicalAction | None = None
        best_satisfied_edges: list[list[str]] = []
        feasible_coloc_hints: set[str] = set()

        for name, st in stages.items():
            if name in locked_stages:
                continue
            ready, _ = self.move_cd.is_ready(
                f"move:{name}",
                self.cfg.move_cooldown_s,
                t_s,
                global_settle_s=self.cfg.move_settle_s,
            )
            if not ready:
                continue

            cur_host = str(st.get("host") or "")
            st_demand = stage_active_demand(st)
            live = int(st.get("replicas") or 0)
            st_members = self._logical_members(st)

            for dst in hosts:
                if dst == cur_host:
                    continue
                if violates_keep_apart(name, dst):
                    continue

                dst_free = free_slots.get(dst)
                if saturated.get(dst, False):
                    continue
                if dst_free is not None and dst_free < st_demand:
                    continue

                cand = PhysicalAction(verb="move", stage=name, target_host=dst)
                ok, _ = validate_physical_action(cand, deploy, self.host_caps)
                if not ok:
                    continue

                # Term 1: Host saturation / keep-apart relief.
                relief = 0.0
                if saturated.get(cur_host, False):
                    relief += 3.0
                elif free_slots.get(cur_host) is not None and (free_slots[cur_host] or 0) <= 0:
                    relief += 1.8
                cur_members_on_host: set[str] = set()
                for o_name, o_st in stages.items():
                    if o_st.get("host") == cur_host:
                        cur_members_on_host |= self._logical_members(o_st)
                if any(pair.issubset(cur_members_on_host) and bool(pair & st_members) for pair in keep_apart):
                    relief += 2.8

                # Term 2: Cross-host traffic reduction (`zmq` -> local ring).
                net_saved = 0.0
                for e in edges:
                    u_phys = self._logical_to_physical(str(e.get("from", "")), stages)
                    v_phys = self._logical_to_physical(str(e.get("to", "")), stages)
                    if not u_phys or not v_phys or u_phys == v_phys:
                        continue
                    rate_norm = 0.3 + 0.7 * (float(e.get("rate_eps") or 0.0) / max_edge_rate)
                    if u_phys == name:
                        other_h = stages[v_phys].get("host")
                    elif v_phys == name:
                        other_h = stages[u_phys].get("host")
                    else:
                        continue
                    was_local = other_h == cur_host
                    now_local = other_h == dst
                    if now_local and not was_local:
                        net_saved += rate_norm
                    elif was_local and not now_local:
                        net_saved -= rate_norm

                # Term 3: Co-location bonus from Logical Agent hints.
                coloc_bonus = 0.0
                trig_ids: list[str] = []
                sat_edges: list[list[str]] = []
                for pa, pb, ch in active_coloc_targets:
                    partner = pb if pa == name else (pa if pb == name else None)
                    if partner and stages[partner].get("host") == dst:
                        feasible_coloc_hints.add(ch.hint_id)
                        f_score = float(ch.payload.get("fusion_score") or 1.0)
                        prio_w = 1.5 if ch.priority == "high" else 1.0
                        coloc_bonus += 2.2 * prio_w * min(max(f_score, 0.5), 2.0)
                        trig_ids.append(ch.hint_id)
                        edge_raw = ch.payload.get("edge") or []
                        if len(edge_raw) == 2:
                            sat_edges.append([str(edge_raw[0]), str(edge_raw[1])])

                # Term 4: Migration disruption cost.
                mig_cost = 0.6 + 0.08 * live

                score = 1.5 * relief + 1.4 * net_saved + coloc_bonus - mig_cost
                if score > best_score:
                    reasons: list[str] = []
                    if coloc_bonus > 0:
                        reasons.append(f"co-locate for hint ({coloc_bonus:+.2f})")
                    if relief > 0:
                        reasons.append(f"relieve {cur_host} ({relief:+.2f})")
                    if abs(net_saved) > 0.05:
                        reasons.append(f"net={net_saved:+.2f}")
                    cand.score = round(score, 3)
                    cand.triggered_by_hints = trig_ids
                    cand.reason = ", ".join(reasons) or f"score={score:.2f}"
                    best_score = score
                    best_action = cand
                    best_satisfied_edges = sat_edges

        # 5. Send explicit `rejected` feedback for any `prefer_colocate` hint with zero headroom.
        for pa, pb, ch in active_coloc_targets:
            if ch.hint_id in feasible_coloc_hints:
                continue
            edge = ch.payload.get("edge") or []
            ready_a, _ = self.move_cd.is_ready(f"move:{pa}", self.cfg.move_cooldown_s, t_s)
            ready_b, _ = self.move_cd.is_ready(f"move:{pb}", self.cfg.move_cooldown_s, t_s)
            reason = "cooldown" if not (ready_a or ready_b) else "no_headroom"
            fb = bus.emit(
                kind="colocate_feedback",
                gen=gen,
                dedupe_key=f"coloc_fb:{edge[0]}->{edge[1]}",
                payload={"edge": edge, "status": "rejected", "reason": reason},
                ttl_s=25.0,
            )
            if fb:
                emitted.append(fb)

        if best_action is not None and best_action.stage and best_action.target_host:
            src_host = str(stages[best_action.stage].get("host") or "")
            dn = bus.emit(
                kind="host_drain_notice",
                gen=gen,
                dedupe_key=f"drain:{best_action.stage}",
                payload={
                    "stage": best_action.stage,
                    "from_host": src_host,
                    "to_host": best_action.target_host,
                    "eta_s": 2.0,
                },
                ttl_s=10.0,
                priority="high",
            )
            if dn:
                emitted.append(dn)
            for edge in best_satisfied_edges:
                fb = bus.emit(
                    kind="colocate_feedback",
                    gen=gen,
                    dedupe_key=f"coloc_fb:{edge[0]}->{edge[1]}",
                    payload={"edge": edge, "status": "planned", "reason": "moving"},
                    ttl_s=15.0,
                )
                if fb:
                    emitted.append(fb)
                pending_colocate_completions.append((edge, gen + 1))

        return best_action

    def _decide_llm(
        self,
        *,
        deploy: dict[str, Any],
        intents: dict[str, Any],
        stages: dict[str, dict[str, Any]],
        hosts: list[str],
        free_slots: dict[str, int | None],
        saturated: dict[str, bool],
        sum_max: int,
        eff_cap: int | None,
        free_budget: int,
        active_hints: list[Hint],
        history: RollingHistory | None,
        gen: int,
        t_s: float,
        attainment: str,
        bus: HintBus,
        emitted: list[Hint],
        pending_colocate_completions: list[tuple[list[str], int]],
    ) -> PhysicalAction | None:
        """Direct-action LLM proposer calling an OpenAI-compatible server (e.g. llama-server)."""
        now_wall = time.time()

        # Extract soft locks, keep-apart pairs, and co-location hints.
        locked_stages: set[str] = set()
        keep_apart: list[set[str]] = []
        active_coloc_targets: list[tuple[str, str, Hint]] = []

        for h in active_hints:
            if h.kind == "fusion_plan" and h.gen == gen:
                for st_name in h.payload.get("stages") or []:
                    phys = self._logical_to_physical(str(st_name), stages)
                    if phys:
                        locked_stages.add(phys)
            elif h.kind == "prefer_keep_apart":
                until = float(h.payload.get("avoid_until_s") or (h.created_at_s + h.ttl_s))
                if now_wall <= until:
                    pair_set = {str(x) for x in (h.payload.get("stages") or []) if x}
                    if len(pair_set) >= 2:
                        keep_apart.append(pair_set)
            elif h.kind == "prefer_colocate":
                edge = h.payload.get("edge") or []
                if len(edge) != 2:
                    continue
                pa = self._logical_to_physical(str(edge[0]), stages)
                pb = self._logical_to_physical(str(edge[1]), stages)
                if not pa or not pb:
                    continue
                if stages[pa].get("host") == stages[pb].get("host"):
                    fb = bus.emit(
                        kind="colocate_feedback",
                        gen=gen,
                        dedupe_key=f"coloc_fb:{edge[0]}->{edge[1]}",
                        payload={"edge": edge, "status": "completed", "reason": "done"},
                        ttl_s=20.0,
                    )
                    if fb:
                        emitted.append(fb)
                else:
                    active_coloc_targets.append((pa, pb, h))

        # Build compact host/stage/edge observation for the LLM.
        used_by_host: dict[str, int] = {}
        for st in stages.values():
            hname = str(st.get("host") or "")
            used_by_host[hname] = used_by_host.get(hname, 0) + stage_active_demand(st)

        hosts_obs: list[dict[str, Any]] = []
        for h in (deploy.get("hosts") or []):
            if not isinstance(h, dict) or not h.get("name"):
                continue
            hname = str(h["name"])
            hosts_obs.append({
                "name": hname,
                "cpu_pct": round(float(h["cpu_pct"]), 1) if h.get("cpu_pct") is not None else None,
                "live_replicas": int(h.get("live_replicas") or 0),
                "active_demand": used_by_host.get(hname, 0),
                "cap": self.host_caps.get(hname),
                "free_slots": free_slots.get(hname),
                "saturated": saturated.get(hname, False),
            })

        stages_obs: list[dict[str, Any]] = []
        for name, st in stages.items():
            sc = st.get("scaling") or {}
            scale_ready, _ = self.scale_cd.is_ready(f"scale:{name}", self.cfg.scale_cooldown_s, t_s)
            move_ready, _ = self.move_cd.is_ready(
                f"move:{name}",
                self.cfg.move_cooldown_s,
                t_s,
                global_settle_s=self.cfg.move_settle_s,
            )
            stages_obs.append({
                "name": name,
                "host": st.get("host"),
                "fused_from": st.get("fused_from") or [],
                "replicas": int(st.get("replicas") or 0),
                "active_demand": stage_active_demand(st),
                "min": int(sc.get("min") or 1),
                "max": int(sc.get("max") or 1),
                "ceiling": sc.get("ceiling"),
                "queue_up": float(sc.get("queue_up") or 50.0),
                "util": round(float(st.get("util") or 0.0), 3),
                "queue_depth": int(st.get("queue_depth") or 0),
                "at_max": bool(st.get("at_max")),
                "pinned_at_max": bool(st.get("pinned_at_max")),
                "backpressured": bool(st.get("backpressured")),
                "locked_by_fusion_plan": name in locked_stages,
                "scale_ready": scale_ready,
                "move_ready": move_ready,
            })

        edges_obs: list[dict[str, Any]] = []
        for e in (deploy.get("edges") or []):
            if not isinstance(e, dict) or e.get("inside_fused"):
                continue
            u_phys = self._logical_to_physical(str(e.get("from", "")), stages)
            v_phys = self._logical_to_physical(str(e.get("to", "")), stages)
            u_host = stages[u_phys].get("host") if u_phys in stages else None
            v_host = stages[v_phys].get("host") if v_phys in stages else None
            edges_obs.append({
                "from": e.get("from"),
                "to": e.get("to"),
                "from_host": u_host,
                "to_host": v_host,
                "cross_host": bool(u_host and v_host and u_host != v_host),
                "rate_eps": round(float(e.get("rate_eps") or 0.0), 1),
                "p50_us": round(float(e.get("p50_us") or 0.0), 1),
            })

        recent_obs: list[dict[str, Any]] = []
        if history is not None:
            for item in history.recent(5):
                act_d = item.get("action") or {}
                recent_obs.append({
                    "t_s": item.get("t_s"),
                    "gen": item.get("gen"),
                    "verb": act_d.get("verb"),
                    "stage": act_d.get("stage"),
                    "target_host": act_d.get("target_host"),
                    "max_replicas": act_d.get("max_replicas"),
                    "outcome": item.get("outcome"),
                })

        obs: dict[str, Any] = {
            "t_s": round(t_s, 2),
            "generation": gen,
            "attainment": attainment,
            "intents": intents,
            "budget": {
                "sum_max": sum_max,
                "max_instances": eff_cap,
                "free_budget": None if eff_cap is None else max(0, free_budget),
            },
            "hosts": hosts_obs,
            "stages": stages_obs,
            "edges": edges_obs,
            "active_hints": [
                {
                    "hint_id": h.hint_id,
                    "kind": h.kind,
                    "priority": h.priority,
                    "payload": h.payload,
                }
                for h in active_hints
            ],
            "keep_apart_pairs": [sorted(p) for p in keep_apart],
            "recent_actions": recent_obs,
        }

        max_tokens = (
            self.cfg.llm_max_tokens
            if self.cfg.llm_max_tokens is not None
            else (2048 if self.cfg.llm_thinking else 512)
        )
        temperature = (
            self.cfg.llm_temperature
            if self.cfg.llm_temperature is not None
            else (0.6 if self.cfg.llm_thinking else 0.0)
        )

        req_payload: dict[str, Any] = {
            "model": self.cfg.llm_model,
            "temperature": temperature,
            "max_tokens": max_tokens,
            "chat_template_kwargs": {"enable_thinking": bool(self.cfg.llm_thinking)},
            "messages": [
                {"role": "system", "content": PHYSICAL_LLM_SYSTEM_PROMPT},
                {"role": "user", "content": json.dumps(obs, separators=(",", ":"))},
            ],
        }
        if not self.cfg.llm_thinking:
            req_payload["response_format"] = {"type": "json_object"}

        base_url = self.cfg.llm_base_url.rstrip("/")
        url = f"{base_url}/chat/completions"
        req = urllib.request.Request(
            url,
            data=json.dumps(req_payload).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {self.cfg.llm_api_key}",
            },
            method="POST",
        )

        meta: dict[str, Any] = {
            "model": self.cfg.llm_model,
            "thinking": bool(self.cfg.llm_thinking),
            "url": url,
            "latency_ms": 0.0,
            "prompt_tokens": None,
            "completion_tokens": None,
            "total_tokens": None,
            "reasoning_chars": 0,
            "parsed_ok": False,
            "validation_ok": False,
            "validation_error": None,
            "error": None,
        }
        t0 = time.perf_counter()
        try:
            with urllib.request.urlopen(req, timeout=self.cfg.llm_timeout_s) as resp:
                raw = json.loads(resp.read().decode("utf-8"))
        except (OSError, urllib.error.URLError, json.JSONDecodeError, ValueError) as exc:
            meta["latency_ms"] = round((time.perf_counter() - t0) * 1000.0, 2)
            meta["error"] = f"{type(exc).__name__}: {exc}"
            self.last_llm_meta = meta
            if self.cfg.llm_fallback_to_rule:
                return None
            return PhysicalAction.hold(f"llm_error({type(exc).__name__})")

        meta["latency_ms"] = round((time.perf_counter() - t0) * 1000.0, 2)
        usage = raw.get("usage") or {}
        if isinstance(usage, dict):
            meta["prompt_tokens"] = usage.get("prompt_tokens")
            meta["completion_tokens"] = usage.get("completion_tokens")
            meta["total_tokens"] = usage.get("total_tokens")

        try:
            msg = raw["choices"][0]["message"]
            content = str(msg.get("content") or "")
            reasoning_raw = msg.get("reasoning_content")
        except (KeyError, IndexError, TypeError) as exc:
            meta["error"] = f"bad_response_shape: {exc}"
            self.last_llm_meta = meta
            if self.cfg.llm_fallback_to_rule:
                return None
            return PhysicalAction.hold("llm_bad_response")

        parsed, reasoning_text, parse_err = _extract_thinking_and_json(content, reasoning_raw)
        meta["reasoning_chars"] = len(reasoning_text)
        if reasoning_text:
            meta["reasoning_preview"] = reasoning_text[:600]
        if parse_err or parsed is None:
            meta["error"] = parse_err or "json_parse_error"
            meta["raw_content_preview"] = content[:400]
            self.last_llm_meta = meta
            if self.cfg.llm_fallback_to_rule:
                return None
            return PhysicalAction.hold(f"llm_parse_error({meta['error']})")

        meta["parsed_ok"] = True
        verb = str(parsed.get("verb") or "hold").strip()
        stage_name = parsed.get("stage")
        stage_name = str(stage_name).strip() if stage_name is not None and str(stage_name).strip() else None
        target_host = parsed.get("target_host")
        target_host = str(target_host).strip() if target_host is not None and str(target_host).strip() else None
        reason = str(parsed.get("reason") or "").strip()
        trig_raw = parsed.get("triggered_by_hints") or []
        valid_hint_ids = {h.hint_id for h in active_hints}
        trig_ids = [str(x) for x in trig_raw if str(x) in valid_hint_ids] if isinstance(trig_raw, list) else []

        # Emit any valid optional advisory hints returned by the LLM.
        emit_raw = parsed.get("emit_hints") or []
        if isinstance(emit_raw, list):
            for eh in emit_raw[:4]:
                if not isinstance(eh, dict):
                    continue
                kind = str(eh.get("kind") or "")
                payload = eh.get("payload")
                if kind not in PHYSICAL_TO_LOGICAL_HINTS or not isinstance(payload, dict):
                    continue
                if kind in ("cluster_slack", "host_drain_notice"):
                    continue
                dedupe = f"llm:{kind}:{json.dumps(payload, sort_keys=True)[:64]}"
                h_out = bus.emit(
                    kind=kind,
                    gen=gen,
                    dedupe_key=dedupe,
                    payload=payload,
                    ttl_s=25.0,
                    priority="high" if kind == "pressure_split_candidate" else "normal",
                )
                if h_out:
                    emitted.append(h_out)

        if verb == "hold":
            meta["validation_ok"] = True
            self.last_llm_meta = meta
            return PhysicalAction.hold(f"llm: {reason or 'hold'}")

        if verb == "set-scaling":
            if not stage_name or stage_name not in stages:
                meta["validation_error"] = f"unknown_stage:{stage_name}"
                self.last_llm_meta = meta
                return None if self.cfg.llm_fallback_to_rule else PhysicalAction.hold(f"llm_invalid(unknown_stage:{stage_name})")
            scale_ready, cd_why = self.scale_cd.is_ready(f"scale:{stage_name}", self.cfg.scale_cooldown_s, t_s)
            if not scale_ready:
                meta["validation_error"] = f"cooldown:{cd_why}"
                self.last_llm_meta = meta
                return None if self.cfg.llm_fallback_to_rule else PhysicalAction.hold(f"llm_cooldown(scale:{stage_name})")
            st = stages[stage_name]
            sc = st.get("scaling") or {}
            try:
                min_r = int(parsed["min_replicas"]) if parsed.get("min_replicas") is not None else int(sc.get("min") or 1)
                max_r = int(parsed["max_replicas"]) if parsed.get("max_replicas") is not None else int(sc.get("max") or 1)
                q_up = float(parsed["queue_up"]) if parsed.get("queue_up") is not None else float(sc.get("queue_up") or 50.0)
            except (TypeError, ValueError) as exc:
                meta["validation_error"] = f"bad_scaling_types:{exc}"
                self.last_llm_meta = meta
                return None if self.cfg.llm_fallback_to_rule else PhysicalAction.hold("llm_invalid(bad_scaling_types)")
            pv = st.get("placement_version")
            cand = PhysicalAction(
                verb="set-scaling",
                stage=stage_name,
                min_replicas=min_r,
                max_replicas=max_r,
                queue_up=q_up,
                expect_placement_version=int(pv) if pv is not None else None,
                reason=f"llm: {reason}" if reason else "llm: set-scaling",
                triggered_by_hints=trig_ids,
            )
            ok, why = validate_physical_action(cand, deploy, self.host_caps)
            meta["validation_ok"] = ok
            if not ok:
                meta["validation_error"] = why
                self.last_llm_meta = meta
                return None if self.cfg.llm_fallback_to_rule else PhysicalAction.hold(f"llm_invalid({why})")
            self.last_llm_meta = meta
            return cand

        if verb == "move":
            if not stage_name or stage_name not in stages:
                meta["validation_error"] = f"unknown_stage:{stage_name}"
                self.last_llm_meta = meta
                return None if self.cfg.llm_fallback_to_rule else PhysicalAction.hold(f"llm_invalid(unknown_stage:{stage_name})")
            if stage_name in locked_stages:
                meta["validation_error"] = "locked_by_fusion_plan"
                self.last_llm_meta = meta
                return None if self.cfg.llm_fallback_to_rule else PhysicalAction.hold(f"llm_invalid(locked:{stage_name})")
            move_ready, cd_why = self.move_cd.is_ready(
                f"move:{stage_name}",
                self.cfg.move_cooldown_s,
                t_s,
                global_settle_s=self.cfg.move_settle_s,
            )
            if not move_ready:
                meta["validation_error"] = f"cooldown:{cd_why}"
                self.last_llm_meta = meta
                return None if self.cfg.llm_fallback_to_rule else PhysicalAction.hold(f"llm_cooldown(move:{stage_name})")
            if target_host and target_host in hosts:
                moving_members = self._logical_members(stages[stage_name])
                dst_members: set[str] = set()
                for other_name, other_st in stages.items():
                    if other_name != stage_name and other_st.get("host") == target_host:
                        dst_members |= self._logical_members(other_st)
                if any(pair.issubset(moving_members | dst_members) for pair in keep_apart):
                    meta["validation_error"] = "violates_keep_apart"
                    self.last_llm_meta = meta
                    return None if self.cfg.llm_fallback_to_rule else PhysicalAction.hold("llm_invalid(violates_keep_apart)")

            cand = PhysicalAction(
                verb="move",
                stage=stage_name,
                target_host=target_host,
                reason=f"llm: {reason}" if reason else "llm: move",
                triggered_by_hints=trig_ids,
            )
            ok, why = validate_physical_action(cand, deploy, self.host_caps)
            meta["validation_ok"] = ok
            if not ok:
                meta["validation_error"] = why
                self.last_llm_meta = meta
                return None if self.cfg.llm_fallback_to_rule else PhysicalAction.hold(f"llm_invalid({why})")

            # Protocol bookkeeping for valid cross-host moves.
            src_host = str(stages[stage_name].get("host") or "")
            dn = bus.emit(
                kind="host_drain_notice",
                gen=gen,
                dedupe_key=f"drain:{stage_name}",
                payload={
                    "stage": stage_name,
                    "from_host": src_host,
                    "to_host": target_host,
                    "eta_s": 2.0,
                },
                ttl_s=10.0,
                priority="high",
            )
            if dn:
                emitted.append(dn)

            for pa, pb, ch in active_coloc_targets:
                partner = pb if pa == stage_name else (pa if pb == stage_name else None)
                if partner and stages[partner].get("host") == target_host:
                    if ch.hint_id not in cand.triggered_by_hints:
                        cand.triggered_by_hints.append(ch.hint_id)
                    edge_raw = ch.payload.get("edge") or []
                    if len(edge_raw) == 2:
                        edge = [str(edge_raw[0]), str(edge_raw[1])]
                        fb = bus.emit(
                            kind="colocate_feedback",
                            gen=gen,
                            dedupe_key=f"coloc_fb:{edge[0]}->{edge[1]}",
                            payload={"edge": edge, "status": "planned", "reason": "moving"},
                            ttl_s=15.0,
                        )
                        if fb:
                            emitted.append(fb)
                        pending_colocate_completions.append((edge, gen + 1))

            self.last_llm_meta = meta
            return cand

        meta["validation_error"] = f"unknown_verb:{verb}"
        self.last_llm_meta = meta
        return None if self.cfg.llm_fallback_to_rule else PhysicalAction.hold(f"llm_invalid(verb:{verb})")


def run_physical_agent(
    client: RoleControlClient,
    bus: HintBus,
    policy: PhysicalPolicy,
    logger: AgentLogger,
    max_ticks: int | None = None,
) -> int:
    history = RollingHistory(maxlen=32)
    ticks = 0
    bound = False
    eos_draining = False

    while max_ticks is None or ticks < max_ticks:
        t_tick0 = time.perf_counter()
        try:
            deploy = client.get_state("deployment", window_s=policy.cfg.window_s)
            intents = client.get_intents()
        except UnreachableError:
            if ticks > 0:
                break
            time.sleep(0.25)
            continue
        except ControlError as exc:
            print(f"[physical] control error: {exc}", file=sys.stderr)
            time.sleep(policy.cfg.fast_tick_s)
            continue

        if not bound and client.last_run_dir is not None:
            logger.bind_run_dir(client.last_run_dir)
            bound = True

        if deploy.get("eos_in_progress"):
            eos_draining = True
        if eos_draining:
            time.sleep(policy.cfg.fast_tick_s)
            continue

        gen = int(deploy.get("generation") or 0)
        t_s = float(deploy.get("t_s") or 0.0)
        attainment = str(deploy.get("attainment") or "unavailable")
        _, active_hints = bus.poll(gen)

        t_dec0 = time.perf_counter()
        action, emitted, pending_completions = policy.decide(deploy, intents, active_hints, bus, history=history)
        decision_ms = (time.perf_counter() - t_dec0) * 1000.0

        submit_resp: dict[str, Any] | None = None
        outcome: dict[str, Any] | None = None

        if policy.cfg.apply and (action.verb != "hold" or policy.cfg.submit_hold):
            try:
                submit_resp = client.submit(
                    action.verb,
                    expect_gen=gen,
                    triggered_by_hints=action.triggered_by_hints or None,
                    **action.to_submit_fields(),
                )
                if not submit_resp.get("accepted"):
                    rc = submit_resp.get("reason_code")
                    if rc == "eos_in_progress":
                        eos_draining = True
                    elif action.verb == "move" and action.stage:
                        policy.move_cd.record_committed(f"move:{action.stage}", "rejected", t_s)
                    elif action.verb == "set-scaling" and action.stage:
                        policy.scale_cd.record_committed(f"scale:{action.stage}", "rejected", t_s)
                elif "action_id" in submit_resp:
                    outcome = client.wait_result(int(submit_resp["action_id"]), timeout_s=None)
                    if outcome.get("status") == "committed":
                        res_gen = int(outcome.get("resulting_generation") or gen)
                        if action.verb == "set-scaling" and action.stage:
                            policy.scale_cd.record_committed(f"scale:{action.stage}", "set-scaling", t_s)
                        elif action.verb == "move" and action.stage:
                            policy.move_cd.record_committed(f"move:{action.stage}", f"move:{action.target_host}", t_s)
                            for edge, _ in pending_completions:
                                fb = bus.emit(
                                    kind="colocate_feedback",
                                    gen=res_gen,
                                    dedupe_key=f"coloc_fb:{edge[0]}->{edge[1]}",
                                    payload={"edge": edge, "status": "completed", "reason": "done"},
                                    ttl_s=25.0,
                                    priority="high",
                                )
                                if fb:
                                    emitted.append(fb)
                    else:
                        if outcome.get("reason_code") == "eos_in_progress":
                            eos_draining = True
                        elif action.verb == "move" and action.stage:
                            policy.move_cd.record_committed(f"move:{action.stage}", "rejected", t_s)
                        elif action.verb == "set-scaling" and action.stage:
                            policy.scale_cd.record_committed(f"scale:{action.stage}", "rejected", t_s)
            except UnreachableError:
                break
            except ControlError as exc:
                submit_resp = {"accepted": False, "error": str(exc), "reason_code": "client_error"}

        entry = {
            "t_s": round(t_s, 2),
            "gen": gen,
            "attainment": attainment,
            "action": action.to_dict(),
            "outcome": outcome.get("status") if outcome else None,
        }
        history.append(entry)
        extra = {"llm": policy.last_llm_meta} if policy.last_llm_meta is not None else None
        logger.log_tick(
            t_s=t_s,
            gen=gen,
            attainment=attainment,
            action=action.to_dict(),
            active_hints=[h.to_wire() for h in active_hints],
            emitted_hints=[h.to_wire() for h in emitted],
            submit_response=submit_resp,
            outcome=outcome,
            decision_ms=decision_ms,
            extra=extra,
        )

        ticks += 1
        elapsed = time.perf_counter() - t_tick0
        sleep_s = max(0.05, policy.cfg.fast_tick_s - elapsed)
        if max_ticks is None or ticks < max_ticks:
            time.sleep(sleep_s)

    bus.close()
    return 0


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Epico Physical Agent (set-scaling / move / hold)")
    p.add_argument("--run-dir", default=None, help="Run directory containing control.sock")
    p.add_argument("--addr", default=None, help="TCP Control API endpoint (host:port)")
    p.add_argument("--token", default=None, help="Optional Control API bearer token")
    p.add_argument("--hint-bus", default="spool", choices=("spool", "udp", "off"))
    p.add_argument("--hint-dir", default=None, help="Directory for spool hint bus (defaults to run_dir)")
    p.add_argument("--hint-bind", default=None, help="UDP bind host:port for incoming hints")
    p.add_argument("--hint-peer", default=None, help="UDP peer host:port for outgoing hints")
    p.add_argument("--host-caps", default=os.environ.get("EPICO_HOST_CAPACITIES", ""), help="Per-host max replica slots, e.g. local:12,node-2:12")
    p.add_argument("--fast-tick", type=float, default=1.5, help="Fast scaling loop period (s)")
    p.add_argument("--slow-tick", type=float, default=6.0, help="Placement planner period (s)")
    p.add_argument("--scale-step", type=int, default=2, help="Replica cap increment per step")
    p.add_argument("--scale-cooldown", type=float, default=3.0)
    p.add_argument("--move-cooldown", type=float, default=12.0)
    p.add_argument("--move-settle", type=float, default=4.0)
    p.add_argument("--move-threshold", type=float, default=1.0)
    p.add_argument(
        "--mode",
        default=os.environ.get("EPICO_PHYSICAL_MODE", "rule"),
        choices=("rule", "llm"),
        help="Decision engine: deterministic heuristic (`rule`) or direct LLM proposer (`llm`)",
    )
    p.add_argument(
        "--llm-url",
        default=(
            os.environ.get("EPICO_PHYSICAL_LLM_URL")
            or os.environ.get("OPENAI_BASE_URL")
            or "http://127.0.0.1:8080/v1"
        ),
        help="OpenAI-compatible base URL (e.g. http://127.0.0.1:8080/v1 for llama-server)",
    )
    p.add_argument(
        "--llm-api-key",
        default=os.environ.get("EPICO_PHYSICAL_LLM_API_KEY") or os.environ.get("OPENAI_API_KEY") or "local",
        help="Bearer token for LLM server (default: local)",
    )
    p.add_argument(
        "--llm-model",
        default=os.environ.get("EPICO_PHYSICAL_LLM_MODEL", "qwen"),
        help="Model name passed to /v1/chat/completions",
    )
    p.add_argument(
        "--llm-thinking",
        default=os.environ.get("EPICO_PHYSICAL_LLM_THINKING", "off"),
        choices=("on", "off"),
        help="Enable or disable model thinking (`chat_template_kwargs.enable_thinking`)",
    )
    p.add_argument(
        "--llm-timeout",
        type=float,
        default=float(os.environ.get("EPICO_PHYSICAL_LLM_TIMEOUT", "30.0")),
        help="HTTP timeout per LLM decision (s)",
    )
    p.add_argument(
        "--llm-max-tokens",
        type=int,
        default=(
            int(os.environ["EPICO_PHYSICAL_LLM_MAX_TOKENS"])
            if os.environ.get("EPICO_PHYSICAL_LLM_MAX_TOKENS")
            else None
        ),
        help="Max completion tokens (defaults to 512 when thinking=off, 2048 when thinking=on)",
    )
    p.add_argument(
        "--llm-temperature",
        type=float,
        default=(
            float(os.environ["EPICO_PHYSICAL_LLM_TEMPERATURE"])
            if os.environ.get("EPICO_PHYSICAL_LLM_TEMPERATURE")
            else None
        ),
        help="Sampling temperature (defaults to 0.0 when thinking=off, 0.6 when thinking=on)",
    )
    p.add_argument(
        "--llm-fallback",
        action="store_true",
        default=_parse_bool(os.environ.get("EPICO_PHYSICAL_LLM_FALLBACK"), False),
        help="Fall back to rule heuristic on LLM error/invalid action (default: hold)",
    )
    p.add_argument("--dry-run", action="store_true", help="Observe and emit hints without mutating Control API")
    p.add_argument("--submit-hold", action="store_true", help="Explicitly submit `hold` ticks to Control API")
    p.add_argument("--log-jsonl", default=None, help="Path to physical_agent.jsonl")
    p.add_argument("--max-ticks", type=int, default=None)
    p.add_argument("--verbose-holds", action="store_true")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    client = RoleControlClient(
        ROLE_PHYSICAL,
        run_dir=args.run_dir,
        addr=args.addr,
        token=args.token,
    )
    rdir = client.resolve_dir_or_none()
    spool_dir = Path(args.hint_dir) if args.hint_dir else rdir
    bus = build_hint_bus(
        ROLE_PHYSICAL,
        mode=args.hint_bus,
        spool_dir=spool_dir,
        udp_bind=args.hint_bind,
        udp_peer=args.hint_peer,
    )
    cfg = PhysicalConfig(
        fast_tick_s=args.fast_tick,
        slow_tick_s=args.slow_tick,
        scale_step=args.scale_step,
        scale_cooldown_s=args.scale_cooldown,
        move_cooldown_s=args.move_cooldown,
        move_settle_s=args.move_settle,
        move_threshold=args.move_threshold,
        mode=args.mode,
        llm_base_url=args.llm_url,
        llm_api_key=args.llm_api_key,
        llm_model=args.llm_model,
        llm_thinking=(args.llm_thinking == "on"),
        llm_timeout_s=args.llm_timeout,
        llm_max_tokens=args.llm_max_tokens,
        llm_temperature=args.llm_temperature,
        llm_fallback_to_rule=args.llm_fallback,
        apply=not args.dry_run,
        submit_hold=args.submit_hold,
    )
    policy = PhysicalPolicy(cfg, host_caps=parse_host_caps(args.host_caps))
    logger = AgentLogger(
        ROLE_PHYSICAL,
        jsonl_path=Path(args.log_jsonl) if args.log_jsonl else None,
        quiet_holds=not args.verbose_holds,
    )
    return run_physical_agent(client, bus, policy, logger, max_ticks=args.max_ticks)


if __name__ == "__main__":
    raise SystemExit(main())
