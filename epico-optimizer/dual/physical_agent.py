#!/usr/bin/env python3
"""Physical Agent (`role="physical"`): fast `set-scaling` loop + slow `move` planner + hints."""

from __future__ import annotations

import argparse
import math
import os
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
PARENT = HERE.parent
if str(PARENT) not in sys.path:
    sys.path.insert(0, str(PARENT))

from dual.agent_log import AgentLogger  # noqa: E402
from dual.control_client import ControlError, RoleControlClient, UnreachableError  # noqa: E402
from dual.hints import HintBus, build_hint_bus  # noqa: E402
from dual.history import CooldownTracker, RollingHistory  # noqa: E402
from dual.schemas import (  # noqa: E402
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
    ) -> tuple[PhysicalAction, list[Hint], list[ tuple[list[str], int] ]]:
        """Return `(chosen_action, emitted_hints, completed_colocate_edges_on_commit)`."""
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

                # Check if `dst` hosts a `prefer_colocate` fusion partner for `name`.
                fusion_partner_on_dst: str | None = None
                for pa, pb, _ch in active_coloc_targets:
                    partner = pb if pa == name else (pa if pb == name else None)
                    if partner and stages[partner].get("host") == dst:
                        fusion_partner_on_dst = partner
                        break

                dst_free = free_slots.get(dst)
                if fusion_partner_on_dst is None:
                    if saturated.get(dst, False):
                        continue
                    if dst_free is not None and dst_free < st_demand:
                        continue
                else:
                    # Co-locating with a fusion partner merges both stages into
                    # `max(demand_a, demand_b)` slots after fusion; still reject if
                    # `dst` is CPU-saturated.
                    dst_host_obj = next(
                        (x for x in (deploy.get("hosts") or []) if x.get("name") == dst),
                        {},
                    )
                    dst_cpu = dst_host_obj.get("cpu_pct")
                    if dst_cpu is not None and float(dst_cpu) >= self.cfg.cpu_high_watermark:
                        continue

                cand = PhysicalAction(verb="move", stage=name, target_host=dst)
                ok, _ = validate_physical_action(
                    cand,
                    deploy,
                    self.host_caps,
                    fusion_partner=fusion_partner_on_dst,
                )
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

        if eos_draining:
            time.sleep(policy.cfg.fast_tick_s)
            continue

        gen = int(deploy.get("generation") or 0)
        t_s = float(deploy.get("t_s") or 0.0)
        attainment = str(deploy.get("attainment") or "unavailable")
        _, active_hints = bus.poll(gen)

        t_dec0 = time.perf_counter()
        action, emitted, pending_completions = policy.decide(deploy, intents, active_hints, bus)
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
                    outcome = client.wait_result(int(submit_resp["action_id"]))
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
