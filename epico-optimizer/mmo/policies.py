"""Pure multi-metric optimization policies over unified Epico snapshots.

Two pluggable strategies share the same pure signature:
    decide(snapshot, history, tracker, cfg) -> Decision

1. `constrained` (default): Two-timescale lexicographic / slack-driven control.
   Tries zero-downtime `set-scaling` first (scale up bottleneck, reallocate
   budget from slack donors, or reclaim excess replicas/energy when slack is
   comfortable), escalating to stop-the-world `fuse`/`split` only when scaling
   hits a wall (spsc ceiling / budget / edge-dominated) and the shift persists.

2. `pareto`: Generates candidate `set-scaling` and `fuse`/`split` moves,
   predicts their effect across (throughput, latency, cost/energy, switch cost),
   extracts the Pareto non-dominated frontier, and selects the best frontier
   point for the active regime (`balanced`, `latency_first`, `throughput_first`,
   `cost_first`).
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from typing import Any

from state import Action

REGIMES = ("balanced", "latency_first", "throughput_first", "cost_first")
STRATEGIES = ("constrained", "pareto", "jev")

# Default regime tuning: (morph_cd_s, min_pipeline_gain, latency_pressure_slack,
#                         reclaim_latency_slack, util_high, weights)
REGIME_DEFAULTS: dict[str, dict[str, Any]] = {
    "balanced": {
        "morph_cooldown_s": 12.0,
        "scale_cooldown_s": 3.0,
        "scale_step": 2,
        "min_pipeline_gain": 1.08,
        "latency_pressure_slack": 0.15,
        "reclaim_latency_slack": 0.35,
        "util_high": 0.80,
        "weights": {"throughput": 0.40, "latency": 0.40, "cost": 0.20},
    },
    "latency_first": {
        "morph_cooldown_s": 20.0,
        "scale_cooldown_s": 2.0,
        "scale_step": 2,
        "min_pipeline_gain": 1.15,
        "latency_pressure_slack": 0.25,
        "reclaim_latency_slack": 0.50,
        "util_high": 0.72,
        "weights": {"throughput": 0.25, "latency": 0.65, "cost": 0.10},
    },
    "throughput_first": {
        "morph_cooldown_s": 6.0,
        "scale_cooldown_s": 2.0,
        "scale_step": 2,
        "min_pipeline_gain": 1.05,
        "latency_pressure_slack": 0.05,
        "reclaim_latency_slack": 0.55,
        "util_high": 0.82,
        "weights": {"throughput": 0.65, "latency": 0.20, "cost": 0.15},
    },
    "cost_first": {
        "morph_cooldown_s": 15.0,
        "scale_cooldown_s": 3.0,
        "scale_step": 1,
        "min_pipeline_gain": 1.10,
        "latency_pressure_slack": 0.10,
        "reclaim_latency_slack": 0.25,
        "util_high": 0.85,
        "weights": {"throughput": 0.20, "latency": 0.30, "cost": 0.50},
    },
}


@dataclass
class PolicyConfig:
    strategy: str = "constrained"
    regime: str = "balanced"
    allow_scaling: bool = True
    allow_morph: bool = True
    persist_ticks: int = 3
    reclaim_persist_ticks: int = 5
    scale_step: int | None = None
    scale_cooldown_s: float | None = None
    morph_cooldown_s: float | None = None
    post_morph_scale_freeze_s: float = 3.0
    cost_probe_cooldown_s: float = 10.0
    # Physical MPC parameters for the analytical `pareto` strategy:
    # - `horizon_s`: lookahead window H over which queue drain & morph pause S amortize.
    # - `morph_switch_s`: measured stop-the-world drain/deploy pause S (seconds).
    # - `pareto_inertia`: minimum normalized utility gain over `hold` to avoid acting on noise.
    horizon_s: float = 15.0
    morph_switch_s: float = 1.5
    pareto_inertia: float = 0.02
    max_stats_age_s: float = 3.5
    min_rate_eps: float = 50.0
    min_queue_up: float = 10.0
    max_queue_up: float = 200.0
    edge_alpha: float = 1.0
    edge_floor_us: float = 50.0
    jev_timeout_s: float = 10.0
    jev_min_prob: float = 0.45
    jev_min_sustained: float = 0.60
    jev_max_thrash: float = 0.55
    jev_min_aligned: float = 0.55
    raw_mode: bool = False

    def resolved(self) -> dict[str, Any]:
        base = dict(REGIME_DEFAULTS.get(self.regime, REGIME_DEFAULTS["balanced"]))
        if self.scale_step is not None:
            base["scale_step"] = max(1, self.scale_step)
        if self.scale_cooldown_s is not None:
            base["scale_cooldown_s"] = self.scale_cooldown_s
        if self.morph_cooldown_s is not None:
            base["morph_cooldown_s"] = self.morph_cooldown_s
        return base


@dataclass
class ActionTracker:
    """Mutable feedback memory passed into pure policies (replay-deterministic)."""

    last_scale_t_s: float | None = None
    last_morph_t_s: float | None = None
    last_action: str | None = None
    # Per-stage hard max ceiling discovered from SPSC mesh rejections.
    known_ceilings: dict[str, int] = field(default_factory=dict)
    # Per-stage last scale-up / scale-down timestamps to prevent max oscillation.
    stage_last_up_t_s: dict[str, float] = field(default_factory=dict)
    stage_last_down_t_s: dict[str, float] = field(default_factory=dict)
    # Learned minimum safe `max` after a cost-probe down had to be reversed:
    # stage -> (min_safe_max, rate_eps_when_learned). Expires if rate drops >30%.
    learned_min_max: dict[str, tuple[int, float]] = field(default_factory=dict)
    recent_actions: list[dict[str, Any]] = field(default_factory=list)

    def record_outcome(
        self,
        t_s: float,
        action: Action,
        accepted: bool,
        status: str,
        reason: str = "",
        *,
        prev_max: int | None = None,
        stage_rate_eps: float | None = None,
    ) -> None:
        self.recent_actions.append({
            "t_s": round(t_s, 2),
            "action": action.label(),
            "verb": action.verb,
            "tier": action.tier,
            "accepted": accepted,
            "status": status,
            "reason": reason,
        })
        if len(self.recent_actions) > 20:
            self.recent_actions = self.recent_actions[-20:]

        if accepted and status in ("committed", "dry_run", "accepted"):
            self.last_action = action.label()
            if action.tier == "fast":
                self.last_scale_t_s = t_s
                stage = action.params.get("stage")
                new_max = action.params.get("max")
                if stage and new_max is not None and prev_max is not None:
                    sname = str(stage)
                    if int(new_max) > int(prev_max):
                        self.stage_last_up_t_s[sname] = t_s
                        # If we had previously probed down on this stage and had to
                        # scale back up, lock `new_max` as the learned cost floor.
                        if sname in self.stage_last_down_t_s:
                            old_floor = self.learned_min_max.get(sname, (1, 0.0))[0]
                            self.learned_min_max[sname] = (
                                max(old_floor, int(new_max)),
                                float(stage_rate_eps or 0.0),
                            )
                    elif int(new_max) < int(prev_max):
                        self.stage_last_down_t_s[sname] = t_s
            else:
                self.last_morph_t_s = t_s
                # Topology changed: reset learned per-stage floors.
                self.learned_min_max.clear()

        # Learn hard SPSC mesh ceilings immediately from rejection messages.
        if action.verb == "set-scaling" and reason:
            m = re.search(r"exceeds mesh capacity\s+(\d+)", reason)
            if m and action.params.get("stage"):
                self.known_ceilings[str(action.params["stage"])] = int(m.group(1))

    def learned_floor(self, stage: str, current_rate_eps: float) -> int:
        entry = self.learned_min_max.get(stage)
        if not entry:
            return 1
        floor_max, ref_rate = entry
        if ref_rate > 0.0 and current_rate_eps > 0.0 and current_rate_eps < 0.70 * ref_rate:
            return 1
        return floor_max

    def recently_scaled_up(self, stage: str, now_t_s: float, window_s: float = 20.0) -> bool:
        t_up = self.stage_last_up_t_s.get(stage)
        return t_up is not None and (now_t_s - t_up) < window_s

    def since_scale_s(self, now_t_s: float) -> float:
        if self.last_scale_t_s is None:
            return math.inf
        return max(0.0, now_t_s - self.last_scale_t_s)

    def since_morph_s(self, snapshot: dict[str, Any]) -> float:
        now_t_s = float(snapshot.get("t_s") or 0.0)
        vals: list[float] = []
        sm = snapshot.get("since_last_morph_s")
        if sm is not None:
            vals.append(float(sm))
        if self.last_morph_t_s is not None:
            vals.append(max(0.0, now_t_s - self.last_morph_t_s))
        return min(vals) if vals else math.inf

    def is_split_followup(self, action: Action) -> bool:
        if action.verb != "fuse" or not self.recent_actions:
            return False
        last = self.recent_actions[-1]
        if last.get("verb") != "split" or last.get("status") not in ("committed", "dry_run", "accepted"):
            return False
        fused_name = f"{action.params.get('a')}_{action.params.get('b')}"
        return last.get("action") != f"split {fused_name}"


@dataclass
class Decision:
    action: Action | None
    reason: str
    regime_state: str  # "healthy" | "pressure" | "reclaim" | "blocked"
    frontier: list[dict[str, Any]] = field(default_factory=list)


# ─────────────────────────────────────────────────────────────────────────────
# Shared signal helpers
# ─────────────────────────────────────────────────────────────────────────────

def _stages_by_name(snap: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {str(s["name"]): s for s in snap.get("stages") or [] if isinstance(s, dict)}


def _bottleneck_name(snap: dict[str, Any]) -> str | None:
    """Identify the *active* runtime bottleneck.

    Prefer a non-backpressured stage with actual queue backlog (`q > queue_up`)
    or pinned at `max` with queueing over the purely `work_us`-derived
    theoretical bottleneck (which misses ingress/channel/lock overhead).
    """
    stages = [s for s in (snap.get("stages") or []) if isinstance(s, dict)]
    non_bp = [s for s in stages if not s.get("backpressured")] or stages
    queued = [
        s
        for s in non_bp
        if int(s.get("queue_depth") or 0) > float(s.get("queue_up") or 50.0)
    ]
    if queued:
        best = max(
            queued,
            key=lambda s: (
                int(s.get("replicas") or 0) >= int(s.get("max") or 1),
                int(s.get("queue_depth") or 0),
                float(s.get("util") or 0.0),
            ),
        )
        return str(best["name"])
    bn = (snap.get("bottleneck") or {}).get("stage")
    return str(bn) if bn else None


def _bottleneck_sustained(snap: dict[str, Any], history: list[dict[str, Any]], ticks: int) -> bool:
    bn = _bottleneck_name(snap)
    if not bn:
        return False
    if ticks <= 1:
        return True
    recent = [_bottleneck_name(h) for h in history[-(ticks - 1):]] + [bn]
    return len(recent) >= ticks and all(x == bn for x in recent)


def _queue_rising(stage_name: str, snap: dict[str, Any], history: list[dict[str, Any]]) -> bool:
    if not history:
        return False
    cur = _stages_by_name(snap).get(stage_name)
    prev = _stages_by_name(history[-1]).get(stage_name)
    if not cur or not prev:
        return False
    return int(cur.get("queue_depth") or 0) > int(prev.get("queue_depth") or 0)


def _edge_dominated(snap: dict[str, Any], a: str, b: str, alpha: float, floor_us: float) -> bool:
    stages = _stages_by_name(snap)
    sa, sb = stages.get(a), stages.get(b)
    if not sa or not sb:
        return False
    compute = float(sa.get("wasm_p50_us") or 0.0) + float(sb.get("wasm_p50_us") or 0.0)
    for e in snap.get("edges") or []:
        if e.get("from") == a and e.get("to") == b:
            ep50 = float(e.get("p50_us") or 0.0)
            return ep50 > floor_us and ep50 > alpha * compute
    return False


def _can_raise_max(stage: dict[str, Any], tracker: ActionTracker) -> bool:
    name = str(stage["name"])
    cur_max = int(stage.get("max") or 1)
    ceil = tracker.known_ceilings.get(name)
    if ceil is not None and cur_max >= ceil:
        return False
    return True


def _pressure_signals(snap: dict[str, Any], history: list[dict[str, Any]], rcfg: dict[str, Any]) -> tuple[bool, list[str]]:
    obj = snap.get("objectives") or {}
    reasons: list[str] = []

    lat_slack = obj.get("latency_slack")
    if lat_slack is not None and float(lat_slack) < rcfg["latency_pressure_slack"]:
        reasons.append(f"latency_slack={lat_slack:.2f}")

    tp_slack = obj.get("throughput_slack")
    if tp_slack is not None and float(tp_slack) < 0.05:
        reasons.append(f"throughput_slack={tp_slack:.2f}")

    bn_name = _bottleneck_name(snap)
    if bn_name:
        bn = _stages_by_name(snap).get(bn_name)
        if bn:
            util = float(bn.get("util") or 0.0)
            at_max = int(bn.get("replicas") or 0) >= int(bn.get("max") or 1)
            q = int(bn.get("queue_depth") or 0)
            q_up = float(bn.get("queue_up") or 50.0)
            if util >= rcfg["util_high"]:
                reasons.append(f"{bn_name} util={util:.2f}")
            if at_max and q > q_up:
                reasons.append(f"{bn_name} pinned at max with q={q}>{q_up:.0f}")
            elif _queue_rising(bn_name, snap, history) and q > 0.5 * q_up:
                reasons.append(f"{bn_name} queue rising ({q})")

    return bool(reasons), reasons


def _reclaim_ready(snap: dict[str, Any], history: list[dict[str, Any]], cfg: PolicyConfig, rcfg: dict[str, Any]) -> bool:
    window = (history[-(cfg.reclaim_persist_ticks - 1):] if cfg.reclaim_persist_ticks > 1 else []) + [snap]
    if len(window) < cfg.reclaim_persist_ticks:
        return False
    for h in window:
        obj = h.get("objectives") or {}
        lat_slack = obj.get("latency_slack")
        if lat_slack is not None and float(lat_slack) < rcfg["reclaim_latency_slack"]:
            return False
        tp_slack = obj.get("throughput_slack")
        if tp_slack is not None and float(tp_slack) < 0.10:
            return False
        for st in h.get("stages") or []:
            if not st.get("backpressured"):
                if float(st.get("util") or 0.0) > 0.60:
                    return False
                if int(st.get("queue_depth") or 0) > 0.5 * float(st.get("queue_up") or 50.0):
                    return False
    return True


def _effective_persist_ticks(
    snap: dict[str, Any],
    tracker: ActionTracker,
    cfg: PolicyConfig,
) -> int:
    """Use a faster persistence threshold for the very first morph at boot
    (`generation == 0`, no prior morphs) so initial startup backlogs don't
    build up before the first optimization, while keeping full `persist_ticks`
    for all subsequent switches and reversals."""
    is_initial = (
        int(snap.get("generation") or 0) == 0
        and tracker.last_morph_t_s is None
        and snap.get("since_last_morph_s") is None
    )
    return min(cfg.persist_ticks, 3) if is_initial else cfg.persist_ticks


def _find_donor_stage(
    snap: dict[str, Any],
    exclude: str,
    tracker: ActionTracker | None = None,
) -> dict[str, Any] | None:
    """Find the safest over-provisioned stage that can donate unused `max` slots.

    Never trims a stage's `max` below its currently live `replicas` (or a stage
    that was recently scaled up), avoiding forcible worker teardown and
    max-reallocation oscillation. Prefers stages with the largest unused `max`
    headroom so budget-full pipelines free slots in fewer ticks.
    """
    now_t_s = float(snap.get("t_s") or 0.0)
    candidates: list[tuple[int, float, dict[str, Any]]] = []
    for st in snap.get("stages") or []:
        name = str(st["name"])
        if name == exclude:
            continue
        if tracker is not None and tracker.recently_scaled_up(name, now_t_s):
            continue
        cur_max = int(st.get("max") or 1)
        cur_rep = int(st.get("replicas") or 0)
        needed = int(st.get("needed_replicas") or 1)
        # Never cut into live replicas: only donate genuinely unused `max` headroom.
        safe_floor = max(1, cur_rep, needed)
        spare = cur_max - safe_floor
        util = float(st.get("util") or 0.0)
        if (
            spare >= 1
            and cur_rep < cur_max
            and util < 0.45
            and int(st.get("queue_depth") or 0) < 0.25 * float(st.get("queue_up") or 50.0)
        ):
            candidates.append((-spare, util, st))
    if not candidates:
        return None
    candidates.sort(key=lambda x: (x[0], x[1]))
    return candidates[0][2]


def _donor_trim_target(
    donor: dict[str, Any],
    sum_max: int,
    budget: int | None,
    scale_step: int,
) -> int:
    """Compute a safe trimmed `max` for `donor` that clears any budget overshoot
    plus room for the bottleneck in one step (capped at 4 slots per tick)."""
    d_max = int(donor["max"])
    d_safe = max(1, int(donor["replicas"]), int(donor["needed_replicas"]))
    overshoot = max(0, sum_max - int(budget)) if budget is not None else 0
    trim = min(4, max(scale_step, overshoot + scale_step))
    return max(d_safe, d_max - trim)


def _find_cost_probe_stage(
    snap: dict[str, Any],
    tracker: ActionTracker,
) -> dict[str, Any] | None:
    """Pick the safest stage to gently probe down by `-1` replica during
    `cost_first` steady-state reclamation (when the whole pipeline has high
    latency/throughput slack and empty queues). Respects learned cost floors
    and recent scale-ups so probing converges without oscillating."""
    now_t_s = float(snap.get("t_s") or 0.0)
    candidates: list[tuple[int, float, dict[str, Any]]] = []
    for st in snap.get("stages") or []:
        name = str(st["name"])
        if tracker.recently_scaled_up(name, now_t_s, window_s=20.0):
            continue
        cur_max = int(st.get("max") or 1)
        needed = int(st.get("needed_replicas") or 1)
        rate_eps = float(st.get("rate_eps") or 0.0)
        floor = max(1, needed, tracker.learned_floor(name, rate_eps))
        util = float(st.get("util") or 0.0)
        q = int(st.get("queue_depth") or 0)
        q_up = float(st.get("queue_up") or 50.0)
        if cur_max > floor and util < 0.50 and q <= 0.30 * q_up:
            candidates.append((-(cur_max - floor), util, st))
    if not candidates:
        return None
    candidates.sort(key=lambda x: (x[0], x[1]))
    return candidates[0][2]


def _best_morph_action(
    snap: dict[str, Any],
    rcfg: dict[str, Any],
    cfg: PolicyConfig,
    *,
    force_for_edge: bool = False,
) -> Action | None:
    """Pick the strongest legal split-to-unlock or fuse action for the bottleneck."""
    if snap.get("topology_owner"):
        return None
    bn_name = _bottleneck_name(snap)
    if not bn_name:
        return None
    fusible = snap.get("fusible") or []

    # 1. Split a non-bottleneck fused stage if doing so unlocks a pair containing `bn`.
    for pair in fusible:
        if pair.get("state") != "fused":
            continue
        fused_name = str(pair.get("fused_name") or "")
        if not fused_name or fused_name == bn_name:
            continue
        halves = {pair.get("a"), pair.get("b")}
        unlocks = any(
            q.get("state") == "unavailable"
            and not q.get("illegal_reason")
            and (q.get("a") in halves or q.get("b") in halves)
            and (q.get("a") == bn_name or q.get("b") == bn_name)
            for q in fusible
        )
        if unlocks:
            return Action(
                verb="split",
                params={"fused": fused_name},
                tier="structural",
                reason=f"split {fused_name} to unlock fusible pair containing bottleneck '{bn_name}'",
                score=1.0,
            )

    # 2. Fuse best unfused pair containing `bn`.
    best: tuple[float, Action] | None = None
    min_gain = rcfg["min_pipeline_gain"]
    for pair in fusible:
        if pair.get("state") != "unfused" or pair.get("illegal_reason"):
            continue
        a, b = str(pair.get("a") or ""), str(pair.get("b") or "")
        if bn_name not in (a, b):
            continue
        cap = pair.get("capacity") or {}
        pg = float(cap.get("pipeline_gain") or 0.0)
        edge_dom = _edge_dominated(snap, a, b, cfg.edge_alpha, cfg.edge_floor_us)
        if pg >= min_gain or (force_for_edge and edge_dom and pg >= 1.01):
            why = (
                f"fuse {a} -> {b}: pipeline_gain={pg:.2f}x"
                + (" (edge-dominated)" if edge_dom else "")
            )
            act = Action(
                verb="fuse",
                params={"a": a, "b": b},
                tier="structural",
                reason=why,
                score=pg,
                predicted={"pipeline_gain": pg, "edge_dominated": edge_dom},
            )
            if best is None or pg > best[0]:
                best = (pg, act)
    return best[1] if best else None


# ─────────────────────────────────────────────────────────────────────────────
# Strategy 1: Constrained / Hierarchical Slack Controller
# ─────────────────────────────────────────────────────────────────────────────

def _decide_constrained(
    snap: dict[str, Any],
    history: list[dict[str, Any]],
    tracker: ActionTracker,
    cfg: PolicyConfig,
    rcfg: dict[str, Any],
) -> Decision:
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
    bn = _stages_by_name(snap).get(bn_name) if bn_name else None

    # ── Regime A: Pressure (protect latency & throughput SLAs) ──────────────
    if under_pressure and bn is not None:
        # Step A1: Fast zero-downtime `set-scaling` first.
        if scale_ready:
            cur_max = int(bn.get("max") or 1)
            cur_min = int(bn.get("min") or 1)
            cur_rep = int(bn.get("replicas") or 0)
            cur_q = int(bn.get("queue_depth") or 0)
            cur_q_up = float(bn.get("queue_up") or 50.0)
            bn_util = float(bn.get("util") or 0.0)
            budget = obj.get("instances_budget")
            sum_max = int(obj.get("sum_max") or 0)
            lat_slack = obj.get("latency_slack")
            tp_slack = obj.get("throughput_slack")
            tp_short = tp_slack is not None and float(tp_slack) < 0.0
            bn_needs_replicas = (
                cur_q > cur_q_up
                or bn_util >= rcfg["util_high"]
                or (cur_rep >= cur_max and (cur_q > 0.5 * cur_q_up or tp_short))
            )

            # Tighten queue_up only when bottleneck actually has queue waiting while below max.
            if (
                lat_slack is not None
                and float(lat_slack) < rcfg["latency_pressure_slack"]
                and cur_rep < cur_max
                and cur_q > 0.25 * cur_q_up
                and cur_q_up > cfg.min_queue_up * 1.25
            ):
                new_q = max(cfg.min_queue_up, round(cur_q_up * 0.65, 1))
                return Decision(
                    action=Action(
                        verb="set-scaling",
                        params={"stage": bn_name, "queue_up": new_q},
                        tier="fast",
                        reason=f"tighten queue_up on '{bn_name}' ({cur_q_up:.0f}->{new_q:.0f}) for latency ({', '.join(pressure_why)})",
                    ),
                    reason="fast latency relief via queue_up",
                    regime_state="pressure",
                )

            # Raise max on bottleneck only if it actually needs more capacity (pinned, queued, or high util).
            step_cfg = int(rcfg["scale_step"])
            if bn_needs_replicas and _can_raise_max(bn, tracker):
                headroom_in_budget = (
                    (int(budget) - sum_max) if budget is not None else step_cfg
                )
                if headroom_in_budget >= 1:
                    step = min(step_cfg, max(1, headroom_in_budget))
                    new_max = cur_max + step
                    ceil = tracker.known_ceilings.get(bn_name)
                    if ceil is not None:
                        new_max = min(new_max, ceil)
                    if new_max > cur_max:
                        return Decision(
                            action=Action(
                                verb="set-scaling",
                                params={"stage": bn_name, "max": new_max},
                                tier="fast",
                                reason=f"scale max on '{bn_name}' ({cur_max}->{new_max}) under pressure ({', '.join(pressure_why)})",
                            ),
                            reason="fast parallelism scale-up",
                            regime_state="pressure",
                        )
                else:
                    # Budget is full: only trim genuinely unused `max` slots on an idle donor stage.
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
                            return Decision(
                                action=Action(
                                    verb="set-scaling",
                                    params=params,
                                    tier="fast",
                                    reason=f"reallocate budget: trim idle '{d_name}' max ({d_max}->{new_d_max}) to free slots for '{bn_name}'",
                                ),
                                reason="budget-neutral reallocation (donor trim)",
                                regime_state="pressure",
                            )

            # Warm floor modestly (at most 2) to prevent 0->1 cold-start stalls
            # without pinning `min` high and blocking autoscaler scale-down later.
            warm_cap = min(cur_max, 2)
            if (
                lat_slack is not None
                and float(lat_slack) < 0.0
                and cur_min < warm_cap
                and bn_needs_replicas
            ):
                new_min = warm_cap
                return Decision(
                    action=Action(
                        verb="set-scaling",
                        params={"stage": bn_name, "min": new_min},
                        tier="fast",
                        reason=f"raise warm floor min on '{bn_name}' ({cur_min}->{new_min}) to prevent cold latency spikes",
                    ),
                    reason="fast latency floor adjustment",
                    regime_state="pressure",
                )

        # Step A2: Escalate to structural `fuse`/`split` when scaling hit a wall or edge dominates.
        morph = _best_morph_action(snap, rcfg, cfg, force_for_edge=True)
        if morph is not None:
            followup = tracker.is_split_followup(morph)
            can_morph = cfg.allow_morph and (morph_ready or followup)
            req_ticks = _effective_persist_ticks(snap, tracker, cfg)
            sustained = _bottleneck_sustained(snap, history, req_ticks)
            if can_morph and (sustained or followup):
                return Decision(
                    action=morph,
                    reason=f"escalated to structural morph ({', '.join(pressure_why)})",
                    regime_state="pressure",
                )
            gate = "cooldown" if not can_morph else f"waiting persistence ({req_ticks} ticks)"
            return Decision(
                action=None,
                reason=f"pressure ({', '.join(pressure_why)}); morph '{morph.label()}' gated by {gate}",
                regime_state="pressure",
            )

        return Decision(
            action=None,
            reason=f"pressure ({', '.join(pressure_why)}) but no eligible scaling/morph action ready",
            regime_state="pressure",
        )

    # ── Regime B: Reclaim (cut cost/cores/energy when comfortably above SLAs) ─
    cost_tight = (
        (obj.get("cores_slack") is not None and float(obj["cores_slack"]) < 0.25)
        or (obj.get("power_slack") is not None and float(obj["power_slack"]) < 0.20)
        or (obj.get("instances_slack") is not None and float(obj["instances_slack"]) < 0.25)
        or cfg.regime == "cost_first"
    )
    if scale_ready and _reclaim_ready(snap, history, cfg, rcfg):
        step_cfg = int(rcfg["scale_step"])
        # 1. Lower unnecessarily high `min` floors so autoscaler can scale down.
        for st in snap.get("stages") or []:
            s_name = str(st["name"])
            cur_min = int(st.get("min") or 1)
            needed = int(st.get("needed_replicas") or 1)
            target_min = max(1, needed)
            if cur_min > target_min:
                new_min = max(target_min, cur_min - max(1, step_cfg // 2))
                return Decision(
                    action=Action(
                        verb="set-scaling",
                        params={"stage": s_name, "min": new_min},
                        tier="fast",
                        reason=f"reclaim cost/energy: lower min on '{s_name}' ({cur_min}->{new_min}, needed~{needed})",
                    ),
                    reason="cost/energy reclamation (min floor)",
                    regime_state="reclaim",
                )
        # 2. In `cost_first`, gently probe `max` down by -1 (with longer probe cooldown
        #    and learned cost floor) to find the minimum-replica operating point.
        if cfg.regime == "cost_first" and since_scale >= cfg.cost_probe_cooldown_s:
            probe = _find_cost_probe_stage(snap, tracker)
            if probe is not None:
                p_name = str(probe["name"])
                p_max = int(probe["max"])
                p_min = int(probe["min"])
                new_max = p_max - 1
                params: dict[str, Any] = {"stage": p_name, "max": new_max}
                if p_min > new_max:
                    params["min"] = new_max
                return Decision(
                    action=Action(
                        verb="set-scaling",
                        params=params,
                        tier="fast",
                        reason=f"cost_first probe: trim '{p_name}' max ({p_max}->{new_max}) under surplus slack",
                    ),
                    reason="cost/energy reclamation (gentle -1 probe)",
                    regime_state="reclaim",
                )
        # 3. If cost/budget is tight or cost_first, gently relax queue_up.
        if cost_tight:
            for st in snap.get("stages") or []:
                s_name = str(st["name"])
                cur_q = float(st.get("queue_up") or 50.0)
                if cur_q < cfg.max_queue_up * 0.75 and float(st.get("util") or 0.0) < 0.45:
                    new_q = min(cfg.max_queue_up, round(cur_q * 1.35, 1))
                    return Decision(
                        action=Action(
                            verb="set-scaling",
                            params={"stage": s_name, "queue_up": new_q},
                            tier="fast",
                            reason=f"reclaim cost/energy: raise queue_up on '{s_name}' ({cur_q:.0f}->{new_q:.0f})",
                        ),
                        reason="cost/energy reclamation (queue_up)",
                        regime_state="reclaim",
                    )

    return Decision(action=None, reason="hold (all tracked objectives within target band)", regime_state="healthy")


# ─────────────────────────────────────────────────────────────────────────────
# Strategy 2: Analytical Model-Predictive Pareto Optimizer
#
# Physical 3-objective model over a receding horizon H (seconds) with measured
# stop-the-world morph pause S (seconds):
#
#   1. Effective horizon throughput capacity  T_hat(a) [ev/s, maximize]:
#        - Stage effective per-replica rate:
#            mu_hat(v) = min(1e6 / work_us(v), rate_eps(v) / replicas(v))
#          when stage v is saturated (pinned at max with backlog > queue_up),
#          so ingress/lock overhead not captured by `work_us` is calibrated
#          directly from observed throughput; otherwise 1e6 / work_us(v).
#        - Steady pipeline capacity: T_steady(a) = min_v c_hat_v(a).
#        - Horizon-amortized capacity: T_hat(a) = T_steady(a) * (H - S(a)) / H.
#
#   2. Predicted horizon latency  L_hat(a) [ms, minimize]:
#        - Total backlog Q = sum_v queue_depth(v), arrival demand lambda
#          estimated from observed rate + positive queue growth rate dQ/dt.
#        - Trapezoidal average queue Q_bar(a) over [0, H] given pause backlog
#          lambda * S(a) and net drain rate d(a) = T_steady(a) - lambda.
#        - Little's Law queueing delay Q_bar(a) / T_steady(a) * 1000
#          + service/edge baseline L_service(a) + direct pause stall S(a) * 1000.
#
#   3. Predicted resource cost  C_hat(a) [effective replica slots, minimize]:
#        - C_hat(a) = sum_v max'_v * (1 - eta_edge(a)), where eta_edge(a) is
#          the measured per-event transport fraction removed by a `fuse`.
#
# Non-dominated Pareto filtering runs directly on (T_hat, -L_hat, -C_hat).
# Among Pareto-optimal points (preferring SLA-feasible points when any exist),
# the regime selects the winner using normalized improvements over `hold` with
# noise-floor inertia `cfg.pareto_inertia`.
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class _CandidateEval:
    action: Action | None  # None represents `hold`
    label: str
    # Physical predictions in native units:
    pred_tp_eps: float    # higher is better (ev/s)
    pred_lat_ms: float    # lower is better (ms)
    pred_cost: float      # lower is better (effective replica slots)
    sla_feasible: bool = True

    def pareto_vec(self) -> tuple[float, float, float]:
        """Maximization vector: (throughput, -latency, -cost)."""
        return (self.pred_tp_eps, -self.pred_lat_ms, -self.pred_cost)

    def to_dict(
        self,
        utility: float,
        pareto: bool,
        norm_t: float,
        norm_l: float,
        norm_c: float,
    ) -> dict[str, Any]:
        return {
            "action": self.label,
            "pred_tp_eps": round(self.pred_tp_eps, 1),
            "pred_lat_ms": round(self.pred_lat_ms, 2),
            "pred_cost": round(self.pred_cost, 2),
            "sla_feasible": self.sla_feasible,
            "throughput": round(norm_t, 3),
            "latency": round(norm_l, 3),
            "cost": round(norm_c, 3),
            "utility": round(utility, 3),
            "pareto": pareto,
        }


def _dominates(a: tuple[float, ...], b: tuple[float, ...], eps: float = 1e-6) -> bool:
    return all(x >= y - eps for x, y in zip(a, b)) and any(x > y + eps for x, y in zip(a, b))


def _pareto_front(evals: list[_CandidateEval]) -> list[_CandidateEval]:
    front: list[_CandidateEval] = []
    for i, ci in enumerate(evals):
        vi = ci.pareto_vec()
        dominated = any(
            j != i and _dominates(cj.pareto_vec(), vi)
            for j, cj in enumerate(evals)
        )
        if not dominated:
            front.append(ci)
    return front


def _effective_replica_rate(st: dict[str, Any]) -> float:
    """Calibrated per-replica throughput (ev/s) for stage `st`."""
    theo = st.get("single_replica_eps")
    mu_theo = float(theo) if (theo is not None and float(theo) > 0.0) else None
    rep = int(st.get("replicas") or 0)
    cur_max = int(st.get("max") or 1)
    q = int(st.get("queue_depth") or 0)
    q_up = float(st.get("queue_up") or 50.0)
    rate = float(st.get("rate_eps") or 0.0)
    saturated = (not st.get("backpressured")) and rep >= cur_max and q > q_up and rep > 0 and rate > 0.0
    if saturated:
        mu_obs = rate / rep
        return min(mu_theo, mu_obs) if mu_theo is not None else mu_obs
    if mu_theo is not None:
        return mu_theo
    if rep > 0 and rate > 0.0:
        return rate / rep
    return 1000.0


def _estimate_demand_eps(snap: dict[str, Any], history: list[dict[str, Any]]) -> float:
    """Estimate incoming pipeline arrival rate lambda (ev/s) from terminal rate + dQ/dt."""
    obj = snap.get("objectives") or {}
    obs_tp = float(obj.get("throughput_eps") or 0.0)
    target_tp = obj.get("throughput_target_eps")
    q_now = sum(int(s.get("queue_depth") or 0) for s in snap.get("stages") or [])
    dq_dt = 0.0
    if history:
        prev = history[-1]
        dt = float(snap.get("t_s") or 0.0) - float(prev.get("t_s") or 0.0)
        if dt > 0.1:
            q_prev = sum(int(s.get("queue_depth") or 0) for s in prev.get("stages") or [])
            dq_dt = max(0.0, (q_now - q_prev) / dt)
    lam = obs_tp + dq_dt
    if target_tp is not None and lam < float(target_tp) and q_now > 0:
        lam = max(lam, float(target_tp))
    return max(lam, 1.0)


def _predict_horizon_latency_ms(
    q_now: float,
    lam_eps: float,
    t_steady_eps: float,
    service_ms: float,
    pause_s: float,
    horizon_s: float,
    queue_up_delta_ms: float = 0.0,
) -> float:
    """Physical horizon latency prediction (ms) via trapezoidal queue evolution + Little's Law."""
    h = max(1.0, horizon_s)
    cap = max(1.0, t_steady_eps)
    run_s = max(0.1, h - pause_s)
    q0 = max(0.0, q_now + lam_eps * pause_s)
    drain = cap - lam_eps
    if drain > 0.0:
        t_drain = q0 / drain
        if t_drain <= run_s:
            # Queue drains to 0 during [0, t_drain], then stays ~0 for remainder of horizon.
            q_bar = (0.5 * q0 * t_drain) / h
        else:
            q_end = q0 - drain * run_s
            q_bar = (0.5 * (q0 + q_end) * run_s + q0 * pause_s) / h
    else:
        # Unstable: queue grows linearly over the horizon.
        q_end = q0 + (-drain) * run_s
        q_bar = (0.5 * (q0 + q_end) * run_s + q0 * pause_s) / h
    queue_wait_ms = (q_bar / cap) * 1000.0
    stall_ms = pause_s * 1000.0
    return max(0.1, service_ms + queue_wait_ms + stall_ms + queue_up_delta_ms)


def _decide_pareto(
    snap: dict[str, Any],
    history: list[dict[str, Any]],
    tracker: ActionTracker,
    cfg: PolicyConfig,
    rcfg: dict[str, Any],
) -> Decision:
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
    req_ticks = _effective_persist_ticks(snap, tracker, cfg)
    sustained = _bottleneck_sustained(snap, history, req_ticks)
    under_pressure, pressure_why = _pressure_signals(snap, history, rcfg)

    bn_name = _bottleneck_name(snap)
    stages = _stages_by_name(snap)
    bn = stages.get(bn_name) if bn_name else None
    lat_target = obj.get("latency_target_ms")
    tp_target = obj.get("throughput_target_eps")
    tp_slack = obj.get("throughput_slack")
    budget = obj.get("instances_budget")
    sum_max = int(obj.get("sum_max") or 0)

    H = max(2.0, cfg.horizon_s)
    S = max(0.0, cfg.morph_switch_s)

    # Physical baseline quantities from current snapshot.
    mu_by_stage = {name: _effective_replica_rate(st) for name, st in stages.items()}
    cap_by_stage = {
        name: int(st.get("max") or 1) * mu_by_stage[name]
        for name, st in stages.items()
    }
    q_stages = float(sum(int(st.get("queue_depth") or 0) for st in stages.values()))
    obs_p99_ms = obj.get("latency_p99_ms")
    obs_tp_eps = float(obj.get("throughput_eps") or 0.0)
    # Include upstream/ingress backlog reflected in observed p99 when stage rings are capped.
    q_from_p99 = (
        obs_tp_eps * max(0.0, float(obs_p99_ms) / 1000.0)
        if (obs_p99_ms is not None and obs_tp_eps > 0.0)
        else 0.0
    )
    q_total = max(q_stages, q_from_p99)
    lam_eps = _estimate_demand_eps(snap, history)

    total_work_us = sum(float(st.get("work_us") or 0.0) for st in stages.values())
    total_edge_us = sum(
        float(e.get("p50_us") or 0.0)
        for e in snap.get("edges") or []
        if not e.get("inside_fused")
    )
    base_service_ms = max(0.1, (total_work_us + total_edge_us) / 1000.0)
    total_per_ev_us = max(1.0, total_work_us + total_edge_us)
    edge_p50_map = {
        (str(e.get("from")), str(e.get("to"))): float(e.get("p50_us") or 0.0)
        for e in snap.get("edges") or []
    }

    def is_feasible(pred_tp: float, pred_lat: float) -> bool:
        if lat_target is not None and pred_lat > float(lat_target):
            return False
        if tp_target is not None and pred_tp < float(tp_target):
            return False
        return True

    def make_eval(
        action: Action | None,
        label: str,
        t_steady: float,
        pause_s: float,
        new_sum_max: float,
        saved_edge_us: float = 0.0,
        queue_up_delta_ms: float = 0.0,
    ) -> _CandidateEval:
        t_eff = max(1.0, t_steady * max(0.0, H - pause_s) / H)
        svc_ms = max(0.1, base_service_ms - saved_edge_us / 1000.0)
        l_pred = _predict_horizon_latency_ms(
            q_now=q_total,
            lam_eps=lam_eps,
            t_steady_eps=t_steady,
            service_ms=svc_ms,
            pause_s=pause_s,
            horizon_s=H,
            queue_up_delta_ms=queue_up_delta_ms,
        )
        eta_edge = min(0.5, max(0.0, saved_edge_us / total_per_ev_us))
        c_pred = max(0.5, new_sum_max * (1.0 - eta_edge))
        return _CandidateEval(
            action=action,
            label=label,
            pred_tp_eps=t_eff,
            pred_lat_ms=l_pred,
            pred_cost=c_pred,
            sla_feasible=is_feasible(t_eff, l_pred),
        )

    hold_t_steady = min(cap_by_stage.values()) if cap_by_stage else max(lam_eps, 1.0)
    hold_eval = make_eval(None, "hold", hold_t_steady, 0.0, float(sum_max))
    evals: list[_CandidateEval] = [hold_eval]

    # ── Fast tier: physical `set-scaling` candidates ────────────────────────
    if scale_ready and bn is not None and bn_name is not None:
        cur_max = int(bn.get("max") or 1)
        cur_rep = int(bn.get("replicas") or 0)
        cur_q = int(bn.get("queue_depth") or 0)
        cur_q_up = float(bn.get("queue_up") or 50.0)
        bn_util = float(bn.get("util") or 0.0)
        tp_short = tp_slack is not None and float(tp_slack) < 0.0
        bn_needs_replicas = (
            cur_q > cur_q_up
            or bn_util >= rcfg["util_high"]
            or (cur_rep >= cur_max and (cur_q > 0.5 * cur_q_up or tp_short))
        )

        step_cfg = int(rcfg["scale_step"])
        if bn_needs_replicas and _can_raise_max(bn, tracker):
            if budget is None or sum_max < int(budget):
                step = step_cfg if budget is None else min(step_cfg, max(1, int(budget) - sum_max))
                new_max = cur_max + step
                caps = dict(cap_by_stage)
                caps[bn_name] = new_max * mu_by_stage[bn_name]
                evals.append(
                    make_eval(
                        Action(
                            verb="set-scaling",
                            params={"stage": bn_name, "max": new_max},
                            tier="fast",
                            reason=f"pareto: raise {bn_name} max {cur_max}->{new_max}",
                        ),
                        f"set-scaling {bn_name} max={new_max}",
                        t_steady=min(caps.values()),
                        pause_s=0.0,
                        new_sum_max=float(sum_max + step),
                    )
                )
            else:
                # Budget-neutral 2-step reallocation: trim idle donor now, raise `bn` next tick.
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
                        freed = d_max - new_d_max
                        next_gain = min(step_cfg, max(1, freed - max(0, sum_max - int(budget))))
                        caps = dict(cap_by_stage)
                        caps[d_name] = new_d_max * mu_by_stage[d_name]
                        caps[bn_name] = (cur_max + next_gain) * mu_by_stage[bn_name]
                        # Account for one scaling-cooldown delay before the follow-up raise lands.
                        delay_s = float(rcfg["scale_cooldown_s"])
                        t_two_step = min(caps.values())
                        t_eff_two_step = (hold_t_steady * delay_s + t_two_step * max(0.0, H - delay_s)) / H
                        evals.append(
                            make_eval(
                                Action(
                                    verb="set-scaling",
                                    params=params,
                                    tier="fast",
                                    reason=f"pareto: trim idle {d_name} max {d_max}->{new_d_max} to free budget for {bn_name}",
                                ),
                                f"set-scaling {d_name} max={new_d_max}",
                                t_steady=t_eff_two_step,
                                pause_s=0.0,
                                new_sum_max=float(sum_max - freed),
                            )
                        )

        if under_pressure and cur_rep < cur_max and cur_q > 0.25 * cur_q_up and cur_q_up > cfg.min_queue_up * 1.25:
            new_q = max(cfg.min_queue_up, round(cur_q_up * 0.65, 1))
            # Lowering queue_up reduces steady queueing threshold by (new_q - cur_q_up) / cap_bn.
            dq_ms = ((new_q - cur_q_up) / max(1.0, cap_by_stage[bn_name])) * 1000.0
            evals.append(
                make_eval(
                    Action(
                        verb="set-scaling",
                        params={"stage": bn_name, "queue_up": new_q},
                        tier="fast",
                        reason=f"pareto: tighten {bn_name} queue_up {cur_q_up:.0f}->{new_q:.0f}",
                    ),
                    f"set-scaling {bn_name} queue_up={new_q}",
                    t_steady=hold_t_steady,
                    pause_s=0.0,
                    new_sum_max=float(sum_max),
                    queue_up_delta_ms=dq_ms,
                )
            )

        # Cost / energy reclamation candidates when healthy and surplus slack persists.
        if not under_pressure and _reclaim_ready(snap, history, cfg, rcfg):
            donor = _find_donor_stage(snap, exclude="", tracker=tracker)
            if donor is not None:
                d_name = str(donor["name"])
                d_min = int(donor["min"])
                d_max = int(donor["max"])
                d_rep = int(donor["replicas"])
                needed = int(donor["needed_replicas"])
                if d_min > max(1, needed):
                    new_min = max(1, needed)
                    evals.append(
                        make_eval(
                            Action(
                                verb="set-scaling",
                                params={"stage": d_name, "min": new_min},
                                tier="fast",
                                reason=f"pareto: reclaim {d_name} min {d_min}->{new_min}",
                            ),
                            f"set-scaling {d_name} min={new_min}",
                            t_steady=hold_t_steady,
                            pause_s=0.0,
                            new_sum_max=float(sum_max - 0.5 * (d_min - new_min)),
                        )
                    )
                elif d_max > max(1, d_rep, needed):
                    new_max = max(d_rep, needed, d_max - step_cfg)
                    caps = dict(cap_by_stage)
                    caps[d_name] = new_max * mu_by_stage[d_name]
                    evals.append(
                        make_eval(
                            Action(
                                verb="set-scaling",
                                params={"stage": d_name, "max": new_max},
                                tier="fast",
                                reason=f"pareto: trim {d_name} max {d_max}->{new_max}",
                            ),
                            f"set-scaling {d_name} max={new_max}",
                            t_steady=min(caps.values()),
                            pause_s=0.0,
                            new_sum_max=float(sum_max - (d_max - new_max)),
                        )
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
                    caps = dict(cap_by_stage)
                    caps[p_name] = new_max * mu_by_stage[p_name]
                    evals.append(
                        make_eval(
                            Action(
                                verb="set-scaling",
                                params=params,
                                tier="fast",
                                reason=f"pareto cost_first probe: trim {p_name} max {p_max}->{new_max}",
                            ),
                            f"set-scaling {p_name} max={new_max}",
                            t_steady=min(caps.values()),
                            pause_s=0.0,
                            new_sum_max=float(sum_max - 1),
                        )
                    )

    # ── Structural tier: physical `fuse` / `split` candidates ───────────────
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
                fused_eps = cap.get("fused_eps")
                if pg < rcfg["min_pipeline_gain"] and not tracker.is_split_followup(
                    Action(verb="fuse", params={"a": a, "b": b}, tier="structural", reason="")
                ):
                    continue
                act = Action(
                    verb="fuse",
                    params={"a": a, "b": b},
                    tier="structural",
                    reason=f"pareto: fuse {a}->{b} (pipeline_gain={pg:.2f}x)",
                    predicted={"pipeline_gain": pg},
                )
                followup = tracker.is_split_followup(act)
                if not ((morph_ready and sustained) or followup):
                    continue
                other_caps = [c for n, c in cap_by_stage.items() if n not in (a, b)]
                if fused_eps is not None and float(fused_eps) > 0.0:
                    f_cap = float(fused_eps)
                else:
                    f_cap = hold_t_steady * pg
                t_steady_fuse = min([f_cap] + other_caps)
                saved_us = edge_p50_map.get((a, b), 0.0)
                evals.append(
                    make_eval(
                        act,
                        act.label(),
                        t_steady=t_steady_fuse,
                        pause_s=S,
                        new_sum_max=float(sum_max),
                        saved_edge_us=saved_us,
                    )
                )
            elif state == "fused" and bn_name and fused_name != bn_name:
                halves = {a, b}
                unlocked_pairs = [
                    q
                    for q in snap.get("fusible") or []
                    if q.get("state") == "unavailable"
                    and not q.get("illegal_reason")
                    and (q.get("a") in halves or q.get("b") in halves)
                    and (q.get("a") == bn_name or q.get("b") == bn_name)
                ]
                if unlocked_pairs and morph_ready and sustained:
                    # Estimate unlocked pooled capacity after the 2-step `split -> fuse`
                    # transition (total pause 2*S over horizon H).
                    fused_st = stages.get(fused_name) or {}
                    bn_st = stages.get(bn_name) or {}
                    at_fuse = ((pair.get("capacity") or {}).get("at_fuse")) or {}
                    half_partner = a if any(q.get("a") == a or q.get("b") == a for q in unlocked_pairs) else b
                    partner_max = (
                        int(at_fuse["max_a"])
                        if half_partner == a and at_fuse.get("max_a")
                        else int(at_fuse["max_b"])
                        if half_partner == b and at_fuse.get("max_b")
                        else max(1, int(fused_st.get("max") or 2) // 2)
                    )
                    partner_w = (
                        float(at_fuse["work_a_us"])
                        if half_partner == a and at_fuse.get("work_a_us")
                        else float(at_fuse["work_b_us"])
                        if half_partner == b and at_fuse.get("work_b_us")
                        else max(1.0, float(fused_st.get("work_us") or 100.0) * 0.5)
                    )
                    bn_max = int(bn_st.get("max") or 1)
                    bn_w = float(bn_st.get("work_us") or (1e6 / max(1.0, mu_by_stage[bn_name])))
                    pooled_cap = (bn_max + partner_max) * 1e6 / max(1.0, bn_w + partner_w)
                    other_caps = [c for n, c in cap_by_stage.items() if n not in (fused_name, bn_name)]
                    t_steady_split = min([pooled_cap] + other_caps)
                    act = Action(
                        verb="split",
                        params={"fused": fused_name},
                        tier="structural",
                        reason=f"pareto: split {fused_name} to unlock '{bn_name}' (est pooled={pooled_cap:.0f} ev/s)",
                    )
                    evals.append(
                        make_eval(
                            act,
                            act.label(),
                            t_steady=t_steady_split,
                            pause_s=2.0 * S,
                            new_sum_max=float(sum_max),
                        )
                    )

    # ── True Pareto frontier extraction in physical (T_hat, -L_hat, -C_hat) ─
    front = _pareto_front(evals)
    front_labels = {c.label for c in front}

    # Constrained-Pareto preference: if any Pareto candidate is SLA-feasible
    # while `hold` is not, restrict selection to SLA-feasible Pareto points.
    feasible_front = [c for c in front if c.sla_feasible]
    pool_choice = feasible_front if (feasible_front and not hold_eval.sla_feasible) else front

    w = rcfg["weights"]
    tp_scale = max(hold_eval.pred_tp_eps, float(tp_target or 0.0), 1.0)
    cost_scale = max(float(budget or 0), hold_eval.pred_cost, 1.0)

    def norm_components(c: _CandidateEval) -> tuple[float, float, float]:
        nt = (c.pred_tp_eps - hold_eval.pred_tp_eps) / tp_scale
        lat_denom = max(float(lat_target or 0.0), hold_eval.pred_lat_ms, c.pred_lat_ms, 1.0)
        nl = (hold_eval.pred_lat_ms - c.pred_lat_ms) / lat_denom
        nc = (hold_eval.pred_cost - c.pred_cost) / cost_scale
        return (nt, nl, nc)

    def utility(c: _CandidateEval) -> float:
        nt, nl, nc = norm_components(c)
        inertia = 0.0 if c.action is None else cfg.pareto_inertia
        return w["throughput"] * nt + w["latency"] * nl + w["cost"] * nc - inertia

    best = max(pool_choice, key=utility)
    frontier_summary = sorted(
        [
            c.to_dict(utility(c), c.label in front_labels, *norm_components(c))
            for c in evals
        ],
        key=lambda d: (not d["pareto"], -d["utility"]),
    )

    # Respect noise-floor inertia even when a marginal move strictly dominates `hold`.
    must_act_for_sla = best.sla_feasible and not hold_eval.sla_feasible
    if best.action is None or (utility(best) <= 0.0 and not must_act_for_sla):
        return Decision(
            action=None,
            reason=f"pareto hold (best u={utility(best):+.3f}; {len(front)}/{len(evals)} non-dominated)",
            regime_state="pressure" if under_pressure else "healthy",
            frontier=frontier_summary,
        )

    nt, nl, nc = norm_components(best)
    chosen = Action(
        verb=best.action.verb,
        params=best.action.params,
        tier=best.action.tier,
        reason=best.action.reason,
        score=utility(best),
        predicted={
            "pred_tp_eps": round(best.pred_tp_eps, 1),
            "pred_lat_ms": round(best.pred_lat_ms, 2),
            "pred_cost": round(best.pred_cost, 2),
            "hold_tp_eps": round(hold_eval.pred_tp_eps, 1),
            "hold_lat_ms": round(hold_eval.pred_lat_ms, 2),
            "hold_cost": round(hold_eval.pred_cost, 2),
            "norm_t": round(nt, 3),
            "norm_l": round(nl, 3),
            "norm_c": round(nc, 3),
            "pareto_size": len(front),
        },
    )
    state_tag = "pressure" if under_pressure else "reclaim"
    extra = f" ({', '.join(pressure_why)})" if pressure_why else ""
    return Decision(
        action=chosen,
        reason=(
            f"pareto selected '{chosen.label()}' "
            f"(T={best.pred_tp_eps:.0f}ev/s, L={best.pred_lat_ms:.1f}ms, C={best.pred_cost:.1f}, "
            f"u={utility(best):+.3f}, front={len(front)}){extra}"
        ),
        regime_state=state_tag,
        frontier=frontier_summary,
    )


# ─────────────────────────────────────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────────────────────────────────────

def decide(
    snapshot: dict[str, Any],
    history: list[dict[str, Any]],
    tracker: ActionTracker,
    cfg: PolicyConfig,
) -> Decision:
    """Pure top-level decision function for both live execution and replay."""
    if snapshot.get("morph_in_flight"):
        return Decision(action=None, reason="morph in flight; holding", regime_state="blocked")

    stats_age = float(snapshot.get("stats_age_s") or 0.0)
    if stats_age > cfg.max_stats_age_s:
        return Decision(
            action=None,
            reason=f"stale telemetry ({stats_age:.1f}s > {cfg.max_stats_age_s:.1f}s); holding",
            regime_state="blocked",
        )

    tp = (snapshot.get("objectives") or {}).get("throughput_eps")
    if tp is not None and float(tp) < cfg.min_rate_eps:
        return Decision(
            action=None,
            reason=f"low traffic ({float(tp):.1f} < {cfg.min_rate_eps:.0f} ev/s); holding",
            regime_state="blocked",
        )

    rcfg = cfg.resolved()
    if cfg.strategy == "jev":
        from jev_policy import decide_jev

        return decide_jev(snapshot, history, tracker, cfg, rcfg)
    if cfg.strategy == "pareto":
        return _decide_pareto(snapshot, history, tracker, cfg, rcfg)
    return _decide_constrained(snapshot, history, tracker, cfg, rcfg)
