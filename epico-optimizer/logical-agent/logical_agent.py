#!/usr/bin/env python3
"""Logical Agent (`role="logical"`): `fuse` / `split` / `hold` + co-location & split hints."""

from __future__ import annotations

import argparse
import json
import os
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
    ROLE_LOGICAL,
    Hint,
    LogicalAction,
    validate_logical_action,
)


@dataclass
class LogicalConfig:
    tick_s: float = 3.0
    morph_cooldown_s: float = 10.0
    settle_s: float = 2.5
    keep_apart_s: float = 45.0
    min_pipeline_gain: float = 1.05
    min_ipc_ratio: float = 0.25
    persist_ticks: int = 1
    mode: str = "rule"  # "rule" | "llm" | "replay"
    llm_model: str = "gpt-4o-mini"
    llm_timeout_s: float = 4.0
    min_confidence: float = 0.65
    replay_file: str | None = None
    apply: bool = True
    submit_hold: bool = False
    window_s: int = 5


class LogicalPolicy:
    """Hint-aware structural DAG policy (`fuse` / `split` / `hold`) with LLM & replay modes."""

    def __init__(self, cfg: LogicalConfig) -> None:
        self.cfg = cfg
        self.morph_cd = CooldownTracker(flip_window_s=180.0)
        self._replay_records: list[dict[str, Any]] = []
        self._replay_idx = 0
        if cfg.mode == "replay" and cfg.replay_file:
            path = Path(cfg.replay_file)
            if path.is_file():
                for line in path.read_text(encoding="utf-8").splitlines():
                    line = line.strip()
                    if line:
                        try:
                            self._replay_records.append(json.loads(line))
                        except json.JSONDecodeError:
                            pass

    @staticmethod
    def _infer_bottleneck(topo: dict[str, Any]) -> str | None:
        bn = (topo.get("bottleneck") or {}).get("stage")
        if bn:
            return str(bn)
        stages = [s for s in (topo.get("stages") or []) if isinstance(s, dict) and s.get("name")]
        if not stages:
            return None
        best = max(
            stages,
            key=lambda s: (
                not bool(s.get("backpressured")),
                float(s.get("util") or 0.0),
                int(s.get("replicas") or 0) >= max(1, int(s.get("max") or 1)),
                int(s.get("queue_depth") or 0),
            ),
        )
        return str(best["name"])

    def _pair_attractiveness(
        self,
        pair: dict[str, Any],
        stages_by_name: dict[str, dict[str, Any]],
        edges_by_pair: dict[tuple[str, str], dict[str, Any]],
        bottleneck: str | None,
        ceiling_stages: set[str],
    ) -> tuple[float, float, str]:
        """Return `(score, est_latency_save_ms, reason)` for unfused `(a, b)`."""
        a = str(pair.get("a") or "")
        b = str(pair.get("b") or "")
        cap = pair.get("capacity") or {}
        sa = stages_by_name.get(a) or {}
        sb = stages_by_name.get(b) or {}
        edge = edges_by_pair.get((a, b)) or {}

        edge_p50_us = float(edge.get("p50_us") or 0.0)
        ovh_a = float(sa.get("overhead_p50_us") or 0.0)
        ovh_b = float(sb.get("overhead_p50_us") or 0.0)
        serde_a = float(sa.get("serde_us") or 0.0)
        serde_b = float(sb.get("serde_us") or 0.0)
        est_save_us = max(edge_p50_us, 0.5 * (ovh_a + ovh_b + serde_a + serde_b), 20.0)
        est_save_ms = round(est_save_us / 1000.0, 3)

        work_a = float(sa.get("work_us") or cap.get("work_a_us") or 0.0)
        work_b = float(sb.get("work_us") or cap.get("work_b_us") or 0.0)
        total_work = work_a + work_b
        ipc_ratio = (est_save_us / total_work) if total_work > 0.0 else 0.35

        p_gain = cap.get("pipeline_gain")
        pair_gain = cap.get("gain")
        contains_bn = bool(cap.get("contains_bottleneck")) or (bottleneck in (a, b))
        hit_ceiling = (a in ceiling_stages) or (b in ceiling_stages)

        score = 0.0
        reasons: list[str] = []

        if p_gain is not None and float(p_gain) >= self.cfg.min_pipeline_gain and contains_bn:
            g = float(p_gain)
            score += 1.2 + 2.0 * (g - 1.0)
            reasons.append(f"pipeline_gain={g:.2f}x")
        elif pair_gain is not None and float(pair_gain) >= self.cfg.min_pipeline_gain and (contains_bn or hit_ceiling):
            g = float(pair_gain)
            score += 1.0 + 1.5 * (g - 1.0)
            reasons.append(f"pair_gain={g:.2f}x")

        if ipc_ratio >= self.cfg.min_ipc_ratio:
            score += min(1.4, 0.6 + ipc_ratio)
            reasons.append(f"ipc_ratio={ipc_ratio:.2f}")

        if hit_ceiling:
            score += 0.6
            reasons.append("scale_ceiling_hit")

        return round(score, 3), est_save_ms, ", ".join(reasons) or "below gain floor"

    def decide(
        self,
        topo: dict[str, Any],
        intents: dict[str, Any],
        active_hints: list[Hint],
        history: RollingHistory,
        bus: HintBus,
    ) -> tuple[LogicalAction, list[Hint], tuple[list[str], str] | None]:
        """Return `(action, emitted_hints, post_commit_keep_apart)`."""
        _ = intents
        gen = int(topo.get("generation") or 0)
        t_s = float(topo.get("t_s") or 0.0)
        since_last = topo.get("since_last_morph_s")
        since_f = float(since_last) if since_last is not None else None
        attainment = str(topo.get("attainment") or "unavailable")
        emitted: list[Hint] = []

        if topo.get("morph_in_flight"):
            return LogicalAction.hold("morph_in_flight"), emitted, None
        if topo.get("topology_owner"):
            return LogicalAction.hold(f"owned by {topo.get('topology_owner')}"), emitted, None

        # Replay mode: deterministic recorded-response replay.
        if self.cfg.mode == "replay":
            if self._replay_idx < len(self._replay_records):
                rec = self._replay_records[self._replay_idx]
                self._replay_idx += 1
                act_raw = rec.get("action") or {}
                act = LogicalAction(
                    verb=str(act_raw.get("verb", "hold")),
                    a=act_raw.get("a"),
                    b=act_raw.get("b"),
                    fused=act_raw.get("fused"),
                    reason=f"replay:{act_raw.get('reason', '')}",
                    confidence=float(act_raw.get("confidence", 1.0)),
                    triggered_by_hints=list(act_raw.get("triggered_by_hints") or []),
                )
                ok, why = validate_logical_action(act, topo)
                if ok:
                    return act, emitted, None
                return LogicalAction.hold(f"replay skipped ({why})"), emitted, None
            return LogicalAction.hold("replay exhausted"), emitted, None

        # Parse active incoming hints from Physical Agent.
        draining_stages: set[str] = set()
        split_pressures: dict[str, Hint] = {}
        ceiling_hits: dict[str, Hint] = {}
        coloc_feedback: dict[str, Hint] = {}

        for h in active_hints:
            if h.kind == "host_drain_notice" and h.gen == gen:
                st = str(h.payload.get("stage") or "")
                if st:
                    draining_stages.add(st)
            elif h.kind == "pressure_split_candidate":
                fs = str(h.payload.get("fused_stage") or "")
                if fs:
                    split_pressures[fs] = h
            elif h.kind == "scale_ceiling_hit":
                st = str(h.payload.get("stage") or "")
                if st:
                    ceiling_hits[st] = h
            elif h.kind == "colocate_feedback":
                edge = h.payload.get("edge") or []
                if len(edge) == 2:
                    coloc_feedback[f"{edge[0]}->{edge[1]}"] = h

        stages_by_name = {
            str(s["name"]): s
            for s in (topo.get("stages") or [])
            if isinstance(s, dict) and s.get("name")
        }
        edges_by_pair = {
            (str(e.get("from")), str(e.get("to"))): e
            for e in (topo.get("edges") or [])
            if isinstance(e, dict)
        }
        fusible = [p for p in (topo.get("fusible") or []) if isinstance(p, dict)]
        bottleneck = self._infer_bottleneck(topo)

        # Build legal shortlist of structural candidates (`split` and co-located `fuse`).
        candidates: list[tuple[float, LogicalAction, tuple[list[str], str] | None]] = []

        # ── 1. Evaluate Split candidates ─────────────────────────────────────
        for p in fusible:
            if p.get("state") != "fused":
                continue
            fused_name = str(p.get("fused_name") or "")
            a = str(p.get("a") or "")
            b = str(p.get("b") or "")
            if not fused_name or fused_name in draining_stages:
                continue

            edge_id = f"{a}->{b}"
            ready, _ = self.morph_cd.is_ready(
                edge_id,
                self.cfg.morph_cooldown_s,
                t_s,
                since_last_morph_s=since_f,
                global_settle_s=self.cfg.settle_s,
            )

            # Priority A: Physical Agent `pressure_split_candidate` (e.g. binpack_blocked).
            # Allowed as soon as `settle_s` passes so urgent host saturation isn't deadlocked!
            if fused_name in split_pressures:
                settle_ok = (since_f is None or since_f >= self.cfg.settle_s) and (
                    (t_s - self.morph_cd.last_global_action_t_s) >= self.cfg.settle_s
                )
                if settle_ok:
                    ph = split_pressures[fused_name]
                    why = str(ph.payload.get("reason") or "host_pressure")
                    act = LogicalAction(
                        verb="split",
                        fused=fused_name,
                        score=3.2,
                        reason=f"physical pressure_split_candidate ({why}) on {ph.payload.get('host_id')}",
                        triggered_by_hints=[ph.hint_id],
                    )
                    ok, _ = validate_logical_action(act, topo)
                    if ok:
                        candidates.append((act.score, act, ([a, b], why)))
                    continue

            if not ready:
                continue

            # Priority B: Split non-bottleneck fused stage to unlock bottleneck pair.
            if bottleneck and fused_name != bottleneck:
                halves = {a, b}
                unlocks_bn = any(
                    q.get("state") == "unavailable"
                    and (q.get("a") in halves or q.get("b") in halves)
                    and (q.get("a") == bottleneck or q.get("b") == bottleneck)
                    for q in fusible
                )
                if unlocks_bn:
                    act = LogicalAction(
                        verb="split",
                        fused=fused_name,
                        score=1.9,
                        reason=f"unlock adjacent pair for bottleneck {bottleneck}",
                    )
                    ok, _ = validate_logical_action(act, topo)
                    if ok:
                        candidates.append((act.score, act, None))
                        continue

            # Priority C: Post-fusion capacity regression under violation/ceiling.
            cap_block = p.get("capacity") or {}
            now_f = cap_block.get("now_fused") or {}
            at_f = cap_block.get("at_fuse") or {}
            now_eps = now_f.get("fused_eps")
            prev_eps = at_f.get("unfused_eps")
            if (
                now_eps is not None
                and prev_eps is not None
                and float(prev_eps) > 0
                and float(now_eps) < 0.88 * float(prev_eps)
                and (attainment == "violated" or fused_name in ceiling_hits or fused_name == bottleneck)
            ):
                trig = [ceiling_hits[fused_name].hint_id] if fused_name in ceiling_hits else []
                act = LogicalAction(
                    verb="split",
                    fused=fused_name,
                    score=1.6,
                    reason=f"fused capacity regressed ({now_eps:.0f} < 88% of {prev_eps:.0f} eps)",
                    triggered_by_hints=trig,
                )
                ok, _ = validate_logical_action(act, topo)
                if ok:
                    candidates.append((act.score, act, ([a, b], "capacity_regression")))

        # ── 2. Evaluate Fuse candidates & cross-host `prefer_colocate` hints ─
        ceiling_stage_names = set(ceiling_hits.keys())
        for p in fusible:
            if p.get("state") != "unfused":
                continue
            a = str(p.get("a") or "")
            b = str(p.get("b") or "")
            if not a or not b or a in draining_stages or b in draining_stages:
                continue

            edge_id = f"{a}->{b}"
            ready, _ = self.morph_cd.is_ready(
                edge_id,
                self.cfg.morph_cooldown_s,
                t_s,
                since_last_morph_s=since_f,
                global_settle_s=self.cfg.settle_s,
            )
            score, est_save_ms, why = self._pair_attractiveness(
                p, stages_by_name, edges_by_pair, bottleneck, ceiling_stage_names
            )
            if score < 1.0:
                continue

            colocated = p.get("colocated") is not False
            if not colocated:
                # Cross-host pair: cannot fuse directly -> emit `prefer_colocate` hint!
                fb = coloc_feedback.get(edge_id)
                if fb and fb.payload.get("status") == "rejected" and fb.payload.get("reason") in ("no_headroom", "budget"):
                    continue
                is_urgent = (bottleneck in (a, b)) or (a in ceiling_hits) or (b in ceiling_hits) or (attainment == "violated")
                h_coloc = bus.emit(
                    kind="prefer_colocate",
                    gen=gen,
                    dedupe_key=f"colocate:{edge_id}",
                    payload={
                        "edge": [a, b],
                        "host_a": p.get("host_a"),
                        "host_b": p.get("host_b"),
                        "est_latency_save_ms": est_save_ms,
                        "fusion_score": score,
                        "reason": why,
                    },
                    ttl_s=30.0,
                    priority="high" if is_urgent else "normal",
                )
                if h_coloc:
                    emitted.append(h_coloc)
                continue

            if not ready or p.get("illegal_reason"):
                continue

            trig_ids: list[str] = []
            fb = coloc_feedback.get(edge_id)
            if fb and fb.payload.get("status") == "completed":
                trig_ids.append(fb.hint_id)
            if a in ceiling_hits:
                trig_ids.append(ceiling_hits[a].hint_id)
            if b in ceiling_hits and ceiling_hits[b].hint_id not in trig_ids:
                trig_ids.append(ceiling_hits[b].hint_id)

            act = LogicalAction(
                verb="fuse",
                a=a,
                b=b,
                score=score,
                reason=why,
                triggered_by_hints=trig_ids,
            )
            ok, _ = validate_logical_action(act, topo)
            if ok:
                candidates.append((score, act, None))

        if not candidates:
            reason = "waiting for co-location hint" if emitted else "no profitable structural change"
            return LogicalAction.hold(reason), emitted, None

        candidates.sort(key=lambda item: item[0], reverse=True)
        _, top_act, top_keep_apart = candidates[0]

        # Optional persistence check across consecutive ticks (skipped for urgent hint-driven splits).
        if self.cfg.persist_ticks > 1 and not top_act.triggered_by_hints:
            recent = history.recent(self.cfg.persist_ticks - 1)
            prev_keys = [r.get("candidate_key") for r in recent]
            if len(prev_keys) < (self.cfg.persist_ticks - 1) or any(k != top_act.key() for k in prev_keys):
                hold = LogicalAction.hold(f"persisting candidate {top_act.key()}")
                return hold, emitted, None

        # Optional LLM selector over the legal shortlist (falls back cleanly to `top_act`).
        if self.cfg.mode == "llm":
            chosen, keep = self._llm_select(topo, candidates, active_hints, top_act, top_keep_apart)
            top_act, top_keep_apart = chosen, keep

        if top_act.verb in ("fuse", "split"):
            stages_involved = (
                [top_act.a, top_act.b]
                if top_act.verb == "fuse"
                else [top_act.fused]
            )
            fp = bus.emit(
                kind="fusion_plan",
                gen=gen,
                dedupe_key=f"plan:{top_act.key()}",
                payload={
                    "action": top_act.verb,
                    "stages": [s for s in stages_involved if s],
                },
                ttl_s=8.0,
                priority="high",
            )
            if fp:
                emitted.append(fp)

        return top_act, emitted, top_keep_apart

    def _llm_select(
        self,
        topo: dict[str, Any],
        candidates: list[tuple[float, LogicalAction, tuple[list[str], str] | None]],
        active_hints: list[Hint],
        fallback_act: LogicalAction,
        fallback_keep: tuple[list[str], str] | None,
    ) -> tuple[LogicalAction, tuple[list[str], str] | None]:
        """Select from deterministic legal shortlist using an OpenAI-compatible API, falling back on error."""
        api_key = os.environ.get("OPENAI_API_KEY", "").strip()
        base_url = os.environ.get("OPENAI_BASE_URL", "https://api.openai.com/v1").rstrip("/")
        if not api_key:
            fallback_act.reason = f"llm_fallback(no_api_key): {fallback_act.reason}"
            return fallback_act, fallback_keep

        menu = [{"index": 0, "verb": "hold", "reason": "keep current topology"}]
        for idx, (sc, act, _) in enumerate(candidates, start=1):
            menu.append({
                "index": idx,
                "verb": act.verb,
                "target": act.key(),
                "score": sc,
                "reason": act.reason,
                "triggered_by_hints": act.triggered_by_hints,
            })

        prompt_obj = {
            "generation": topo.get("generation"),
            "attainment": topo.get("attainment"),
            "bottleneck": topo.get("bottleneck"),
            "active_hints": [h.to_wire() for h in active_hints],
            "legal_candidates": menu,
            "instruction": (
                "Pick the best index from legal_candidates. Reply ONLY with JSON: "
                '{"index": <int>, "confidence": <0..1>, "reason": "<short>"}'
            ),
        }
        body = json.dumps({
            "model": self.cfg.llm_model,
            "temperature": 0.0,
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "system", "content": "You are Epico's Logical DAG Agent. Choose strictly from legal_candidates."},
                {"role": "user", "content": json.dumps(prompt_obj, separators=(",", ":"))},
            ],
        }).encode("utf-8")

        req = urllib.request.Request(
            f"{base_url}/chat/completions",
            data=body,
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {api_key}",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=self.cfg.llm_timeout_s) as resp:
                raw = json.loads(resp.read().decode("utf-8"))
            content = raw["choices"][0]["message"]["content"]
            parsed = json.loads(content)
            idx = int(parsed["index"])
            conf = float(parsed.get("confidence", 0.0))
            llm_why = str(parsed.get("reason") or "")
        except (OSError, urllib.error.URLError, KeyError, ValueError, TypeError, json.JSONDecodeError) as exc:
            fallback_act.reason = f"llm_fallback({type(exc).__name__}): {fallback_act.reason}"
            return fallback_act, fallback_keep

        if conf < self.cfg.min_confidence or idx == 0:
            return LogicalAction.hold(f"llm_hold(conf={conf:.2f}): {llm_why}"), None
        if 1 <= idx <= len(candidates):
            _, chosen, keep = candidates[idx - 1]
            chosen.confidence = conf
            chosen.reason = f"llm(conf={conf:.2f}): {llm_why or chosen.reason}"
            return chosen, keep
        return fallback_act, fallback_keep


def run_logical_agent(
    client: RoleControlClient,
    bus: HintBus,
    policy: LogicalPolicy,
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
            topo = client.get_state("topology", window_s=policy.cfg.window_s)
            intents = client.get_intents()
        except UnreachableError:
            if ticks > 0:
                break
            time.sleep(0.25)
            continue
        except ControlError as exc:
            print(f"[logical] control error: {exc}", file=sys.stderr)
            time.sleep(policy.cfg.tick_s)
            continue

        if not bound and client.last_run_dir is not None:
            logger.bind_run_dir(client.last_run_dir)
            bound = True

        if topo.get("eos_in_progress"):
            eos_draining = True
        if eos_draining:
            time.sleep(policy.cfg.tick_s)
            continue

        gen = int(topo.get("generation") or 0)
        t_s = float(topo.get("t_s") or 0.0)
        attainment = str(topo.get("attainment") or "unavailable")
        _, active_hints = bus.poll(gen)

        t_dec0 = time.perf_counter()
        action, emitted, post_keep_apart = policy.decide(topo, intents, active_hints, history, bus)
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
                    if submit_resp.get("reason_code") == "eos_in_progress":
                        eos_draining = True
                    else:
                        ekey = action.edge_key() or action.key()
                        policy.morph_cd.record_committed(ekey, "rejected", t_s)
                elif "action_id" in submit_resp:
                    outcome = client.wait_result(int(submit_resp["action_id"]), timeout_s=None)
                    if outcome.get("status") == "committed":
                        res_gen = int(outcome.get("resulting_generation") or gen)
                        ekey = action.edge_key() or action.key()
                        if action.verb == "split" and action.fused:
                            pair = next(
                                (p for p in (topo.get("fusible") or []) if p.get("fused_name") == action.fused),
                                None,
                            )
                            if pair:
                                ekey = f"{pair.get('a')}->{pair.get('b')}"
                        policy.morph_cd.record_committed(ekey, action.verb, t_s)
                        if post_keep_apart is not None:
                            stages_pair, why = post_keep_apart
                            ka = bus.emit(
                                kind="prefer_keep_apart",
                                gen=res_gen,
                                dedupe_key=f"keep_apart:{stages_pair[0]}->{stages_pair[1]}",
                                payload={
                                    "stages": stages_pair,
                                    "reason": why,
                                    "avoid_until_s": round(time.time() + policy.cfg.keep_apart_s, 3),
                                },
                                ttl_s=policy.cfg.keep_apart_s,
                                priority="high",
                            )
                            if ka:
                                emitted.append(ka)
                    elif outcome.get("reason_code") == "eos_in_progress":
                        eos_draining = True
                    else:
                        ekey = action.edge_key() or action.key()
                        policy.morph_cd.record_committed(ekey, "rejected", t_s)
            except UnreachableError:
                break
            except ControlError as exc:
                submit_resp = {"accepted": False, "error": str(exc), "reason_code": "client_error"}

        cand_key = action.key()
        if action.verb == "hold" and action.reason.startswith("persisting candidate "):
            cand_key = action.reason.replace("persisting candidate ", "", 1).strip()
        history.append({
            "t_s": round(t_s, 2),
            "gen": gen,
            "attainment": attainment,
            "candidate_key": cand_key,
            "action": action.to_dict(),
            "outcome": outcome.get("status") if outcome else None,
        })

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
        sleep_s = max(0.05, policy.cfg.tick_s - elapsed)
        if max_ticks is None or ticks < max_ticks:
            time.sleep(sleep_s)

    bus.close()
    return 0


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Epico Logical Agent (fuse / split / hold)")
    p.add_argument("--run-dir", default=None, help="Run directory containing control.sock")
    p.add_argument("--addr", default=None, help="TCP Control API endpoint (host:port)")
    p.add_argument("--token", default=None, help="Optional Control API bearer token")
    p.add_argument("--hint-bus", default="spool", choices=("spool", "udp", "off"))
    p.add_argument("--hint-dir", default=None, help="Directory for spool hint bus (defaults to run_dir)")
    p.add_argument("--hint-bind", default=None, help="UDP bind host:port for incoming hints")
    p.add_argument("--hint-peer", default=None, help="UDP peer host:port for outgoing hints")
    p.add_argument("--tick", type=float, default=3.0, help="Logical agent poll period (s)")
    p.add_argument("--morph-cooldown", type=float, default=10.0)
    p.add_argument("--settle", type=float, default=2.5)
    p.add_argument("--keep-apart", type=float, default=45.0)
    p.add_argument("--min-gain", type=float, default=1.05, help="Minimum pipeline/pair gain to fuse")
    p.add_argument("--min-ipc-ratio", type=float, default=0.25, help="Minimum IPC-to-compute ratio to fuse")
    p.add_argument("--persist-ticks", type=int, default=1)
    p.add_argument("--mode", default="rule", choices=("rule", "llm", "replay"))
    p.add_argument("--llm-model", default="gpt-4o-mini")
    p.add_argument("--llm-timeout", type=float, default=4.0)
    p.add_argument("--min-confidence", type=float, default=0.65)
    p.add_argument("--replay-file", default=None)
    p.add_argument("--dry-run", action="store_true", help="Observe and emit hints without mutating Control API")
    p.add_argument("--submit-hold", action="store_true", help="Explicitly submit `hold` ticks to Control API")
    p.add_argument("--log-jsonl", default=None, help="Path to logical_agent.jsonl")
    p.add_argument("--max-ticks", type=int, default=None)
    p.add_argument("--verbose-holds", action="store_true")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    client = RoleControlClient(
        ROLE_LOGICAL,
        run_dir=args.run_dir,
        addr=args.addr,
        token=args.token,
    )
    rdir = client.resolve_dir_or_none()
    spool_dir = Path(args.hint_dir) if args.hint_dir else rdir
    bus = build_hint_bus(
        ROLE_LOGICAL,
        mode=args.hint_bus,
        spool_dir=spool_dir,
        udp_bind=args.hint_bind,
        udp_peer=args.hint_peer,
    )
    cfg = LogicalConfig(
        tick_s=args.tick,
        morph_cooldown_s=args.morph_cooldown,
        settle_s=args.settle,
        keep_apart_s=args.keep_apart,
        min_pipeline_gain=args.min_gain,
        min_ipc_ratio=args.min_ipc_ratio,
        persist_ticks=args.persist_ticks,
        mode=args.mode,
        llm_model=args.llm_model,
        llm_timeout_s=args.llm_timeout,
        min_confidence=args.min_confidence,
        replay_file=args.replay_file,
        apply=not args.dry_run,
        submit_hold=args.submit_hold,
    )
    policy = LogicalPolicy(cfg)
    logger = AgentLogger(
        ROLE_LOGICAL,
        jsonl_path=Path(args.log_jsonl) if args.log_jsonl else None,
        quiet_holds=not args.verbose_holds,
    )
    return run_logical_agent(client, bus, policy, logger, max_ticks=args.max_ticks)


if __name__ == "__main__":
    raise SystemExit(main())
