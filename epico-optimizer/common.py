"""Shared helpers for detached Epico optimizer entities."""

from __future__ import annotations

import copy
import json
import os
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

PROMPTS_DIR = Path(__file__).resolve().parent / "prompts"

JUDGMENT_KEYS = ("is_sustained_shift", "thrash_risk", "policy_aligned")

POLICIES: dict[str, str] = {
    "throughput": (
        "throughput: Maximize end-to-end throughput. Fuse or split when a bottleneck shift "
        "looks real (even after ~4-5s), accepting brief stop-the-world pauses if net throughput rises."
    ),
    "slo_safe": (
        "slo_safe: Protect p99 latency (<100 ms). Avoid stop-the-world morphs on short bursts, "
        "oscillations, or when a morph happened in the last 15s. Only morph on clearly sustained "
        "shifts with strong pipeline_gain."
    ),
    "budget_strict": (
        "budget_strict: Stay strictly within the instance/core budget and avoid wasted morphs. "
        "Prefer holding during borderline gain (~1.05x) or noisy transitions; morph only when "
        "saturated near capacity and the shift is clearly sustained."
    ),
}


def resolve_policy(policy: str | None) -> str | None:
    if not policy:
        return None
    return POLICIES.get(policy, policy)


def strip_precomputed(topo: dict[str, Any]) -> dict[str, Any]:
    """Return a deep copy of `topo` with precomputed bottleneck and gain fields removed."""
    cleaned = copy.deepcopy(topo)
    cleaned.pop("bottleneck", None)
    for stage in cleaned.get("stages") or []:
        if isinstance(stage, dict):
            stage.pop("is_bottleneck", None)
    for pair in cleaned.get("fusible") or []:
        if isinstance(pair, dict):
            pair.pop("capacity", None)
    return cleaned


def compact_history_entry(topo: dict[str, Any], raw: bool = False) -> dict[str, Any]:
    """Extract a compact summary of a topology snapshot for rolling history."""
    pool = topo.get("pool") or {}
    fusible_states: dict[str, str] = {}
    for p in topo.get("fusible") or []:
        key = f"{p.get('a')}->{p.get('b')}"
        fusible_states[key] = str(p.get("state") or "unknown")
    entry: dict[str, Any] = {
        "t_s": round(float(topo.get("t_s") or 0.0), 1),
        "gen": topo.get("generation"),
        "pool_live": pool.get("live"),
        "fusible": fusible_states,
        "since_last_morph_s": topo.get("since_last_morph_s"),
    }
    if raw:
        entry["stages"] = {
            s.get("name", ""): {
                "u": s.get("util"),
                "q": s.get("queue_depth"),
                "r": f"{s.get('replicas')}/{s.get('max')}",
            }
            for s in topo.get("stages") or []
            if isinstance(s, dict)
        }
        return entry

    bn = topo.get("bottleneck") or {}
    best_gain = 1.0
    for p in topo.get("fusible") or []:
        cap = p.get("capacity") or {}
        if cap.get("contains_bottleneck") and cap.get("pipeline_gain") is not None:
            best_gain = max(best_gain, float(cap["pipeline_gain"]))
    entry["bn"] = bn.get("stage")
    entry["bn_util"] = bn.get("util")
    entry["bn_at_max"] = bn.get("at_max")
    entry["best_gain"] = round(best_gain, 2)
    return entry


def build_state_payload(
    topo: dict[str, Any],
    context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Return raw topo if no context is attached, otherwise wrap with policy/history."""
    if not context:
        return topo
    payload: dict[str, Any] = {"current": topo}
    if context.get("policy"):
        payload["policy"] = context["policy"]
    if context.get("history") is not None:
        payload["history"] = context["history"]
    if context.get("recent_morphs") is not None:
        payload["recent_morphs"] = context["recent_morphs"]
    return payload


@dataclass
class Suggestion:
    action: str
    probability: float
    primary: bool = False


@dataclass
class EntityResult:
    entity: str
    model: str
    latency_ms: float
    suggestions: list[Suggestion]
    judgments: dict[str, float] = field(default_factory=dict)


def load_prompt_sections(filename: str) -> dict[str, str]:
    """Parse `## <section>` blocks from `prompts/<filename>` into a dict."""
    path = PROMPTS_DIR / filename
    text = path.read_text(encoding="utf-8")
    sections: dict[str, str] = {}
    current: str | None = None
    buf: list[str] = []
    for line in text.splitlines():
        if line.startswith("## "):
            if current is not None:
                sections[current] = "\n".join(buf).strip()
            current = line[3:].strip()
            buf = []
        elif current is not None:
            buf.append(line)
    if current is not None:
        sections[current] = "\n".join(buf).strip()
    return sections


def read_gateway_key_file() -> str:
    path = os.path.expanduser("~/.config/epico/gateway.key")
    try:
        with open(path, encoding="utf-8") as fh:
            return fh.read().strip()
    except OSError:
        return ""


def build_questions(
    topo: dict[str, Any],
    prompt_file: str,
    policy: str | None = None,
    has_history: bool = False,
    raw: bool = False,
) -> tuple[dict[str, Any], dict[str, str]]:
    """Build parallel System One / Decisions questions from a prompt markdown file."""
    p = load_prompt_sections(prompt_file)
    questions: dict[str, Any] = {}
    labels: dict[str, str] = {}
    primary_criteria: dict[str, str] = {
        "hold": p["primary_hold"],
    }

    for pair in topo.get("fusible") or []:
        if pair.get("illegal_reason"):
            continue
        a, b = pair.get("a", ""), pair.get("b", "")
        state = pair.get("state")
        if state == "unfused":
            key = f"fuse:{a}->{b}"
            fused_name = pair.get("fused_name", f"{a}_{b}")
            labels[f"fuse__{a}__{b}"] = f"fuse {a} -> {b}"
            cap = pair.get("capacity") or {}
            pg = None if raw else cap.get("pipeline_gain")
            pg_hint = f" (end-to-end pipeline_gain={pg}x)" if pg is not None else ""
            primary_criteria[key] = p["fuse_option"].format(
                a=a, b=b, fused_name=fused_name, pg_hint=pg_hint
            )
            questions[f"fuse__{a}__{b}"] = {
                "type": "noul",
                "instructions": p["fuse_question"].format(
                    a=a, b=b, fused_name=fused_name, pg_hint=pg_hint
                ),
            }
        elif state == "fused":
            key = f"split:{a}->{b}"
            fused_name = pair.get("fused_name", f"{a}_{b}")
            labels[f"split__{a}__{b}"] = f"split {fused_name}"
            bn = None if raw else (topo.get("bottleneck") or {}).get("stage")
            unlocks = [
                f"{q.get('a')} -> {q.get('b')}"
                for q in (topo.get("fusible") or [])
                if q.get("state") == "unavailable"
                and (q.get("a") in (a, b) or q.get("b") in (a, b))
            ]
            unlock_hint = f" to unlock {', '.join(unlocks)}" if unlocks else ""
            template = (
                p["split_unlocks_bottleneck"]
                if (bn and bn != fused_name and unlocks)
                else p["split_default"]
            )
            desc = template.format(
                a=a, b=b, fused_name=fused_name, bn=bn or "", unlock_hint=unlock_hint
            )
            primary_criteria[key] = desc
            questions[f"split__{a}__{b}"] = {"type": "noul", "instructions": desc}

    for stage in topo.get("stages") or []:
        name = stage.get("name", "")
        questions[f"scale__{name}"] = {
            "type": "choice",
            "instructions": p["scale_question"].format(name=name),
            "criteria": {
                "hold": p["scale_hold"].format(name=name),
                "scale_up": p["scale_up"].format(name=name),
                "scale_down": p["scale_down"].format(name=name),
            },
        }

    if len(primary_criteria) >= 2:
        questions["primary_action"] = {
            "type": "choice",
            "instructions": p["primary_action"],
            "criteria": primary_criteria,
        }

    if has_history or policy:
        if "is_sustained_shift" in p:
            questions["is_sustained_shift"] = {
                "type": "noul",
                "instructions": p["is_sustained_shift"],
            }
        if "thrash_risk" in p:
            questions["thrash_risk"] = {
                "type": "noul",
                "instructions": p["thrash_risk"],
            }
        if policy and "policy_aligned" in p:
            questions["policy_aligned"] = {
                "type": "noul",
                "instructions": p["policy_aligned"].format(policy=policy),
            }
    return questions, labels


def extract_judgments(answers: dict[str, dict[str, Any]]) -> dict[str, float]:
    """Pull probability scores for higher-level judgment questions (noul/predicate)."""
    out: dict[str, float] = {}
    for key in JUDGMENT_KEYS:
        ans = answers.get(key)
        if isinstance(ans, dict):
            val = ans.get("noul", ans.get("probability"))
            if val is not None:
                out[key] = float(val)
    return out


def to_decisions_questions(questions: dict[str, Any]) -> list[dict[str, Any]]:
    """Convert dict-shaped System One questions into list-shaped /v1/decisions format."""
    out: list[dict[str, Any]] = []
    for name, q in questions.items():
        qtype = q.get("type")
        if qtype == "noul":
            out.append({
                "type": "predicate",
                "name": name,
                "instructions": q.get("instructions", ""),
            })
        elif qtype == "choice":
            criteria = q.get("criteria") or {}
            out.append({
                "type": "choice",
                "name": name,
                "instructions": q.get("instructions", ""),
                "choices": [{"value": k, "description": v} for k, v in criteria.items()],
            })
    return out


def normalize_answers(raw: Any) -> dict[str, dict[str, Any]]:
    if isinstance(raw, dict):
        return raw
    out: dict[str, dict[str, Any]] = {}
    if isinstance(raw, list):
        for item in raw:
            if isinstance(item, dict) and "name" in item:
                out[item["name"]] = item
    return out


def _choice_prob(answer: dict[str, Any], chosen: str) -> float:
    probs = answer.get("probabilities")
    if isinstance(probs, dict) and chosen in probs:
        return float(probs[chosen])
    if isinstance(probs, list):
        for item in probs:
            if isinstance(item, dict) and item.get("value") == chosen:
                return float(item.get("probability", 0.0))
    return float(answer.get("confidence", 1.0))


def _format_action_key(key: str) -> str:
    if key.startswith("fuse:"):
        return f"fuse {key[5:].replace('->', ' -> ')}"
    if key.startswith("split:"):
        pair = key[6:]
        if "->" in pair:
            a, b = pair.split("->", 1)
            return f"split {a.strip()}_{b.strip()}"
        return f"split {pair}"
    if key.startswith("scale_up:"):
        return f"scale_up {key[9:]}"
    if key.startswith("scale_down:"):
        return f"scale_down {key[11:]}"
    return key


def parse_answers(
    answers: dict[str, dict[str, Any]],
    labels: dict[str, str],
    threshold: float,
) -> list[Suggestion]:
    suggestions: list[Suggestion] = []
    seen_actions: set[str] = set()

    primary = answers.get("primary_action") or {}
    primary_choice = primary.get("choice")
    if isinstance(primary_choice, str) and primary_choice != "hold":
        action = _format_action_key(primary_choice)
        suggestions.append(
            Suggestion(
                action=action,
                probability=_choice_prob(primary, primary_choice),
                primary=True,
            )
        )
        seen_actions.add(action)

    for qname, ans in answers.items():
        if qname == "primary_action" or qname in JUDGMENT_KEYS:
            continue
        qtype = ans.get("type")
        if qtype in ("noul", "predicate"):
            prob = float(ans.get("noul", ans.get("probability", 0.0)))
            if prob >= threshold:
                action = labels.get(qname, qname)
                if action not in seen_actions:
                    suggestions.append(Suggestion(action=action, probability=prob))
                    seen_actions.add(action)
        elif qtype == "choice" and qname.startswith("scale__"):
            chosen = ans.get("choice")
            if isinstance(chosen, str) and chosen != "hold":
                prob = _choice_prob(ans, chosen)
                if prob >= threshold:
                    stage = qname[len("scale__") :]
                    action = f"{chosen} {stage}"
                    if action not in seen_actions:
                        suggestions.append(Suggestion(action=action, probability=prob))
                        seen_actions.add(action)

    suggestions.sort(key=lambda s: (not s.primary, -s.probability, s.action))
    return suggestions


def post_json(
    endpoint: str,
    headers: dict[str, str],
    payload: dict[str, Any],
    timeout_s: float,
    label: str,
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
        raise RuntimeError(f"{label} HTTP {exc.code}: {detail}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"{label} request failed: {exc.reason}") from exc
    latency_ms = (time.perf_counter() - t0) * 1000.0
    return body, latency_ms
