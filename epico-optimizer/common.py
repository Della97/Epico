"""Shared helpers for detached Epico optimizer entities."""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any

PROMPTS_DIR = Path(__file__).resolve().parent / "prompts"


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
            pg = cap.get("pipeline_gain")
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
            bn = (topo.get("bottleneck") or {}).get("stage")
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
        replicas = stage.get("replicas", 0)
        max_r = stage.get("max", 0)
        skip_up = bool(stage.get("backpressured")) and not bool(stage.get("is_bottleneck"))
        if replicas < max_r and not skip_up:
            primary_criteria[f"scale_up:{name}"] = p["primary_scale_up"].format(name=name)
        if replicas > 1:
            primary_criteria[f"scale_down:{name}"] = p["primary_scale_down"].format(name=name)
        questions[f"scale__{name}"] = {
            "type": "choice",
            "instructions": p["scale_question"].format(name=name),
            "criteria": {
                "hold": p["scale_hold"].format(name=name),
                "scale_up": p["scale_up"].format(name=name),
                "scale_down": p["scale_down"].format(name=name),
            },
        }

    questions["primary_action"] = {
        "type": "choice",
        "instructions": p["primary_action"],
        "criteria": primary_criteria,
    }
    return questions, labels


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
        if qname == "primary_action":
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
