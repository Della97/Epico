"""Local OpenJev entity (MLX / `/score` HTTP server at OPENJEV_ENDPOINT)."""

from __future__ import annotations

import json
import os
import time
from typing import Any

from common import (
    EntityResult,
    Suggestion,
    build_questions,
    build_state_payload,
    post_json,
)

PROMPT_FILE = "JEV.md"
DEFAULT_ENDPOINT = "http://127.0.0.1:8000/score"
DEFAULT_NORM = "mean"

# Map primary_action keys to short natural-language options for logprob scoring.
def _option_text(key: str) -> str:
    if key == "hold":
        return " hold"
    if key.startswith("fuse:"):
        return f" fuse {key[5:].replace('->', ' -> ')}"
    if key.startswith("split:"):
        pair = key[6:]
        if "->" in pair:
            a, b = pair.split("->", 1)
            return f" split {a.strip()}_{b.strip()}"
        return f" split {pair}"
    return f" {key}"


def _format_action_key(key: str) -> str:
    if key.startswith("fuse:"):
        return f"fuse {key[5:].replace('->', ' -> ')}"
    if key.startswith("split:"):
        pair = key[6:]
        if "->" in pair:
            a, b = pair.split("->", 1)
            return f"split {a.strip()}_{b.strip()}"
        return f"split {pair}"
    return key


def _score(
    endpoint: str,
    context: str,
    options: list[str],
    norm: str,
    timeout_s: float,
) -> tuple[dict[str, Any], float]:
    return post_json(
        endpoint,
        headers={"Content-Type": "application/json"},
        payload={"context": context, "options": options, "norm": norm},
        timeout_s=timeout_s,
        label="OpenJev",
    )


def _fetch_model_name(score_endpoint: str, timeout_s: float) -> str:
    base = score_endpoint.rsplit("/", 1)[0]
    try:
        import urllib.request
        with urllib.request.urlopen(f"{base}/health", timeout=min(timeout_s, 3.0)) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            model = str(data.get("model") or "openjev-local")
            backend = data.get("backend")
            return f"{model} ({backend})" if backend else model
    except Exception:
        return "openjev-local"


_CACHED_MODEL: dict[str, str] = {}


def query(
    topo: dict[str, Any],
    threshold: float,
    timeout_s: float,
    context: dict[str, Any] | None = None,
) -> EntityResult:
    _ = threshold
    endpoint = os.environ.get("OPENJEV_ENDPOINT", DEFAULT_ENDPOINT).strip()
    norm = os.environ.get("OPENJEV_NORM", DEFAULT_NORM).strip() or DEFAULT_NORM
    if endpoint not in _CACHED_MODEL:
        _CACHED_MODEL[endpoint] = _fetch_model_name(endpoint, timeout_s)
    model_name = _CACHED_MODEL[endpoint]

    policy = context.get("policy") if context else None
    has_history = bool(context and context.get("history"))
    raw = bool(context and context.get("raw"))
    questions, _ = build_questions(
        topo, PROMPT_FILE, policy=policy, has_history=has_history, raw=raw
    )
    state = json.dumps(build_state_payload(topo, context), separators=(",", ":"))

    t0 = time.perf_counter()
    suggestions: list[Suggestion] = []
    judgments: dict[str, float] = {}

    # 1. Score primary_action (hold / fuse / split)
    primary_q = questions.get("primary_action")
    if isinstance(primary_q, dict) and primary_q.get("criteria"):
        keys = list(primary_q["criteria"].keys())
        opts = [_option_text(k) for k in keys]
        ctx = f"State:\n{state}\n\nQuestion: {primary_q['instructions']}\nAnswer:"
        body, _ = _score(endpoint, ctx, opts, norm, timeout_s)
        best_idx = int(body.get("best_index", 0))
        chosen_key = keys[best_idx]
        scored_opts = body.get("options") or []
        prob = float(scored_opts[best_idx].get("probability", 0.0)) if best_idx < len(scored_opts) else 0.0
        if chosen_key != "hold":
            suggestions.append(
                Suggestion(action=_format_action_key(chosen_key), probability=prob, primary=True)
            )

    # 2. Score higher-level binary judgments (yes / no)
    for jkey in ("is_sustained_shift", "thrash_risk", "policy_aligned"):
        jq = questions.get(jkey)
        if not isinstance(jq, dict):
            continue
        ctx = f"State:\n{state}\n\nQuestion: {jq['instructions']}\nAnswer yes or no:"
        body, _ = _score(endpoint, ctx, [" yes", " no"], norm, timeout_s)
        scored_opts = body.get("options") or []
        yes_prob = float(scored_opts[0].get("probability", 0.0)) if scored_opts else 0.0
        judgments[jkey] = yes_prob

    latency_ms = (time.perf_counter() - t0) * 1000.0
    return EntityResult(
        entity="openjev",
        model=model_name,
        latency_ms=latency_ms,
        suggestions=suggestions,
        judgments=judgments,
    )
