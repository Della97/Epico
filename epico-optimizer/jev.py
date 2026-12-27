"""Jev entity (TypeSafe System One / Vercel AI Gateway / OpenRouter)."""

from __future__ import annotations

import json
import os
from typing import Any

from common import (
    EntityResult,
    build_questions,
    build_state_payload,
    extract_judgments,
    normalize_answers,
    parse_answers,
    post_json,
    read_gateway_key_file,
    to_decisions_questions,
)

PROMPT_FILE = "JEV.md"


def resolve_config() -> tuple[str, str, str, str]:
    """Return (provider, endpoint_url, api_key, model) for Jev."""
    gateway_key = os.environ.get("AI_GATEWAY_API_KEY", "").strip()
    typesafe_key = os.environ.get("TYPESAFE_API_KEY", "").strip()
    openrouter_key = os.environ.get("OPENROUTER_API_KEY", "").strip()
    custom_endpoint = os.environ.get("JEV_ENDPOINT", "").strip()
    custom_model = os.environ.get("JEV_MODEL", "").strip()

    if not gateway_key and typesafe_key.startswith("vck_"):
        gateway_key = typesafe_key
        typesafe_key = ""
    if not (gateway_key or typesafe_key or openrouter_key):
        file_key = read_gateway_key_file()
        if file_key.startswith("vck_"):
            gateway_key = file_key
        elif file_key:
            typesafe_key = file_key

    if gateway_key:
        return (
            "vercel",
            custom_endpoint or "https://ai-gateway.vercel.sh/v1/decisions",
            gateway_key,
            custom_model or "typesafe-ai/jev",
        )
    if typesafe_key:
        return (
            "typesafe",
            custom_endpoint or "https://api.typesafe.ai/v1/systemone",
            typesafe_key,
            custom_model or "jev-1.16.0",
        )
    if openrouter_key:
        return (
            "openrouter",
            custom_endpoint or "https://openrouter.ai/api/v1/decisions",
            openrouter_key,
            custom_model or "typesafe/jev-1.16",
        )
    raise RuntimeError(
        "Missing API key for Jev. Set AI_GATEWAY_API_KEY, TYPESAFE_API_KEY, or OPENROUTER_API_KEY "
        "(or place your key in ~/.config/epico/gateway.key)."
    )


def query(
    topo: dict[str, Any],
    threshold: float,
    timeout_s: float,
    context: dict[str, Any] | None = None,
) -> EntityResult:
    provider, endpoint, api_key, model = resolve_config()
    policy = context.get("policy") if context else None
    has_history = bool(context and context.get("history"))
    raw = bool(context and context.get("raw"))
    questions, labels = build_questions(
        topo, PROMPT_FILE, policy=policy, has_history=has_history, raw=raw
    )
    state = json.dumps(build_state_payload(topo, context), separators=(",", ":"))
    if provider == "vercel":
        payload = {
            "model": model,
            "input": state,
            "questions": to_decisions_questions(questions),
        }
    else:
        payload = {"model": model, "state": state, "questions": questions}
    body, latency_ms = post_json(
        endpoint,
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        },
        payload=payload,
        timeout_s=timeout_s,
        label="Jev",
    )
    answers = normalize_answers(body.get("answers"))
    return EntityResult(
        entity="jev",
        model=body.get("model", model),
        latency_ms=latency_ms,
        suggestions=parse_answers(answers, labels, threshold),
        judgments=extract_judgments(answers),
    )
