"""Gemini Decision 2 entity (Google AI Studio / Vercel AI Gateway)."""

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

PROMPT_FILE = "GEMINI.md"


def resolve_config() -> tuple[str, str, str, str]:
    """Return (provider, endpoint_url, api_key, model) for Gemini Decision 2."""
    gemini_key = os.environ.get("GEMINI_API_KEY", "").strip()
    gateway_key = os.environ.get("AI_GATEWAY_API_KEY", "").strip()
    custom_endpoint = os.environ.get("GEMINI_ENDPOINT", "").strip()
    custom_model = os.environ.get("GEMINI_MODEL", "").strip()

    if not gemini_key and not gateway_key:
        file_key = read_gateway_key_file()
        if file_key.startswith("vck_"):
            gateway_key = file_key

    if gemini_key:
        return (
            "google",
            custom_endpoint or "https://generativelanguage.googleapis.com/v1beta/decisions",
            gemini_key,
            custom_model or "gemini-decision-2",
        )
    if gateway_key:
        return (
            "vercel",
            custom_endpoint or "https://ai-gateway.vercel.sh/v1/decisions",
            gateway_key,
            custom_model or "google/gemini-decision-2",
        )
    raise RuntimeError(
        "Missing API key for Gemini Decision 2. Set GEMINI_API_KEY or AI_GATEWAY_API_KEY "
        "(or place your vck_ key in ~/.config/epico/gateway.key)."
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
    text_input = json.dumps(build_state_payload(topo, context), separators=(",", ":"))
    if provider == "vercel":
        headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        }
        payload = {
            "model": model,
            "input": text_input,
            "questions": to_decisions_questions(questions),
        }
    else:
        headers = {
            "x-goog-api-key": api_key,
            "Content-Type": "application/json",
        }
        payload = {"model": model, "input": text_input, "questions": questions}
    body, latency_ms = post_json(
        endpoint,
        headers=headers,
        payload=payload,
        timeout_s=timeout_s,
        label="Gemini",
    )
    answers = normalize_answers(body.get("answers"))
    return EntityResult(
        entity="gemini",
        model=body.get("model", model),
        latency_ms=latency_ms,
        suggestions=parse_answers(answers, labels, threshold),
        judgments=extract_judgments(answers),
    )
