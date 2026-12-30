"""Structured JSONL provenance logging and human-readable console/dashboard output."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any


class AgentLogger:
    """Writes structured JSONL records + human-readable lines for `epico ctl`."""

    def __init__(
        self,
        role: str,
        jsonl_path: Path | None = None,
        dashboard_log: Path | None = None,
        quiet_holds: bool = True,
    ) -> None:
        self.role = role
        self.jsonl_path = jsonl_path
        self.dashboard_log = dashboard_log
        self.quiet_holds = quiet_holds

    def bind_run_dir(self, run_dir: Path) -> None:
        if self.jsonl_path is None:
            self.jsonl_path = run_dir / f"{self.role}_agent.jsonl"
        if self.dashboard_log is None:
            self.dashboard_log = run_dir / "agent.log"

    def log_tick(
        self,
        *,
        t_s: float,
        gen: int,
        attainment: str,
        action: dict[str, Any],
        active_hints: list[dict[str, Any]],
        emitted_hints: list[dict[str, Any]],
        submit_response: dict[str, Any] | None,
        outcome: dict[str, Any] | None,
        decision_ms: float,
        extra: dict[str, Any] | None = None,
    ) -> None:
        record: dict[str, Any] = {
            "wall_ts": round(time.time(), 3),
            "role": self.role,
            "t_s": round(float(t_s), 3),
            "gen": int(gen),
            "attainment": attainment,
            "decision_ms": round(float(decision_ms), 2),
            "action": action,
            "active_hints": active_hints,
            "emitted_hints": emitted_hints,
            "submit_response": submit_response,
            "outcome": outcome,
        }
        if extra:
            record.update(extra)

        if self.jsonl_path is not None:
            try:
                self.jsonl_path.parent.mkdir(parents=True, exist_ok=True)
                line = (json.dumps(record, separators=(",", ":")) + "\n").encode("utf-8")
                fd = os.open(str(self.jsonl_path), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
                try:
                    os.write(fd, line)
                finally:
                    os.close(fd)
            except OSError:
                pass

        verb = action.get("verb", "hold")
        is_hold = verb == "hold"
        if is_hold and not emitted_hints and self.quiet_holds:
            return

        ts_str = time.strftime("%H:%M:%S")
        summary = self._format_action(action)
        status_str = ""
        if outcome:
            status_str = f" -> {outcome.get('status')}"
        elif submit_response is not None:
            if submit_response.get("accepted"):
                status_str = " -> accepted" if not submit_response.get("noop") else " -> noop"
            else:
                status_str = f" -> rejected({submit_response.get('reason_code')})"
        hint_note = ""
        if emitted_hints:
            kinds = ",".join(h.get("kind", "?") for h in emitted_hints)
            hint_note = f" [emit:{kinds}]"
        trig = action.get("triggered_by_hints") or []
        trig_note = f" [via:{','.join(trig)}]" if trig else ""

        human = (
            f"{ts_str} [{self.role:<8}] t={t_s:5.1f}s g={gen} att={attainment:<11} "
            f"{summary}{status_str}{trig_note}{hint_note} ({ action.get('reason', '') })"
        )
        print(human, flush=True)

        if self.dashboard_log is not None:
            try:
                fd = os.open(str(self.dashboard_log), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
                try:
                    os.write(fd, (human + "\n").encode("utf-8"))
                finally:
                    os.close(fd)
            except OSError:
                pass

    @staticmethod
    def _format_action(action: dict[str, Any]) -> str:
        verb = action.get("verb", "hold")
        if verb == "fuse":
            return f"fuse {action.get('a')} -> {action.get('b')}"
        if verb == "split":
            return f"split {action.get('fused')}"
        if verb == "move":
            return f"move {action.get('stage')} -> {action.get('target_host')}"
        if verb == "set-scaling":
            parts = [f"set-scaling {action.get('stage')}"]
            if action.get("min_replicas") is not None:
                parts.append(f"min={action['min_replicas']}")
            if action.get("max_replicas") is not None:
                parts.append(f"max={action['max_replicas']}")
            if action.get("queue_up") is not None:
                parts.append(f"q={action['queue_up']}")
            return " ".join(parts)
        return "hold"
