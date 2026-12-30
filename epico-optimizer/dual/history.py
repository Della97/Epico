"""Cooldown, exponential flip-backoff, and rolling history tracking."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Any


@dataclass
class EntityHistory:
    last_change_t_s: float = -1e9
    last_verb: str = ""
    flip_timestamps: deque[float] = field(default_factory=lambda: deque(maxlen=16))


class CooldownTracker:
    """Tracks per-entity cooldowns and exponential backoff on oscillating flips."""

    def __init__(
        self,
        flip_window_s: float = 120.0,
        max_backoff_exp: int = 3,
    ) -> None:
        self.flip_window_s = flip_window_s
        self.max_backoff_exp = max_backoff_exp
        self._entities: dict[str, EntityHistory] = {}
        self.last_global_action_t_s: float = -1e9

    def record_committed(self, entity_key: str, verb: str, t_s: float) -> None:
        self.last_global_action_t_s = max(self.last_global_action_t_s, t_s)
        ent = self._entities.setdefault(entity_key, EntityHistory())
        if ent.last_verb and ent.last_verb != verb:
            ent.flip_timestamps.append(t_s)
        ent.last_verb = verb
        ent.last_change_t_s = t_s
        self._prune_flips(ent, t_s)

    def _prune_flips(self, ent: EntityHistory, now_t_s: float) -> None:
        while ent.flip_timestamps and (now_t_s - ent.flip_timestamps[0]) > self.flip_window_s:
            ent.flip_timestamps.popleft()

    def flip_count(self, entity_key: str, now_t_s: float) -> int:
        ent = self._entities.get(entity_key)
        if ent is None:
            return 0
        self._prune_flips(ent, now_t_s)
        return len(ent.flip_timestamps)

    def effective_cooldown_s(self, entity_key: str, base_cooldown_s: float, now_t_s: float) -> float:
        flips = self.flip_count(entity_key, now_t_s)
        mult = 2 ** min(flips, self.max_backoff_exp)
        return base_cooldown_s * mult

    def is_ready(
        self,
        entity_key: str,
        base_cooldown_s: float,
        now_t_s: float,
        since_last_morph_s: float | None = None,
        global_settle_s: float = 0.0,
    ) -> tuple[bool, float]:
        """Return `(ready, remaining_s)` respecting both global settle and entity backoff."""
        if global_settle_s > 0.0:
            if since_last_morph_s is not None and since_last_morph_s < global_settle_s:
                return False, round(global_settle_s - since_last_morph_s, 2)
            local_elapsed = now_t_s - self.last_global_action_t_s
            if local_elapsed < global_settle_s:
                return False, round(global_settle_s - local_elapsed, 2)

        ent = self._entities.get(entity_key)
        if ent is None:
            return True, 0.0
        eff = self.effective_cooldown_s(entity_key, base_cooldown_s, now_t_s)
        elapsed = now_t_s - ent.last_change_t_s
        if elapsed < eff:
            return False, round(eff - elapsed, 2)
        return True, 0.0


class RollingHistory:
    """Bounded ring buffer of tick observations and outcomes."""

    def __init__(self, maxlen: int = 32) -> None:
        self._entries: deque[dict[str, Any]] = deque(maxlen=maxlen)

    def append(self, entry: dict[str, Any]) -> None:
        self._entries.append(entry)

    def recent(self, n: int | None = None) -> list[dict[str, Any]]:
        items = list(self._entries)
        return items if n is None else items[-n:]

    def __len__(self) -> int:
        return len(self._entries)
