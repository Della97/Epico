"""Advisory Hint Bus (UDP peer-to-peer for distributed clusters + JSONL spool + off)."""

from __future__ import annotations

import json
import os
import socket
import threading
import time
from pathlib import Path
from typing import Any

from .control_client import parse_host_port
from .schemas import PRIORITY_RANK, Hint


class HintInbox:
    """Thread-safe TTL-bounded, deduplicated inbox of advisory peer hints."""

    def __init__(self, owner_role: str, max_entries: int = 64) -> None:
        self.owner_role = owner_role
        self.max_entries = max_entries
        self._lock = threading.Lock()
        self._by_key: dict[str, Hint] = {}
        self.received_count = 0
        self.dropped_invalid = 0

    def ingest_wire(self, raw: dict[str, Any]) -> Hint | None:
        hint = Hint.from_wire(raw)
        if hint is None:
            with self._lock:
                self.dropped_invalid += 1
            return None
        if hint.to_agent != self.owner_role:
            return None
        self.ingest(hint)
        return hint

    def ingest(self, hint: Hint) -> None:
        if hint.to_agent != self.owner_role:
            return
        with self._lock:
            existing = self._by_key.get(hint.dedupe_key)
            if existing is not None and existing.created_at_s > hint.created_at_s:
                return
            self._by_key[hint.dedupe_key] = hint
            self.received_count += 1
            if len(self._by_key) > self.max_entries:
                oldest_key = min(self._by_key, key=lambda k: self._by_key[k].created_at_s)
                self._by_key.pop(oldest_key, None)

    def active(self, current_gen: int, now_s: float | None = None) -> list[Hint]:
        """Prune expired / obsolete hints and return active hints sorted by priority & recency."""
        now = time.time() if now_s is None else now_s
        with self._lock:
            expired = [
                k
                for k, h in self._by_key.items()
                if (now > h.created_at_s + h.ttl_s) or (h.gen < current_gen - 1)
            ]
            for k in expired:
                self._by_key.pop(k, None)
            items = list(self._by_key.values())
        items.sort(
            key=lambda h: (PRIORITY_RANK.get(h.priority, 0), h.created_at_s),
            reverse=True,
        )
        return items

    def by_kind(self, kind: str, current_gen: int, now_s: float | None = None) -> list[Hint]:
        return [h for h in self.active(current_gen, now_s=now_s) if h.kind == kind]


class HintTransport:
    """Abstract non-blocking advisory transport."""

    def poll_into(self, inbox: HintInbox) -> list[Hint]:
        _ = inbox
        return []

    def send(self, wire: dict[str, Any]) -> bool:
        _ = wire
        return False

    def close(self) -> None:
        pass


class NullHintTransport(HintTransport):
    """No-op transport (`--hint-bus off`) for standalone / ablation runs."""


class SpoolHintTransport(HintTransport):
    """Append-only POSIX file spool (`<dir>/hints_bus.jsonl`) for zero-port local runs."""

    def __init__(self, spool_file: Path) -> None:
        self.spool_file = spool_file
        self.spool_file.parent.mkdir(parents=True, exist_ok=True)
        self._offset = 0

    def poll_into(self, inbox: HintInbox) -> list[Hint]:
        if not self.spool_file.is_file():
            return []
        ingested: list[Hint] = []
        try:
            size = self.spool_file.stat().st_size
            if size < self._offset:
                self._offset = 0
            with open(self.spool_file, "rb") as fh:
                fh.seek(self._offset)
                data = fh.read()
                last_nl = data.rfind(b"\n")
                if last_nl == -1:
                    return []
                complete = data[: last_nl + 1]
                self._offset += len(complete)
            for line in complete.decode("utf-8", errors="replace").splitlines():
                line = line.strip()
                if not line:
                    continue
                try:
                    raw = json.loads(line)
                except json.JSONDecodeError:
                    continue
                h = inbox.ingest_wire(raw)
                if h is not None:
                    ingested.append(h)
        except OSError:
            return ingested
        return ingested

    def send(self, wire: dict[str, Any]) -> bool:
        payload = (json.dumps(wire, separators=(",", ":")) + "\n").encode("utf-8")
        try:
            fd = os.open(str(self.spool_file), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            try:
                os.write(fd, payload)
            finally:
                os.close(fd)
            return True
        except OSError:
            return False


class UdpHintTransport(HintTransport):
    """Non-blocking UDP unicast transport for distributed multi-host clusters.

    Datagrams are fire-and-forget: if the peer agent is unreachable, down, or
    restarting, `send()` never blocks and `poll_into()` drains whatever arrived.
    """

    def __init__(
        self,
        bind_addr: str,
        peer_addr: str,
        inbox: HintInbox,
        mirror_spool: Path | None = None,
    ) -> None:
        self._bind = parse_host_port(bind_addr)
        self._peer = parse_host_port(peer_addr)
        self._inbox = inbox
        self._mirror = SpoolHintTransport(mirror_spool) if mirror_spool else None
        self._recent_ingested: list[Hint] = []
        self._lock = threading.Lock()
        self._stop = threading.Event()

        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(self._bind)
        self._sock.settimeout(0.2)
        self.bound_addr = f"{self._sock.getsockname()[0]}:{self._sock.getsockname()[1]}"

        self._thread = threading.Thread(target=self._recv_loop, name="hint-udp-rx", daemon=True)
        self._thread.start()

    def _recv_loop(self) -> None:
        while not self._stop.is_set():
            try:
                data, _ = self._sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                raw = json.loads(data.decode("utf-8", errors="replace"))
            except json.JSONDecodeError:
                continue
            h = self._inbox.ingest_wire(raw)
            if h is not None:
                with self._lock:
                    self._recent_ingested.append(h)

    def poll_into(self, inbox: HintInbox) -> list[Hint]:
        _ = inbox
        with self._lock:
            out = list(self._recent_ingested)
            self._recent_ingested.clear()
        return out

    def send(self, wire: dict[str, Any]) -> bool:
        payload = json.dumps(wire, separators=(",", ":")).encode("utf-8")
        if self._mirror is not None:
            self._mirror.send(wire)
        try:
            self._sock.sendto(payload, self._peer)
            return True
        except OSError:
            return False

    def close(self) -> None:
        self._stop.set()
        try:
            self._sock.close()
        except OSError:
            pass


class HintBus:
    """High-level advisory channel combining Inbox, anti-spam Outbox, and Transport."""

    def __init__(
        self,
        owner_role: str,
        transport: HintTransport,
        min_reemit_s: float = 4.0,
    ) -> None:
        self.owner_role = owner_role
        self.peer_role = "physical" if owner_role == "logical" else "logical"
        self.inbox = HintInbox(owner_role)
        self.transport = transport
        self.min_reemit_s = min_reemit_s
        self._last_sent: dict[str, tuple[float, int, str]] = {}
        self.sent_count = 0
        self.suppressed_count = 0

    def poll(self, current_gen: int) -> tuple[list[Hint], list[Hint]]:
        """Drain transport and return `(newly_arrived, all_active_for_gen)`."""
        newly = self.transport.poll_into(self.inbox)
        active = self.inbox.active(current_gen)
        return newly, active

    def emit(
        self,
        kind: str,
        gen: int,
        dedupe_key: str,
        payload: dict[str, Any],
        ttl_s: float = 30.0,
        priority: str = "normal",
    ) -> Hint | None:
        """Emit a hint if not suppressed by `min_reemit_s` anti-loop rate limiter."""
        now = time.time()
        fp = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        prev = self._last_sent.get(dedupe_key)
        if prev is not None:
            prev_t, prev_gen, prev_fp = prev
            if prev_gen == gen and prev_fp == fp and (now - prev_t) < self.min_reemit_s:
                self.suppressed_count += 1
                return None

        hint = Hint(
            kind=kind,
            from_agent=self.owner_role,
            to_agent=self.peer_role,
            gen=gen,
            dedupe_key=dedupe_key,
            payload=payload,
            ttl_s=ttl_s,
            priority=priority,
            created_at_s=now,
        )
        wire = hint.to_wire()
        if Hint.from_wire(wire) is None:
            return None
        if self.transport.send(wire):
            self._last_sent[dedupe_key] = (now, gen, fp)
            self.sent_count += 1
            return hint
        return None

    def close(self) -> None:
        self.transport.close()


def build_hint_bus(
    owner_role: str,
    mode: str = "spool",
    spool_dir: Path | None = None,
    udp_bind: str | None = None,
    udp_peer: str | None = None,
    min_reemit_s: float = 4.0,
) -> HintBus:
    """Factory supporting `off`, `spool`, and `udp` advisory transports."""
    norm = (mode or "spool").strip().lower()
    if norm in ("off", "none", "disabled"):
        return HintBus(owner_role, NullHintTransport(), min_reemit_s=min_reemit_s)
    if norm == "udp":
        if not udp_bind or not udp_peer:
            raise ValueError("UDP hint bus requires both --hint-bind and --hint-peer")
        bus = HintBus(owner_role, NullHintTransport(), min_reemit_s=min_reemit_s)
        mirror = (spool_dir / "hints_bus.jsonl") if spool_dir else None
        bus.transport = UdpHintTransport(udp_bind, udp_peer, bus.inbox, mirror_spool=mirror)
        return bus
    target_dir = spool_dir or Path(".")
    return HintBus(
        owner_role,
        SpoolHintTransport(target_dir / "hints_bus.jsonl"),
        min_reemit_s=min_reemit_s,
    )
