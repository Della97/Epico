"""Transport-abstracted Control API client (Unix socket + TCP JSON-lines)."""

from __future__ import annotations

import json
import os
import socket
import time
import uuid
from pathlib import Path
from typing import Any


class ControlError(RuntimeError):
    """Raised on protocol or transport failure."""


class UnreachableError(ControlError):
    """Raised when no running Epico Control API endpoint is reachable."""


def resolve_run_dir(run_dir: str | None = None) -> Path:
    """Resolve run directory matching `epico ctl` precedence."""
    if run_dir:
        return Path(run_dir)
    env_dir = os.environ.get("EPICO_RUN_DIR", "").strip()
    if env_dir:
        return Path(env_dir)
    logs_dir = Path("logs")
    if not logs_dir.is_dir():
        raise UnreachableError("no logs/ directory found; pass --run-dir, --addr, or set EPICO_RUN_DIR")
    candidates = sorted(
        (p for p in logs_dir.iterdir() if p.is_dir() and p.name.startswith("run_")),
        key=lambda p: p.name,
        reverse=True,
    )
    for cand in candidates:
        if (cand / "control.sock").exists() or (cand / "control.tcp").is_file():
            return cand
    if candidates:
        return candidates[0]
    raise UnreachableError("no run_* directory found under logs/")


def parse_host_port(addr: str) -> tuple[str, int]:
    host, sep, port_s = addr.rpartition(":")
    if not sep or not host:
        raise ValueError(f"expected host:port, got {addr!r}")
    return host.strip("[]"), int(port_s)


class RoleControlClient:
    """Role-scoped client for the single admitted Epico Control API.

    Supports both local `<run_dir>/control.sock` and remote TCP `host:port`
    (with optional bearer token), automatically stamping `role` and
    idempotent `request_id` on every `submit`.
    """

    def __init__(
        self,
        role: str,
        run_dir: str | None = None,
        addr: str | None = None,
        token: str | None = None,
        timeout_s: float = 3.0,
    ) -> None:
        if role not in ("logical", "physical"):
            raise ValueError(f"role must be 'logical' or 'physical', got {role!r}")
        self.role = role
        self._explicit_run_dir = run_dir
        self._addr = (addr or os.environ.get("EPICO_CONTROL_ADDR", "")).strip() or None
        self._token = (token or os.environ.get("EPICO_CONTROL_TOKEN", "")).strip() or None
        self._timeout_s = timeout_s
        self.last_run_dir: Path | None = None

    def resolve_dir_or_none(self) -> Path | None:
        try:
            rdir = resolve_run_dir(self._explicit_run_dir)
            self.last_run_dir = rdir
            return rdir
        except UnreachableError:
            return None

    def _exchange_socket(self, sock: socket.socket, payload: bytes) -> dict[str, Any]:
        sock.settimeout(self._timeout_s)
        sock.sendall(payload)
        chunks: list[bytes] = []
        while True:
            chunk = sock.recv(65536)
            if not chunk:
                break
            chunks.append(chunk)
            if b"\n" in chunk:
                break
        raw = b"".join(chunks).decode("utf-8", errors="replace").strip()
        if not raw:
            raise UnreachableError("control endpoint closed connection without reply")
        line = raw.splitlines()[0]
        try:
            data = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ControlError(f"invalid JSON from Control API: {exc}") from exc
        if not isinstance(data, dict):
            raise ControlError(f"unexpected reply type: {type(data).__name__}")
        return data

    def call(self, request: dict[str, Any]) -> dict[str, Any]:
        req = dict(request)
        if self._token and "token" not in req:
            req["token"] = self._token
        payload = (json.dumps(req, separators=(",", ":")) + "\n").encode("utf-8")

        if self._addr:
            host, port = parse_host_port(self._addr)
            try:
                with socket.create_connection((host, port), timeout=self._timeout_s) as s:
                    try:
                        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                    except OSError:
                        pass
                    return self._exchange_socket(s, payload)
            except (ConnectionRefusedError, ConnectionResetError, BrokenPipeError) as exc:
                raise UnreachableError(f"TCP control endpoint {self._addr} unreachable: {exc}") from exc
            except OSError as exc:
                raise ControlError(f"TCP control endpoint {self._addr} error: {exc}") from exc

        rdir = resolve_run_dir(self._explicit_run_dir)
        self.last_run_dir = rdir
        sock_path = rdir / "control.sock"
        if not sock_path.exists():
            tcp_file = rdir / "control.tcp"
            if tcp_file.is_file():
                tcp_addr = tcp_file.read_text(encoding="utf-8").strip()
                if tcp_addr:
                    host, port = parse_host_port(tcp_addr)
                    try:
                        with socket.create_connection((host, port), timeout=self._timeout_s) as s:
                            return self._exchange_socket(s, payload)
                    except OSError as exc:
                        raise UnreachableError(f"fallback TCP {tcp_addr} unreachable: {exc}") from exc
            raise UnreachableError(f"control socket not found at {sock_path}")

        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
                s.settimeout(self._timeout_s)
                s.connect(str(sock_path))
                return self._exchange_socket(s, payload)
        except (FileNotFoundError, ConnectionRefusedError, ConnectionResetError, BrokenPipeError) as exc:
            raise UnreachableError(f"pipeline unreachable at {sock_path}: {exc}") from exc
        except OSError as exc:
            raise ControlError(f"control.sock I/O error: {exc}") from exc

    def get_state(self, view: str, window_s: int | None = None, quiet: bool = True) -> dict[str, Any]:
        req: dict[str, Any] = {"cmd": "state", "view": view, "quiet": quiet}
        if window_s is not None:
            req["window_s"] = int(window_s)
        resp = self.call(req)
        if "error" in resp:
            raise ControlError(f"state({view}) error: {resp.get('error')}")
        return resp

    def get_intents(self, quiet: bool = True) -> dict[str, Any]:
        resp = self.call({"cmd": "intents", "quiet": quiet})
        if "error" in resp:
            raise ControlError(f"intents error: {resp.get('error')}")
        return resp

    def submit(
        self,
        verb: str,
        expect_gen: int,
        request_id: str | None = None,
        triggered_by_hints: list[str] | None = None,
        **fields: Any,
    ) -> dict[str, Any]:
        rid = request_id or f"{self.role}-{verb}-g{expect_gen}-{uuid.uuid4().hex[:8]}"
        req: dict[str, Any] = {
            "cmd": "submit",
            "role": self.role,
            "verb": verb,
            "expect_gen": int(expect_gen),
            "request_id": rid,
        }
        if triggered_by_hints:
            req["triggered_by_hints"] = list(triggered_by_hints)
        for k, v in fields.items():
            if v is not None:
                req[k] = v

        # Safe single retry with identical `request_id` on transient timeout.
        try:
            return self.call(req)
        except ControlError:
            if isinstance(self._addr, str):
                time.sleep(0.05)
                return self.call(req)
            raise

    def get_result(self, action_id: int) -> dict[str, Any]:
        return self.call({"cmd": "result", "action_id": int(action_id), "quiet": True})

    def wait_result(
        self,
        action_id: int,
        timeout_s: float | None = 5.0,
        poll_s: float = 0.05,
    ) -> dict[str, Any]:
        # A distributed move can span several worker readiness and drain
        # waits. Agents need the final result before updating cooldowns.
        deadline = None if timeout_s is None else time.monotonic() + timeout_s
        last: dict[str, Any] = {"status": "pending", "reason": ""}
        while deadline is None or time.monotonic() < deadline:
            last = self.get_result(action_id)
            if last.get("status") not in ("pending", "accepted"):
                return last
            time.sleep(poll_s)
            if deadline is None:
                poll_s = min(poll_s * 1.5, 0.5)
        return last
