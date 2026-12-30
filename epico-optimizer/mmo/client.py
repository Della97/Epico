"""Direct Unix-socket client for Epico's control.sock and optional RAPL sensor."""

from __future__ import annotations

import json
import os
import socket
import time
from pathlib import Path
from typing import Any


class ControlError(RuntimeError):
    """Raised on socket/protocol failure."""


class UnreachableError(ControlError):
    """Raised when no running pipeline socket can be reached."""


def resolve_run_dir(run_dir: str | None = None) -> Path:
    """Resolve run directory matching `epico ctl` precedence."""
    if run_dir:
        return Path(run_dir)
    env_dir = os.environ.get("EPICO_RUN_DIR", "").strip()
    if env_dir:
        return Path(env_dir)
    logs_dir = Path("logs")
    if not logs_dir.is_dir():
        raise UnreachableError("no logs/ directory found; pass --run-dir or set EPICO_RUN_DIR")
    candidates = sorted(
        (p for p in logs_dir.iterdir() if p.is_dir() and p.name.startswith("run_")),
        key=lambda p: p.name,
        reverse=True,
    )
    for cand in candidates:
        if (cand / "control.sock").exists():
            return cand
    if candidates:
        return candidates[0]
    raise UnreachableError("no run_* directory found under logs/")


class ControlClient:
    """Thin newline-delimited JSON client over `<run_dir>/control.sock`."""

    def __init__(self, run_dir: str | None = None, timeout_s: float = 2.5) -> None:
        self._explicit_run_dir = run_dir
        self._timeout_s = timeout_s
        self.last_run_dir: Path | None = None

    def _socket_path(self) -> Path:
        rdir = resolve_run_dir(self._explicit_run_dir)
        self.last_run_dir = rdir
        sock_path = rdir / "control.sock"
        if not sock_path.exists():
            raise UnreachableError(f"control socket not found at {sock_path}")
        return sock_path

    def call(self, request: dict[str, Any]) -> dict[str, Any]:
        sock_path = self._socket_path()
        payload = (json.dumps(request, separators=(",", ":")) + "\n").encode("utf-8")
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
                s.settimeout(self._timeout_s)
                s.connect(str(sock_path))
                s.sendall(payload)
                chunks: list[bytes] = []
                while True:
                    chunk = s.recv(65536)
                    if not chunk:
                        break
                    chunks.append(chunk)
                    if b"\n" in chunk:
                        break
        except (FileNotFoundError, ConnectionRefusedError) as exc:
            raise UnreachableError(f"pipeline unreachable at {sock_path}: {exc}") from exc
        except OSError as exc:
            raise ControlError(f"control.sock I/O error: {exc}") from exc

        raw = b"".join(chunks).decode("utf-8", errors="replace").strip()
        if not raw:
            raise ControlError("empty reply from control.sock")
        line = raw.splitlines()[0]
        try:
            data = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ControlError(f"invalid JSON from control.sock: {exc}") from exc
        if not isinstance(data, dict):
            raise ControlError(f"unexpected reply type: {type(data).__name__}")
        return data

    def fetch_all(self, window_s: int | None = None) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
        """Fetch topology, deployment, and intents views quietly in sequence."""
        topo_req: dict[str, Any] = {"cmd": "state", "view": "topology", "quiet": True}
        if window_s is not None:
            topo_req["window_s"] = int(window_s)
        topo = self.call(topo_req)
        if "error" in topo:
            raise ControlError(f"topology error: {topo['error']}")
        deploy = self.call({"cmd": "state", "view": "deployment", "quiet": True})
        if "error" in deploy:
            raise ControlError(f"deployment error: {deploy['error']}")
        intents = self.call({"cmd": "intents", "quiet": True})
        if "error" in intents:
            raise ControlError(f"intents error: {intents['error']}")
        return topo, deploy, intents

    def submit_set_scaling(
        self,
        stage: str,
        expect_gen: int,
        *,
        min_replicas: int | None = None,
        max_replicas: int | None = None,
        queue_up: float | None = None,
    ) -> dict[str, Any]:
        req: dict[str, Any] = {
            "cmd": "submit",
            "verb": "set-scaling",
            "stage": stage,
            "expect_gen": int(expect_gen),
        }
        if min_replicas is not None:
            req["min"] = int(min_replicas)
        if max_replicas is not None:
            req["max"] = int(max_replicas)
        if queue_up is not None:
            req["queue_up"] = round(float(queue_up), 2)
        return self.call(req)

    def submit_fuse(self, a: str, b: str, expect_gen: int) -> dict[str, Any]:
        return self.call({
            "cmd": "submit",
            "verb": "fuse",
            "a": a,
            "b": b,
            "expect_gen": int(expect_gen),
        })

    def submit_split(self, fused: str, expect_gen: int) -> dict[str, Any]:
        return self.call({
            "cmd": "submit",
            "verb": "split",
            "fused": fused,
            "expect_gen": int(expect_gen),
        })

    def action_result(self, action_id: int) -> dict[str, Any]:
        return self.call({"cmd": "result", "action_id": int(action_id), "quiet": True})

    def wait_result(self, action_id: int, timeout_s: float = 3.0, poll_s: float = 0.05) -> dict[str, Any]:
        deadline = time.monotonic() + timeout_s
        last: dict[str, Any] = {"status": "pending", "reason": ""}
        while time.monotonic() < deadline:
            try:
                last = self.action_result(action_id)
            except ControlError:
                return last
            if last.get("status") in ("committed", "rejected", "failed"):
                return last
            time.sleep(poll_s)
        return last


class RaplSensor:
    """Optional Linux Intel RAPL package energy sampler (Watts).

    Auto-detects readable package domains under `/sys/class/powercap/intel-rapl:*`.
    If unreadable (e.g. root-only permissions), stays inert and returns `None`.
    """

    def __init__(self, enabled: bool = True) -> None:
        self._domains: list[tuple[Path, int]] = []
        self._prev_uj: dict[Path, int] = {}
        self._prev_ts: float | None = None
        self.status: str = "disabled"
        if enabled:
            self._discover()

    def _discover(self) -> None:
        root = Path("/sys/class/powercap")
        if not root.is_dir():
            self.status = "unavailable (no /sys/class/powercap)"
            return
        found_any = False
        denied = False
        for entry in sorted(root.iterdir()):
            name = entry.name
            # Top-level package domains are `intel-rapl:0`, `intel-rapl:1`, ...
            if not name.startswith("intel-rapl:") or name.count(":") != 1:
                continue
            energy_file = entry / "energy_uj"
            if not energy_file.exists():
                continue
            found_any = True
            try:
                _ = int(energy_file.read_text(encoding="utf-8").strip())
            except PermissionError:
                denied = True
                continue
            except OSError:
                continue
            max_range = 0
            max_file = entry / "max_energy_range_uj"
            try:
                max_range = int(max_file.read_text(encoding="utf-8").strip())
            except OSError:
                max_range = 0
            self._domains.append((energy_file, max_range))

        if self._domains:
            self.status = f"active ({len(self._domains)} package domain(s))"
            self._prime()
        elif denied:
            self.status = "unavailable (permission denied on energy_uj)"
        elif found_any:
            self.status = "unavailable (unreadable energy_uj)"
        else:
            self.status = "unavailable (no intel-rapl package domains)"

    def _prime(self) -> None:
        now = time.monotonic()
        for path, _ in self._domains:
            try:
                self._prev_uj[path] = int(path.read_text(encoding="utf-8").strip())
            except OSError:
                pass
        self._prev_ts = now

    @property
    def available(self) -> bool:
        return bool(self._domains)

    def sample_watts(self) -> float | None:
        if not self._domains:
            return None
        now = time.monotonic()
        if self._prev_ts is None:
            self._prime()
            return None
        dt = now - self._prev_ts
        if dt <= 0.05:
            return None
        total_duj = 0
        valid = False
        for path, max_range in self._domains:
            try:
                cur = int(path.read_text(encoding="utf-8").strip())
            except OSError:
                continue
            prev = self._prev_uj.get(path)
            self._prev_uj[path] = cur
            if prev is None:
                continue
            diff = cur - prev
            if diff < 0 and max_range > 0:
                diff += max_range
            if diff >= 0:
                total_duj += diff
                valid = True
        self._prev_ts = now
        if not valid:
            return None
        # microjoules / seconds -> microwatts -> watts
        return round((total_duj / 1e6) / dt, 2)
