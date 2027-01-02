#!/usr/bin/env python3
"""Launch Logical Agent and Physical Agent as two independent OS processes."""

from __future__ import annotations

import argparse
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Supervisor for detached Logical + Physical Agents")
    p.add_argument("--run-dir", default=None)
    p.add_argument("--addr", default=None, help="TCP Control API endpoint (host:port)")
    p.add_argument("--token", default=None)
    p.add_argument("--hint-bus", default="spool", choices=("spool", "udp", "off"))
    p.add_argument("--hint-dir", default=None)
    p.add_argument("--logical-udp", default="127.0.0.1:19121", help="Logical Agent UDP bind addr when --hint-bus=udp")
    p.add_argument("--physical-udp", default="127.0.0.1:19122", help="Physical Agent UDP bind addr when --hint-bus=udp")
    p.add_argument("--host-caps", default="", help="Per-host max replica slots, e.g. local:8,node-2:8")
    p.add_argument("--logical-tick", type=float, default=2.0)
    p.add_argument("--physical-fast-tick", type=float, default=1.0)
    p.add_argument("--physical-slow-tick", type=float, default=3.0)
    p.add_argument("--logical-mode", default="rule", choices=("rule", "llm", "replay"))
    p.add_argument(
        "--physical-mode",
        default=os.environ.get("EPICO_PHYSICAL_MODE", "rule"),
        choices=("rule", "llm"),
    )
    p.add_argument("--physical-llm-url", default=os.environ.get("EPICO_PHYSICAL_LLM_URL"))
    p.add_argument("--physical-llm-model", default=os.environ.get("EPICO_PHYSICAL_LLM_MODEL"))
    p.add_argument(
        "--physical-llm-thinking",
        default=os.environ.get("EPICO_PHYSICAL_LLM_THINKING"),
        choices=("on", "off"),
    )
    p.add_argument("--physical-llm-timeout", type=float, default=None)
    p.add_argument("--physical-llm-max-tokens", type=int, default=None)
    p.add_argument("--physical-llm-fallback", action="store_true")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--verbose-holds", action="store_true")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    shared: list[str] = []
    if args.run_dir:
        shared += ["--run-dir", args.run_dir]
    if args.addr:
        shared += ["--addr", args.addr]
    if args.token:
        shared += ["--token", args.token]
    if args.hint_dir:
        shared += ["--hint-dir", args.hint_dir]
    if args.dry_run:
        shared.append("--dry-run")
    if args.verbose_holds:
        shared.append("--verbose-holds")

    log_cmd = [
        sys.executable,
        str(HERE / "logical-agent" / "logical_agent.py"),
        *shared,
        "--hint-bus",
        args.hint_bus,
        "--tick",
        str(args.logical_tick),
        "--mode",
        args.logical_mode,
    ]
    phy_cmd = [
        sys.executable,
        str(HERE / "physical-agent" / "physical_agent.py"),
        *shared,
        "--hint-bus",
        args.hint_bus,
        "--fast-tick",
        str(args.physical_fast_tick),
        "--slow-tick",
        str(args.physical_slow_tick),
        "--mode",
        args.physical_mode,
    ]
    if args.physical_llm_url:
        phy_cmd += ["--llm-url", args.physical_llm_url]
    if args.physical_llm_model:
        phy_cmd += ["--llm-model", args.physical_llm_model]
    if args.physical_llm_thinking:
        phy_cmd += ["--llm-thinking", args.physical_llm_thinking]
    if args.physical_llm_timeout is not None:
        phy_cmd += ["--llm-timeout", str(args.physical_llm_timeout)]
    if args.physical_llm_max_tokens is not None:
        phy_cmd += ["--llm-max-tokens", str(args.physical_llm_max_tokens)]
    if args.physical_llm_fallback:
        phy_cmd.append("--llm-fallback")
    if args.host_caps:
        phy_cmd += ["--host-caps", args.host_caps]
    if args.hint_bus == "udp":
        log_cmd += ["--hint-bind", args.logical_udp, "--hint-peer", args.physical_udp]
        phy_cmd += ["--hint-bind", args.physical_udp, "--hint-peer", args.logical_udp]

    procs = [
        subprocess.Popen(phy_cmd),
        subprocess.Popen(log_cmd),
    ]

    def _shutdown(_sig: int, _frame: object) -> None:
        for pr in procs:
            if pr.poll() is None:
                pr.terminate()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    try:
        while any(pr.poll() is None for pr in procs):
            time.sleep(0.2)
    finally:
        for pr in procs:
            if pr.poll() is None:
                pr.terminate()
        for pr in procs:
            try:
                pr.wait(timeout=3.0)
            except subprocess.TimeoutExpired:
                pr.kill()

    codes = [pr.returncode or 0 for pr in procs]
    return max(codes)


if __name__ == "__main__":
    raise SystemExit(main())
