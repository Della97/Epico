#!/usr/bin/env python3
"""Drive an Epico run's fuse/split decisions with an opencode agent.

Every `--period` seconds: read `epico ctl state --view topology` and
`epico ctl intents`, start a fresh opencode session (agent `epico-fuse`) with
both plus the last few decisions, let the agent submit at most one fuse/split
through `epico ctl`, then poll the action's result here so the next tick sees
the outcome. Every tick is appended to `<run_dir>/fuse_agent.jsonl`.

A fresh session per tick keeps a small local model's context bounded; memory
across ticks is the history block in the message. The loop exits 0 when the
run ends (`epico ctl` exit 75).

The model is any opencode provider/model (`--provider`, `--model`). With the
default provider `unsloth` it needs an API key created in Unsloth Studio, in
UNSLOTH_API_KEY or in the file named by --key-file (default
~/.config/epico/unsloth.key), and a model loaded there. Any other provider
uses the credentials stored by `opencode auth login`. Stdlib only.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
CTL_UNREACHABLE = 75
TERMINAL = {"committed", "rejected", "failed"}


def die(msg):
    print(f"fuse-agent: {msg}", file=sys.stderr)
    sys.exit(1)


def discover_model(base_url, key):
    req = urllib.request.Request(base_url.rstrip("/") + "/models",
                                 headers={"Authorization": f"Bearer {key}"})
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            data = json.load(r).get("data") or []
    except Exception as e:  # noqa: BLE001 - report whatever the server said
        die(f"cannot list models at {base_url}/models: {e}")
    if not data:
        die("Unsloth reports no models; load one in Unsloth Studio first")
    return data[0]["id"]


class Ctl:
    def __init__(self, epico, run_dir):
        self.cmd = [epico, "ctl", "--run-dir", str(run_dir)]

    def __call__(self, *args):
        p = subprocess.run(self.cmd + list(args), capture_output=True, text=True)
        if p.returncode == CTL_UNREACHABLE:
            return None
        if p.returncode != 0:
            raise RuntimeError(f"epico ctl {' '.join(args)}: {p.stderr.strip()}")
        return json.loads(p.stdout)


def newest_run_dir():
    runs = sorted(Path("logs").glob("run_*"))
    return runs[-1] if runs else None


def history_block(history):
    if not history:
        return "none yet"
    lines = []
    for h in history:
        d = h.get("decision") or {}
        lines.append(
            f"- t={h['t_s']}s gen={h['generation']}: {d.get('action', 'unparsed')} "
            f"{d.get('target') or ''} -> {h.get('outcome') or 'n/a'}"
            f"{' (' + h['outcome_reason'] + ')' if h.get('outcome_reason') else ''}"
            f" | {d.get('reason', h.get('error', ''))}"
        )
    return "\n".join(lines)


def last_json_line(text):
    for line in reversed(text.strip().splitlines()):
        line = line.strip().strip("`")
        if line.startswith("{") and line.endswith("}"):
            try:
                return json.loads(line)
            except json.JSONDecodeError:
                continue
    return None


def run_agent(message, model, timeout_s, env):
    """`model` is the full opencode `provider/model` string."""
    # Missing provider usage is distinct from a zero-cost step.
    cmd = ["opencode", "run", "--standalone", "--agent", "epico-fuse",
           "--model", model, "--format", "json", "--archived",
           "--title", "epico-fuse tick", message]
    try:
        p = subprocess.run(cmd, cwd=HERE, env=env, capture_output=True,
                           text=True, timeout=timeout_s)
    except subprocess.TimeoutExpired:
        return "", [], f"opencode timed out after {timeout_s}s", None, []
    texts, tools, error, session = [], [], None, None
    usage = []
    for raw in p.stdout.splitlines():
        try:
            ev = json.loads(raw)
        except json.JSONDecodeError:
            continue
        session = ev.get("sessionID", session)
        part = ev.get("part") or {}
        if part.get("type") == "step-finish" or ev.get("type") == "step_finish":
            usage.append({k: part.get(k) for k in ("tokens", "cost")})
        if ev.get("type") == "error":
            error = (ev.get("error") or {}).get("message") or json.dumps(ev.get("error"))
        elif part.get("type") == "text" and part.get("text"):
            texts.append(part["text"])
        elif part.get("type") == "tool":
            state = part.get("state") or {}
            tools.append({
                "tool": part.get("tool"),
                "input": state.get("input"),
                "status": state.get("status"),
                "output": (state.get("output") or "")[:2000],
            })
    if p.returncode != 0 and not error:
        error = f"opencode exited {p.returncode}: {p.stderr.strip()[-500:]}"
    return "\n".join(texts), tools, error, session, usage


def submitted_action_id(decision, tools):
    if decision and isinstance(decision.get("action_id"), int):
        return decision["action_id"]
    for t in reversed(tools):
        try:
            out = json.loads(t.get("output") or "")
        except (json.JSONDecodeError, TypeError):
            continue
        if isinstance(out, dict) and out.get("accepted") and "action_id" in out:
            return out["action_id"]
    return None


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--run-dir", type=Path)
    ap.add_argument("--epico", default=shutil.which("epico") or "epico",
                    help="epico binary; its directory is put first on the agent's PATH")
    ap.add_argument("--base-url", default=os.environ.get("UNSLOTH_BASE_URL", "http://127.0.0.1:8888/v1"))
    ap.add_argument("--key-file", type=Path,
                    default=Path(os.environ.get("UNSLOTH_API_KEY_FILE", "~/.config/epico/unsloth.key")).expanduser())
    ap.add_argument("--provider", default="unsloth",
                    help="opencode provider id; anything but unsloth uses `opencode auth login` credentials")
    ap.add_argument("--model", help="model id within the provider (unsloth default: the first it lists)")
    ap.add_argument("--period", type=float, default=10.0, help="seconds between ticks")
    policy = ap.add_mutually_exclusive_group()
    policy.add_argument("--capacity", dest="policy", action="store_const", const="capacity",
                        help="run the frozen downstream capacity policy")
    policy.add_argument("--symmetric", dest="policy", action="store_const", const="symmetric",
                        help="also consider lending replicas to an upstream bottleneck")
    ap.add_argument("--history", type=int, default=5, help="past decisions shown to the agent")
    ap.add_argument("--agent-timeout", type=float, default=180.0)
    ap.add_argument("--result-timeout", type=float, default=60.0)
    ap.add_argument("--prompt", type=Path,
                    help="system prompt file for the agent (default: PROMPT.md next to this script, "
                         "the rule prompt; PROMPT_mechanics.md describes the system without rules)")
    ap.add_argument("--dry-run", action="store_true",
                    help="deny submit: the agent decides, nothing is actuated")
    args = ap.parse_args()

    local = not args.policy and args.provider == "unsloth"
    key = os.environ.get("UNSLOTH_API_KEY")
    if local and not key and args.key_file.is_file():
        key = args.key_file.read_text().strip()
    if local and not key:
        die(f"no API key: set UNSLOTH_API_KEY or put one in {args.key_file}")
    if not args.policy and not local and not args.model:
        die(f"--model is required with --provider {args.provider}")
    epico = str(Path(args.epico).resolve()) if os.sep in args.epico else args.epico
    if not shutil.which(epico):
        die(f"epico binary not found: {args.epico}")

    run_dir = args.run_dir or (Path(os.environ["EPICO_RUN_DIR"]) if os.environ.get("EPICO_RUN_DIR") else None)
    if run_dir is None:
        print("fuse-agent: waiting for a run (logs/run_*/control.sock)...", file=sys.stderr)
        while run_dir is None or not (run_dir / "control.sock").exists():
            time.sleep(0.5)
            run_dir = newest_run_dir()
    run_dir = run_dir.resolve()
    ctl = Ctl(epico, run_dir)

    inline = {}
    if local:
        model_id = args.model or discover_model(args.base_url, key)
        # The provider's model list is injected here rather than kept in
        # opencode.json: whatever Unsloth has loaded is what the agent runs on.
        inline["providers"] = {"unsloth": {"models": {model_id: {"name": model_id, "capabilities": {"tools": True}}}}}
    else:
        model_id = args.model
    model = args.policy or f"{args.provider}/{model_id}"
    agent_override = {}
    if args.prompt:
        prompt = args.prompt.resolve()
        if not prompt.is_file():
            die(f"prompt file not found: {args.prompt}")
        agent_override["system"] = "{file:" + str(prompt) + "}"
    if args.dry_run:
        agent_override["permissions"] = [
            {"action": "*", "resource": "*", "effect": "deny"},
            {"action": "shell", "resource": "*", "effect": "ask"},
            {"action": "shell", "resource": "epico ctl state *", "effect": "allow"},
        ]
    if agent_override:
        inline["agents"] = {"epico-fuse": agent_override}
    env = dict(os.environ,
               UNSLOTH_API_KEY=key or "unused",
               UNSLOTH_BASE_URL=args.base_url,
               EPICO_RUN_DIR=str(run_dir),
               OPENCODE_CONFIG_CONTENT=json.dumps(inline),
               PATH=os.pathsep.join([str(Path(epico).parent) if os.sep in epico else "", os.environ.get("PATH", "")]).lstrip(os.pathsep))
    journal = run_dir / "fuse_agent.jsonl"
    events = run_dir / "agent.log"

    def event(msg):
        # One plain line per step, for `epico ctl` (the live screen) to show.
        with events.open("a") as f:
            f.write(f"{time.strftime('%H:%M:%S')} {msg}\n")
    prompt_name = args.prompt.name if args.prompt else "PROMPT.md"
    if args.policy:
        if args.policy == "symmetric":
            import symmetric as driver
        else:
            import capacity as driver
        prompt_name = args.policy
    print(f"fuse-agent: run {run_dir.name}, model {model}, prompt {prompt_name}, every {args.period:g}s"
          f"{' (dry run)' if args.dry_run else ''}; journal {journal}", file=sys.stderr)
    event(f"agent started: {model}, prompt {prompt_name}, every {args.period:g}s")

    history = []
    while True:
        t0 = time.monotonic()
        view = ctl("state", "--view", "topology")
        if view is None:
            print("fuse-agent: run ended", file=sys.stderr)
            event("run ended, agent stopped")
            return 0
        if view.get("topology_owner"):
            die(f"topology is owned by {view['topology_owner']}; remove it from the pipeline to let the agent fuse")
        intents = ctl("intents")
        if intents is None:
            print("fuse-agent: run ended", file=sys.stderr)
            event("run ended, agent stopped")
            return 0
        record = {"t_s": view["t_s"], "generation": view["generation"], "prompt": prompt_name,
                  "intents": intents.get("status")}
        if view.get("morph_in_flight"):
            record["skipped"] = "morph in flight"
            event(f"t={view['t_s']:.0f}s: a fuse/split is in progress, tick skipped")
        else:
            if args.policy:
                decision, error = driver.submit(view, ctl, args.dry_run)
                tools, session = [], None
            else:
                message = (
                    "Current topology view:\n```json\n" + json.dumps(view, separators=(",", ":")) +
                    "\n```\n\nDeclared intents and their current attainment:\n```json\n" +
                    json.dumps(intents, separators=(",", ":")) +
                    "\n```\n\nYour recent decisions (oldest first):\n" + history_block(history[-args.history:]) +
                    "\n\nDecide now."
                )
                event(f"t={view['t_s']:.0f}s gen {view['generation']}: opencode session opened, asking the model")
                started = time.monotonic()
                text, tools, error, session, usage = run_agent(message, model, args.agent_timeout, env)
                record.update(opencode_s=round(time.monotonic() - started, 4), usage=usage)
                decision = last_json_line(text)
            record.update(session=session, decision=decision, tools=tools,
                          agent_s=round(time.monotonic() - t0, 2))
            if error:
                record["error"] = error
            elif decision is None:
                record["error"] = "no JSON decision line in the reply"
                record["reply_tail"] = text[-500:]
            d = decision or {}
            if error or decision is None:
                event(f"policy failed after {record['agent_s']:.1f}s: {record['error'][:120]}")
            else:
                event(f"policy answered after {record['agent_s']:.1f}s: "
                      + " ".join(x for x in (d.get('action'), d.get('target')) if x)
                      + f" | {(d.get('reason') or '')[:160]}")
            action_id = submitted_action_id(decision, tools)
            if action_id is not None:
                record["action_id"] = action_id
                event(f"action #{action_id} sent to the pipeline, waiting for the result")
                deadline = time.monotonic() + args.result_timeout
                while True:
                    res = ctl("result", str(action_id))
                    if res is None or res.get("status") in TERMINAL or time.monotonic() > deadline:
                        break
                    time.sleep(0.2)
                record["outcome"] = (res or {}).get("status", "run ended")
                record["outcome_reason"] = (res or {}).get("reason")
                event(f"action #{action_id} {record['outcome']}: {record['outcome_reason'] or ''}")
            history.append(record)
        with journal.open("a") as f:
            f.write(json.dumps(record) + "\n")
        d = record.get("decision") or {}
        print(f"[t={record['t_s']:.1f}s gen={record['generation']}] "
              f"{record.get('skipped') or d.get('action') or 'error'} {d.get('target') or ''}"
              f"{' -> ' + record['outcome'] if record.get('outcome') else ''}"
              f"{' | ' + (d.get('reason') or record.get('error') or '') if not record.get('skipped') else ''}"
              f" ({record.get('agent_s', 0)}s)", file=sys.stderr)
        time.sleep(max(0.0, args.period - (time.monotonic() - t0)))


if __name__ == "__main__":
    sys.exit(main())
