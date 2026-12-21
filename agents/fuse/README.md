# fuse agent (opencode + local model)

An opencode agent that decides when to fuse or split a running pipeline's
declared `fusible:` edges, on a model served locally by Unsloth Studio.

- `loop.py` keeps time. Each tick it reads `epico ctl state --view topology`,
  starts a fresh opencode session with that view plus the last few decisions,
  and after the agent submits, polls `epico ctl result` so the next tick sees
  the outcome. It exits when the run ends.
- `opencode.json` declares the `unsloth` provider (OpenAI-compatible, key from
  the environment) and the `epico-fuse` agent. The agent's shell tool is limited to
  `epico ctl submit fuse|split …` and `epico ctl state …`; every other tool is
  denied.
- `PROMPT.md` is the guided system prompt (with fuse/split rules);
  `PROMPT_mechanics.md` is the unguided ("blinded") mechanics-only prompt.

## Setup

1. In Unsloth Studio, load a model that supports tool calling, and create an
   API key. Save the key to `~/.config/epico/unsloth.key` (mode 600), or export
   it as `UNSLOTH_API_KEY`. The key never goes into a file in this repo.
2. The pipeline must declare `fusible:` and have neither `morphs:` nor an
   enabled `controller:`; otherwise the socket refuses fuse/split and the loop
   stops with that reason. Two ready examples:
   `examples/fusion-chain/pipeline_agent.yaml` (blast, saturated: tests that
   the agent does not fuse on queueing) and `pipeline_agent_paced.yaml`
   (50k ev/s, low load: per-event latency is meaningful).

## Run

```bash
# terminal 1 (opens the live dashboard automatically on a TTY; press `l` to toggle logs)
epico run --config examples/fusion-chain/pipeline_agent.yaml --project-root .

# terminal 2 (optional — from the repo root; attaches to the newest logs/run_*)
python3 agents/fuse/loop.py --period 10
```

To use a hosted model instead, log in once with `opencode auth login` and pass
its provider and model, e.g. `--provider openai --model <model-id>`
(`opencode models` lists what your logins give you). No Unsloth key is needed
then. The topology view (stage names and timings) is sent to that provider.

Useful flags: `--dry-run` (the agent decides but cannot submit), `--model ID`
(default: the first model Unsloth lists), `--run-dir DIR`, `--history N`,
`--base-url URL` (default `http://127.0.0.1:8888/v1`).

Every tick is appended to `<run_dir>/fuse_agent.jsonl`: the view's generation,
the agent's decision line, every tool call it made, the action's outcome and
how long the agent took. The socket's own log, `<run_dir>/control.jsonl`,
records every request and response. Check the run afterwards as usual:
per-stage counts in `master_summary.json` must still be exact.

Each tick starts a private opencode server (`--standalone`, about 2 s), so
that the key and model come from this process's environment and not from a
background service started elsewhere.
