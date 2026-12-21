# Epico topology policy benchmark

Run from the repository root with the release CLI built, the Wasm toolchain installed and the example data present. Generate missing fuse-split data with `python3 examples/fuse-split/gen_data.py`. The two model policies use the existing OpenCode login and send telemetry to the configured OpenAI model. The other policies run locally.

```sh
# Inspect the order without launching anything
python3 bench/poster/run.py --out logs/pilot --dry-run

# One fuse-split pilot per policy, then a CSV of all completed attempts
python3 bench/poster/run.py --out logs/pilot
python3 bench/poster/report.py logs/pilot

# Optional comparison plot (requires matplotlib)
.venv/bin/python bench/poster/plot_pilot.py logs/pilot

# Preview five new repetitions of both workloads in a separate directory
python3 bench/poster/run.py --out logs/study --workloads fs low normal overload --reps 5 --seed 27 --dry-run
```

Remove `--dry-run` only when ready for the 125-run campaign. Use `--policies none controller capacity` to select a subset. Run one campaign at a time because Epico regenerates the same build directory. Keep the output path short enough for a Unix socket.

The runner shuffles policies within each workload and repetition using a seeded generator. The pilot uses seed 74 to run the four policies that need no external driver first. All configurations use chain fusion and sample the master process CPU once per second. CPU excludes the Python driver, OpenCode, load generator and hosted inference. Sampling can affect latency, so keep campaigns with different settings separate.

## Policies

| Name | Behavior |
|---|---|
| none | Default per-stage autoscaler with no topology changes |
| ab_only | Fuse the first pair at 5 s, fuse-split only |
| oracle | Hindsight reference, scheduled at 5, 61 and 62 s on fuse-split or 1 s on m100 |
| controller | Built-in edge-cost policy using median edge and compute times |
| capacity | Deterministic policy in `agents/fuse/capacity.py` |
| agent_full | OpenCode using the prescriptive prompt |
| agent_mech | OpenCode using the mechanics prompt |

All feedback policies target a 10 s period. The built-in controller sleeps before its first decision. External drivers take an initial snapshot on attachment, then wait until the next tick or the end of the current decision, whichever is later. Both prompts describe the capacity equations.

The capacity policy looks for a stage at its replica cap above its queue threshold with clear downstream queues and send time below work time. It requires fresh stats, pool space, a five-second cooldown and a projected gain of at least 1.15×. It picks the largest eligible gain. When an upstream fusion blocks a candidate edge, it estimates the new pair's capacity using the saved pre-fusion work and the downstream stage's current work, capped by the remaining upstream stage's capacity. It can split to unlock the edge, then reassesses on the next tick. It never uses workload names, scheduled changes or future rates. Historical work estimates may become stale.

## Reading the results

Each attempt has its own directory under `workload/policy/rep/attempt`. Repeating a command skips validated runs marked by `done.json` and retains failed attempts. Use a new output directory if changing the binary, prompts, code or input data. The report includes all attempts with a summary. Check `selected`, `errors`, `driver_errors`, rejections and failures before interpreting comparisons. Retain policy mistakes as outcomes.

- The workload switches 60 s after dataset playback starts. The report estimates playback start from the source completion timestamp minus its elapsed time, relative to the master's test start. This is approximate to milliseconds. Each sampled event is assigned by receipt time minus end-to-end latency. A separate column groups by receipt time to expose backlog crossing the phase boundary. P99 uses the nearest rank within each run. Repetitions are the independent observations.
- Action times use the master clock. The report separates the telemetry snapshot, external submission, runtime acceptance and commit. OpenCode elapsed time includes tools and the final reply, which can arrive after commit. Blank delays denote missing transitions.
- Usage sums the reported per-step token fields, with cache reads and writes separate. Blank fields mean missing data. A reported cost of zero does not establish a zero bill. No pricing is inferred.
- Delivery checks compare admitted events with terminal counts using the workload's broadcast multiplicity. Per-stage counters are checked separately. Matching counts do not verify payload identity.

## Upstream migration pilot

The reverse workload tests whether the unchanged mechanics policy can move a shared stage to the *upstream* pair. It uses neutral names, an independent input seed and a two-replica cap on each candidate stage. The first 60 seconds favor `ash -> elm`. The higher anomaly fraction then shifts work to `maple`. Neither the upcoming change nor the schedule is in the topology view. This is one new workload, not a population of independent test cases.

```sh
python3 examples/fuse-split/gen_data.py --seed 41 --out examples/fuse-split-reverse/data
python3 bench/poster/run.py --workloads reverse --out logs/rev --policies oracle bc_only
python3 bench/poster/run.py --workloads reverse --out logs/rev --policies capacity none agent_mech symmetric
python3 bench/poster/report.py logs/rev
.venv/bin/python bench/poster/plot_pilot.py logs/rev --workload reverse
```

Check the scripted controls first. Both fuse the downstream pair at 5 s. Only the hindsight schedule splits at 61 s and requests the upstream pairing at 62 s. Compare phase-two p99 and total drain time to check that switching helps. The original `capacity` policy and `PROMPT_mechanics.md` stay unchanged. `symmetric` is an additional comparator designed with knowledge of the reversal. It preserves any original action and otherwise considers the same 1.15× gain threshold for a saturated upstream stage. Its split estimate includes the remaining downstream stage's standalone capacity.

The preselected behavioral criterion is exactly three committed actions in order. Fuse `ash -> elm` before the change, then split `ash_elm` and fuse `maple -> ash` after the change. The report records this as `completed_sequence`. Evaluate performance separately even if a policy chooses another sequence. For repetitions use a fresh output directory and omit the policy filters to shuffle all six arms together.

## Local Qwen3 latency replay

Use the Python standard library, the release `epico` CLI, Unsloth's `llama-server` with MTL0 and a local Qwen3 GGUF. The default paths use this Mac's Unsloth installation and the cached Qwen3 0.6B Q8_0. Pass `--server PATH --model PATH` for another installation. No model is downloaded by the replay.

```sh
python3 bench/poster/replay_slm.py --check
python3 bench/poster/replay_slm.py --reps 3
python3 bench/poster/replay_slm.py --commands-only --reps 10
```

The runner reads the validated forward and reverse mechanics journals under `logs/pilot` and `logs/rev`. It matches snapshots by timestamp and generation. A temporary private socket serves the views to the real CLI and discards any submission. There is no live Epico process. The model stays loaded in an offline llama-server on a separate private socket, with one slot. Each pass visits each trace in order. Cache order alternates by repetition. The warm-up and server startup are excluded from statistics.

- **Free decisions** use the compact prompt in `agents/fuse/local_slm.py`. Stage metrics, graph edges, pairing states and capacity estimates are passed without past model decisions. The output grammar allows HOLD and legal candidate FUSE or SPLIT commands. These traces come from a different controller, so later snapshots do not reflect the local model's earlier choices.
- **Command timing** uses the same views and prompt but limits the grammar to the recorded command on action ticks. The model still generates tokens and the real CLI sends the result to the temporary socket. This isolates cost for both action types regardless of policy quality. Never count forced actions as successful decisions.

Results go to timestamped directories in `logs/slm`. The JSONL records request-to-first-content time, server prefill and decode, token counts, decision time including serialization and validation, CLI read time, snapshot-to-submission time for actions only, and the complete simulated tick including the reply. The CSV summarizes the repetitions. Timestamps use a monotonic clock. The replay excludes polling delays, live contention, admission, drain and topology switch costs.

For a separate **read-only** live trial run `python3 agents/fuse/local_slm.py --run-dir PATH` against an active Epico run. The optional `--apply` flag sends the chosen actions with the observed topology generation. Only use that mode for an intentional live policy experiment.

### Start the local model before Epico

Set `MODEL` to the Qwen3 4B Q8_0 GGUF path. Run this in the first terminal from the repository root. Omit `--apply` for read-only observation.

```sh
python3 agents/fuse/local_slm.py --model "$MODEL" --prompt two-step-examples \
  --log-dir logs/qwen4b --period 10 --apply
```

Once the agent prints `Model ready`, run the pipeline from the same directory in another terminal.

```sh
EPICO_FUSE_IMPL=chain ./target/release/epico run --config examples/fuse-split/pipeline.yaml \
  --project-root . --log-dir logs/qwen4b
```

The agent checks the newest `run_*` folder every half second. It attaches immediately if that run is already active. Use a dedicated log directory to isolate the intended pipeline. The first successful topology read drives the first decision. The agent saves `slm_decisions.jsonl` and `slm-server.log` inside the run folder and exits when that run ends. Start the agent again for another run.

With neither directory flag, the agent uses `EPICO_RUN_DIR` if set, otherwise it watches `logs`. An explicit `--log-dir` overrides the environment. Direct attachment via `--run-dir` or `EPICO_RUN_DIR` keeps the original stdout-only decision output for existing `tee` commands.

### Comparing model sizes

Use the same quantization, prompt, snapshots and number of passes for each size. For example, with `MODEL` set to the absolute path to a local Qwen3 Q8_0 GGUF, run both commands sequentially.

```sh
python3 bench/poster/replay_slm.py --model "$MODEL" --reps 3
python3 bench/poster/replay_slm.py --model "$MODEL" --commands-only --reps 10
```

Pass the free-decision directories printed by the first command for each model to `python3 bench/poster/compare_slm.py --out logs/slm/size-comparison DIRECTORY...`. Exclude `commands-*` directories. They measure fixed-command latency even if the model would have held. The comparison reads the original pilot decisions to check the exact stage names for each fusion or split. Each distinct view counts once per cache mode. A match requires a strict majority of repetitions choosing the recorded action and target. The `varying_views` column flags any variation across repetitions. Latency uses all measured calls.

`comparison.csv` contains per-model counts and latency. `by_view.csv` includes the response distribution for each snapshot. The 24 views cover 18 holds, four fusions and two splits. Agreement measures imitation of the recorded agent. The original model saw a longer prompt and recent history, and its actions determined the later snapshots. A different decision is not necessarily worse. Test performance on a live pipeline separately.

### Comparing prompts

Keep the model fixed. Set `MODEL` to the same GGUF for every run. Use the free-decision directories printed below as arguments to `compare_slm.py`.

```sh
for prompt in baseline rules examples labels dialogue; do
    python3 bench/poster/replay_slm.py --model "$MODEL" --prompt "$prompt" --reps 3
done
python3 bench/poster/compare_slm.py --out logs/slm/prompt-comparison BASELINE_DIR RULES_DIR EXAMPLES_DIR LABELS_DIR DIALOGUE_DIR
```

`baseline` is the original compact prompt and remains the default. `rules` adds instructions for identifying a saturated stage, comparing capacity gains and deciding when to split. `examples` adds seven worked examples with fictional stages. All three use the same snapshot text and output grammar. Both the replay and the standalone agent accept `--prompt`. Each new replay saves the system message in `system.txt`. Older replays without a prompt field are labeled `baseline`.

The separate `labels` experiment changes both the instructions and the representation. It replaces numeric stage rows with standalone/fused status and three comparisons (replicas against cap, queue against threshold, work against send time). It drops the stage event rate. Pair capacities and available actions stay the same. The model still decides how to combine the labels and which pair to choose.

`dialogue` uses that same labeled view and system message, with seven synthetic user/assistant exchanges before the real snapshot. The examples include startup, both fusion targets, both split targets and holds while fused. The runner saves the static ChatML prefix including any demonstrations in `prefix.txt`.

Treat these two traces as development data. Always holding matches 18 of 24 views, so inspect the six interventions and false interventions separately. Compare cached and uncached times separately too. The system prompt is a reusable prefix and the output length varies with the chosen action.

### Two-step decisions

The optional `two-step` prompt asks the model whether any standalone stage has all three labels FULL, BACKLOG and COMPUTE on the same row. Python renders individual comparisons and omits fused rows from this question. The model answers YES or NO. The `two-step-examples` prompt adds four synthetic exchanges illustrating the same rule, two per answer. Neither prompt uses the cloud decisions as input.

NO means HOLD. YES continues the conversation with the edges, pair capacities, fused stages and permitted changes from the same snapshot. The second call must choose a change. On these traces, a split is the only change available while fused, so the first call alone determines whether to split. When no change is legal the agent holds without inference. Submissions still carry the snapshot generation. The standalone agent accepts both prompts and keeps its read-only default.

```sh
python3 bench/poster/replay_slm.py --model "$MODEL" --prompt two-step --reps 3
python3 bench/poster/replay_slm.py --model "$MODEL" --prompt two-step-examples --reps 3
python3 bench/poster/compare_slm.py --out logs/slm/step-comparison RULES_DIR LABELS_DIR TWO_STEP_DIR TWO_STEP_EXAMPLES_DIR
python3 bench/poster/order_slm.py --model "$MODEL" --prompts two-step two-step-examples --out logs/slm/step-order
```

In `comparison.csv`, `detected_changes` counts intervention views on which a majority acted, even with the wrong target. `false_alarms` counts hold views on which a majority acted. Exact agreement still requires the correct target. The `calls` column counts replayed ticks. In `decisions.jsonl`, each tick has a `calls` array with zero, one or two completions. The top-level token and model timings sum both completions, except first-token time which describes the first call. Compare `gate_ms`, `selection_ms` and `snapshot_to_submit_ms` separately. The median across all decisions mostly reflects holds. With caching disabled the second request processes the full conversation again. Forced-command timing is disabled for these prompts.

### DAG telemetry ablation

The four `raw` variants send the logical edges, current pair states and per-stage replica count, cap, queue depth, scale-up threshold, work time, send time and event rate. They omit precomputed capacities, stage labels and the workload schedule. They all retain HOLD and every available topology action. The existing generation, freshness and ownership checks still apply.

| Arm | `--prompt` | Input or change |
|---|---|---|
| P0 | `two-step-examples` | Earlier labeled reference, including its YES/NO gate |
| P1 | `raw` | Numeric snapshot and pipeline mechanics |
| P2 | `raw-formulas` | P1 plus symbolic pair capacity equations. The model must evaluate them. |
| P3 | `raw-history` | P1 plus the previous tick's action and execution status |
| P4 | `raw-diagnosis` | Qwen names a current stage or NONE, then independently chooses among all actions using that answer as context |

P1 is the control for P2–P4. P0 also differs in representation and action protocol. For P3, each recorded trace starts without history. A replay uses the preceding **recorded** decision and its outcome because that action produced the current state. A live run queries the status of its own previous submission. The status describes whether the action committed, and says nothing about whether latency improved. P4 always makes the second call, including after NONE. No code converts a stage name into a pair.

For a first pass, set `MODEL` to the Qwen3 4B Q8_0 GGUF and run the following from the repository root. Supply the printed free-decision directories to the comparison command. Use a fresh output directory for each order probe.

```sh
for prompt in two-step-examples raw raw-formulas raw-history raw-diagnosis; do
    python3 bench/poster/replay_slm.py --model "$MODEL" --prompt "$prompt" --reps 1
done
python3 bench/poster/compare_slm.py --out logs/slm/ablation P0_DIR P1_DIR P2_DIR P3_DIR P4_DIR
python3 bench/poster/order_slm.py --model "$MODEL" --out logs/slm/ablation \
  --prompts two-step-examples raw raw-formulas raw-history raw-diagnosis
```

Inspect `diagnosis` and `calls` in P4's `decisions.jsonl`. A target match can occur even if the diagnosis is wrong. The 24 original views are two chains. Check additional graphs and decisions where the deployed policy made mistakes before interpreting agreement as generalization.

### Candidate order

Use the same model as the free replay. Choose a directory without an existing `order.csv`.

```sh
python3 bench/poster/order_slm.py --model "$MODEL" --prompts baseline rules labels --out logs/slm/order-4b
```

For each of the four views where the cloud agent fused, the probe reverses the candidate list and renumbers the pairs. It keeps the stage rows, graph and legal physical actions fixed. Each order runs once with prompt caching off, alternating which order goes first. There are no submissions. The output compares the selected stage names, so choosing the same index after reversal counts as switching pairs. Two holds count as unchanged but miss the recorded fusion in both orders. These four views measure sensitivity to ordering, with no new workloads.

### Stage names and telemetry row order

Use a saved reverse run containing `control.jsonl` and `slm_decisions.jsonl`. The probe selects the snapshots where the live local agent requested a fusion. The original reverse run contains seven such views. Set `MODEL` to the Qwen3 4B Q8_0 GGUF and use a new output directory.

```sh
python3 bench/poster/probe_stage_names.py --model "$MODEL" \
  --run-dir logs/q4rev-06d73w6i/run_20261220_220727 --out logs/slm/name-probe
```

Add `--check` to verify inputs and action mappings without loading Qwen. The offline probe uses the P4 diagnosis and action prompts with caching off. Each snapshot gets 14 presentations.

- Five telemetry orders with the original names. Each stage occupies each row once.
- The same five orders with `ingest → maple → ash → elm → sink` renamed to `A → B → C → D → E`.
- Four exchanges of the name `sink` with another stage, keeping the original physical row order and connectivity. These separate preference for the literal name from preference for the terminal node.

The order of edges, candidate indices and allowed answer strings within each vocabulary stays fixed. The model sees each rename consistently in stage rows, edges and candidate pairs. `trials.csv` includes the displayed diagnosis, the corresponding original stage, the one-based row position and the action mapped to original names. Treat these as paired tests of the same seven snapshots. A change in the diagnosis can also affect the second call.
