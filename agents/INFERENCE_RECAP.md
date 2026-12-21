# Epico topology control from cloud inference to local Qwen3

**Experiment record · updated 21 December 2026 · SCA 2027 poster**

Can a model recognize a moving bottleneck, move a shared stage to the right pair, and act soon enough to reduce event latency?

- **Live control.** The cloud mechanics agent completed both migrations. Local Qwen3 4B completed both forward runs with 3.70–4.09 s phase-two p99. On reverse it made 13 changes and reached 14.07 s p99. The symmetric heuristic achieved 3.84 s on reverse.
- **Speed and accuracy.** Local submissions took about one second from the snapshot. The two-step prompt matched **23 of 24** cloud decisions in replay, but its one error led to a different sequence of states in the live reverse run.
- **Generalization.** With raw telemetry and no Python saturation labels, every tested prompt intervened on all 18 reference holds. Changing only row order changed 16 of 28 fusion choices on the reverse snapshots. All local decision experiments used **thinking mode off**.

## 1. Starting point · the frontier model on M100

The [original poster](../publications/sca27_poster/poster/poster.tex) reported 75 live runs on an eight-stage DAG driven by a Marconi100 trace. Three loads, five configurations and five repetitions covered autoscaling alone and two prompt styles with two fusion implementations. The model ran outside the event path.

| Observation | Result from the original campaign |
|---|---|
| Loaded runs with an agent | 40/40 fused `calibrate → anomaly_seal` |
| Overload throughput | About 39.8k sink events/s without an agent and 53.2k with the full prompt |
| Normal-load events delayed over 10 ms | 21.3% without an agent and 7.8% with the full prompt |
| Normal-load mean time to first fusion commit | 13.1 s with the full prompt and 17.1 s with the mechanics prompt |
| Low-load runs that fused | 1/10 with the full prompt and 3/10 with the mechanics prompt |

The [poster review](../publications/sca27_poster/poster/STRONGER_POSTER.md) raised two questions. Could a simple rule do as well? Could the agent revise a successful fusion when the bottleneck moved? We added deterministic comparisons, a scripted schedule and a workload that requires a split. The following pilots are separate from the original 75 runs.

## 2. Live experiments · moving the bottleneck

[`loop.py`](fuse/loop.py) read `epico ctl state --view topology` every 10 seconds, passed telemetry and recent decisions to OpenCode using `openai/gpt-6.1-terra#medium`, and recorded decisions and outcomes. The agent could hold, fuse an adjacent pair or split a fused stage. Fusion pools replica limits. Changing topology briefly pauses processing. Overlapping pairs cannot be active together.

Both current prompts describe capacity. Separate capacity is the smaller of the two stages’ replica limits divided by their respective work per event. Fused capacity is the sum of replica limits divided by the sum of work times. These are estimates. The [full prompt](fuse/PROMPT.md) also prescribes when to fuse or split. The [mechanics prompt](fuse/PROMPT_mechanics.md) leaves that choice to the model. The pilot therefore cannot isolate the effect of including formulas alone.

### Workloads and expected actions

Both traces run for 120 seconds. Around 60 seconds the scheduled rate falls from 24,000 to 6,480 events/s while the anomaly fraction rises from 2% to 80%. The more expensive anomaly processing moves the bottleneck. The agent sees current telemetry without the future schedule.

| Workload | First fusion | Split after the shift | Second fusion |
|---|---|---|---|
| [Forward](../examples/fuse-split/pipeline.yaml), seed 7 | parse → calibrate | parse_calibrate | calibrate → seal |
| [Reverse](../examples/fuse-split-reverse/pipeline.yaml), seed 41 | ash → elm | ash_elm | maple → ash |

The reverse workload uses neutral names, an independent data seed and two replicas at most per candidate stage. It tests whether the unchanged policy can move the shared stage upstream.

### What the comparison policies do

- **Autoscaling only** adjusts replica counts with a fixed topology. **First fusion only** schedules the initial pair at 5 s and keeps it.
- **Built-in controller** compares median edge and compute costs. The [implementation](../epico-core/master/src/controller.rs) uses p50 for this decision. It did fuse the first forward pair despite our initial expectation.
- **[Capacity heuristic](fuse/capacity.py)** is deterministic. It looks for a downstream stage at its replica cap, above its queue threshold, spending more time working than sending, with clear downstream queues. It checks telemetry freshness, cooldown, free slots and a projected gain of at least 15%. It can split to free a stage for a downstream pairing and reassess on the next tick.
- **[Symmetric heuristic](fuse/symmetric.py)** preserves the original choices and also considers upstream migration. We added it after seeing the reversal. It is an informed comparator.
- **Hindsight schedule** (`oracle`) uses prior knowledge to request the first fusion at 5 s, the split at 61 s and the new fusion at 62 s. Actual commits can occur later. This is a scripted reference with no guarantee of optimality.

### Live results

Each cell is **one run**. Phase-two p99 is the 99th percentile of sampled end-to-end event latency for events scheduled in the second phase. The [report](../bench/poster/report.py) estimates scheduled time from receipt time minus event latency, so a late phase-one event stays in phase one.

| Policy | Forward p99 | Reverse p99 | Observed behavior |
|---|---:|---:|---|
| Autoscaling only | 22.57 s | 15.21 s | No topology change |
| First fusion only | 9.52 s | 11.21 s | Kept the first pair |
| Built-in controller | 9.65 s | — | Kept the first pair |
| Cloud, full prompt | 10.82 s | — | Kept the first pair |
| Cloud, mechanics prompt | 5.26 s | 5.18 s | Completed both migrations |
| Capacity heuristic | 3.72 s | 10.66 s | Completed forward, kept the first reverse pair |
| Symmetric heuristic | — | 3.84 s | Completed reverse |
| Hindsight schedule | 1.27 s | 0.92 s | Completed both migrations |

A dash means the policy was absent from that pilot. All 13 runs admitted and delivered **1,820,040 events each** with matching per-stage counts and no recorded action failures or rejections. Count checks cannot establish payload identity. The reverse result is one example of transfer to a changed workload. Repeated trials and independent workloads are still needed.

## 3. Where the cloud delay came from

On the forward workload, the mechanics agent and capacity heuristic made the same three changes. The table shows commit times on the master clock and the time from the telemetry snapshot to submission.

| Action | Heuristic commit | Cloud commit | Heuristic snapshot to submit | Cloud snapshot to submit |
|---|---:|---:|---:|---:|
| First fusion | 10.97 s | 19.18 s | 0.206 s | 8.436 s |
| Split | 71.44 s | 79.77 s | 0.207 s | 7.201 s |
| Second fusion | 81.96 s | 89.94 s | 0.201 s | 5.852 s |

Most of the roughly eight-second commit gap arose before submission. Reverse cloud submissions took 6.253, 9.000 and 6.027 s. Across the six mechanics interventions the **median was 6.727 s and the mean was 7.128 s**. This interval includes OpenCode, provider communication, model processing and tool invocation. Waiting for the next poll and applying the topology change are separate. We cannot assign the entire interval to inference.

We added per-step token and reported cost logging. The forward and reverse mechanics runs made 12 OpenCode calls each and reported 28,364 and 28,412 input tokens and 164 and 138 reasoning tokens, respectively. Cache reads were tracked separately. The reported cost field was zero. Actual billing remains unknown. The pilot runner also sampled master CPU once per second. That measurement excludes the driver, load generator and hosted inference.

## 4. Local inference · how much latency can we remove?

### Synthetic token benchmark

We first isolated token processing on an Apple M4 with Metal, `llama-bench` and Qwen3 0.6B Q8_0. A three-repetition smoke test preceded the 30-repetition measurement below. [`bench_slm.py`](../bench/poster/bench_slm.py) sets token counts without asking the model to solve a control problem.

| Case | Cached tokens | Fresh tokens | Generated tokens | Median | p95 |
|---|---:|---:|---:|---:|---:|
| Long, uncached | 0 | 5,300 | 30 | 3,680 ms | 3,730 ms |
| Long, cached | 3,840 | 1,450 | 30 | 1,643 ms | 1,661 ms |
| Compact | 0 | 500 | 10 | 276 ms | 280 ms |
| Minimal | 0 | 250 | 5 | 133 ms | 136 ms |

The large change with prompt length motivated a compact telemetry format, short answers and a persistent server that could reuse the prompt prefix.

### Was Qwen thinking mode enabled?

**No.** [`local_slm.py`](fuse/local_slm.py) sends a manually formatted prompt to the private `llama-server` socket via `/completion`. In `user_turn()`, the assistant prefix already contains an empty, closed `<think>\n\n</think>` block. In `complete()`, a grammar restricts generation from the first token to a permitted answer. The limit is 10 tokens for a gate or action and 64 for a stage diagnosis. Temperature is 0 and the seed is 7.

The two-step prompts give Qwen two separate questions. The first answer becomes context for the second. Neither call allocates tokens for an explicit reasoning trace. The measurements below cover this configuration only. We have no thinking-enabled comparison yet.

### Replaying real decisions

[`replay_slm.py`](../bench/poster/replay_slm.py) replays 12 snapshots from each live mechanics run. It matches timestamps and generations, serves views to the real Epico CLI and discards submissions on a temporary socket. The model sees the current snapshot without earlier decisions. Startup and warm-up are excluded.

- **Free decisions** use three repetitions per cache mode. Each distinct view counts once. A strict majority must match both the recorded action and its target. Always holding scores 18/24 because the reference has 18 holds, four fusions and two splits.
- **Forced commands** constrain generation to the recorded command on six intervention views, ten repetitions per cache mode. These 60 samples per model and mode measure the cost of generating and submitting known commands. They provide no evidence of action selection quality.

| Model, original compact prompt | Decision median, cached / uncached | Forced snapshot to submission median, cached / uncached | Exact matches |
|---|---:|---:|---:|
| Qwen3 0.6B | 100 / 140 ms | 136 / 177 ms | 19/24 |
| Qwen3 1.7B | 264 / 378 ms | 365 / 484 ms | 18/24 |
| Qwen3 4B | 772 / 1,094 ms | 881 / 1,194 ms | 4/24 |

With caching, all 60 forced submissions per size took less than one second. Without caching, none of the 60 forced 4B submissions did. The 1.7B run overlapped the 4B download, so small timing differences deserve caution.

## 5. Prompt experiments and order sensitivity

We kept the 24 views fixed. `rules` added explicit saturation, capacity and split instructions. `examples` added seven worked examples. `labels` replaced numeric stage rows with status labels and dropped the event rate. `dialogue` added seven synthetic conversations to that labeled representation. These last two variants changed the input format as well as the instructions.

| Qwen3 | Prompt | Fuse /4 | Split /2 | Hold /18 | Exact /24 | Cached median |
|---|---|---:|---:|---:|---:|---:|
| 0.6B | baseline | 1 | 0 | 18 | 19 | 100 ms |
| 1.7B | baseline | 2 | 0 | 16 | 18 | 264 ms |
| 1.7B | rules | 1 | 1 | 12 | 14 | 270 ms |
| 1.7B | examples | 2 | 2 | 1 | 5 | 329 ms |
| 1.7B | labels | 2 | 0 | 16 | 18 | 196 ms |
| 1.7B | dialogue | 2 | 2 | 0 | 4 | 240 ms |
| 4B | baseline | 2 | 2 | 0 | 4 | 772 ms |
| 4B | rules | 3 | 2 | 0 | 5 | 763 ms |
| 4B | labels | 2 | 2 | 0 | 4 | 526 ms |

The smallest model mostly waited. The 4B model intervened on every view with all three single-call prompts. Both behaviors make a single overall score misleading.

[`order_slm.py`](../bench/poster/order_slm.py) reversed and renumbered the two fusion candidates while holding the telemetry fixed. We compared the physical stage names. With 1.7B the chosen pair changed in **17 of 20** prompt-view comparisons. With 4B the original choice survived in 1/4 views for `baseline`, 2/4 for `rules` and 0/4 for `labels`. Only `rules` matched the reference in both orders on two views.

## 6. Separating when to act from what to change

We kept Qwen3 4B and split the task into two questions.

1. **Should we intervene?** Python labels each standalone stage. `FULL` means replicas equal the cap, `BACKLOG` means queue depth exceeds the threshold, and `COMPUTE` means work time exceeds send time. The model checks whether all three labels occur on one row. A `NO` ends the tick with `HOLD`.
2. **Which change should we submit?** After `YES`, the conversation continues with edges, fused stages, capacity estimates and permitted changes from the same snapshot. The model must select a change. On these traces, a fused topology offers exactly one split. Only the four fusion views test selection between two targets.

| 4B strategy | Interventions detected /6 | False alarms /18 | Exact fusions /4 | Exact splits /2 | Exact decisions /24 |
|---|---:|---:|---:|---:|---:|
| One call, rules | 6 | 18 | 3 | 2 | 5 |
| Two calls, no examples | 0 | 0 | 0 | 0 | 18 |
| Two calls, four YES/NO examples | 6 | 0 | 3 | 2 | **23** |

The first two-step version always answered `NO`. Adding two positive and two negative synthetic examples changed the result. Across three passes and both cache settings the only mismatch was at **10.571 s on reverse**. The model chose `maple → ash` while the cloud agent chose `ash → elm`. Reversing the candidates preserved three of four choices, including the mistaken one. Only two of four matched the reference in both orders.

### What the second call costs

These are measured times for `two-step-examples`. Counts are repetitions of the same 24 views in each cache mode.

| Measurement | Samples per mode | Cached median | Cached p95 | Uncached median |
|---|---:|---:|---:|---:|
| Hold decision | 54 | 220 ms | 299 ms | 928 ms |
| Second call alone | 18 | 688 ms | 735 ms | 1,540 ms |
| Complete intervention decision | 18 | 979 ms | 1,032 ms | 2,466 ms |
| Snapshot to simulated submission | 18 | **985 ms** | **1,058 ms** | 2,471 ms |

With caching, 17/18 simulated submissions finished in under one second. Without caching, 0/18 did. The overall cached decision median of 222 ms mostly reflects holds. Comparing 6.727 s live with 0.985 s in replay gives a **6.8× ratio** between the observed medians. The local path also changes the prompt, history, orchestration and submission environment.

## 7. Live Qwen3 4B · the first wrong fusion changed later decisions

We ran `two-step-examples` with Q8_0 on Metal, caching enabled, a 10 s period and `--apply`. The agent can preload the model, wait for a responsive `control.sock` under `--log-dir` and stay attached to that run. The first attempt hit a broken pipe after waiting. The client now reconnects before each decision while the server keeps the model loaded. Only completed runs with local decision journals appear below.

| Run | Committed changes | Median snapshot to submit | Phase-two event p99 | Completed migration |
|---|---:|---:|---:|---|
| Forward · `run_20261220_213958` | 3 | 1.016 s | 4.09 s | Yes |
| Forward · `run_20261220_214650` | 3 | 0.923 s | 3.70 s | Yes |
| Reverse · `run_20261220_220727` | 13 | 1.023 s | 14.07 s | No |

Both forward runs finished close to the capacity heuristic's 3.72 s phase-two p99 and below the cloud mechanics run's 5.26 s. All three local runs admitted and delivered 1,820,040 events each with matching stage counts and no failed or rejected changes. Both forward runs lack CPU samples. Submission times pair the snapshot in `slm_decisions.jsonl` with the accepted submission in `control.jsonl` by action ID.

**Reverse exposed the limit of replay.** Once Qwen chose `maple → ash` instead of `ash → elm`, the next snapshot differed from the cloud trace. Qwen alternated seven fusions with six splits. It fused `maple → ash` three times early and `ash → elm` four times later, including during drain. All seven choices had the higher estimated fused capacity. **None included the saturated stage** under the three-label check in section 6. This pattern is consistent with prioritizing absolute capacity, but the answers alone cannot establish why Qwen chose each pair.

The reverse p99 was close to autoscaling alone (15.21 s) and well above the cloud mechanics agent (5.18 s) and symmetric heuristic (3.84 s). The local agent submitted quickly, yet those submissions repeatedly changed the topology without resolving the bottleneck.

## 8. Can Qwen decide from raw telemetry?

A direct Python check of the three labels matched all 24 reference act-or-wait decisions. To see what Qwen could infer independently, we removed those labels and the Python capacity estimates. P1–P4 receive numeric replica counts and caps, queue depths and thresholds, work and send times, event rates, edges and candidate states. Python still enforces legal commands for the observed topology generation. Every available target and `HOLD` remain options.

| Prompt | What Qwen receives | Fuse /4 | Split /2 | Hold /18 | Exact /24 | Cached decision median |
|---|---|---:|---:|---:|---:|---:|
| P0 · `two-step-examples` | Labels, examples and a separate gate | 3 | 2 | 18 | 23 | 222 ms |
| P1 · `raw` | Raw measurements and topology mechanics | 3 | 2 | 0 | 5 | 649 ms |
| P2 · `raw-formulas` | P1 plus capacity formulas | 2 | 2 | 0 | 4 | 666 ms |
| P3 · `raw-history` | P1 plus previous recorded action and status | 2 | 2 | 0 | 4 | 661 ms |
| P4 · `raw-diagnosis` | P1 with a separate bottleneck question first | 4 | 2 | 0 | 6 | 949 ms |

P1 is the control for P2–P4. Each ran once per cache mode on the same 24 snapshots. P0 reuses the three-pass experiment and differs in both input format and decision procedure. **All four raw prompts intervened on every view.** P4 matched all six recorded changes but also acted on all 18 holds. It selected a split on all three views where it diagnosed `NONE`.

Three further checks used uncached replay. We reversed candidate order and renumbered both pairs on the four cloud fusion views, replayed the seven fusion snapshots from Qwen's own reverse run and sampled the first three decisions at each load level on the original M100 DAG.

| Prompt | Cloud fusion matched in both candidate orders /4 | Reverse fusion included saturated stage /7 | M100 holds matched /7 | M100 fusions matched /2 |
|---|---:|---:|---:|---:|
| P0 | 2 | 0 | 7 | 1 |
| P1 | 2 | 3 | 0 | 2 |
| P2 | 1 | 3 | 0 | 2 |
| P3 | 0 | 4 | 0 | 2 |
| P4 | 2 | 4 | 0 | 2 |

These scores answer different questions. The cloud and M100 columns measure agreement with recorded actions. The reverse column checks whether the chosen pair contains the stage at replica cap, above queue threshold and spending more time working than sending. That check is a diagnostic proxy. Only a live trial can measure the resulting event latency.

## 9. Why did P4 keep naming `sink`?

P4 asks which stage limits the pipeline. Any stage or `NONE` is a valid diagnosis, even when the stage has no legal fusion. The second question separately allows `HOLD`, `FUSE 0` (`maple → ash`) or `FUSE 1` (`ash → elm`) on these snapshots. The original P4 replay named `sink` seven times and submitted no live commands. The measured saturated stage was `elm` on the first three snapshots and `maple` on the last four.

The [stage-name probe](../bench/poster/probe_stage_names.py) replayed those seven snapshots in 14 presentations each, with caching off. We kept measurements, connectivity, pair indices and legal actions fixed. We mapped all answers back to the original stages before scoring.

| Presentation | Trials | Diagnosed saturated stage | Fusion included saturated stage |
|---|---:|---:|---:|
| Original names and rows | 7 | 0/7 | 4/7 |
| Original names, four other row orders | 28 | 3/28 | 18/28 |
| A–E names, original rows | 7 | 0/7 | 5/7 |
| A–E names, four other row orders | 28 | 12/28 | 25/28 |
| Swap the name `sink` with each other stage | 28 | 9/28 | 15/28 |

- **Row order mattered.** With names fixed, changing the order changed 11 of 28 diagnoses and 16 of 28 actions. Each stage occupied every row once across the five orders.
- **Names mattered too.** With row order matched, replacing names with A–E changed 28 of 35 diagnoses and 18 of 35 actions. When `sink` moved to `ingest` or `maple`, Qwen followed the literal name in 7/7 cases each. When it moved to `ash` or `elm`, Qwen followed it in 0/7 cases each.
- **A matching action can hide a missed diagnosis.** The strongest group included the saturated stage in 25/28 fusions but identified it in only 12/28 diagnoses. These 98 trials reuse seven states from one chain. They cannot establish generalization to new DAGs or a latency improvement.

## 10. What to test next

1. Use anonymous numeric stage IDs and a consistent topological order. Keep raw telemetry, all admissible targets and `HOLD`. Test equivalent renamings and alternate valid orders on branches.
2. Compare thinking off and on with identical snapshots and legal final answers. A thinking-enabled test must allow generation before the final answer constraint takes effect. Record generated tokens, decision latency, missed holds and target selection separately.
3. Freeze the prompts before testing fresh seeds, stable loads, both migration directions and branching DAGs. Repeat live runs against the symmetric heuristic at the same polling period. Track phase-two event p99, migration timing, unnecessary changes, resource use and delivery counts.

These comparisons are pending. The earlier 125-run plan for forward and three M100 loads was dry-run only.

## Reproduction and evidence

See the [benchmark guide](../bench/poster/README.md) for setup, live pilots and the full comparison commands. From the repository root, set `MODEL` to the local Qwen3 4B Q8_0 GGUF path. The following replay commands use saved journals and cannot modify a live pipeline.

```sh
python3 bench/poster/replay_slm.py --prompt two-step-examples --check
python3 bench/poster/replay_slm.py --model "$MODEL" --prompt two-step-examples --reps 3
python3 bench/poster/order_slm.py --model "$MODEL" --prompts two-step-examples --out logs/slm/new-order
python3 bench/poster/replay_slm.py --model "$MODEL" --prompt raw-diagnosis --reps 1
python3 bench/poster/probe_stage_names.py --model "$MODEL" \
  --run-dir logs/q4rev-06d73w6i/run_20261220_220727 --out logs/slm/new-name-probe
```

The local results below are Git-ignored. A fresh checkout needs the pilot journals to replay these specific snapshots. The [comparison script](../bench/poster/compare_slm.py) reads free-decision directories and verifies timestamps, generations and targets.

| Evidence | Repository-relative path |
|---|---|
| Original M100 campaign | `log_poster/summary_arms.csv` and `log_poster/summary_runs.csv` |
| Live pilots | `logs/pilot/runs.csv` and `logs/rev/runs.csv` |
| Synthetic 30-repetition timings | `logs/slm/20261220-191704-086476/summary.csv` |
| Model sizes and forced timings | `logs/slm/size-comparison/` |
| Prompt comparisons and ordering | `logs/slm/prompt-comparison/` and `logs/slm/prompt-comparison-4b/` |
| Two-step summaries | `logs/slm/two-step-4b/` contains `comparison.csv`, `actions.csv` and `timings.csv` |
| Two-step raw replays | `logs/slm/replay-20261220-213318-894333/` and `logs/slm/replay-20261220-213418-917492/` |
| Two-step order probe | `logs/slm/two-step-examples-4b/order.csv` |
| Live forward Qwen runs | `logs/q4-bqhjd0t7/run_20261220_213958/` and `logs/qwen4b/run_20261220_214650/` |
| Live reverse Qwen run | `logs/q4rev-06d73w6i/` contains `analysis.json`, `comparison.csv`, `choices.csv` and the run directory |
| P0–P4 comparisons | `logs/slm/dag-ablation-4b/` contains `summary.csv`, `comparison.csv`, `order.csv`, `reverse-probe.csv` and `m100.csv` |
| Stage names and row order | `logs/slm/stage-names-4b/trials.csv` and `logs/slm/stage-names-4b/summary.csv` |
