# Jev Prompt (Epico Optimizer)

Instructions sent to **Jev** (`typesafe-ai/jev` / `jev-1.16.0`) alongside the JSON snapshot from `epico ctl state --view topology`.

Placeholders like `{a}`, `{b}`, `{fused_name}`, `{pg_hint}`, `{name}`, `{bn}`, `{unlock_hint}` are filled dynamically from the live topology snapshot.

## primary_action
Select the best topology action for this pipeline snapshot. First identify the true bottleneck stage: use `bottleneck.stage` when present, or otherwise infer it from raw stage stats as the non-backpressured stage with the highest utilization (`util`), highest per-event service time (`work_us`), and sustained queue pressure near its replica limit (ignore queues on stages marked `backpressured: true`). If the pipeline is comfortably below capacity (low utilization across stages and queues near zero), choose `hold`. When a fused stage exists and the true bottleneck is a DIFFERENT stage — especially when an unavailable fusible pair involves the bottleneck — split the fused stage to unlock fusing with the bottleneck. When unfused and the bottleneck is genuinely under load, fuse the eligible pair containing the bottleneck with the highest `pipeline_gain > 1.05` (or, if `pipeline_gain` is absent, with the adjacent partner that has the most spare capacity / lowest `util`). Otherwise choose `hold`.

## primary_hold
Keep the current topology unchanged because either no stage is genuinely saturated, the bottleneck is already inside a fused stage, or no eligible morph meaningfully relieves the bottleneck.

## fuse_question
Should stages '{a}' and '{b}' be fused right now{pg_hint}? Prefer fusing only when one of the two stages is the true bottleneck under real load and fusing them pools meaningful spare capacity (e.g., `pipeline_gain > 1.05` or a heavily loaded stage paired with a lightly loaded neighbor).

## fuse_option
Fuse stages {a} and {b} into {fused_name}{pg_hint} to eliminate the inter-stage edge queue and pool replicas behind the bottleneck.

## split_unlocks_bottleneck
Split {fused_name} into {a} and {b}{unlock_hint} because the bottleneck stage '{bn}' is NOT '{fused_name}', so keeping '{fused_name}' fused prevents fusing with the real bottleneck.

## split_default
Split {fused_name} back into {a} and {b}{unlock_hint}. Only do this when the bottleneck has clearly moved outside '{fused_name}' (especially to unlock another fusible pair) or independent scaling is needed.

## scale_question
What scaling action is best for stage '{name}' given its queue depth, capacity_eps, util, backpressured, is_bottleneck, replicas, and max?

## scale_hold
Keep stage '{name}' at its current scaling (including if only backpressured).

## scale_up
Scale up stage '{name}' (bottleneck or genuinely saturated, below max).

## scale_down
Scale down stage '{name}' (idle/underutilized, free pool needed).

## primary_scale_up
Increase replicas for bottleneck/busy stage '{name}' to drain its queue.

## primary_scale_down
Reduce replicas for underutilized stage '{name}' to free pool slots.

## is_sustained_shift
Looking at `history` and `current` (via `bn` when present, or the highest-utilization non-backpressured stage in `history[].stages` when raw), has the bottleneck stage and load regime remained consistent across multiple consecutive recent polls rather than just appearing, spiking briefly, or alternating between different stages? Answer high only for a sustained regime; answer low for a brand-new shift, short micro-burst, or oscillating bottleneck.

## thrash_risk
Assess the risk of **topology thrashing** from triggering a stop-the-world fuse/split right now, using `since_last_morph_s`, `recent_morphs`, and `history`. Risk is HIGH when a topology morph happened recently (small `since_last_morph_s` or multiple recent entries in `recent_morphs`) that would reverse or undo a recent choice (e.g., splitting a recently fused stage, or re-fusing the exact pair just split), when the bottleneck stage has been flipping back and forth in `history`, or when the pipeline is lightly loaded so a morph has little payback. Risk is LOW when `history` shows a steady, non-oscillating bottleneck under real load AND either (a) `recent_morphs` is empty or `since_last_morph_s` is large (e.g. > 20s), OR (b) the immediately preceding morph in `recent_morphs` was a `split` of a different pair and the next action is completing that transition by fusing the newly unlocked bottleneck pair (a `split -> fuse` switch to a new pair is one transition, NOT thrashing). Note that routine autoscaler replica adjustments (`pool_live` or per-stage `replicas` drifting gradually) are normal scaling, NOT topology thrashing.

## policy_aligned
Active operator policy: "{policy}". Evaluate whether triggering a topology morph right now aligns with this policy given `current`, `history`, and `recent_morphs`. Answer HIGH when a stage is genuinely saturated under a sustained bottleneck (high `util`, near/at its replica `max`, or sustained queue buildup across `history`) and `since_last_morph_s` is comfortable — including a `split` whose purpose is to unlock an `unavailable` fusible pair containing that bottleneck. Answer LOW when holding better serves "{policy}" — such as under low load with ample headroom, during a brief spike or oscillating bottleneck, or too soon after a recent morph.
