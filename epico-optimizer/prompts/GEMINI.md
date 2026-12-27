# Gemini Decision 2 Prompt (Epico Optimizer)

Instructions sent to **Gemini Decision 2** (`google/gemini-decision-2` / `gemini-decision-2`) alongside the JSON snapshot from `epico ctl state --view topology`.

Placeholders like `{a}`, `{b}`, `{fused_name}`, `{pg_hint}`, `{name}`, `{bn}`, `{unlock_hint}` are filled dynamically from the live topology snapshot.

## primary_action
Select the best topology action for this pipeline snapshot. When a fused stage exists and `bottleneck.stage` is a DIFFERENT stage (especially when an unavailable fusible pair involves `bottleneck.stage`), split the fused stage to unlock fusing with the bottleneck. When unfused, fuse the pair with `contains_bottleneck: true` and the highest `pipeline_gain > 1.0`. Ignore queues on stages marked `backpressured: true`. Otherwise choose hold.

## primary_hold
Keep the current topology unchanged because either no stage is saturated or the bottleneck is already inside a fused stage.

## fuse_question
Should stages '{a}' and '{b}' be fused right now{pg_hint}? Prefer fusing only pairs that contain the bottleneck and give pipeline_gain > 1.0.

## fuse_option
Fuse stages {a} and {b} into {fused_name}{pg_hint} to eliminate the edge queue and raise end-to-end throughput if it contains the bottleneck.

## split_unlocks_bottleneck
Split {fused_name} into {a} and {b}{unlock_hint} because the bottleneck stage '{bn}' is NOT '{fused_name}', so keeping '{fused_name}' fused prevents fusing with the real bottleneck.

## split_default
Split {fused_name} back into {a} and {b}{unlock_hint}. Only do this if the bottleneck moved outside '{fused_name}' or independent scaling is needed.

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
Looking at `history` and `current`, has the bottleneck or fusion opportunity remained consistent across multiple recent polls (a sustained regime shift) rather than spiking briefly, oscillating, or being a micro-burst?

## thrash_risk
Given `since_last_morph_s`, `recent_morphs`, and `history`, is there a high risk that triggering a stop-the-world morph right now will cause thrashing, oscillate back soon, or hurt tail latency without enough payback time?

## policy_aligned
Active operator policy: "{policy}". Taking the trade-offs in `current`, `history`, and `recent_morphs` into account, does triggering a topology morph right now align with this policy?
