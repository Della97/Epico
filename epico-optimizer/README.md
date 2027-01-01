# Epico Dual-Agent Control Loop (`epico-optimizer`)

Detached, stdlib-only implementation of Epico's **Logical Agent** and **Physical Agent** speaking exclusively through the single admitted **Control API** (`control.sock` or TCP `EPICO_CONTROL_TCP`), while optionally exchanging TTL-bounded advisory hints over the **Hint Bus**.

## Architecture

- **`Logical Agent` (`logical-agent/logical_agent.py`, `role="logical"`):**
  - Closed grammar: `fuse`, `split`, `hold`
  - Reads `state --view topology` and `intents`
  - Emits hints: `prefer_colocate`, `prefer_keep_apart`, `fusion_plan`, `unscalable_bottleneck`
  - Modes: `--mode rule` (deterministic), `--mode llm` (shortlisted structured-JSON selector with deterministic fallback), `--mode replay` (deterministic recorded-response replay)
- **`Physical Agent` (`physical-agent/physical_agent.py`, `role="physical"`):**
  - Closed grammar: `set-scaling`, `move`, `hold`
  - Reads `state --view deployment` and `intents`
  - Runs two timescales in one process:
    1. **Fast Scaling Loop:** tunes `ScalingTable` (`min`, `max`, `queue_up`), reclaims donor budget slots, and detects `spsc` / budget / host ceilings.
    2. **Slow Placement Planner:** scores cross-host `move` actions across host relief, `zmq` traffic savings, and `prefer_colocate` hints, while respecting `prefer_keep_apart` and `fusion_plan`.
  - Emits hints: `pressure_split_candidate`, `colocate_feedback`, `scale_ceiling_hit`, `host_drain_notice`, `cluster_slack`
- **`Hint Bus` (`common/hints.py`):**
  - `--hint-bus udp`: fire-and-forget UDP unicast across distributed cluster nodes (`--hint-bind` / `--hint-peer`)
  - `--hint-bus spool`: zero-port atomic JSONL spool (`<run_dir>/hints_bus.jsonl`) for single-machine runs
  - `--hint-bus off`: standalone / no-hint ablation arm

## Quick Usage

### 1. Run both agents locally (Unix socket + spool Hint Bus)
```bash
python3 epico-optimizer/run_both.py --run-dir logs/run_<ts>
```

### 2. Distributed / multi-host TCP Control API + UDP Hint Bus
```bash
# Machine A (Physical Agent)
python3 epico-optimizer/physical-agent/physical_agent.py \
  --addr <coordinator_ip>:9100 --token "$EPICO_CONTROL_TOKEN" \
  --hint-bus udp --hint-bind 0.0.0.0:19122 --hint-peer <logical_ip>:19121 \
  --host-caps node-1:16,node-2:16

# Machine B (Logical Agent)
python3 epico-optimizer/logical-agent/logical_agent.py \
  --addr <coordinator_ip>:9100 --token "$EPICO_CONTROL_TOKEN" \
  --hint-bus udp --hint-bind 0.0.0.0:19121 --hint-peer <physical_ip>:19122
```

### 3. No-hint ablation (`--hint-bus off`)
```bash
python3 epico-optimizer/run_both.py --run-dir logs/run_<ts> --hint-bus off
```

## Outputs & Provenance
Each run writes structured JSONL logs under `<run_dir>`:
- `logical_agent.jsonl` & `physical_agent.jsonl` (every tick's state metadata, active hints, emitted hints, `triggered_by_hints`, `submit` response, and `result` outcome)
- `hints_bus.jsonl` (complete wire capture of advisory hints)
- `agent.log` (human-readable feed tailed live by `epico ctl`)
