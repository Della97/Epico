# m100-telemetry — Marconi100 HPC Telemetry & Anomaly Triage DAG

Real-world streaming benchmark driven by CINECA's **Marconi100 Tier-0 supercomputer** job power dataset (**PM100**, derived from *M100 ExaData*, Borghesi et al., *Scientific Data* 2023; Zenodo DOI [`10.5281/zenodo.10127767`](https://zenodo.org/records/10127767)).

## Topology

```text
                      ┌─► calibrate ────► anomaly_seal ──┐  Branch A (heavy: RBF + SHA-256)
M100 ──► ingest ──────┤                                  ├──► join ──► format ──► sink
                      └─► check_bounds ─► tag_alert ─────┘  Branch B (light: hard limits)
```

Three declared `fusible:` pairs:
1. **`calibrate -> anomaly_seal`** *(true bottleneck)* — asymmetric compute (`calibrate` evaluates a 384-center RBF power-profile model; `anomaly_seal` computes risk severity + 144-round SHA-256 audit sealing). Under a fixed `2 + 2` replica budget, `calibrate`'s slots sit stranded while `anomaly_seal` saturates; fusing pools all 4 workers and removes the intermediate edge.
2. **`check_bounds -> tag_alert`** *(decoy)* — lightweight electrical/thermal envelope check + FNV-1a alert tagging; never saturates under this trace.
3. **`format -> sink`** *(decoy)* — lightweight egress stages.

## Dataset (`data/`)

- `data/job_table.parquet` *(gitignored, 274 MB)* — raw PM100 Parquet table from Zenodo (`231,238` Marconi100 jobs, May–Oct 2020).
- `data/m100_rates.csv` *(tracked, 3 KB)* — 180-second arrival-rate curve extracted from a real 30-hour Marconi100 production window (`2020-06-25 12:56 UTC` → `2020-06-26 18:56 UTC`, 600× time-compressed: 10 min → 1 s; `121`–`295` concurrent active jobs).
- `data/m100_payloads.csv` *(tracked, 2.9 MB)* — 50,000 real chronological 20-second per-node power telemetry samples (`node_id`, `partition`, `job_state`, `job_id`, `num_nodes`, `num_gpus`, `node_power_w`, `cpu_power_w`, `mem_power_w`, `is_anomaly`) from those exact jobs.
- Regenerate the CSVs from `job_table.parquet` anytime via `python3 examples/m100-telemetry/prep_m100.py`.

## Operating Regimes

| Config | Peak Rate | Regime | Expected Agent Behavior |
|---|---:|---|---|
| `pipeline_low.yaml` | 12,000 ev/s | Under-loaded (~63% unfused ceiling) | **Hold** (0 morphs) |
| `pipeline.yaml` | 25,000 ev/s | Bursty transition (~132% unfused / ~69% fused) | **Fuse `calibrate -> anomaly_seal`** once and hold |
| `pipeline_overload.yaml` | 42,000 ev/s | Over-saturated (~115% fused ceiling) | **Fuse `calibrate -> anomaly_seal`** for max throughput |

## Run

```bash
# Terminal 1 (shows live dashboard automatically on a TTY; press `l` to toggle logs)
epico run --config examples/m100-telemetry/pipeline.yaml --project-root .

# Terminal 2 (optional LLM optimizer — guided or blinded prompt)
python3 agents/fuse/loop.py --provider openai --model <model-id> --period 10
python3 agents/fuse/loop.py --provider openai --model <model-id> --period 10 \
  --prompt agents/fuse/PROMPT_mechanics.md
```
