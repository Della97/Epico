#!/usr/bin/env bash
# 4-Host Hardware-Isolated Cluster Benchmark on `titanic` (Dual AMD EPYC 7551)
#
# Pins 4 Epico host processes + the external Logical & Physical Agents to 5
# disjoint EPYC Zeppelin NUMA dies (8 physical cores + private 16 MiB L3 cache
# + local DRAM controller per die; SMT siblings 64..127 excluded), with zero
# `sudo` or hypervisor emulation overhead:
#
#   host1  -> NUMA die 0 (Socket 0): cores 0,8,16,24,32,40,48,56   [Coordinator + ingress/sink]
#   host2  -> NUMA die 2 (Socket 0): cores 4,12,20,28,36,44,52,60  [Worker Node]
#   host3  -> NUMA die 4 (Socket 1): cores 1,9,17,25,33,41,49,57   [Worker Node]
#   host4  -> NUMA die 6 (Socket 1): cores 5,13,21,29,37,45,53,61  [Worker Node]
#   agents -> NUMA die 7 (Socket 1): cores 7,15,23,31,39,47,55,63  [Logical + Physical Agents]
#
# Usage (from repository root on titanic):
#   ./bench/titanic_4hosts.sh [CONFIG_YAML] [EXTRA_EPICO_CLUSTER_ARGS...]
#
# Examples:
#   # Default (fuse-split Titanic 32-replica workload with autonomous Logical + Physical agents):
#   ./bench/titanic_4hosts.sh
#
#   # Quick 15-second smoke test with generated in-process traffic:
#   EPICO_SOURCE_GEN=1 EPICO_SOURCE_COUNT=120000000 EPICO_SOURCE_SECONDS=15 \
#     ./bench/titanic_4hosts.sh examples/fusion-chain/pipeline_agent.yaml \
#     --placements "ingest=host1,normalize=host2,detect=host3,finalize=host4"

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$REPO_ROOT"

CONFIG="${1:-examples/fuse-split/pipeline_titanic_mpmc32.yaml}"
if [ "$#" -gt 0 ]; then
  shift
fi

EPICO_BIN="./target/release/epico"
if [ ! -x "$EPICO_BIN" ]; then
  echo "==> Building release epico CLI..."
  cargo build --release -p epico-cli
fi

# Generate dataset for fuse-split if running default config and data_90k is missing.
if [[ "$CONFIG" == *"fuse-split/pipeline_titanic_mpmc32.yaml" ]] && [ ! -f "examples/fuse-split/data_90k/rates.csv" ]; then
  if [ -f "examples/fuse-split/gen_data.py" ]; then
    echo "==> Generating fuse-split dataset..."
    (cd examples/fuse-split && python3 gen_data.py)
  fi
fi

PIN_MAP="host1=0,8,16,24,32,40,48,56@0;host2=4,12,20,28,36,44,52,60@2;host3=1,9,17,25,33,41,49,57@4;host4=5,13,21,29,37,45,53,61@6;agents=7,15,23,31,39,47,55,63@7"
DEFAULT_PLACEMENTS="ingest=host1,parse=host2,calibrate=host3,seal=host4,sink=host1"

# Allow caller to override placements via extra args; otherwise apply 4-host spread.
PLACEMENT_ARGS=()
if [[ " $* " != *" --placements "* ]]; then
  PLACEMENT_ARGS=(--placements "$DEFAULT_PLACEMENTS")
fi

AGENT_ARGS=(--with-agents --host-caps "host1:8,host2:8,host3:8,host4:8")
if [[ "${NO_AGENTS:-0}" == "1" ]]; then
  AGENT_ARGS=()
fi

export EPICO_CONTROL_STRICT_ROLE="${EPICO_CONTROL_STRICT_ROLE:-1}"

echo "==> Launching 4-host NUMA-pinned Epico cluster on titanic"
echo "    config:   $CONFIG"
echo "    pin-map:  $PIN_MAP"

exec "$EPICO_BIN" cluster \
  --config "$CONFIG" \
  --project-root "$REPO_ROOT" \
  --raw-logs \
  --nodes "host1,host2,host3,host4" \
  --pin-cores "$PIN_MAP" \
  "${PLACEMENT_ARGS[@]}" \
  "${AGENT_ARGS[@]}" \
  "$@"
