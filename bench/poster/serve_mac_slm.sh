#!/bin/sh
# Start llama-server on this Mac (Metal, caffeinated) and optionally reverse-forward
# it to a remote Linux Epico server over SSH.
#
# Usage:
#   MODEL=/path/to/Qwen3-4B-Q8_0.gguf ./bench/poster/serve_mac_slm.sh [user@remote-server]
set -eu

SERVER="${SERVER:-$HOME/.unsloth/llama.cpp/build/bin/llama-server}"
LOCAL_PORT="${LOCAL_PORT:-8080}"
REMOTE_PORT="${REMOTE_PORT:-18080}"

if [ -z "${MODEL:-}" ]; then
  MODEL=$(find "$HOME/.cache/huggingface/hub" -name "Qwen3-4B-Q8_0.gguf" 2>/dev/null | head -n 1 || true)
fi
if [ -z "${MODEL:-}" ] || [ ! -f "$MODEL" ]; then
  echo "Set MODEL=/path/to/model.gguf" >&2
  exit 1
fi

cleanup() {
  if [ -n "${LLAMA_PID:-}" ]; then
    kill "$LLAMA_PID" 2>/dev/null || true
    wait "$LLAMA_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT INT TERM

echo "Starting caffeinated llama-server on 127.0.0.1:${LOCAL_PORT} with $(basename "$MODEL") ..." >&2
caffeinate -dims "$SERVER" \
  -m "$MODEL" \
  --host 127.0.0.1 --port "$LOCAL_PORT" \
  --offline --no-webui \
  -np 1 -c 4096 -dev MTL0 -ngl 99 -fa on --cache-ram 0 &
LLAMA_PID=$!

i=0
until curl -fsS "http://127.0.0.1:${LOCAL_PORT}/health" >/dev/null 2>&1; do
  i=$((i + 1))
  if ! kill -0 "$LLAMA_PID" 2>/dev/null || [ "$i" -ge 300 ]; then
    echo "llama-server failed to become healthy on 127.0.0.1:${LOCAL_PORT}" >&2
    exit 1
  fi
  sleep 0.2
done
echo "Metal llama-server ready at 127.0.0.1:${LOCAL_PORT}." >&2

if [ $# -ge 1 ]; then
  REMOTE_HOST="$1"
  echo "Opening SSH reverse tunnel ${REMOTE_HOST} (127.0.0.1:${REMOTE_PORT}) -> Mac (127.0.0.1:${LOCAL_PORT}) ..." >&2
  echo "On ${REMOTE_HOST}, run:" >&2
  echo "  export EPICO_SLM_ENDPOINT=127.0.0.1:${REMOTE_PORT}" >&2
  echo "  python3 bench/poster/run.py --out logs/server_slm --workloads fs reverse --policies none symmetric local_slm" >&2
  ssh -N \
    -o ServerAliveInterval=15 \
    -o ServerAliveCountMax=3 \
    -o ExitOnForwardFailure=yes \
    -R "127.0.0.1:${REMOTE_PORT}:127.0.0.1:${LOCAL_PORT}" \
    "$REMOTE_HOST"
else
  echo "No SSH host passed; keeping local endpoint 127.0.0.1:${LOCAL_PORT} open (Ctrl+C to stop)." >&2
  wait "$LLAMA_PID"
fi
