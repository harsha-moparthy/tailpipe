#!/usr/bin/env bash
# The measured run behind results/: three scenarios against one collector
# binary, each fully verified (retention, reconciliation, leak scan).
#
#   sustained  fixed 3,000 traces/s for 60s with 5% redelivery injection
#   burst      2,000 -> 12,000 -> 2,000 traces/s; backpressure observed
#              from the client side (429s, retries) and collector side
#              (queue depths), with zero accounting loss
#   capacity   unthrottled: the max span rate this workstation sustains
#
# Every scenario writes client stats, collector stats, spend, decisions,
# truth, and the three verifier reports into $RESULTS_DIR/<scenario>/.
set -euo pipefail
cd "$(dirname "$0")/.."

RESULTS_DIR="${RESULTS_DIR:-results/run-$(date -u +%Y%m%d-%H%M%S)}"
mkdir -p "$RESULTS_DIR"

run_scenario() {
  local name="$1"; local sizing="$2"; shift 2
  local out="$RESULTS_DIR/$name"
  local run="run/bench-$name"
  rm -rf "$run" && mkdir -p "$run" "$out"

  local cfg="$run/config.json"
  python3 - "$cfg" "$run" "$sizing" <<'PY'
import json, sys
c = json.load(open("configs/tailpiped.json"))
c["listen"] = "127.0.0.1:0"
c["storage_dir"] = sys.argv[2] + "/store"
c["decision_log"] = sys.argv[2] + "/decisions.jsonl"
if sys.argv[3] == "small":
    # Deliberately undersized: the point of this sizing is to force the
    # ingest queue to overflow so backpressure is demonstrated, not assumed.
    c["ingest"].update(queue_batches=8, workers=2, store_workers=1,
                       sampler_queue_spans=8192)
json.dump(c, open(sys.argv[1], "w"), indent=2)
PY

  ./bin/tailpiped -config "$cfg" > "$run/collector.log" 2>&1 &
  local pid=$!
  local addr=""
  for i in $(seq 1 50); do
    addr=$(sed -n 's/^tailpiped listening on \([^ ]*\).*/\1/p' "$run/collector.log" || true)
    [ -n "$addr" ] && break
    sleep 0.1
  done
  [ -n "$addr" ] || { echo "collector did not boot for $name"; cat "$run/collector.log"; exit 1; }

  echo "== $name (collector at $addr) =="
  /usr/bin/time -l ./bin/aigen -target "http://$addr" -config "$cfg" \
    "$@" \
    -truth "$run/truth.jsonl" -expect "$run/expect.json" \
    -client-stats "$out/client-stats.json" > /dev/null 2> "$out/time.txt"

  curl -sf -X POST "http://$addr/api/drain" > /dev/null
  curl -sf "http://$addr/api/spend"   > "$out/spend.json"
  curl -sf "http://$addr/api/stats"   > "$out/stats.json"
  curl -sf "http://$addr/metrics"     > "$out/metrics.prom"

  ./bin/verify retention -truth "$run/truth.jsonl" -decisions "$run/decisions.jsonl" > "$out/retention.md"
  ./bin/verify reconcile -expect "$run/expect.json" -spend "$out/spend.json"        > "$out/reconcile.md"
  ./bin/verify leakscan  -config "$cfg" -store "$run/store"                         > "$out/leakscan.md"

  du -sk "$run/store" | awk '{print $1*1024}' > "$out/store-bytes.txt"
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  tail -3 "$out/retention.md" | head -1
  tail -1 "$out/reconcile.md"
  tail -1 "$out/leakscan.md"
  echo
}

run_scenario sustained default -phases '60s@3000' -batch 50 -conns 8 -tenants 8 -dup 0.05 \
  -mix 'error=0.01,high_cost=0.02,slow=0.02,flagged=0.005'

run_scenario burst default -phases '15s@2000,10s@12000,15s@2000' -batch 50 -conns 12 -tenants 8 -dup 0.02 \
  -mix 'error=0.01,high_cost=0.02,slow=0.02,flagged=0.005'

# Undersized collector (8-batch queue, 2 workers) under an aggressive flood:
# the run passes only if every shed batch was retried and absorbed
# exactly-once — backpressure with zero accounting loss.
run_scenario pressure small -phases '20s@12000' -batch 50 -conns 12 -tenants 8 \
  -mix 'error=0.01,high_cost=0.02,slow=0.02,flagged=0.005'

run_scenario capacity default -traces 200000 -batch 100 -conns 12 -tenants 8 \
  -mix 'error=0.01,high_cost=0.02,slow=0.02,flagged=0.005'

# Environment for the write-up.
{
  echo "date_utc: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "go: $(go version)"
  echo "hw: $(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -m), $(sysctl -n hw.ncpu 2>/dev/null) cores, $(($(sysctl -n hw.memsize 2>/dev/null || echo 0)/1024/1024/1024)) GB"
  echo "os: $(uname -sr)"
} > "$RESULTS_DIR/environment.txt"

echo "results in $RESULTS_DIR"
