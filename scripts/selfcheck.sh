#!/usr/bin/env bash
# End-to-end self-check: boots the collector, drives a known trace mix with
# redelivery injection through it, drains, and verifies all three claims.
# Used by CI on every push; small enough to finish in ~30s.
set -euo pipefail
cd "$(dirname "$0")/.."

RUN=run/selfcheck
rm -rf "$RUN" && mkdir -p "$RUN"

CFG="$RUN/config.json"
# Derive a run-local config from the checked-in one (storage under $RUN).
python3 - "$CFG" <<'PY' 2>/dev/null || node -e '
const fs=require("fs");
const c=JSON.parse(fs.readFileSync("configs/tailpiped.json","utf8"));
c.listen="127.0.0.1:0"; c.storage_dir="run/selfcheck/store";
c.decision_log="run/selfcheck/decisions.jsonl";
c.sampling.decision_wait_ms=1000;
fs.writeFileSync(process.argv[1],JSON.stringify(c,null,2));' "$CFG"
import json, sys
c = json.load(open("configs/tailpiped.json"))
c["listen"] = "127.0.0.1:0"
c["storage_dir"] = "run/selfcheck/store"
c["decision_log"] = "run/selfcheck/decisions.jsonl"
c["sampling"]["decision_wait_ms"] = 1000
json.dump(c, open(sys.argv[1], "w"), indent=2)
PY

./bin/tailpiped -config "$CFG" > "$RUN/collector.log" 2>&1 &
COLLECTOR=$!
trap 'kill $COLLECTOR 2>/dev/null || true' EXIT

# Wait for boot and learn the bound port from the log.
for i in $(seq 1 50); do
  ADDR=$(sed -n 's/^tailpiped listening on \([^ ]*\).*/\1/p' "$RUN/collector.log" || true)
  [ -n "${ADDR:-}" ] && break
  sleep 0.1
done
[ -n "${ADDR:-}" ] || { echo "collector did not boot"; cat "$RUN/collector.log"; exit 1; }

./bin/aigen -target "http://$ADDR" -config "$CFG" \
  -traces 20000 -batch 50 -conns 8 -tenants 8 -dup 0.05 \
  -mix 'error=0.01,high_cost=0.02,slow=0.02,flagged=0.005' \
  -truth "$RUN/truth.jsonl" -expect "$RUN/expect.json" \
  -client-stats "$RUN/client.json" > /dev/null

curl -sf -X POST "http://$ADDR/api/drain" > /dev/null
curl -sf "http://$ADDR/api/spend"  > "$RUN/spend.json"
curl -sf "http://$ADDR/api/stats"  > "$RUN/stats.json"

echo "== retention =="
./bin/verify retention -truth "$RUN/truth.jsonl" -decisions "$RUN/decisions.jsonl"
echo
echo "== reconcile =="
./bin/verify reconcile -expect "$RUN/expect.json" -spend "$RUN/spend.json"
echo
echo "== leakscan =="
./bin/verify leakscan -config "$CFG" -store "$RUN/store"
echo
echo "SELF-CHECK PASS"
