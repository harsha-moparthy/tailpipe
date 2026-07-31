# tailpipe RUNBOOK

Operating a telemetry pipeline whose failure modes are quiet: a dropped
must-keep trace, a double-counted retry, a prompt on disk that should not be
there. The governing invariant: **spend is accounted for every accepted span
exactly once, before sampling; nothing reaches disk before its payload
policy; and every sampling decision is written down.** When in doubt, run the
verifiers — they are the source of truth about whether the pipeline is lying.

## 1. Start / stop

```bash
make build
./bin/tailpiped -config configs/tailpiped.json
# SIGINT/SIGTERM: drains buffers, flushes decision log and segments, exits.
```

Config is JSON with `DisallowUnknownFields`: a typo'd knob fails boot loudly
instead of silently defaulting. Prices and money thresholds are decimal
strings; a price that does not divide to exact picodollars per token refuses
to load.

## 2. Health surface

| endpoint | what it tells you |
|---|---|
| `GET /healthz` | process is up |
| `GET /metrics` | Prometheus text: queue depths, 429s, dup spans, decided/kept, ingest latency histogram |
| `GET /api/spend` | per-tenant and per-(tenant,model) spend, duplicates absorbed, unpriced spans |
| `GET /api/stats` | sampler counters (salvaged, early, late), storage bytes per tenant, payload audit |
| `GET /api/traces/{hex}` | the stored trace, post-policy |
| `POST /api/drain` | quiesce: decide everything buffered, flush (load-test tool, not production) |

## 3. Alarms worth paging on, and what they mean

**`tailpipe_ingest_rejected_429_total` rising.** The pipeline is shedding at
the edge. This is the designed behavior under burst — clients retry and the
dedupe absorbs them — but sustained growth means undersized queues or a slow
store. Check `tailpipe_store_queue_depth` first: if it is pinned at capacity,
the disk (or seal gzip) is the bottleneck; queue depths upstream are the
symptom.

**`salvaged_traces` > 0.** Must-keep signals are arriving after the decision
window closed. The 100% retention guarantee has degraded to salvage (partial
traces, flagged) for those traces. Raise `decision_wait_ms` above the real
p100 trace duration + export delay, and check for an SDK exporting with long
flush intervals.

**`early_decisions` > 0.** The trace buffer hit its memory bound and decided
old traces early — retention may have missed a late must-keep signal. Either
raise `max_buffered_traces` / `max_buffered_mb` or lower `decision_wait_ms`;
buffered ≈ rate × wait is the sizing rule.

**`unpriced_spans` > 0.** A model is emitting usage with no configured price.
Its tokens are counted, its cost is zero, and the bill is under-stated until
the price table is updated. This is a config gap, not data loss.

**Quarantine tenant appearing in `/api/spend`.** Services are exporting
without `tenant.id` resource attributes. The spend is visible under
`(unattributed)`; fix the SDK resource, not the pipeline.

**`duplicate_spans` growing faster than retries should explain.** Either a
client is stuck in a retry loop (check its 429 rate) or the dedupe rotation
window is shorter than the client retry horizon — in which case a very late
retry would double-count. `dedupe_rotation_sec` must exceed the longest
client backoff; entries live between one and two rotations.

## 4. Verifying the books

The verifiers run against any live run's artifacts:

```bash
./bin/verify retention -truth truth.jsonl -decisions run/decisions.jsonl
./bin/verify reconcile -expect expect.json -spend <(curl -s localhost:4318/api/spend)
./bin/verify leakscan  -config configs/tailpiped.json -store run/store
```

`reconcile` demands exact integer equality — spans, tokens, picodollars —
and treats a tenant the collector saw but the source of truth did not
(phantom spend) as a failure, same as a shortfall. There is no epsilon. If it
fails by a tiny amount, do not add one; something is double-counting or
dropping, and the dedupe/duplicate counters will say which.

`leakscan` requires the raw-tenant positive control: if it reports zero
canaries everywhere, the scan is broken, not the pipeline clean.

## 5. Known sharp edges

- **Decision log is append-only JSONL, flushed every sweep (100ms).** A hard
  kill can lose the last ~100ms of decisions; the spans themselves are not
  lost (storage flushes independently), but the verifier will count those
  traces as undecided.
- **`/api/drain` stalls ingest** while it force-decides the buffer. It exists
  so load runs can be verified deterministically; do not wire it to anything
  automatic.
- **Segment sealing swaps raw JSONL for gzip.** Point-reads on the active
  segment are offset-indexed and fast; reads from sealed segments scan the
  gzip stream. Query-heavy deployments would add a per-segment trace index;
  this store's job here is bounded cost with queryability, and the trade is
  measured, not hidden.
- **Restart forgets the in-memory trace index and dedupe set.** Spans
  redelivered across a restart will double-count, and previously stored
  traces are not query-served. Single-run lifecycle is a stated scope limit.
