# tailpipe — a telemetry pipeline for AI traffic: tail sampling, payload privacy, exact spend attribution

**An OTLP trace collector for GenAI workloads, in zero-dependency Go, built around three verified claims. (1) Tail-based sampling kept 100.0000% of every must-keep class — error, high-cost, slow, and flagged traces, verified per-trace against generator ground truth over 800k+ traces — while cutting stored wire bytes 89.7% (98.4% on disk after segment compression). (2) Per-tenant AI spend reconciles _exactly_ against the load generator's source-of-truth ledger — every tenant, every (tenant, model) cell, to the picodollar — while absorbing 35,043 injected duplicate span deliveries without double-counting one of them. (3) Per-tenant payload privacy policies (raw / truncate / hash / drop) are enforced before disk and audited; a canary scan over every storage segment found zero leaks from protected tenants, with raw-tenant canaries as the positive control proving the scanner works. Sustained 3,000 traces/s (~11.6k spans/s) for 60s at 13.8ms p99 per 50-trace batch; unthrottled capacity 45,644 traces/s (~167k spans/s) on one workstation.**

> Suggested GitHub repo name: `tailpipe`

## Why this project exists

AI spans are fat. A single LLM call carries its prompt and completion — routinely 10–100x the bytes of an ordinary RPC span — and every serious AI product now emits them, following OpenTelemetry's GenAI semantic conventions. Storing all of it blows up the telemetry bill; head-sampling 10% of it throws away the one trace that mattered, because at the moment a head sampler decides, nobody knows yet whether the trace will error, hang, or cost $4. The vendors selling a fix (Datadog, Grafana, Honeycomb, Braintrust) all converge on the same architecture: buffer spans per trace, judge the finished trace, keep the interesting ones, and meter what you kept per tenant.

That architecture is easy to describe and full of traps: the trace whose error span arrives after the drop decision; the client retry that double-bills a tenant; the "cost dashboard" built from stored traces that under-reports spend by exactly the sampling rate; the prompt that ends up on disk for a tenant who never consented to payload capture. This project builds the pipeline and then attacks each of those traps with a verifier that fails the build if the claim does not hold.

## Zero dependencies, on purpose

The `go.mod` has no `require` block. OTLP/JSON decoding, the Prometheus exposition format, gzip segment storage, the HTTP surface — stdlib. A collector sits downstream of every AI request a company makes; its dependency tree is attack surface and its allocation behavior is its throughput. The subset of each protocol a collector needs is small enough to own and test properly. A practical consequence: `go build ./...` needs no module download, no lockfile, no network.

## The pipeline

```
              POST /v1/traces (OTLP/HTTP JSON, gzip ok)
                     │
              [bounded batch queue] ──full──► 429 + Retry-After
                     │
              ingest workers
                     │  per span: extract GenAI semconv, dedupe,
                     │  account spend  ◄── BEFORE sampling, always
                     ▼
              [bounded span queue]
                     │
              tail sampler (single goroutine, per-trace buffer)
                     │  window closes → classify → keep / drop
                     │  every decision appended to decisions.jsonl
                     ▼
              [bounded store queue]
                     │
              store workers: payload policy (audited) → JSONL segment
                     │  segment full → seal (gzip, raw removed)
                     ▼
              segments + trace index      /api/spend  /api/traces/{id}
```

### Accounting before sampling — the dashboard trap

A spend dashboard computed from *stored* traces under 90% tail-drop under-reports the boring majority — which is most of the bill — by roughly 90%. Here, every accepted span is metered at ingest, before and independently of the sampling decision. The verifier demands exact equality between the collector's `/api/spend` and the generator's own ledger: same spans, same tokens, same picodollars, per tenant and per (tenant, model) cell — and fails on phantom cells the collector invented as eagerly as on missing ones.

Two design commitments make exactness possible:

- **Integer money.** Every monetary value is an `int64` count of picodollars. Prices are configured as decimal strings in dollars per million tokens and converted once at load; a price that does not divide to an exact per-token picodollar amount is rejected at config load, not rounded. Overflow is an error, never a wrap.
- **Exactly-once over at-least-once.** OTLP clients retry on 429 and timeout, so the same span legitimately arrives twice. Spend is deduplicated by (trace ID, span ID) in a two-generation rotating set whose retention window is a stated deployment parameter (it must exceed the client retry horizon). The sustained run injected 35,043 duplicate span deliveries at 5% batch redelivery probability; the ledger absorbed all of them and reconciliation still closed exactly.

Spans with no `tenant.id` are attributed to a visible quarantine tenant rather than dropped — unattributed spend hidden by the pipeline is exactly the silent hole reconciliation exists to catch. Models with no configured price are counted (spans, tokens) at zero cost and surfaced in a counter, because inventing a price would corrupt the books and dropping the span would hide usage.

### Tail sampling, with its edges handled instead of hidden

Policy, in priority order: error traces, high-cost traces (summed GenAI span cost ≥ threshold — the *same* exact cost the ledger billed, so sampling and billing cannot disagree about what "expensive" means), slow traces, and explicitly flagged traces (`sampling.priority`) are always kept; the boring majority is kept with probability p decided by a deterministic hash of the trace ID. Determinism matters twice: a redelivered span reaches the same verdict, and the decision log can be replayed as a pure function by the verifier.

The two edges naive tail samplers get wrong:

- **Late spans.** A span arriving after its trace was decided is appended if the trace was kept. If the trace was *dropped* and the late span carries a must-keep signal (an error), the trace is **salvaged**: the late spans are stored and flagged partial. The retention guarantee is stated honestly — it is 100% for traces whose spans arrive within the decision window; salvage is the documented degradation outside it, and both cases are separate counters in the decision log.
- **Memory pressure.** The buffer is bounded in traces and bytes. Overflow forces the *oldest* traces to decide early with whatever arrived — counted as early decisions, because deciding early can miss a must-keep signal still in flight. Nothing grows without bound and nothing is silently discarded.

Every decision — keep, drop, class, lucky, salvaged, early, late — is one JSONL line. The retention verifier joins that log against the generator's per-trace ground truth and fails if a single must-keep trace was dropped or left undecided.

### Payload privacy, enforced then proven

Policy is per tenant: `raw`, `truncate` (never splitting a UTF-8 rune, with an explicit elided-byte marker), `hash` (sha256 + length — equal prompts stay groupable, content is gone), `drop` (redaction marker + length). The default for an unconfigured tenant is **drop**: privacy is the zero value, capture is the opt-in. Every application is audited per (tenant, mode) with bytes in/out.

The proof is adversarial: the generator plants canary strings in every prompt and completion, positioned past the tenant's truncation limit so a surviving canary is a real breach rather than a legitimately-kept prefix. The verifier scans every byte of every storage segment (including inside sealed gzip segments) for canaries. Protected tenants must show zero; the raw tenants must show plenty — a positive control without which a broken scanner would pass silently. (That control caught a real bug during development: canaries planted at 70% of small payloads landed inside the 256-byte truncation prefix and "leaked" legitimately. The scan was right and the plant was wrong — which is exactly the kind of thing a positive control is for.)

Policy is applied after the sampling decision, to kept traces only — hashing CPU is not spent on the ~90% about to be dropped. The payload never touches disk before the policy runs either way.

### Backpressure as a contract

The HTTP handler offers a decoded batch to a bounded queue without blocking; full means 429 + `Retry-After`, which OTLP clients treat as retryable. Interior hand-offs (workers → sampler → store) are blocking sends on bounded channels, so a slow disk backs up stage by stage until it becomes 429s at the edge. Load is shed at the cheapest point, the shed is visible to the client, and the retry is absorbed exactly-once by the dedupe. The pressure scenario runs a deliberately undersized collector (8-batch queue, 2 workers) under a 12,000 traces/s flood and passes only because every shed batch was retried and the books still closed exactly.

## Results

Apple M4 Pro (14 cores, 48 GB), Go 1.26.5, collector and load generator sharing the machine. Full artifacts in `results/2026-07-31-m4pro/`; reproduce with `make bench`.

### Retention (sustained run, 180,150 traces)

| class | traces | kept | retention |
|---|---:|---:|---:|
| error | 1,848 | 1,848 | 100.0000% |
| high_cost | 3,588 | 3,588 | 100.0000% |
| slow | 3,615 | 3,615 | 100.0000% |
| flagged | 948 | 948 | 100.0000% |
| boring | 170,151 | 8,509 | 5.0009% (p = 0.05) |

Traces kept 10.27%, wire-byte reduction 89.70%. Identical 100% must-keep retention in all four scenarios (800,604 traces total).

### Throughput and ingest latency

| scenario | rate | spans | batch p50 | batch p99 | 429s | notes |
|---|---:|---:|---:|---:|---:|---|
| sustained | 3,000 tr/s × 60s | 695,647 | 7.4 ms | 13.8 ms | 0 | 5% redelivery injected |
| burst | 2k → 12k → 2k tr/s | 679,255 | 10.6 ms | 20.9 ms | 0 | burst absorbed, no shedding |
| pressure | 12k tr/s, undersized | 877,024 | 7.5 ms | 16.5 ms | 12 | all retried, 0 give-ups |
| capacity | unthrottled | 733,088 | 14.3 ms | 58.1 ms | 0 | **45,644 tr/s ≈ 167k spans/s** |

Latencies are client-observed per 50-trace (capacity: 100-trace) batch, generator and collector on one machine. The burst row reports the worst phase of its three (the 2k tr/s warm-up: p50 10.6 / p99 20.9 ms; the 12k tr/s peak itself ran p50 9.8 / p99 15.6 ms — per-phase numbers are in `client-stats.json`). Every scenario ends with exact spend reconciliation and a clean leak scan.

### Storage cost

| stage | sustained run |
|---|---:|
| eligible wire bytes (all spans that arrived) | 883 MB |
| stored after sampling + payload policy | 56.9 MB (−93.6%) |
| on disk after segment gzip (pressure run, sealing engaged) | 18.6 MB of 1,171 MB (−98.4%) |

Payload policy audit (sustained, per two tenants of each mode): raw 7.2→7.2 MB, truncate 7.1→2.6 MB, hash 7.2→0.7 MB, drop 7.1→0.2 MB.

### Reconciliation

All scenarios: every tenant row and every (tenant, model) cell exact to the picodollar; 0 mismatched, 0 phantom; duplicate spans absorbed: 35,043 (sustained) / 15,323 (burst); unpriced spans: 0.

## Reproduce

```bash
make test        # unit + integration, -race
make selfcheck   # end-to-end gate: load → drain → verify all three claims
make bench       # the four measured scenarios behind results/
```

CI runs `make test` and `make selfcheck` on every push — the claims are gated, not archived.

## Limitations, honestly

- **OTLP/JSON only.** Real deployments mostly ship protobuf. JSON was chosen to keep the zero-dependency constraint honest (no protoc, no generated code); the decode cost makes the throughput numbers *conservative*, and the OTLP semantics under test (partial success, retry, ID forms) are encoding-independent.
- **Single node, single run.** The store indexes only what this process wrote; restart re-indexing and multi-node trace routing (spans of one trace arriving at two collectors) are out of scope. The dedupe and decision windows are per-process.
- **Generator and collector share the machine**, so capacity numbers include the client's JSON marshaling. A remote generator would show higher collector-only ceilings.
- **The decision window is a stated assumption.** Traces whose spans straggle past it degrade to salvage (partial trace, flagged) rather than holding the 100% guarantee; the counters make the degradation measurable rather than invisible.

## Layout

```
cmd/tailpiped     the collector daemon
cmd/aigen         load generator: GenAI-convention traces + ground truth + expected spend
cmd/verify        retention / reconcile / leakscan — the CI gate
internal/otlp     tolerant OTLP/JSON model (hex+base64 IDs, string+number int64s, enum names)
internal/semconv  GenAI semantic-convention extraction (current + deprecated names)
internal/money    exact picodollar arithmetic; inexact prices rejected at load
internal/pricing  model → per-token price table
internal/accounting  exactly-once spend ledger over at-least-once delivery
internal/tailsample  the per-trace buffer: classes, late spans, salvage, bounds
internal/payload  raw/truncate/hash/drop with per-tenant audit
internal/storage  JSONL segments, gzip sealing, byte-level cost accounting
internal/pipeline the wiring: queues, backpressure, drain, HTTP surface
```
