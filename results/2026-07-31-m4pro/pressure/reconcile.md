## Per-tenant reconciliation (expected == collector, exact)

| tenant | spans | input tok | output tok | cost (USD) | match |
|---|---:|---:|---:|---:|:---:|
| tenant-000 | 59061 | 26623302 | 27447811 | $149.72770644 | exact |
| tenant-001 | 60137 | 27008615 | 28095150 | $154.31040055 | exact |
| tenant-002 | 60299 | 27078781 | 30618568 | $155.43007643 | exact |
| tenant-003 | 59884 | 26935274 | 27492546 | $152.22090974 | exact |
| tenant-004 | 59976 | 26942637 | 30089963 | $156.38381001 | exact |
| tenant-005 | 59803 | 26894001 | 27900197 | $153.16984664 | exact |
| tenant-006 | 59493 | 26743828 | 27386785 | $150.50924138 | exact |
| tenant-007 | 59691 | 26822116 | 28650768 | $154.87375123 | exact |

(tenant,model) cells: 32 expected, 32 exact, 0 mismatched, 0 phantom
GenAI spans: expected 478344, collector accounted 478344, duplicates absorbed 0

PASS: spend reconciles exactly, to the picodollar
