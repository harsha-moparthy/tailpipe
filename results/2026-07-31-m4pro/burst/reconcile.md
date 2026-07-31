## Per-tenant reconciliation (expected == collector, exact)

| tenant | spans | input tok | output tok | cost (USD) | match |
|---|---:|---:|---:|---:|:---:|
| tenant-000 | 45691 | 20517320 | 22089387 | $117.08634693 | exact |
| tenant-001 | 44977 | 20195503 | 21252827 | $115.86133016 | exact |
| tenant-002 | 44910 | 20187488 | 22061862 | $115.94755139 | exact |
| tenant-003 | 44827 | 20191312 | 23018721 | $117.49515709 | exact |
| tenant-004 | 45690 | 20531597 | 20946335 | $115.79198565 | exact |
| tenant-005 | 45577 | 20441270 | 20899399 | $115.55000598 | exact |
| tenant-006 | 45153 | 20304968 | 22324636 | $117.01349586 | exact |
| tenant-007 | 45480 | 20478408 | 21847956 | $115.73415812 | exact |

(tenant,model) cells: 32 expected, 32 exact, 0 mismatched, 0 phantom
GenAI spans: expected 362305, collector accounted 362305, duplicates absorbed 15323

PASS: spend reconciles exactly, to the picodollar
