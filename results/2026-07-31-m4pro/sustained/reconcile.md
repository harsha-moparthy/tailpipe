## Per-tenant reconciliation (expected == collector, exact)

| tenant | spans | input tok | output tok | cost (USD) | match |
|---|---:|---:|---:|---:|:---:|
| tenant-000 | 45172 | 20297499 | 20850214 | $115.14295363 | exact |
| tenant-001 | 45842 | 20636010 | 21184649 | $117.44644535 | exact |
| tenant-002 | 44886 | 20130829 | 22010616 | $115.82121368 | exact |
| tenant-003 | 44952 | 20231229 | 21930557 | $114.74199219 | exact |
| tenant-004 | 44856 | 20134153 | 20896612 | $113.51992089 | exact |
| tenant-005 | 44800 | 20250273 | 20863211 | $114.99321013 | exact |
| tenant-006 | 44544 | 20060826 | 21455034 | $114.58036744 | exact |
| tenant-007 | 45597 | 20480538 | 22596790 | $117.11648324 | exact |

(tenant,model) cells: 32 expected, 32 exact, 0 mismatched, 0 phantom
GenAI spans: expected 360649, collector accounted 360649, duplicates absorbed 35043

PASS: spend reconciles exactly, to the picodollar
