## Per-tenant reconciliation (expected == collector, exact)

| tenant | spans | input tok | output tok | cost (USD) | match |
|---|---:|---:|---:|---:|:---:|
| tenant-000 | 49357 | 22240744 | 22875286 | $125.31329205 | exact |
| tenant-001 | 50490 | 22690376 | 23513751 | $129.32380295 | exact |
| tenant-002 | 50310 | 22587600 | 25566963 | $129.79203839 | exact |
| tenant-003 | 49919 | 22491181 | 22994989 | $126.57640947 | exact |
| tenant-004 | 50023 | 22465259 | 24890169 | $130.24035452 | exact |
| tenant-005 | 50148 | 22578661 | 23017590 | $128.3271834 | exact |
| tenant-006 | 49664 | 22355053 | 23301831 | $125.77046637 | exact |
| tenant-007 | 49973 | 22479218 | 24210317 | $129.02006904 | exact |

(tenant,model) cells: 32 expected, 32 exact, 0 mismatched, 0 phantom
GenAI spans: expected 399884, collector accounted 399884, duplicates absorbed 0

PASS: spend reconciles exactly, to the picodollar
