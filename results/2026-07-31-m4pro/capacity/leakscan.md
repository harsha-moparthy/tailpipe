## Payload leak scan (canaries on disk, by tenant)

| tenant | policy | canaries on disk | verdict |
|---|---|---:|:---:|
| tenant-000 | raw | 9620 | ok |
| tenant-001 | raw | 10392 | ok |
| tenant-002 | truncate | 0 | ok |
| tenant-003 | truncate | 0 | ok |
| tenant-004 | hash | 0 | ok |
| tenant-005 | hash | 0 | ok |
| tenant-006 | drop | 0 | ok |
| tenant-007 | drop | 0 | ok |

PASS: zero canaries from protected tenants; raw positive control present
