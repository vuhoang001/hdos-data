# tests/data_quality

DQ checks live in `contracts/` (one file per dataset). This folder holds runner config + glue:

```bash
make dq
```

In CI, fail-fast: any failed check blocks the merge.
