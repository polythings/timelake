---
number: 8
title: License
area: Foundations
status: in-progress
updated: 2026-10-12
related: [1]
---

# 8. License

**In progress** · updated 2026-10-12
· related: [spec 1](0001-purpose.md)

## Summary

Everything in this repository is Apache 2.0 (decided).

## Decisions

| ID | Decision | Status |
|---|---|---|
| D7 | License: **Apache License 2.0** for everything in this repository. Apache 2.0's explicit patent grant suits infrastructure that companies embed, and it matches Iceberg, Arrow, DataFusion and Parquet. The repository is public (2026-10-12). AGPLv3 + CLA and FSL were considered to keep cloud vendors from hosting it, and rejected: an open-format, no-lock-in project wins by adoption (the PostgreSQL/Iceberg/DuckDB path), late restrictions are answered by forks (Valkey, OpenSearch), and an API can be reimplemented regardless of license (DocumentDB). Protection comes from the trademark and being the reference implementation. | Accepted |

## Open questions and issues

None open.

## History

- 2026-10-12: D7, Apache 2.0, repository public
- 2026-10-13: D12 drafted (SPEC.md §20)
- 2026-10-19: moved from SPEC.md into its own spec.
