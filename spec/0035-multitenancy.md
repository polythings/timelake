---
number: 35
title: Multitenancy
area: Integrations
status: planned
updated: 2026-12-25
versions: []
related: [18, 32, 40]
issues: [142]
---

# 35. Multitenancy

**Planned** · updated 2026-12-25 · milestones: [Any engine can attach](milestones/any-engine.md), [Technical preview](milestones/technical-preview.md)
· related: [spec 18](0018-gdpr-erasure.md), [spec 32](0032-rest-catalog.md), [spec 40](0040-agent-access.md)

## Summary

Documented patterns for many tenants: a shared table with a tenant column, a namespace per tenant, or a bucket per tenant, with their isolation and cost, plus credential vending and per-tenant retention, rollups and quotas.

## Design

Documented patterns with trade-offs and examples:
| Pattern | Isolation | Cost / ops | When |
|---------|-----------|-----------|------|
| Shared table, `tenant` partition column | Row-level (enforced by catalog/engine policies) | Cheapest | Many small tenants |
| Namespace per tenant | Catalog-level ACLs, once the REST catalog has them; until then the bucket's policies for the namespace's prefix | Low | Tens to thousands of tenants |
| Warehouse/bucket per tenant | IAM + per-tenant KMS keys | Higher | Regulated / enterprise tenants |

Plus examples for credential vending via the REST catalog, per-tenant retention and rollups, and per-tenant ingestion quotas.

The first versions of the REST catalog have no access rights, scoped credentials, or quotas ([spec 32](0032-rest-catalog.md)):
whoever reaches one with its token can use every table of its warehouse. So one catalog is for one tenant, or for
clients that may see all of them, until those are built.

## Open questions and issues

- [#142](https://github.com/polythings/timelake/issues/142) Docs: recipes for common deployments

## History

- 2026-10-11: specified (SPEC.md §14)
- 2026-10-19: moved from SPEC.md into its own spec.
- 2026-10-19: was spec 29; specs regrouped one per feature, with milestones on the roadmap.
- 2026-12-24: what the REST catalog's first versions leave to the bucket's policies (spec 32).
- 2026-12-25: [a guide per object store](https://timelake.dev/docs/storage/stores) in the docs (#141).
