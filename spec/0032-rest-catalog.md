---
number: 32
title: REST catalog
area: Integrations
status: planned
updated: 2026-12-24
related: [2, 3, 27, 34, 35]
issues: [129]
---

# 32. REST catalog

**Planned** · updated 2026-12-24 · milestones: [Any engine can attach](milestones/any-engine.md), [Technical preview](milestones/technical-preview.md)
· related: [spec 2](0002-commits.md), [spec 3](0003-object-store-catalog.md), [spec 27](0027-rollups.md), [spec 34](0034-snowflake.md), [spec 35](0035-multitenancy.md)

## Summary

`timelake-catalog`, an Iceberg REST catalog that is optional and can scale to zero, so Snowflake, Trino, Athena and
Spark attach to Timelake tables in place. Beyond the standard API it queues commits, caches metadata and plans scans
with Timelake's indexes. Planned; the object-store catalog ([spec 3](0003-object-store-catalog.md)) is what is built.

## Design

A catalog alone doesn't make data faster to scan: file layout, compaction, and indexes do that, and they work with any
catalog. What a catalog we control *does* optimize is everything around those:

| Lever | What `timelake-catalog` does | Without it (third-party catalog) |
|-------|------------------------------|----------------------------------|
| **Commit throughput** | Queues commits per table server-side and can coalesce concurrent append-only commits into one snapshot. No retry storms from optimistic concurrency (OCC) conflicts. | Writers retry on conflict; need a single committer per table |
| **Metadata latency** | Caches table metadata, manifests, and Puffin indexes in memory | Every reader re-fetches from object storage |
| **Server-side scan planning** | Implements the Iceberg REST scan-planning endpoints using our series/time indexes, so any engine that delegates planning gets Timelake pruning | Engines only use min/max statistics |
| **Maintenance triggers** | Emits commit events that drive compaction and rollup refresh as work arrives, with no polling or schedules | Cron schedules |
| **Timelake state** | Stores hot-tier watermarks, retention policies, delete audit log, tenant configuration; keeps rollup definitions in memory (below) | Stored in table properties / snapshot summaries (works, but slower to query) |
| **Security / multitenancy** | AuthN/Z, scoped credential vending (STS / presigned URLs), per-tenant quotas ([spec 35](0035-multitenancy.md)); not in the first versions (below) | Whatever the third-party catalog offers |

**Design constraints (to stay true to R13):**
- **Implements the standard Iceberg REST spec.** DuckDB, Spark, Trino, PyIceberg, and Snowflake attach unchanged.
- **Stateless process:**
  - Default backend is *object storage only*: the current-metadata pointer is swapped with conditional writes, so no
    database is needed. It serves the object-store catalog's layout, so tables don't change.
  - Postgres is an optional backend for very high commit rates or many tables.
- **Scale-to-zero friendly:** Deployable as a Lambda / Cloud Run function, a container, or **in-process as a library**
  for single-node and edge setups.
- **Optional:** All Timelake features degrade gracefully on S3 Tables, Glue, Polaris, or Lakekeeper (right-hand column
  above).

**Rollup definitions** are read and changed through the catalog when it is used, and stored in table properties either
way ([spec 27](0027-rollups.md), D32). A definition is in the properties of the rollup's own table
(`timelake.rollup-source`, `timelake.rollup-bucket`, `timelake.rollup-aggregates`), and the raw table only lists the
names of its rollups, in `timelake.rollups`: a reader loads the raw table for the names, and then each rollup's table.
The bucket is the catalog's only store, so the properties are its registry, and a definition works for an engine that
never sees the catalog. A copy the catalog keeps in memory for speed is a cache of them.

**Access rights** are a later step of the same catalog: authorization per namespace and table, scoped credentials, and
quotas. The first versions have none of them. Whoever reaches the service with its token can do in every table what the
service itself can. Until then, what stands in front of it is the address it listens on (this machine only, unless told
otherwise), one bearer token for the whole service, and the network or proxy that the operator puts there. It gives its
clients no credentials for the bucket: engines read and write data files with their own, so the bucket's policies decide
about those.

### Build or extend

The question was whether to build a focused catalog or extend an open-source one (#105). What the catalog has to be:
stateless, with object storage as the only backend it needs, serving the tables' layout as it is, usable in-process as
a library, and optional. The Apache-2.0 catalogs, as of December 2026:

| | [Lakekeeper](https://github.com/lakekeeper/lakekeeper) 0.15 | [Polaris](https://github.com/apache/polaris) 1.9, [Nessie](https://github.com/projectnessie/nessie) 0.110, [Gravitino](https://github.com/apache/gravitino) 2.0 | Focused, on the engine |
|---|---|---|---|
| Language | Rust | Java | Rust |
| Where a table's current version is kept | Postgres | A database, or another catalog behind it | The table's own `metadata/` directory |
| Object storage as the only backend | No | No | Yes |
| Serves tables as they are, next to writers that don't use the catalog | No: tables are registered, and later commits have to go through it | No, the same | Yes: both do the same conditional write |
| In-process, as a library | A library in its repository, not on crates.io; it takes a store of its own kind | No (JVM) | Yes |
| Authorization, credential vending, a UI, views, many warehouses | Yes | Most of it | Authorization and credential vending: not at first (above). The rest: no |

The first two rows decide it. All of them commit by moving a pointer in their database, so a Timelake writer that
commits to the bucket directly is invisible to them, and the two would disagree about the table's current version.
Extending Lakekeeper means replacing that pointer: its storage interface (`CatalogStore`) has 155 required methods, of
which about a dozen are namespaces, tables and commits, and the rest projects, warehouses, users, roles, grants, tags and
task queues that need a database. What would be left of it for our case is the HTTP layer, and the types for that come
with `iceberg-rust`, which the engine uses already.

So `timelake-catalog` is a crate on top of the engine (D31): a commit through it takes the engine's own publishing path
([spec 2](0002-commits.md)), and requirements and updates are `iceberg-rust`'s. It stays small on purpose. Whoever needs
fine-grained authorization, credential vending or views today is better served by one of the catalogs above, and
Timelake's tables can be registered there, with the reduced capabilities in the first table.

## Decisions

| ID | Decision | Status |
|---|---|---|
| D2 | Ship our own Iceberg REST catalog, `timelake-catalog`, that is optional and scales to zero | Accepted |
| D31 | Build `timelake-catalog` as a focused crate on the engine and `iceberg-rust`, not on an existing catalog: those keep the current version of a table in their own database, and Timelake's is the bucket | Accepted |
| D32 | With the catalog in use, rollup definitions are read and changed through it; they are stored in table properties either way, so they stay portable | Accepted |

## Open questions and issues

- [#129](https://github.com/polythings/timelake/issues/129) timelake-catalog: an Iceberg REST catalog service

## History

- 2026-10-11: catalog design (SPEC.md §5, D2)
- 2026-10-19: moved from SPEC.md into spec 4, then into this spec when the specs were regrouped one per feature.
- 2026-12-23: build a focused catalog (D31, #105); where rollup definitions live (D32, #108).
- 2026-12-24: access rights and scoped credentials are a later step; what stands in front of the service until then.
