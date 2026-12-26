---
number: 22
title: The REST catalog is a crate of its own, not an extension of another one
status: accepted
decided: 2026-12-23
confidence: high
raw-data: none
specs: [32]
issues: [105, 129]
---

# 22. The REST catalog is a crate of its own, not an extension of another one

**Accepted** · decided 2026-12-23 · confidence: high · raw data: none · specs: [32](../0032-rest-catalog.md)

## Question

Engines that speak Iceberg's REST protocol need a catalog service. Is one of the open-source catalogs extended, or a small one built?

## Options

- **A small crate on Timelake's engine:** it keeps no state, and commits as every other Timelake writer does.
- **Extend [Lakekeeper](https://github.com/lakekeeper/lakekeeper)** (Rust).
- **Use [Polaris](https://github.com/apache/polaris), [Nessie](https://github.com/projectnessie/nessie), or
  [Gravitino](https://github.com/apache/gravitino)** (Java).

## Measurements

Nothing was measured. The catalogs were read, in December 2026:

| | Lakekeeper 0.15 | Polaris 1.9, Nessie 0.110, Gravitino 2.0 | Own crate |
|---|---|---|---|
| Where a table's current version is kept | Postgres | A database, or another catalog | The table's own folder |
| Object storage alone is enough | No | No | Yes |
| Works beside writers that don't use the catalog | No | No | Yes |
| Users, credentials for clients, and views | Yes | Most of it | No |

To take the database out of Lakekeeper, one would have to replace an interface of 155 methods, of which about a dozen are about tables.

**Raw results:** none, there was no measurement. [Spec 32](../0032-rest-catalog.md) has the comparison.

**To repeat it:** look at where today's versions of these catalogs keep the current version of a table.

## Decision

A crate of its own (D31). The others keep the current version of a table in their database, so a writer that commits to the bucket directly is
invisible to them. What would be left of them for Timelake is the HTTP layer, and the types for that are in iceberg-rust.

## How sure we are

High. It follows from how the other catalogs work, not from a measurement.

## What the measurements can't show

- Later versions of these catalogs.
- The work that authorization or credentials for clients will take. The others have them already.

## What would change our mind

- One of them can keep the current version in object storage.
- Users who need fine-grained rights more than writers without a service. For them, one of the others is the better choice today.
