---
number: 32
title: REST catalog
area: Integrations
status: in-progress
updated: 2026-12-26
versions: [unreleased]
related: [2, 3, 7, 27, 34, 35]
issues: [129]
---

# 32. REST catalog

**In progress** · updated 2026-12-26 · versions unreleased · milestones: [Any engine can attach](milestones/any-engine.md), [Technical preview](milestones/technical-preview.md)
· related: [spec 2](0002-commits.md), [spec 3](0003-object-store-catalog.md), [spec 7](0007-table-head.md), [spec 27](0027-rollups.md), [spec 34](0034-snowflake.md), [spec 35](0035-multitenancy.md)
· decision records: [The REST catalog is a crate of its own, not an extension of another one](decisions/0022-own-rest-catalog.md), [A writer that comes too late asks the catalog to wait](decisions/0050-a-writer-asks-a-catalog-to-wait.md), [The catalog puts an append on top of others only if its client asks for it](decisions/0051-a-client-asks-for-its-appends-to-go-on-top.md), [The catalog plans a scan for a client that asks, and doesn't tell clients to ask](decisions/0060-the-catalog-plans-scans-if-asked.md), [The catalog doesn't announce commits](decisions/0061-the-catalog-announces-no-commits.md), [A version is never older than the one before it](decisions/0071-times-that-go-back.md)

## Summary

`timelake-catalog`, an Iceberg REST catalog that is optional and can scale to zero, so Snowflake, Trino, Athena and
Spark attach to Timelake tables in place. Beyond the standard API it queues commits, caches metadata and plans scans
with Timelake's indexes. Built: the part of the API for reading and changing tables, as a library and a program over the
object-store catalog ([spec 3](0003-object-store-catalog.md)), with the metadata of tables cached, and appends that wait
for each other committed together. It plans scans by the bounds of columns. To come: planning with more than those.

## Design

A catalog alone doesn't make data faster to scan: file layout, compaction, and indexes do that, and they work with any
catalog. What a catalog we control *does* optimize is everything around those:

| Lever | What `timelake-catalog` does | Without it (third-party catalog) |
|-------|------------------------------|----------------------------------|
| **Commit throughput** | Queues commits per table server-side and can coalesce concurrent append-only commits into one snapshot. No retry storms from optimistic concurrency (OCC) conflicts. | Writers retry on conflict; need a single committer per table |
| **Metadata latency** | Caches table metadata, manifests, and Puffin indexes in memory | Every reader re-fetches from object storage |
| **Server-side scan planning** | Implements the Iceberg REST scan-planning endpoints using our series/time indexes, so any engine that delegates planning gets Timelake pruning | Engines only use min/max statistics |
| **Maintenance triggers** | None: it doesn't see the commits of Timelake's own writers ([why](decisions/0061-the-catalog-announces-no-commits.md)) | The same: maintenance after appends, notifications of the bucket, or a schedule |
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

### The REST API

The crate `timelake-catalog` has `Catalog`, a method per operation over a `Lake`, `router`, the API as an `axum` router to
call in-process or to put into another server, and `serve`, which serves it (below). It keeps no state but copies in
memory, so any number of them can serve one warehouse, next to writers that commit to the bucket directly: every request
looks at the bucket, as any other Timelake process does, unless it is told not to (below).

| Served | Not served, and what a client is told |
|---|---|
| The configuration, with the list of endpoints and no settings. A `warehouse` other than the catalog's is 400 | |
| Namespaces: list, load, exists, create with properties, drop | A namespace inside one: 404, and 400 when it is created. Changing the properties: 406 |
| Tables: list, load, exists. `snapshots=refs` leaves out snapshots that no branch or tag names. A client that has the newest version is told so (`If-None-Match`) | |
| | Paging of lists: `pageToken` is ignored, and the answer is always complete, as the API allows |
| Commits to a table, also as a transaction over one | A transaction over several tables: 406. It would take one place that has every table's version |
| | Idempotency keys: not offered. A repeated commit is recognized by its snapshots |
| Creating a table, also with its first commit (`stage-create`) | |
| Dropping a table, with its files or without | |
| Planning a scan, in one answer | An incremental scan (`start-snapshot-id`): 406 |
| | Renaming, views, functions, metrics reports, `oauth/tokens`: not listed, 406 |
| | Credentials for clients (`X-Iceberg-Access-Delegation`): none are sent. A client brings its own ([spec 35](0035-multitenancy.md)) |

- **What isn't supported** is 406 `UnsupportedOperationException`, the API's answer for an operation that a server doesn't
  have. The configuration lists only what is there, and clients that read it don't try the rest.
- **A table that isn't there and one that can't be read are different answers.** The first is 404, on which a client may
  create it. If the metadata is unreadable that is 500, and if object storage doesn't answer it is 503.
- **Errors have no answer of the storage service in them.** It can repeat what it was sent, such as the id of the access
  key and the signature. Only its error code is kept.
- **Names from a path are checked** against what a table's name can be before they become a path in the bucket. A name
  that no table can have is 404.

### Loading a table again

A table's metadata is loaded more often than anything else, by some engines for every query, and it grows with the
number of snapshots. There are three copies of it that a load can use:

- **The engine's, in the catalog's memory.** A load asks the bucket whether there is a newer version, and reads metadata
  only if there is, from the head if it can ([spec 7](0007-table-head.md)).
- **The client's.** The answers that have a table (load, create, commit) name it in the `ETag` header, by its UUID,
  version, and time, and by whether it has all snapshots. A client that sends the name back (`If-None-Match`) gets 304
  without a body as long as it is the newest version. The name is the same from every catalog of a warehouse. DuckDB does
  so; PyIceberg 0.12 doesn't.
- **The catalog's, without a look at the bucket,** for as long as `--max-age` says (`Catalog::with_max_age`). It is 0 by
  default, so what is committed or dropped is there at the next request. With `10s`, a load or an existence check within
  10 seconds of the last look costs no request to the bucket, and others' commits and drops are seen up to 10 seconds
  later. With more than one catalog behind an address, that holds for what a client did through another one, too.
  Commits, creates, and drops always start from the newest version, and what this catalog saw or did is there at once: a
  client whose commit was refused finds the version that it has to build on.

### Namespaces

They are the warehouse's directories, and have one level. A directory stays when its tables are dropped, since the
markers of the dropped tables stay ([spec 3](0003-object-store-catalog.md)), so what a client says about a namespace is
kept beside them, in `<namespace>/timelake-namespace.json`: its properties, and whether it was dropped.

- **Creating one** writes that file, so that the namespace is there without tables. 409 if it is there already. The
  properties are kept and sent back, and nothing reads them.
- **Dropping one** is 409 while it has tables. Otherwise the file says that it is gone. Files that dropped tables left
  there stay.
- **Timelake doesn't read the file:** it creates a table in any directory. A namespace that was dropped is there again
  as long as it has a table.
- Listing namespaces takes one request for each to look for the file, side by side, after the LIST.

### Creating tables

The table goes through the engine: the same first metadata file, put if there is none, and the same look afterwards
([spec 3](0003-object-store-catalog.md)). So of two that create a table at once one does, whether they use the catalog
or not, and the other is told that it exists (409).

- **With settings (`timelake.*`) among its properties** it is a Timelake table, the same as `timelake create` makes with
  them. The partitioning and the sort order follow from the settings. A request may leave them out or have the same, and
  another one is 400. So are settings that `timelake create` refuses.
- **Insertion times:** whoever sends the request writes the rows, too. So the table has insertion times if there is a
  column `_ingest_ts` for them, and isn't given one that nobody would fill.
- **Without settings** it is a plain Iceberg table with the client's partitioning and sort order. Timelake reads it, and
  writes to it only if it has no partitions ([spec 4](0004-table-contract.md)). `timelake info` says that it is a plain
  table and what that means.
- **Field ids** are assigned anew, as the API asks for. Column comments and identifier fields are kept.
- **The namespace** has to be there: 404. **The place** is the one that its name gives it, and another one is 400. **The
  format version** is 2, and another one is 400.
- **Files of another program** where the table would be: 400, with the engine's sentence. Files that a drop kept are no
  hindrance.
- **An unknown outcome** is 500 `CommitStateUnknownException`. Nothing is lost by a second request: it is 409 if the
  first one went through.

**With its first commit:** an engine that creates a table and fills it in one step first asks what the table will be
(`stage-create`). It writes its files, and then commits all of the table, its definition and the snapshot, with the
requirement that there is none (`assert-create`). DuckDB does so for every `CREATE TABLE` unless it is told not to, Spark
for `CREATE TABLE … AS SELECT`, and PyIceberg for `create_table_transaction`.

- **The answer to the first request** is the metadata that the table would get when it is created at once. It has no
  `metadata-location`, and there is no table: 404, and not in the list.
- **The place is reserved** by that request for the UUID in its answer ([spec 3](0003-object-store-catalog.md)). The
  client sends the UUID back with the commit (`assign-uuid`). A commit that has files and doesn't is 400. If the engine
  gives up, a purge deletes its files, and until then they are in nobody's way.
- **A drop in the meantime** that deletes files takes the engine's, too: whatever is under the name, all of the directory
  goes. The commit is 404 then, and says that the files may be deleted. The engine has to write them again. A drop that
  keeps files, and tables that others create and drop that way, don't hinder it.
- **The commit** builds the table from the client's definition, and checks the snapshot as in any other commit. The
  field ids are the client's, since its files have them: if they aren't the ones that a new table gets, it is 400. A
  column that the client added in the meantime is fine.
- **A table with settings** has to be laid out as Timelake lays it out, with what the first request said. Otherwise it is
  400. Properties that Timelake would have set, and that the client leaves out, are added.
- **If there is a table by then**, the commit is 409 `CommitFailedException`. If it is the client's own, from the same
  request before (it has the UUID that the client assigned), the answer is that table. If that no longer has the snapshot,
  it is 500 `CommitStateUnknownException`, as newer snapshots can have the files. If it was dropped with its files, 404.
  If another table was in the way and is gone by the time of the answer, the catalog tries again from the start.
- **A client that is told that its commit failed deletes its files.** So if its own table was there and was dropped
  without its files, the answer is 500 `CommitStateUnknownException`, to the first request and to a repeated one, also
  if there is another table under the name by then. An answer of 404 or 409 is right only if no version of any table
  refers to the files, but for those that a drop is deleting.
- **Whatever the error is**, the catalog looks for the client's table before it passes the error on, since the client may
  have sent the commit twice at once, as a proxy does that repeats a request. The other request can create the table at
  any moment, and somebody can drop it then, or the namespace, too. If object storage doesn't say, the answer is 500
  `CommitStateUnknownException` and not 503.
- **What this doesn't cover:** one of the two requests is told that there is another table, or that the namespace isn't
  there, so the client deletes its files. That table is dropped without its files, or somebody creates the namespace
  again. Then the other request, which is still under way, creates the client's table without them. Reading it is an
  error, not wrong rows, and nobody else's files are lost. The first request can't take back the reservation: a marker
  above the other client's table would drop that. Ending requests that take longer than a client waits would make it
  rarer.

### Commits

The catalog loads the table's newest version, checks the client's requirements, applies its updates with `iceberg-rust`,
and hands the result to the engine (`Table::commit_metadata`), which publishes it as its own commits: a put-if-absent of
the next metadata version, and a look at which version is the newest ([spec 2](0002-commits.md)). A Timelake writer that
knows nothing of the catalog puts the same file, so exactly one of the two gets the version. The hint and the head follow
as after any other commit.

- **A lost race** is looked at again: requirements, updates, and the checks below are made anew on the newest version,
  until `commit-timeout` has passed, a minute by default ([spec 2](0002-commits.md)). What still holds is committed
  there, such as a change of settings. What doesn't is 409 `CommitFailedException`, on which engines make the change
  again. So requirements always hold for the version that the new one is built on. Appends to Timelake tables are the one
  exception (below).
- **An unknown outcome is never 409**, since engines delete their files after that. If the store's answer is lost, the
  version is read back. If that fails too, the answer is 500 `CommitStateUnknownException`. Every other error means that
  nothing was committed.
- **If object storage doesn't answer**, that is 503, but 500 `CommitStateUnknownException` for a commit with snapshots,
  since the same commit can be on its way in a request that the client gave up before. No client is worse off:

  | | After 409 | After 500 | After 503 |
  |---|---|---|---|
  | Iceberg for Java 1.12 | tries again on the newest version, up to 4 times, then deletes its files | looks for its snapshot, else `CommitStateUnknownException`; keeps its files | the same as after 500; sends the request again only if there is a `Retry-After`, which the catalog doesn't send |
  | Iceberg for Java 1.10, creating a table | `AlreadyExistsException`; keeps its files | `ServiceFailureException`; keeps its files | `ServiceUnavailableException`; deletes its files |
  | PyIceberg 0.12 | tries again on the newest version, up to 4 times, then deletes its manifests | `CommitStateUnknownException`; keeps its files | `ServiceUnavailableError`; keeps its files |
  | DuckDB 2.0 | tries again on the newest version, up to 4 times, then deletes its files | an error; keeps its files | the same as after 500 |
- **A repeated commit** of a client whose answer was lost is answered as done if its snapshots, with the same files, are
  in the table.
- **If the snapshots aren't there any more,** their rows can be: later snapshots have the files, or the table was dropped
  since without its files. After a 404 the client would delete them, and after a 409 it would add them once more. So as
  with a commit that creates a table, every error of a commit with snapshots goes through one place, which first finds
  out whether they ever were in the table. If they may have been, the answer is 500 `CommitStateUnknownException`.
- **How that can be told:** a table gives each sequence number to one snapshot only. If another snapshot has the number,
  or the table hasn't got that far, the commit was never in the table. That is so in an ordinary lost race, for which
  the version that the commit failed on is enough: no request more. An append can have got a higher number than the one
  that its client gave it, from a catalog that puts appends on top of others (below). So for an append, other snapshots
  must have all numbers from its own to the table's last one.
- **If the snapshot with that number has expired**, times that the store gave tell: those of the client's manifest list
  and manifest, and that of the newest metadata file that is older than both, by more than 10 seconds. The numbers up to
  the last one of that version were given before the client wrote its files, so the commit had none of them. This is an
  engine that has had the table open for longer than its snapshots are kept (`snapshot-retention`, `max-snapshots`). It
  gets 409, as for any lost race. Iceberg for Java then appends to the newest version. PyIceberg can't try again without
  the snapshot that it began with, and says so. It costs five requests, only in this case.
- **Where the metadata files don't go back that far**, the answer is 500. Its text says to load the table again, look for
  the rows, and write them again if they aren't there. An expiry leaves the 20 metadata files before the newest
  (`write.metadata.previous-versions-max`), which are 20 seconds of a table that gets a commit each second. So the 10
  seconds can't be a minute.
- **This relies on the store's clocks.** If those of a store of one's own are further apart than 10 seconds, a commit that
  was there can be answered with 409. The client then adds its rows once more, or deletes files that the table needs.
- **A table that was dropped** without its files is looked up in its last version
  ([spec 3](0003-object-store-catalog.md)). A commit with snapshots that doesn't say which table it is for
  (`assert-table-uuid`) is held to that before it is committed, too: it could be of the dropped table, and no other one
  may have its files.
- **Moving `main`** takes `assert-ref-snapshot-id`, or new snapshots that go on from the current one. Without either, a
  careless client could drop another writer's commit: 400 or 409.
- **Replacing all rows**, with a snapshot that has no parent (`CREATE OR REPLACE TABLE … AS SELECT` in some engines), takes
  `assert-ref-snapshot-id` as well, and is 400 without it, since trying again can't help. The old rows are out of the
  table then, as after a rollback to before its first snapshot: batches that brought them are written if they are sent
  again, by their IDs and by their numbers, `latest` has the new rows, and rollups start over. The layout has to stay, as
  in any other commit.
- **The table was dropped** meanwhile: 404. If there is another one under its name, that one isn't touched: 409.
- **A client's clock that is behind:** a snapshot that isn't later than the table's last change gets the time of the
  catalog's clock, or one just after that change if this clock is behind, too, and the answer to the commit has it. The
  times of a table don't go back ([spec 2](0002-commits.md)), and refusing the commit would lose the rows of a device
  with a wrong clock. The format says of a snapshot's time only that it is for expiry and for people to look at. The
  first snapshot of a new table is older than the table as the catalog makes it, and gets the time of the commit, too.
  Clients that use Iceberg for Java refuse such a snapshot themselves, before they send it.
- A commit runs to its end when the client hangs up.

**Appends on top of others.** An engine makes its snapshot on top of the newest one that it has seen, and requires that
this is still the newest (`assert-ref-snapshot-id`). With many writers it mostly isn't. The engine gets 409, loads the
table, writes a manifest list again, and commits again, after a wait that gets longer: PyIceberg and DuckDB give up
after 4 more tries, and then the rows aren't in the table. If all that a client does is to add rows, it doesn't matter
what came before them, and the catalog can do the same with fewer steps:

- **It puts the snapshot on top of the newest one:** with a manifest list of what that one has and of the client's own
  manifests, the next sequence number, and the row counts of both. The snapshot keeps its id, and its data files and
  manifests aren't written again. The summary names the list that the client wrote
  (`timelake.rebased-manifest-list`), by which a client that repeats its commit is found to be done.
- **Appends that wait go together.** While one is committed, others to the same table wait. The next version has all of
  them (64 at most), each with a snapshot of its own, for one conditional write. If one can't be, only its client is
  told. An unknown outcome is that of all.
- **Only if the client says so (2026-12-26),** with the header `Timelake-Rebase-Appends: true`. It is Timelake's own,
  and not part of the Iceberg REST API. Clients have it in their configuration (`header.…` in PyIceberg and in Iceberg
  for Java, `EXTRA_HTTP_HEADERS` in DuckDB). `GET /v1/config`, which can configure clients, never sends it, so nobody
  has it without having asked. Nothing in a commit tells whether it can go on top of others, since these all send a
  snapshot with the operation `append`:

  | What a client does | It asserts | After a 409 it |
  |---|---|---|
  | PyIceberg 0.12: `append`, or `upsert` with only new rows | UUID, `main` | makes the same again, without another look |
  | PyIceberg 0.12: `overwrite` with a filter that no row matches | UUID, `main` | looks for rows that match by now, and stops if there are any |
  | Iceberg for Java: `AppendFiles`, as for `INSERT` in Spark, or a `MERGE` that only inserts | UUID, `main` | makes the same again |
  | Iceberg for Java: `OverwriteFiles` (since 1.6) and `RowDelta` (since 1.11) that remove nothing, as for a `MERGE` in Spark that also updates | UUID, `main` | looks for rows that came in between, and stops if there are any |
  | DuckDB 2.0: `INSERT` | UUID, `main`, columns | makes the same again |
  | DuckDB 2.0: `MERGE` that only inserts | UUID, `main`, columns | stops with an error |

  If two clients load the same day at once with an `overwrite` each, the second stops with an error after its 409. On
  top of the first, the day would have the rows of both, and nobody would know. That is why it isn't the default
  ([decision 51](decisions/0051-a-client-asks-for-its-appends-to-go-on-top.md)).
- **What counts as an append:** new snapshots with the operation `append`, whose manifests only have new files, and
  `main` moved to them. It asserts the table's UUID and the snapshot that `main` was at, and nothing else: without the
  first it could be meant for another table, and without the second, to replace all rows. DuckDB asserts the columns as
  well. From a client that asks for it, that is fine as long as the table still has those columns. From one that doesn't
  (`--rebase-appends all`) it isn't, since its `MERGE` asserts the same. Any other commit is 409 if others came before
  it, whatever its client says.
- **It goes on top of whatever is there,** also if the snapshot that the client saw was rolled back or has expired, or
  if the table has other columns by now, as when an engine tries again after a 409. Readers find the columns of its
  files by their ids. The snapshot names the table's current schema.
- **It never gets 409 as long as the table is there.** After one, a client deletes its files or writes its rows again,
  and another request with the same commit, which a proxy repeated, could still be put on top of others. If the catalog
  can't commit it, or can't tell whether the table had it before, the answer is 500 `CommitStateUnknownException`. A
  repeated append is never written twice: its snapshot is in the table, or the numbers since its own don't all belong to
  others. So this is what a client with the header sees where it got 409 before:

  | What came before the append | Answer | Iceberg for Java 1.12 | Iceberg for Java 1.10 | PyIceberg 0.12 |
  |---|---|---|---|---|
  | Commits of others | 200 | its rows are in the table | the same | the same |
  | So many that it got no version for `commit-timeout`, a minute by default | 500 | looks for its snapshot, then `CommitStateUnknownException`; keeps its files | `CommitStateUnknownException`; keeps its files | `CommitStateUnknownException`; keeps its files |
  | An expiry, after which the table can't tell whether it had the append | 500 | the same | the same | the same |
  | A drop | 404 | an error, as before | the same | the same |
  | A drop, and a new table under the name | 409 | as before | the same | the same |

  After a 500 somebody has to look for the rows, and write them again if they aren't there. No client got one in
  the 7,650 appends of the measurements.
- **Only in Timelake tables,** since the client's manifests have to be read for it, as they are there anyway.
- **Others go first.** The next version is ready as soon as the last one is there, so somebody who writes to the table
  without the catalog, such as `timelake maintain`, would come too late nearly each time. They ask the catalog to wait
  ([spec 2](0002-commits.md)), which it does between two versions, for 5 seconds at most.
- **`--rebase-appends`** says what the catalog does: `asked`, the default, listens to the header. `none` refuses every
  append that others came before. `all` puts those of clients that don't say on top as well, for clients that can't send
  a header. Then two programs that load the same day can both be in the table, as above, so it is only for a warehouse
  whose clients do nothing but add rows. With `Timelake-Rebase-Appends: false` a client is left out.
- **All catalogs of a warehouse need the same setting.** One with `none` says 409 to a request that another one can
  still commit when it is repeated.
- A client's manifest list that isn't used stays in the table's directory, some KB for each such commit, until a search
  for files that nothing uses deletes it ([#50](https://github.com/polythings/timelake/issues/50)).

What it brings with 1 to 16 clients, and for those that write to the table without the catalog, is in decisions
[51](decisions/0051-a-client-asks-for-its-appends-to-go-on-top.md) and
[50](decisions/0050-a-writer-asks-a-catalog-to-wait.md).

**What another engine can't do** to a table with `timelake.*` settings ([spec 4](0004-table-contract.md)) is refused with
400 and what is wrong, before anything is written:

- change the partitioning or the sort order, which follow from the settings;
- change settings in a way that `timelake alter` wouldn't: ones that are fixed at creation or that Timelake sets itself,
  unknown ones, and values that aren't valid;
- change columns so that rows that are there can't be read, or key columns are gone. Columns can be renamed, added,
  dropped, and widened, which Timelake follows by their field ids. Making one required, dropping a field inside a
  column, and other changes of a type are refused;
- mark rows as deleted (merge-on-read), or add data files that aren't Parquet, are outside the table's directory, are in
  another partitioning or in the partition of another time, or have rows without a required column, as far as the
  manifests say;
- lose files of the table without saying so (below);
- with `dedup`, remove or rewrite a file while other files may have versions of its rows. Rows that stay in a rewritten
  file are committed again and would win over later ones, and without a row's newest version an older one would show. In a
  table with insertion times that can also be one committed later: of two writers at once, the first to insert may be the
  last to commit. After a compaction there is one version of each row, and the change is accepted. What another engine
  wrote twice in one commit isn't seen (#502);
- write to a rollup, which says what version of its table it reflects;
- write Timelake's keys into a snapshot's summary, such as a last-value index that doesn't have the new rows;
- call a snapshot an append that removes files, since rollups and the last-value index go by what a snapshot says it does;
- expire snapshots that an upgrade keeps for a rollback ([spec 8](0008-format-versions.md)).

**Files of the table that a commit doesn't mention.** A snapshot's manifest list says which files the table has after it,
the older ones included. An engine that makes the list from an older snapshot than the one it names as its parent, or
that merges manifests and forgets one, takes rows out of the table, and nothing in its commit says so. So the catalog
compares the list with that of the parent:

- a manifest that the snapshot didn't write itself has to be in the parent's list, with the same sequence number;
- if a manifest of the parent isn't in the list, each file in it has to be in one that the snapshot wrote, as kept, with
  its sequence number, or as removed. No other file can be;
- the parent has to be in the table, or in the same commit.

An engine that rewrites or merges manifests, or replaces files, says all this, and its commit is accepted. A snapshot
without a parent, which replaces all rows, has only manifests of its own. An append that goes on top of others gets a
list from the catalog in any case, so what its own leaves out isn't lost, and it isn't refused. The parent's list and
manifests are in memory if this process has read or committed that snapshot: an append and a rewrite then take as many
requests as without the comparison.

For every table, also one without Timelake settings, the UUID, the location, and the format version stay, and the current
snapshot can't be removed.

**`_ingest_ts`**, which Timelake's tables have by default ([spec 12](0012-late-data-and-dedup.md)), is for the engine to
fill: it is a required column, and an engine refuses rows without it. Among the versions of a row the latest insertion
counts, not the latest commit.

**After an engine's commit** the hint and the head are of its version, and the next refresh of a rollup has its rows. If
the commit deleted or replaced rows, no query uses the rollups until then ([spec 27](0027-rollups.md)). The snapshot has
no last-value index ([spec 6](0006-last-value-index.md)), and Timelake's appends start none, since it would lack the
engine's rows. So queries for the newest row of each series stay right, and read the data files for it, which is
slower. `timelake maintain` builds an index again.

**After an engine's expiry or rollback** the table knows its batches as after Timelake's own
([spec 2](0002-commits.md)): a batch that is sent again isn't written twice, and one whose rows a rollback took out is
written. An engine doesn't know the properties that say so, so the catalog adds them to its commit:

- which snapshots are out of the history (`timelake.rolled-back`), if snapshots go or `main` goes back;
- the state of the ingestions that the version had to which `main` goes back (`timelake.ingest-state`);
- the record of batch IDs (`timelake.batch-id-record`), with the IDs of the snapshots that go;
- which rows those snapshots deleted or replaced (`timelake.changed-rows`, [spec 27](0027-rollups.md)), so that the
  rollups replace the buckets of that time.

Files of batch IDs and last-value indexes that only those snapshots had are put on the list of a later expiry by
Timelake, since the engine doesn't know them. Data files and manifests are the engine's to delete. Spark does it in the
same command. PyIceberg doesn't, and Timelake doesn't look for them.

### Planning a scan

An engine that plans a scan itself reads the snapshot's manifest list and its manifests from the bucket. It can ask the
catalog for the list of files instead (`POST …/plan`), and needs one request for it. The catalog has the manifests of the
newest snapshot in memory, as its engine does. PyIceberg asks if its property `scan-planning-mode` is `server`; by default
it plans itself, and so does every other client, since the catalog doesn't tell them to ask. [Decision
60](decisions/0060-the-catalog-plans-scans-if-asked.md) has what it saves, and why it isn't for everybody.

- **The answer is complete:** all files with their partition, size, and row count, and nothing to come back for. The
  `plan-id` means nothing. Column statistics are left out.
- **Files are left out** by the bounds and null counts of their columns, with the code that Timelake's own queries use: by
  comparisons, lists of values, prefixes, and nulls, of a column of the types `boolean`, `int`, `long`, `double`,
  `date`, `timestamp`, `timestamptz`, and `string`.
- **What the catalog doesn't understand costs time, and no rows.** The client filters the rows of every file itself, so a
  condition that says nothing about files is taken for one that is true: a function of a column, a field inside one, an
  unknown name, or a value that isn't one of the column's type. So is the opposite of a value (`!=`). `NOT` is taken down
  to the comparisons first, as the opposite of "true for all" would leave out everything.
- **The filter goes back to the client with every file** (`residual-filter`). PyIceberg takes a file that comes without
  one for one whose rows all count.
- **An older snapshot** has its own files. A name in the filter is the column that has it now, or, with
  `use-snapshot-schema`, the one that had it then. PyIceberg 0.12 sends the old names and doesn't say so. So if a snapshot
  is named and the two differ, the condition leaves out nothing.
- **A table with rows marked as deleted** (merge-on-read), which only another engine can make, is 406: the client can
  plan it itself. A snapshot that isn't there is 400.
- To come: planning with the last-value index, and with Bloom filters in Parquet files.

### Dropping tables

A drop is the engine's ([spec 3](0003-object-store-catalog.md)): it puts a marker as the table's next version, so it and
a commit can't both happen. A commit that comes later is 404, and one that came first goes with the table.

- **Without `purgeRequested=true`** the files stay in the table's directory. Engines leave them unless told otherwise:
  DuckDB, `PyIceberg`'s `drop_table`, and Spark, whose `DROP TABLE … PURGE` deletes files itself. The name is free, and
  the next table under it neither reads nor deletes them.
- **With `purgeRequested=true`** everything in the directory is deleted, also what is left there of tables that had the
  name before.
- **A name whose table was dropped already** is 404. But a purge deletes the files that are left there, and is 204 then:
  a client whose first purge was cut short, or who dropped the table without its files, needs no access to the bucket to
  get rid of them. With nothing left it is 404, too.
- **`purgeRequested`** is `true` or `false` in any letter case, since `PyIceberg` sends `True`. Anything else is 400.
- **Files of another program** where the table would be: 404, and a purge says which files are in the way (400).
- **A new table before a purge has deleted the files** is 409: the old table is dropped, and its files are still there,
  or may be, where the catalog can't tell them from those of the new one. They go when the new one is purged.
- **An unknown outcome** is 500 `CommitStateUnknownException`, as after a commit. The same request again tells: 404 if
  the table is gone. A new table may have the name by then, so a client should look before it repeats a drop.
- A drop runs to its end when the client hangs up.

### The service

`serve`, and the program `timelake-catalog --warehouse <location>` around it, serve the API over HTTP. TLS is for what is
in front of it. It is a binary of its own: `timelake catalog serve` would make the published CLI depend on a crate that
isn't published yet, so that is decided with the release.

- **Where:** `--listen`, by default `127.0.0.1:8181`, which only this machine reaches.
- **Who:** clients send a token (`Authorization: Bearer …`), which comes from `TIMELAKE_CATALOG_TOKEN` or `--token-file`. A
  flag that takes it would show it to the machine's other users. It is compared in constant time, and neither the token
  nor what clients send for one is written to the log. Without it every path is 401, so that nobody learns what is
  there.
- **Without a token** the catalog starts only on a loopback address. `--allow-anonymous` lifts that, for a proxy in front
  that checks requests. On loopback it answers requests that name this machine (`Host`) and don't come from a web page
  (`Origin`): else any page open in a browser here could read the tables' metadata through a name that it points at
  127.0.0.1.
- **How much:** `--max-connections` (1024), `--client-timeout` (30 s to send a request or to take a part of the answer, and
  for a connection without requests), and 64 KiB of headers, before a client has shown a token. A body has 8 MiB at most,
  and is read only then. After SIGTERM or Ctrl-C, requests under way get `--stop-timeout` (10 s).

The serving loop, the comparison, and the signals are the crate `timelake-service`, which `timelake-ingest` uses too
([spec 36](0036-ingest-and-rules.md)).

## Decisions

| ID | Decision | Status |
|---|---|---|
| D2 | Ship our own Iceberg REST catalog, `timelake-catalog`, that is optional and scales to zero | Accepted |
| D31 | Build `timelake-catalog` as a focused crate on the engine and `iceberg-rust`, not on an existing catalog: those keep the current version of a table in their own database, and Timelake's is the bucket | Accepted ([why](decisions/0022-own-rest-catalog.md)) |
| D32 | With the catalog in use, rollup definitions are read and changed through it; they are stored in table properties either way, so they stay portable | Accepted |

## Open questions and issues

- [#129](https://github.com/polythings/timelake/issues/129) timelake-catalog: an Iceberg REST catalog service
- [#502](https://github.com/polythings/timelake/issues/502) Rows that an engine wrote twice in one commit, and a file
  that it adds a second time, aren't noticed
- [#500](https://github.com/polythings/timelake/issues/500) Taking back a table that was dropped without its files
- [#481](https://github.com/polythings/timelake/issues/481) Maintenance: build the last-value index again after another
  engine's commit

## History

- 2026-10-11: catalog design (SPEC.md §5, D2)
- 2026-10-19: moved from SPEC.md into spec 4, then into this spec when the specs were regrouped one per feature.
- 2026-12-23: build a focused catalog (D31, #105); where rollup definitions live (D32, #108).
- 2026-12-24: access rights and scoped credentials are a later step; what stands in front of the service until then.
- 2026-12-25: the REST API for reading, and the program `timelake-catalog` that serves it, with a token.
- 2026-12-25: commits, and what another engine can't do to a Timelake table.
- 2026-12-25: dropping tables, with their files or without.
- 2026-12-25: creating tables, and creating and dropping namespaces.
- 2026-12-25: creating a table with its first commit. Considered: leaving the place alone, and taking the files that the
  commit names for the table's own. Those of a second client that is about to create the table, or of one that gave up,
  would then keep everybody from creating it. Also considered: checking at the commit that the files are there. A drop
  that has listed them, and is slow, deletes them after that.
- 2026-12-25: an engine's expiry keeps the IDs of batches, and its rollback the state of ingestions (#558).
- 2026-12-25: a repeated commit is never told that it failed if its rows may be in the table (#503). Considered: looking
  for its data files in the table's snapshots. That costs reading their manifests, and once a compaction has replaced
  the files, a 409 would make the engine add them again, so that the rows are there twice. Also considered: a record of
  the expired snapshots and their numbers, beside that of batch IDs. Every expiry would write one, and every writer would
  have to know of it. The times of the files are there anyway.
- 2026-12-25: `ETag` and `If-None-Match`, and `--max-age`. Considered: a cache of the catalog's own. The engine has one,
  which its commits keep up to date.
- 2026-12-26: appends on top of others, and several in one version. Considered: one snapshot for all of them. Engines
  look for the id of their snapshot after a commit whose answer was lost, and would add its rows again. Also considered:
  letting every commit wait, without putting any on top of others. That saves the catalog's own lost races, but every
  client but one still gets 409. Other writers can ask the catalog to wait
  ([decision 50](decisions/0050-a-writer-asks-a-catalog-to-wait.md)). Not for everybody by default, since an engine that
  replaces rows sends an append, too ([decision 51](decisions/0051-a-client-asks-for-its-appends-to-go-on-top.md)).
- 2026-12-26: planning scans (decision 60), and why there are no commit events (decision 61).
- 2026-12-26: a commit has to say what became of every file that the table had.
- 2026-12-26: a client whose clock is behind can commit (#583). Before, its commit was 400 if it was more than a minute
  behind, and so was a new table whose first rows took longer than that to write.
