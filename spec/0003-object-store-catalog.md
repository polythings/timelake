---
number: 3
title: Object-store catalog
area: Tables and storage
status: done
updated: 2026-12-25
versions: [0.1.0, unreleased]
related: [2, 7, 22, 32]
issues: [469]
---

# 3. Object-store catalog

**Done** · updated 2026-12-25 · versions 0.1.0, unreleased · milestone: [v0: a maintenance-free time-series table on S3](milestones/v0.md)
· related: [spec 2](0002-commits.md), [spec 7](0007-table-head.md), [spec 22](0022-block-cache.md), [spec 32](0032-rest-catalog.md)
· decision records: [A dropped table leaves a last version as its marker](decisions/0015-drop-leaves-a-version.md), [The version hint only goes up](decisions/0037-hint-only-goes-up.md), [On R2 and Google Cloud Storage, a process overwrites the hint and the head at most once a second](decisions/0039-one-overwrite-a-second.md)

## Summary

Tables are committed through the object store alone: `vN.metadata.json` written with put-if-absent, plus a version
hint, in the layout of Iceberg's Hadoop catalog. Plain DuckDB and Spark read the tables with no catalog service, and
concurrent writers need nothing but the bucket.

## Design

- **Layout:** `<table>/metadata/vN.metadata.json`, committed with a conditional write that fails if the version
  exists (S3 `If-None-Match`; GCS and Azure preconditions) and confirmed by a listing ([spec 2](0002-commits.md)), and `<table>/metadata/version-hint.text`, updated after
  each commit, in the background since the two-step commit ([spec 2](0002-commits.md)). For a short time there can also be
  `<table>/metadata/version-wanted-<uuid>`, with which a writer asks a REST catalog to wait ([spec 2](0002-commits.md)).
- **Readers:** plain DuckDB `iceberg_scan('<table dir>')` and Spark's HadoopCatalog read the newest version through
  the hint. The Timelake reader finds it with a listing or the head ([spec 7](0007-table-head.md)).
- **Lake:** a lake is a prefix in a bucket; `timelake-tables.json` lists its tables.
- **Namespaces** are the lake's directories. `<namespace>/timelake-namespace.json` is there for one that was created or
  dropped through the REST catalog, which alone reads it ([spec 32](0032-rest-catalog.md)).
- **Timelake's own namespaces (2026-12-25)** begin with `_`. `TableName` refuses them, so no table can be created or
  opened in one, also through SQL and the REST catalog, and `namespaces()` leaves them out. `<warehouse>/_timelake/` is
  the one folder for what isn't a table's: rule sets in `_timelake/ingest/` ([spec 36](0036-ingest-and-rules.md), D64),
  and policies in `_timelake/policies/` ([spec 40](0040-agent-access.md)). A table's own name can begin with `_`.
- **Locations (2026-12-25)** have the path as it is, not percent-encoded: `file:///data/a b`. PyIceberg 0.12 and DuckDB 2.0
  write them like that, and take an encoded one for a folder with `%20` in its name. So a local path, or a prefix in a
  bucket, goes into the metadata as it was given, and a `file://` or `http(s)://` URL without its encoding. Timelake 0.7.0
  and older encoded the path, and wrote to the folder with the encoded name (#323). If only that one has tables, the lake
  opens it and gives a warning. In a bucket, that would cost requests, so there it doesn't look.
- **Listings** have the prefix as S3 signs it, a space as `%20`. `object_store` sends a `+` and signs `%20` (0.13.2, and
  0.14.3 too). Amazon S3 accepts both, RustFS answers 403.
- **Dropping a table (2026-12-24)** is a commit: it puts a marker, a small JSON file, as `vN+1.metadata.json`, where N
  is the highest version there. The marker stays, and so does the hint, which names it. All other files are deleted.
  The next `create_table` of that name starts at N+2. So no version number is used twice under a name, and a file, a
  hint, or a head that a writer of the dropped table still writes is below everything of the new one
  ([spec 2](0002-commits.md)). In this order:
  1. Put the marker with put-if-absent. If a commit has taken the number, start again from the newest version. If another
     drop has, go on with step 3: a drop of a name that is dropped already finishes the work of one that was cut short.
     If the place is reserved for the next table (below), put a marker above the reservation all the same.
     Only the name counts, not which table an earlier call was about: if there is a new one by then, that is dropped.
  2. List the versions. If one of the same table is above the marker, the number was free because expiry had deleted
     that version: remove the marker and start again, bound to the `table-uuid` seen first, for at most ten rounds. If
     a table of another `table-uuid` is there, the first one was dropped by someone else, and this one stays, with its
     files, also if it was dropped by then without them. Whether the files of the first one are gone is looked up as
     in step 3. The `table-uuid` is known for one call only.
  3. List the files to delete, then the versions. In this order: a file of the next table is there only after that
     table's first version or its reservation, so with none above the marker, no such file is among those listed. The
     head is the exception, as it has the same name for every table: a drop can delete the one that the next table has
     just written. That costs its readers requests until its next commit. With either above the marker, the drop
     deletes nothing, and what is left of the old table stays beside the next one until that is dropped. A drop that
     says it is done has to be right, so it looks at the files again:
     - Those listed before the next table was there are the old table's, and so are the versions below the marker. If
       one of them is still there, the drop is an error that says so.
     - Other names don't say which of the two tables they are of. If there are such files, it is an error, too: the
       files of the old table *may* still be there.
     - If there are neither, the drop is done: another process has deleted them.
  4. Write the hint, then delete the versions, the oldest first, and then the other files. A process that has version K
     open takes it for the newest one if K is there and K+1 isn't. They go in groups, in order: 1,000 with one request
     on S3, 256 on Azure, and 10 side by side elsewhere. If the drop is killed while a group goes, such a process can
     read the old table until someone drops it again. Its commits fail. With one version after the other, a drop
     took 36 requests with 21 metadata files and 115 with 101, most of them in sequence. It takes 15 now with either.
- **Whose files a drop deletes:** with a version or a marker there, the directory is Timelake's, and all files in it
  go, also those of other engines, which write to the table under names of their own. With neither, it can be another
  program's: a table of another Iceberg catalog, or plain Parquet files. If a file has a name that Timelake doesn't
  give (`layout::is_timelakes`), the drop deletes nothing and is an error, and so is creating a table there, which would
  make the directory Timelake's. Files whose names start with a dot or an underscore don't count, as file managers
  leave some. If all are Timelake's by name, they are what a drop by 0.7.0 left, or a writer that came too late: a drop
  deletes them, and a new table can be created beside them.
- **Dropping a table without its files (2026-12-25),** as `DROP TABLE` in another engine does through the REST catalog
  ([spec 32](0032-rest-catalog.md)), is the first two steps and the hint. The marker says so (`timelake-files-kept`),
  and every file stays. The next table under the name has nothing to do with them, and nothing deletes them but a drop
  that deletes files: `timelake drop`, or a purge through the REST catalog, of the name as it is then or of a later
  table. If the table was dropped without its files already, such a drop puts another marker, which says that they are
  gone, and then deletes them. So for each thing that deletes in a table's directory:

  | What deletes | Files kept of an earlier table |
  |---|---|
  | Expiry of snapshots, after a compaction or retention took files out of them | Deletes what only its own table's expired snapshots used: none of them |
  | Lists of files that wait to be deleted (`timelake-expired-*`, [spec 20](0020-compaction.md)) | Each names its table's `table-uuid`. Those of another table stay, and so do their files. Each is read at every maintenance to see that ([#504](https://github.com/polythings/timelake/issues/504)) |
  | Expiry of old metadata files | Goes down to the newest marker. If that one says that files are kept, all below it stay |
  | A commit or an append that failed | Deletes the files it wrote itself, unless its version was the table's before the drop, or may have been ([spec 2](0002-commits.md)) |
  | A create that finds the table dropped already | Leaves its first version. If that came with files, the outcome is unknown, also if there is another table by then: who wrote the files would delete them after any other error |
  | The hint and the head | The next table replaces them: every table has them under the same names |
  | A pipeline that saves the state of its rules (`ingest/<pipeline>/rules/<table-uuid>/`, [spec 36](0036-ingest-and-rules.md)) | Each table's is under its own `table-uuid`. The next table's pipeline neither reads nor deletes that of the old one |
  | A drop with files | Deletes everything in the directory |
  | A clean-up of stray files ([#50](https://github.com/polythings/timelake/issues/50), not built) | Has to leave all that is older than the newest marker that says so |

  No file of the next table has the name of a kept one: they have UUIDs in their names, or a version number, and the
  numbers go on. The last version's metadata file stays with the rest, so the drop can be taken back
  ([#500](https://github.com/polythings/timelake/issues/500)).
- **A place for a table that comes with its files (2026-12-25):** through the REST catalog, an engine can write a table's
  first files before it creates the table ([spec 32](0032-rest-catalog.md)). A drop beside it must not delete them
  unnoticed, and in a directory without a version they would look like another program's. So the place is reserved first
  (`Lake::reserve_table`), with a marker of its own above whatever is there. It has the `table-uuid` of the table to come
  (`timelake-reserved-for`), and repeats the marker below it. It says nothing of its own about a drop, and a writer of
  the table before looks at the marker below. Where nothing was, it names no table, and says that files are kept.
  - **A drop that deletes files** puts its marker above a reservation, also when the marker below says that the files are
    deleted. Taking the reservation for a drop to finish, it would delete the new files.
  - **The first version is put** only if the reservation is listed, and no marker above it says that files were deleted.
    The same listing gives the version its number. A drop that comes later wants that number, too: either it finds the
    table there, or the create finds the marker, and looks again. And a drop deletes the versions before all other files,
    so while the reservation is listed, the files written after it are there.
  - **Otherwise the create is an error** ("not found"): another process may have deleted the files. Nothing is created,
    and the engine has to start again.
  - **Several engines can reserve the place** of one name, and the first one to commit creates the table. A reservation
    repeats a deleting marker, and isn't another drop: the two have the same table and time. A new marker always has a
    later time than the one below it, whatever the clock says.
  - **If the table is never created,** the reservation stays, as a marker does. The name is free, `create_table` creates
    a table above it, and the files that the engine left go with the next drop that deletes files.
  - **With files of another program** there already, it is an error, as creating a table is.
- **Creating a table** puts version 1, or the one after the marker, and lists the versions before it says that the table
  exists, as a commit does: if the marker of a newer drop is there, it tries again above that one. A put that was refused
  or failed is read back. If there is a table without a hint, as after a create that crashed, `create_table` writes the
  hint and then says "already exists".
- **Listing tables:** a directory with metadata files counts, unless the newest one is a marker. So `tables()` lists the
  versions of each directory, and reads the newest file only if it is as small as a marker. That is one LIST for each
  table, where it was a HEAD of the hint before. For 100 tables, with 30 ms per request (RustFS behind a proxy, a new
  process each time), it takes 350 ms instead of 330 with 3 versions per table, and 455 ms instead of 335 with 51.
- **Stores:** any store with conditional writes, and listings that show a file as soon as it is written: S3, GCS, Azure, R2, Tigris, MinIO, RustFS, local disk. HTTPS for
  reading only.
- **Listing by directory (2026-12-25):** S3 directory buckets (S3 Express One Zone) refuse a prefix that doesn't end in `/`
  and a start, and list in no order. The versions of a table are listed with the prefix `metadata/v` elsewhere, and there
  with `metadata/`, from which the engine picks them: storage option `timelake_list_prefix` (`name` or `directory`),
  by default `directory` for buckets whose names end in `--x-s3` or `--xa-s3`. One request gives up to 1,000 files, and
  `metadata/` has about 4 per commit of the last hour, so a commit with 10,000 of them takes 10 LISTs, in sequence.
  Nothing relies on the order of a listing, on any store: `v10` comes before `v9` in every one. A HEAD for `vN+1` can't
  replace the listing after a commit ([spec 2](0002-commits.md)).
- **Writes of the same object (2026-12-25, #469):** every commit overwrites the hint and the head. Cloudflare R2 and
  Google Cloud Storage take about one write a second to the same object, and answer more with 429. Such an answer
  halved the rate of all requests of the lake ([spec 22](0022-block-cache.md)), though both are only shortcuts for
  readers.
  - One task per process and object writes them, always for the newest commit, and waits
    `timelake_overwrite_interval` after a write: 1 second on those two stores (R2 is known by its endpoint), none on
    others. `flush` waits for the last one. A head that another writer's got ahead of waits as well before it is
    tried again.
  - The task runs on the runtime of the commit that started it. If that runtime ends, or nobody drives it any more, which
    shows after 6 seconds, a commit on another runtime that waits for its state starts a new one. The old one stops
    at its next step if its runtime goes on. A write that only takes long isn't replaced.
  - A 429 for one of these two objects is counted and sent again, but doesn't lower the rate. Nor does one for a new
    version's metadata file, which several writers can try to create within a second: each lost race lowered the
    loser's rate, down to a few requests a second. A 503 lowers it: S3 answers with it when a prefix gets too many
    requests.
  - With several commits a second, the hint and the head can be a second old. Timelake's readers probe or list for newer
    versions. A reader that goes by the hint alone sees the older version until then.
  - With several processes, the write of an older commit can still be on its way when a newer one is done. Both writes are
    conditional, so it doesn't replace that one ([decision 37](decisions/0037-hint-only-goes-up.md)).
  - Considered: the same interval on every store. On S3, it would save two PUTs for each commit that is skipped, and
    cost each first query of a process the requests from the older head to the newest version.
  - The shared writer writes both before an append returns, as there may be nothing that runs afterwards. In a Worker,
    each append can be a process of its own. A 429 for one of them is ignored there, as any failure is, and the next
    append writes both again.
- **Testing the store:** before an opened lake creates its first table in object storage, it writes an object of its
  own (`<namespace>/<uuid>.probe`) twice and deletes it. If the store takes the second write, or answers that it has no
  conditional writes, the create fails and names the store. The object isn't one of the table's files, and lies beside
  the tables, not under one: a drop of the same table by another process can't delete it between the two writes, which
  would look like a store that ignores the condition. Two PUTs and a DELETE per opened lake that creates tables;
  `timelake_conditional_write_check=off` skips them. A test write that fails proves nothing, so it fails the create
  too; credentials that may write only the table's own prefix get an error that says so. A probe that can't be deleted
  stays, and keeps an otherwise empty namespace in `namespaces()`. Opening a table doesn't test the store, since that would cost every writer the requests.
- **CI** runs writers that race on RustFS (`crates/timelake/tests/s3_compatible.rs`), as a service container on
  localhost.
- **Later:** the REST catalog ([spec 32](0032-rest-catalog.md)) can serve the same layout, adding commit queueing,
  caching and scan planning; tables don't change.

## Decisions

| ID | Decision | Status |
|---|---|---|
| D17 | v0 catalog layout is Hadoop-catalog compatible: `<table>/metadata/vN.metadata.json` committed with put-if-absent, plus `version-hint.text`. Plain DuckDB `iceberg_scan('<table dir>')` and Spark's HadoopCatalog read tables with no catalog service. A REST endpoint can serve the same layout later. | Accepted |

## Open questions and issues

- [#353](https://github.com/polythings/timelake/issues/353): every dropped name costs two requests in each `tables()`,
  `create_table`, and `drop_table`.

## History

- 2026-10-12: built in v0 (D17)
- 2026-10-19: moved from SPEC.md into spec 4, then into this spec when the specs were regrouped one per feature.
- 2026-12-23: creating a table tests the store's conditional writes; CI tests commits on an S3-compatible server (#28).
- 2026-12-23: a commit is confirmed by a listing, and creating a table checks that no newer versions of an older table
  are there (#256).
- 2026-12-24: dropping a table leaves a marker and the hint, and the next table goes on from its number (#51, #274,
  #277). Considered: a marker file beside the versions, with a name of its own. Commits, creates, and hint readers would
  each need another request to see it, and a commit and a drop could still cross. As the next version, it is what they
  all look for, and the put-if-absent decides between them. The marker doesn't have the old table's id under the key
  `table-uuid`, so that a Timelake which checks its commits, but doesn't know markers, can't take it for a version of
  the table.
- 2026-12-24: without a version or a marker, a drop deletes nothing if there are files of another program, and no table
  is created beside them (#352).
- 2026-12-25: dropping a table without its files, for the REST catalog. Considered: refusing a drop that doesn't ask for
  a purge. It would break the ordinary `DROP TABLE` of every engine, since none asks for one by default.
- 2026-12-25: a drop that finds a new table before it has deleted the old one's files fails and says that they are still
  there, or that it can't tell. Before, it returned as if they were gone. Considered: going by the time that the store
  gives each file. It has whole seconds on S3, and a table can be created in the second of the drop.
- 2026-12-25: a marker also reserves the place of a table whose files come first. Considered: one marker per name, put
  only where nothing was. A drop then takes it for its own, and deletes the files of the table that is being created. A
  create whose hint can't be written says that its outcome is unknown, since the table is there.
- 2026-12-25: tables in S3 directory buckets, which list whole directories only (#451). Tested by hand in a real one,
  with one writer and with six: 280 appends, none failed, no rows missing.
- 2026-12-25: the hint and the head are written at most once a second where the store takes no more (#469).
- 2026-12-25: a warehouse is in the folder that was named, whatever characters its path has (#323). Considered: refusing
  such paths for new warehouses, and moving old ones, whose metadata has the paths of all files. PyIceberg 0.12 and
  DuckDB 2.0 read tables in such folders, except for `#` and `?` (PyIceberg), and `"` (DuckDB).
- 2026-12-25: namespaces that begin with `_` are Timelake's own (#484). Considered: only `_timelake`, which leaves no place
  for a second one later without taking a name from somebody.
