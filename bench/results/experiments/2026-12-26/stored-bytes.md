# Where Timelake's stored bytes are, beside DuckLake's (#644)

After the maintenance, TSBS IoT small takes 50 MB in Timelake, and 25 MB in DuckLake with its catalog in SQLite. Timelake
has another 128 MB in files that it no longer uses: they can go once they are an hour out of use, and the next expiry
after that deletes them. Without another expiry they stay. Is it the data files, the metadata, or something else?

**Method:** `scripts/stored_bytes.py` reads the tables' Iceberg metadata after a run on local disk (1,728 commits) and
says for each file whether the current snapshot has it, only older ones, or none. Byte counts don't depend on the
machine; this was a shared one. The whole output, with the columns: [stored-bytes.txt](stored-bytes.txt).

| Timelake, tuned | MB |
|---|--:|
| Data files of the current snapshots, with two rollups | 22.8 |
| Data files that only older snapshots have | 17.6 |
| Last-value indexes, nearly all of older snapshots | 2.5 |
| Older `metadata.json` files | 4.8 |
| Manifests, manifest lists, heads, and the newest `metadata.json` | 2.3 |
| **In use** | **50.0** |
| Files that wait for their deletion, and the lists of them | 128.0 |
| **On the disk** | **178.2** |

The difference to the sum is rounding. DuckLake's data files take 24.8 MB for the same rows. They have a hidden row number
(4.2 MB) and larger times; Timelake's have larger coordinates (#692) and loads (#635).

**So:** the difference is history, not the format of the data. Timelake keeps the last 100 snapshots of a table, and with
them the files that were replaced since. DuckLake's tuned maintenance deletes all snapshots but the newest; its default
form keeps them all and takes 73 MB (the catalog in SQLite, local disk). How much history takes depends on the table: a
compaction can rewrite a whole partition, and the old one then stays for 100 commits, so it grows with the partitions and
with how often they are compacted. It was 27 MB here, 33 MB with 576 larger commits on S3, and 29 MB with industrial IoT
data (`iiot tiny`: Timelake 54 MB, DuckLake with PostgreSQL 89 MB, on S3).

**With one snapshot, like DuckLake:** a run with `max-snapshots=1` and `min-snapshots=1` has 24.2 MB in use, of which 22.7
MB are the current data files, and 86.3 MB that wait for deletion (TSBS IoT small on S3, 576 commits; with 100 snapshots
56.0 and 58.6 MB). DuckLake stores 25.2 to 38.6 MB, of which 24.7 MB are data files. So with the same history, Timelake has
no more in use. The setting reaches the two tables, not their rollups. Those keep up to 100 snapshots, but had only 3
after the same run on local disk, with 0.2 MB of older data, which the 24.2 MB have too. The commits were as fast in the median (90 ms), with
a p95 of 530 instead of 230 to 274 ms, and the queries the same; that is one run:
`runs/20261226T140040Z-tsbs-iot-small-aws-s3-lakehouse-one-snapshot.jsonl`. A reader that still uses an older version has
only the hour until its files may be deleted.

**Decided:** the benchmark shows the current data files beside what is stored. It goes on counting history, since that is
stored and paid for, and the website says so next to the number. Timelake's default of 100 snapshots stays: nothing here
says that it is wrong.

**How sure:** the byte counts are exact, and the same in two runs. **What would change it:** large partitions that are
compacted often, or tables that stay small and get many commits. There, history can be most of what is stored.
