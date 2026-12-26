# Where Timelake's stored bytes are, beside DuckLake's (#644)

After the maintenance, TSBS IoT small takes 50 MB in Timelake, without the files that it deletes by itself within the
hour, and 25 MB in DuckLake. Is it the data files, the metadata, or something else?

**Method:** `scripts/stored_bytes.py` reads the tables' Iceberg metadata after a run on local disk (1,728 commits) and
says for each file whether the current snapshot has it, only older ones, or none. Byte counts don't depend on the
machine; this was a shared one. The whole output, with the columns: [stored-bytes.txt](stored-bytes.txt).

| Timelake, tuned | MB |
|---|--:|
| Data files of the current snapshots, with two rollups | 22.8 |
| Data files that only older snapshots have | 17.6 |
| Metadata: older `metadata.json` files, manifests, manifest lists, heads, notes of the expiries | 9.8 |
| **Stays** | **50.2** |
| Files that no snapshot has any more, deleted once they are an hour old | 128.1 |

DuckLake's data files take 24.8 MB for the same rows. They have a hidden row number (4.2 MB) and larger times; Timelake's
have larger coordinates (#692) and loads (#635).

**So:** the difference is history, not the format of the data. Timelake keeps the last 100 snapshots of a table, and with
them the small files that were merged since. DuckLake's tuned maintenance deletes all snapshots but the newest; its
default form keeps them all and takes 73 MB. What Timelake keeps is as large as the last 100 commits, so it doesn't grow
with the table: with industrial IoT data, whose files are larger, Timelake keeps 54 MB and DuckLake 89 MB.

**With one snapshot, like DuckLake:** a run with `max-snapshots=1` and `min-snapshots=1` stores 24.2 MB, of which 22.7
MB are the current data files (TSBS IoT small on S3, 576 commits; with 100 snapshots 56.0 MB). DuckLake stores 25.2 to
38.6 MB, of which 24.7 MB are data files. So with the same history, Timelake takes no more space. The commits were as
fast in the median (90 ms), with a p95 of 530 instead of 230 to 274 ms, and the queries the same; that is one run:
`runs/20261226T140040Z-tsbs-iot-small-aws-s3-lakehouse-one-snapshot.jsonl`. A reader that still uses an older version
has only the hour until its files are deleted.

**Decided:** the benchmark shows the current data files beside what is stored. It goes on counting history, since that is
stored and paid for, and the website says so next to the number. Timelake's default of 100 snapshots stays: nothing here
says that it is wrong, and it costs a fixed amount.

**How sure:** the byte counts are exact and the same in the tuned and the default form. **What would change it:** tables
that stay small and get many commits, of which someone has thousands. There, history is most of what is stored.
