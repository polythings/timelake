# Experiments of 2026-12-26: many clients that append through the REST catalog (#129)

**The questions:** when many clients append to one table through `timelake-catalog`, should it put an append on top of
what others committed first, and for whom? And how do those that write to the table without the catalog get through
then?

**The decisions:** [51](../../../../spec/decisions/0051-a-client-asks-for-its-appends-to-go-on-top.md), only if the
client asks for it, and [50](../../../../spec/decisions/0050-a-writer-asks-a-catalog-to-wait.md), those that come too
late ask the catalog to wait. They have the tables, what else was considered, and what this can't show.

## The runs

All with PyIceberg 0.12.0, a process for each client that appends one row after the other for 45 seconds. A client that
gives up after its own tries starts the same append again. RustFS on the same machine, behind a proxy
(`bench/tools/s3proxy`) that holds each answer back for 20 ms. A c8g machine with 32 cores that compiled and tested
other things at the same time, so small differences mean nothing. One run for each line unless it says otherwise. After
each run, the rows of every client were counted: all were in the table once, in every run.

| File in `runs/catalog-appends/` | What | Commit |
|---|---|---|
| `alone.jsonl`, `alone.txt` | 1 to 16 clients, and 2 catalogs | `8e4a9678` |
| `alone-1.txt` | the same without a single client, a run before that. Only the summary: the times of each append were lost | #722 |
| `deletes.jsonl`, `deletes.txt` | 1, 4, and 16 clients, beside `timelake maintain` and a client that appends a row and deletes it again | #722 |
| `beside.jsonl`, `beside.txt` | 16 clients, beside `timelake maintain`, `timelake append`, or both | #722 |
| `prototype-maintain.txt`, `prototype-writer.txt` | six ways to let others through | `prototype.patch` on a draft of #722 |
| `draft.txt` | a first version of what was built | a draft of #722 |
| `spark.txt` | what Spark does after a 409, and with its append on top | `spark_on_top.py.txt` beside it |

- **In the prototypes and the draft,** the appends of all clients went on top (`--rebase-appends all` today). "off" is
  `none`.
- **`prototype.patch` doesn't apply to `main`.** The draft that it is for wasn't published. It is kept to show how each
  way worked: `CATALOG_PAUSE` is a number of milliseconds, `last`, or `turns` (the requests), and `CATALOG_MAINTAIN` is
  the maintenance inside the catalog.
- **[#722](https://github.com/polythings/timelake/pull/722)** is the pull request that brought this in, as
  `bb2ec5ae` on `main`. The catalog's code is the same in `8e4a9678`.
- **In `draft.txt`, the rate beside the deletes is too low:** that program divided the appends by the time until the
  last delete had ended, long after the appends. `catalog_writers.py` divides by the clients' own time.

## To repeat it

```sh
cargo build --release -p timelake-cli -p timelake-catalog
s3proxy -listen :29000 -upstream localhost:9000 -admin :29001 -ttfb 20ms &    # bench/tools/s3proxy
export AWS_ENDPOINT=http://localhost:29000 AWS_ALLOW_HTTP=true AWS_REGION=us-east-1
export AWS_ACCESS_KEY_ID=… AWS_SECRET_ACCESS_KEY=…
measure="uv run python bench/scripts/catalog_writers.py s3://timelake-test/catalog-writers --out runs.jsonl"
$measure --writers 1 2 8 16
$measure --writers 1 2 8 16 "--catalog-args=--rebase-appends none"
$measure --writers 16 --catalogs 2 --beside maintain,writer
$measure --writers 16 --beside maintain,writer
$measure --writers 16 --beside maintain,writer -o timelake_commit_requests=off
$measure --writers 1 4 16 --beside maintain,delete
```
