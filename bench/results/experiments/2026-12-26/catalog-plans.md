# Experiments of 2026-12-26: scans planned by the REST catalog (#129)

**The question:** how much does it save if the catalog finds the files for a query, and not the client?

**The decision:** [60](../../../../spec/decisions/0060-the-catalog-plans-scans-if-asked.md), the catalog does it for
clients that ask. It has the table, and what this can't show.

## The runs

`bench/scripts/catalog_plans.py` with PyIceberg 0.12.0 on an M1 Pro laptop with other work. Debug builds of `timelake`
and `timelake-catalog`. RustFS on the same machine, behind a proxy (`bench/tools/s3proxy`) that holds each answer back
for 20 ms and counts the requests. Each table has 30 days and 20 series, and each commit a row of each series and day. 5
rounds for each line. "warm", "after a commit", and "cold" are explained in the script. PyIceberg keeps nothing from one
round to the next.

| File in `runs/catalog-plans/` | Tables | Files |
|---|---|---|
| `merged.jsonl` | 1, 20, and 100 commits, with Timelake's maintenance after appends, as by default | 30, 40, and 32 |
| `unmerged.jsonl` | 20 and 100 commits with `--no-maintain` | 600 and 3,000 |

## To repeat it

```sh
cargo build -p timelake-cli -p timelake-catalog
s3proxy -listen :29100 -upstream localhost:29000 -admin :29101 -ttfb 20ms &    # bench/tools/s3proxy
export AWS_ENDPOINT=http://localhost:29100 AWS_ALLOW_HTTP=true AWS_REGION=us-east-1
export AWS_ACCESS_KEY_ID=… AWS_SECRET_ACCESS_KEY=…
plans="uv run python bench/scripts/catalog_plans.py s3://bench/plans --programs target/debug"
$plans --commits 1 20 100 --out merged.jsonl
$plans --commits 20 100 --no-maintain --out unmerged.jsonl
```
