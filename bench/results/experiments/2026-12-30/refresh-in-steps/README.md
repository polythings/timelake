# A rollup catches up in steps (#679)

**The question:** what do steps that are saved, and a memory limit for each query, cost and save? The numbers, and what was
decided, are in [decision 67](../../../../../spec/decisions/0067-refreshes-in-steps.md).

**Method:** made-up pumps on S3. "Before" is the same source without the change (`git apply` of the reverse patch), "after"
has it, and "oldest" takes the oldest buckets first. The scripts expect `before.patch` and `steps.py` in the root of the
tree: `git diff -R <commit without the change> HEAD -- crates > before.patch`, and a copy of `steps.py.txt`. Each has
its own build; `runs.jsonl` has the first 16 digits of the SHA-256 of each. A rollback of the rollup brings back the
start between two runs.

| Script | What it does |
|---|---|
| `steps.py.txt` | makes the data, and does one refresh, query, or check in a process |
| `backlog.sh.txt` | three days that no refresh has seen, and a kill in the middle |
| `twelve-hours.sh.txt` | what fits into one step, with 2% and 20% late |
| `equal.sh.txt` | the same data, each bucket compared with the raw rows |
| `newest.sh.txt` | a query of the newest hour while a refresh is halfway |
| `seven.py.txt` | seven rollups, an append a second, and a load of 26 million rows |

**Marks:**

- Runs named "earlier code" are from before the rollup's files were merged only once. Three of them ended early: two when
  the check of the whole table took more memory than the machine had, one after 30 minutes. A fourth has only the
  time of "before": a query of "after" needed more than its limit of memory.
- In "12 hours", the lines with `"equal": false` are faulty checks, not wrong rollups. They compared sums that were rounded
  to one decimal, and a different order of adding changes some of those. "12 hours, each bucket compared" is the right one.
- In "12 hours", the small refreshes of "after" wrote the same times as those of "before" just did, so they had more to
  read. The backlog has the fair comparison.
- "One day of 60,000 series" is from when a step had one query and was as short as the memory limit asked for. The runs
  with 125 and 312 commits are there.
- `seven.py` takes the metadata file with the newest time, and S3 has times to the second. Of two files of one second, it
  can have read the older one. That can show a rollup as behind for one sample more (3 s). It can't show one as caught up
  too early: no refresh ran during the load, so every later one began from all of it. The 53 and 40 s can be a few seconds
  too long.
- After the load, the slowest append took 4.72 s, and on `main` 27.12 s, one run each. Both merged the same 41 partitions
  of the raw table (11.6 million rows) in that append, which no limit of the refresh covers. The rest of the time on
  `main` is the refresh. There, all seven rollups had the load after 40 s, and with the limit after 53 s. `main` lacks
  the changes under this one as well (refreshes by series, and from narrower rollups).
- In the seven rollups with steps, `lost` is always 0 because the script read a field that doesn't exist. It says nothing
  about lost work. The script here has the right name.
