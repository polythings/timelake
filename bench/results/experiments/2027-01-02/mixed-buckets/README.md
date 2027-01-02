# Buckets from narrower buckets and rows

The question, the options, and the decision are in
[decision 93](../../../../../spec/decisions/0093-no-mixed-buckets.md).

**Method:** `rollups.py.txt` writes a table of one day in 1,000 files, creates seven rollups, and brings them up to date. Then it appends 10
files, of whose rows a share is late (`LATE`), and refreshes copies of that table. It measures the peak memory and the processor time
that the system reports for the process, what the process read, and how much less free space the disk had.

**Files**

- `runs.jsonl`: a line for each command. `build` is `without` (commit 7af71b59b) or `with` (the same with the patch). `set` is `days`
  (5% late or none, days alone and queries), `runs` (the table in the record), or `again` (three more rounds without late rows).
- `mixed-buckets.patch.txt`: the change, with its tests.

The machine was a shared one, busy with other jobs, with 6 processors for the process and a local disk.

**To repeat it:** with two builds of `timelake`, NumPy, and PyArrow, for 2% late rows:

```bash
export AGGS="count(*) AS n, count(speed) AS readings, sum(speed) AS total, avg(speed) AS mean, min(speed) AS low, max(speed) AS high" PARTS=6
python rollups.py.txt FOLDER BUILD load rollups maintain
LATE=0.02 python rollups.py.txt FOLDER BUILD late:10
python rollups.py.txt COPY BUILD refresh:1m maintain check   # COPY: a copy of FOLDER, for each build
python rollups.py.txt COPY BUILD refresh:1d                  # another copy
```
