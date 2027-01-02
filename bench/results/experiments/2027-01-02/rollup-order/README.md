# A wide rollup that waited longest, in a run with a limit of time

The question, the options, and the decision are in
[decision 89](../../../../../spec/decisions/0089-narrower-rollups-first.md).

**Data:** made up. 300 million readings of 30,000 fans on one day, in 1,000 files, one commit each. 5% of each file's readings are
late: they are from any time of the day before it. There are seven rollups, from 1 minute to 1 day.

**State:** all rollups are computed. Then come 20 more files with late readings. The rollups are refreshed one by one, except for
the one of days, and then the same 20 files come again. So the rollup of days has waited longest.

- `rollups.py.txt` makes that state, and runs each command with 6 processors, at most 1,024 open files, and a memory limit of
  5 GB for the queries of a refresh.
- `runs.jsonl` has three runs of each build in turns, each on a copy of the lake. `GB` is the peak of the process, `read GB`
  what it read from the local disk. `disk GB` is the most that the disk filled up meanwhile, which other jobs on the machine
  used, too, so only large differences count. `before` is commit ae91352d5.

All seven rollups of both builds have the same number of buckets, readings, sum, lowest, and highest value afterwards.

**To repeat it:** on Linux, with `AGGS` set to
`count(*) AS n, count(speed) AS readings, sum(speed) AS total, avg(speed) AS mean, min(speed) AS low, max(speed) AS high`:

```bash
python rollups.py.txt FOLDER AFTER load rollups maintain late:20 refresh:1m refresh:5m refresh:15m refresh:1h refresh:6h refresh:12h late:20
LAKE=COPY python rollups.py.txt FOLDER BUILD maintain:600s check    # for each build, with a copy of FOLDER/lake
```

**Memory that the limit doesn't cover:** `memory.txt` is from one run of the day rollup alone, computed from the rows, with
a diagnostic build that prints every half second what the queries have reserved of the limit, and what the C library's heap has in use
and has kept. While files are read, about 2.8 GB more are in use than reserved. After that, it is 0.2 to 0.5 GB.

**An older version:** `older.py.txt` takes the path of this version's `timelake` and an empty folder. This version fails to refresh a rollup and writes
that down. Then `timelake==0.7.0` appends and refreshes, and the rollups have the sums of the table.
