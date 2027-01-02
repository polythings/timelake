# Experiments of 2026-12-26: a change by a machine whose clock is behind (#744)

**The question:** what does a change do to a table whose last change has a later time than the machine's clock, and who
can read the table then?

**The decision:** [71](../../../../spec/decisions/0071-times-that-go-back.md), which has the setup, the table, and what this
can't show.

Both files are the whole output of `bench/scripts/clock_behind.py`. "old" is the released 0.7.0, and "main" is b81a6ad56.
Each block is one change: the version before and after it, and the rows that each reader counts then, or its error. "By
snapshot" and "by time" are the rows that Spark counts for each snapshot, asked for by its id and by its time.

- [`runs/clock-behind/trial.txt`](runs/clock-behind/trial.txt), of 2026-12-30: "new" is 237a9e7bd on the branch of the
  change. A change gets a time one millisecond after the last one.
- [`runs/clock-behind/same-time.txt`](runs/clock-behind/same-time.txt), of 2026-12-27: "new" is 411ad3322, where it got the same
  time. After an append onto an append, or a row that PyIceberg or DuckDB added through the catalog, Spark doesn't find that
  row by its time: `by time [1, 2, 3, 4, 4]`, not `5`.
