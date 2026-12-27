# Experiments of 2026-12-26: a change by a machine whose clock is behind (#744)

**The question:** what does a change do to a table whose last change has a later time than the machine's clock, and who
can read the table then?

**The decision:** [71](../../../../spec/decisions/0071-times-that-go-back.md), which has the setup, the table, and what this
can't show.

[`runs/clock-behind/trial.txt`](runs/clock-behind/trial.txt) is the whole output of `bench/scripts/clock_behind.py`. "old" is
the released 0.7.0, "main" is b81a6ad56, and "new" is 411ad3322. Each block is one change: the version before and after it,
and the rows that each reader counts then, or its error. "By snapshot" and "by time" are the rows that Spark counts for
each snapshot, asked for by its id and by its time.

**Not explained yet:** where two snapshots have the same time, Spark's answer for that time is the earlier one in the runs
with an append after an append (4 rows, not 5).
