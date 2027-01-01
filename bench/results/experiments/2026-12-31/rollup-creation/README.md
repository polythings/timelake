# What a stopped CREATE MATERIALIZED ROLLUP costs (#777)

The numbers, and what was decided, are in [decision 78](../../../../../spec/decisions/0078-creations-that-stop.md).

**Method:** `creation.py.txt` makes the data with the command line, and then works on a copy of the table for each run: a
whole creation three times with each build, kills by SIGKILL after 50% and 80% of the time that the whole one took, runs of
`timelake maintain` with a limit, and a second process that appends 2,000 readings at a time. Once the rollup is finished,
it compares the rollup, and queries on the raw table, with the raw rows. Beside appends, that is after one more
`timelake maintain`.

- `runs.jsonl`: one line per run. The first lines have the first 16 digits of the SHA-256 of both builds.
- The machine has 32 Graviton cores and a local disk, and other jobs ran on it at the same time. Differences of a few tenths of a
  second mean nothing.
- "Before" is commit c065d60dc, and "after" is cc3494e55.
- The script stops if an append fails since these runs, which it didn't notice then. But the appends were there until the
  end: their number, times the median and the pause, is about as long as the statement took.
- After a kill, the script waits for 5 minutes before `timelake maintain` goes on (`rollup-create-timeout`). That isn't in
  the seconds.

**To repeat it:** in this folder, `python creation.py.txt BEFORE AFTER FOLDER`, with two release builds of `timelake`, numpy, and PyArrow. The
folder needs about 10 GB.
