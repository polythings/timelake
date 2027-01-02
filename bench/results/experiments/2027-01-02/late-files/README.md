# When late rows go into the file of their day

The question, the options, and the decision are in
[decision 97](../../../../../spec/decisions/0097-late-files-wait.md).

**Method:** `late.rs.txt` appends batches from files, one per commit, to a new table. It adds up the time of the appends and the bytes
that maintenance rewrote, and then reads the older and the newer day: an aggregate of all series, and one hour of one series, 9 times
each. At last it runs `timelake maintain` and compares the number of rows and the sum of the values with those from before it.

The data is that of the benchmark `iiot` at scale `tiny`: 2 days, 50 machines, about 12.5 million rows, 312 commits. 20% of the rows, 2%, or
none come up to 6 hours late. "In the middle" stops after 90 commits, when late rows still come for the first day. "History" appends
every second series first, and then the others from the first day on.

**Files**

- `runs.md`: all runs, one each. AWS c8gd.2xlarge (8 Graviton cores, 16 GB), local disk, nothing else running. Commit 4f9bef358 with the
  change of #66. "As today" and "off" are `compact-late-percent=off`, which is what Timelake did before. "Outside" has no maintenance in the
  appends, and `maintain` after every 6th.
  The second part repeats `off` and 25% with the final code, in which another append merges the last late files when
  several write. Here only one does.
- `reads.md`: reads with 1, 2, and 8 cores while late files wait, and after they were merged, with the ways to remove copies, and with 7
  times the series. With main of #820. `cores 0-7` are all eight.
- `late.rs.txt`: the program.
- `variants.patch.txt`: the change at the time of the runs, with the options that weren't chosen: `LATE_COUNT` is a number of files,
  `LATE_WAIT` leaves out the tiers, and `LATE_MIN` is the number of files of a tier.

**To repeat it:** apply the patch to 4f9bef358, and build `late.rs.txt` as a program that depends on `crates/timelake` and Tokio. Write the
batches of `readings` that `timebench` appends (`harness.Writer.commit`) as Arrow IPC files into a folder, named in their order.

```bash
late DATA LAKE "tier, share 25" - compact-late-percent=25
STOP=90 LATE_COUNT=8 late DATA LAKE "count 8" -
late DATA LAKE "off" rollup compact-late-percent=off
STOP=90 KEEP=1 COPIES=7 late DATA LAKE x - && taskset -c 0,1 late read LAKE "waiting, 2 cores"
```
