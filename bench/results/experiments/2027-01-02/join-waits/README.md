# What it costs to take the filter from joins that could wait for ever

The question, the options, and the decision are in
[decision 90](../../../../../spec/decisions/0090-joins-without-a-wait.md).

**Method:** `times.py.txt` writes 5 million readings with 500,000 ids into a folder, and runs three queries 15 times each. Two of them have
a join of 20 ids on the probe side of a partitioned join, and lose its filter with the change. The third is that lower join alone.
400 ids on the other side leave no partition empty: with 20, the queries never ended without the change.

**Files**

- `times.txt`: two builds in turns, three rounds, with their SHA-256. `without` is commit af7acf746, and `rule` the same with the
  change. AWS c8gd.2xlarge (8 Graviton cores, 16 GB), local disk, nothing else running. Below them are five more queries whose
  joins keep their filters, by an earlier version of the script.

**To repeat it:** with a build's `timelake` and NumPy, `python bench/results/experiments/2027-01-02/join-waits/times.py.txt NAME`.
