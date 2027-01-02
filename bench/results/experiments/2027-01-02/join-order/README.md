# What it costs to sort a join by both sides

The question, the options, and the decision are in
[decision 91](../../../../../spec/decisions/0091-one-order-after-a-join.md).

**Method:** that of [the keys and constants](../true-keys/README.md), with 21 queries. `times.py.txt` writes 5 million readings of
1,000 machines into a folder. For each query it plans 200 times (`EXPLAIN`), runs 15 times, and prints the median and the least, in ms.
"both orders" and "both, limit" are the sorts that were left out.

**Files**

- `times.txt`: two builds in turns, with their SHA-256. `799` is the merge of #799, and `809` is commit 38d60e43a, which has the
  step below hash joins and below sort-merge joins. The step above sort-merge joins came later, and no query here has such a
  join. AWS c8gd.2xlarge (8 Graviton cores, 16 GB), local disk, nothing else running. The job was stopped after 40 minutes, so
  `799` has one full round and 14 queries of a second one, and `809` one round.

**To repeat it:** in the repository's folder, with a build's `timelake` and NumPy.

```bash
python bench/results/experiments/2027-01-02/join-order/times.py.txt NAME PLANS.txt
```
