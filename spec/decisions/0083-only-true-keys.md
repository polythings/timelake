---
number: 83
title: Only keys and constants that are true reach the rules that rely on them
status: accepted
decided: 2027-01-02
confidence: high
raw-data: some
specs: [23]
issues: [747, 764, 793, 794, 795, 796]
---

# 83. Only keys and constants that are true reach the rules that rely on them

**Accepted** · decided 2027-01-02 · confidence: high · raw data: partly · specs: [23](../0023-filter-pushdown.md)

## Question

DataFusion 55 takes a column for a key that is in several rows, after some groupings (#747) and after `unnest` (#793). Queries
above then give wrong rows, without an error. It also takes a column for a constant that an outer join (#764) or grouping sets
(#795) have put NULL into, and leaves out sorts by it. How does Timelake give the right ones until a version of DataFusion does?

## Options

- **Correct what the plan says, before each step that relies on it:** where a grouping or an `unnest` claims too much, put what is
  true there, and work out again what follows for the steps above. DataFusion's rules stay as they are.
- **For constants, a step below the join or the grouping that hands the rows on and says less about them:** what DataFusion knows is
  then true from there up, in each place that asks for it.
- **For constants, a sort that nothing may leave out:** not measured. Window functions and groupings choose how they work by the
  order of their input too, not only by sorts.
- **Turn off the rules that rely on keys:** not measured. `optimize_projections` is one of them, and it is what keeps scans from
  reading columns that nobody asked for. The planner relies on keys too, and isn't a rule.
- **Correct the plan once, before the optimizer:** not enough. Each rule that changes a step has DataFusion work out the
  keys of the steps above again, and the wrong ones come back. The planner has chosen the frames of window functions by then.
- **Wait for DataFusion:** 56 has `unnest` right, and its main branch, for 57, the grouping
  ([apache/datafusion#27113](https://github.com/apache/datafusion/pull/27113)). 57 isn't released.

## Measurements

**Setup:** main at f37ffc3df with DataFusion 55.3.0, 2027-01-02, release builds on an Arm EC2 machine. Random queries over four
tables of 6 to 24 rows on local disk, 4 partitions, compared with DuckDB. They join a table grouped by a key, group the result by that key
and other columns or take a list apart with `unnest`, and put `DISTINCT`, groupings, joins, sorts, limits, and window functions around it.

| | Compared | Wrong |
|---|---:|---:|
| Main | 19,989 | 1,059 |
| With the corrected keys | 19,988 | 2 |
| Queries of record 70 (second set), with the corrected keys | 19,995 | 0 |
| With constants and grouping sets among the queries, and both corrections (40,000) | 39,994 | 0 |
| An earlier set of such queries, with the corrected keys only | 19,999 | 5 |
| The same, with both corrections | 19,999 | 0 |
| Queries of record 70 (second set), with both corrections | 19,995 | 0 |

The 2 and the 5 sort by a column with one value only, on the side that an outer join fills with NULL (#764). Up to 12 of each
20,000 never ended, with and without the changes (#796).

The second set includes query 2219, which [record 70](0070-rules-around-join-faults.md) lists as wrong because of #747. It is right now.

Times on a c8gd.2xlarge (8 Arm cores), 5 million readings of 1,000 machines on local disk, medians of four rounds, in ms:

| | Planning, main | Planning, corrected keys | Query, main | Query, corrected keys |
|---|---:|---:|---:|---:|
| One machine's rows | 0.97 | 1.03 | 4.2 | 4.6 |
| A join of 12 tables | 5.87 | 6.18 | 8.3 | 8.9 |
| Three tables joined and grouped | 2.45 | 2.73 | 38.5 | 37.7 |
| A grouping joined and grouped by its key and another column | 2.23 | 2.45 | 49.0 | 49.4 |
| `DISTINCT` of it (10,000 rows with main, 1,000 are right) | 1.95 | 2.40 | 38.0 | 38.3 |

Of 17 queries, only the last one has another plan. Planning takes 0.06 to 0.44 ms longer.

With both corrections it is 0.03 to 0.45 ms. One more plan changes: 500,000 rows sorted by a constant above an outer join. They take
25.6 ms instead of 15.4 ms, which is the sort that main leaves out.

**Raw results, except for the random queries:**
[bench/results/experiments/2027-01-02/true-keys](../../bench/results/experiments/2027-01-02/true-keys/README.md).

**To repeat it:** `random_queries.py.txt` in the same folder. Or `test_joins.py` with a higher `GROUPED`, which waits for ever at a query
of #796.

Plain DataFusion, without Timelake, on queries over a few constant rows:

| | 55.3.0 | 56.1.0 | Its main (57.0.0-dev, d3c357d36) |
|---|---|---|---|
| Grouped by a key and another column: `DISTINCT`, join, running sum | wrong | wrong | right |
| `unnest` beside a key: `DISTINCT`, its count, running sum | wrong | right | right |
| Sorted by a constant above an outer join, `NULLS FIRST` | wrong | right | right |
| Running sum beside `CUBE` (#794) | wrong | wrong | wrong |

## Decision

The plan is corrected in `FROM`, where the planner picks up a subquery, at the end of the analyzer, and before each of the
four rules that rely on keys (`query/true_keys.rs`). A plan without a wrong claim is only looked through. A key that is one
still saves its work, and one case is new: grouped by a former key and what follows from it, the key is one again.

Constants are forgotten right before the rule that leaves out sorts (`query/null_padding.rs`). At the start of the physical plan would be too
early: the scan learns only later that `WHERE k = 2` leaves one value of `k`, and one of the 20,000 queries stayed wrong.

`null_padding.rs` goes with DataFusion 56, `true_keys.rs` with 57. Each has a test `datafusion_needs_this`, which runs plain DataFusion and
fails once one of its queries is right.

## How sure we are

High for these faults: the cause is known, and a second engine agrees. That isn't all that can be wrong: the frame of a running
sum beside `CUBE` (#794) is another fault.

## What the measurements can't show

- Shapes that the random queries don't have: `LATERAL`, `ASOF`, recursive queries, and columns other than integers. A few
  of each were compared by hand.
- A rule of DataFusion that starts to rely on keys in a later version. The list of the four is by name.

## What would change our mind

- DataFusion 56, and then 57: delete the file whose test fails.
- A random query that is wrong again, with a new version of DataFusion in particular.
