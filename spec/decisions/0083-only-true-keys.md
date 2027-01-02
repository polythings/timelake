---
number: 83
title: Only keys and constants that are true reach the rules that rely on them
status: accepted
decided: 2027-01-02
confidence: high
raw-data: none
specs: [23]
issues: [747, 764, 793, 794, 795, 796]
---

# 83. Only keys and constants that are true reach the rules that rely on them

**Accepted** · decided 2027-01-02 · confidence: high · raw data: none · specs: [23](../0023-filter-pushdown.md)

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
| With constants and grouping sets among the queries, and both corrections | 19,999 | 0 |
| An earlier set of such queries, with the corrected keys only | 19,999 | 5 |
| The same, with both corrections | 19,999 | 0 |
| Queries of record 70 (second set), with both corrections | 19,995 | 0 |

The 2 and the 5 sort by a column with one value only, on the side that an outer join fills with NULL (#764). Up to 12 of each
20,000 never ended, with and without the changes (#796). Times are still to be measured.

**Raw results:** None in the repository.

**To repeat it:** `test_joins.py` with a higher `GROUPED`. It waits for ever at a query of #796, so set `timelake.query_timeout` for it.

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
