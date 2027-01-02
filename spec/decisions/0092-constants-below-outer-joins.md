---
number: 92
title: Columns that NULL is put into don't count as constants
status: accepted
decided: 2027-01-02
confidence: high
raw-data: some
specs: [23]
issues: [764, 795]
---

# 92. Columns that NULL is put into don't count as constants

**Accepted** · decided 2027-01-02 · confidence: high · raw data: partly · specs: [23](../0023-filter-pushdown.md)

## Question

DataFusion 55 knows which columns have one value only, and leaves out sorts by them. It still takes a column for one after an outer
join (#764) or grouping sets (#795) have put NULL beside that value. Rows then come in the wrong order, and window functions
count wrong, without an error. How does Timelake give the right ones until a version of DataFusion does?

## Options

- **A step below the join or the grouping that hands the rows on and says less about them:** what DataFusion knows is then true from
  there up, in each place that asks for it.
- **A sort that nothing may leave out:** not measured. Window functions and groupings choose how they work by the order of their
  input too, not only by sorts.
- **Wait for DataFusion:** 56 has it right. We are on 55.

## Measurements

**Setup:** DataFusion 55.3.0, 2027-01-02, AWS, Arm. Two kinds of queries, compared with DuckDB. Each was run with main (baac97231) and with the
change, and errors were counted apart from wrong rows.

| | Runs | Right with both | Wrong with main, right now | Error with main, right now | Wrong with both | Error with both |
|---|---:|---:|---:|---:|---:|---:|
| Random queries | 40,000 | 39,842 | 153 | 0 | 0 | 5 |
| Every combination (2,040 queries, 4 settings) | 8,160 | 7,380 | 418 | 18 | 17 | 327 |

No query that was right with main is wrong or fails with the change. The 5 never end (#796). The 17 are sort-merge joins, which are off by default, and
sort by columns of both sides (#809). The 327 fail in DataFusion's check of the plan, also with main, and most are window functions above a join with
a literal for a column (#813).

- **Random queries** are those of [record 83](0083-only-true-keys.md) with constants, grouping sets, and aggregates with an `ORDER BY` of their
  own among them, over four tables of 6 to 24 rows, 4 partitions, debug builds.
- **Every combination** has an outer or inner join with a side whose column is a constant, with and without an order, five
  conditions, and sorts, window functions, ordered aggregates, and grouping sets above it. With 1 and 4 partitions, and with hash joins and
  sort-merge joins. DataFusion's check of the finished plan was on, as it always is.

A first version of the step said that it keeps the order of its input, while it didn't name that order. DataFusion put a sort below
it, and its check then failed: `array_agg(v ORDER BY v)` beside `ROLLUP` stopped with an error. The random queries had no such
aggregate then, and found nothing. Now the step doesn't say it, and such a sort goes above it.

Times on a c8gd.2xlarge (8 Arm cores), 5 million readings of 1,000 machines on local disk, medians of four rounds, with that first
version and the change of record 83: planning takes 0.03 to 0.45 ms longer for 17 queries, most of it for record 83. Besides
record 83's, one plan changes: 500,000 rows sorted by a constant above an outer join. They take 25.6 ms instead of 15.4 ms, which is the sort that was left out.

**Raw results, except for the queries against DuckDB:**
[bench/results/experiments/2027-01-02/true-keys](../../bench/results/experiments/2027-01-02/true-keys/README.md).

**To repeat it:** `random_queries.py.txt` and `combinations.py.txt` in the same folder, or `test_joins.py` with a higher `GROUPED`.

Plain DataFusion, sorted by a constant above an outer join with `NULLS FIRST`: wrong with 55.3.0, right with 56.1.0 and its main
branch (57.0.0-dev, d3c357d36).

## Decision

A step that says less goes below each outer join and grouping set whose input has something to forget, right before the rule that leaves out
sorts (`query/null_padding.rs`). At the start of the physical plan would be too early: the scan learns only later that `WHERE k = 2`
leaves one value of `k`, and one of 20,000 queries stayed wrong.

The file goes with DataFusion 56. Its test `datafusion_needs_this` runs plain DataFusion and fails then.

Record 83 says to delete `true_keys.rs` once its test fails. It fails at the first of its two faults that is right, and DataFusion 56
has only `unnest` right. So that file stays until the grouping is right as well, in 57.

## How sure we are

High: the cause is known, a second engine agrees, and no query fails that didn't before.

## What the measurements can't show

- Joins by a range with `datafusion.optimizer.enable_piecewise_merge_join`, which is off by default. They have no such step:
  DataFusion 55 loses rows of outer joins with it, whatever is above them (#814).
- Columns other than integers, and real tables.

## What would change our mind

- DataFusion 56: delete the file.
- A query that fails in DataFusion's check of the plan with the step in it.
