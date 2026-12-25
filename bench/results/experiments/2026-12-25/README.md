# Experiments of 2026-12-25: what exact values cost (#463, #464)

Since [#463](https://github.com/polythings/timelake/pull/463), `timelake import` reads a file with the types of the table
and checks that every value stays as it is. [#464](https://github.com/polythings/timelake/issues/464) does the same for
rows from JavaScript objects, which arrive as JSON and are decoded in WebAssembly.

**Machine and method:** c8gd.2xlarge (8 cores, 16 GB) that did nothing else, release builds, data and lake on the local
NVMe disk. The builds take turns, and each round begins with another one. The order made no difference. Medians, with
the fastest and the slowest run in brackets.

## Loads

`timelake import a.b FILE --time-column time --series-key device` into a new lake, six runs of each. The files have a time,
a name of 1,000, and four doubles a row. `big.csv`: 5 million rows, 338 MB. `big.parquet`: 10 million rows, 93 MB.
`folder`: the same 10 million rows in 10 files. Runs: `runs/loads.jsonl`.

| Build | `big.csv` | `big.parquet` | `folder` |
|---|---:|---:|---:|
| `before`: right before #463 (`50c7f39d`) | 3.01 s (2.95 to 3.09) | 6.08 s (5.99 to 6.23) | 6.21 s (6.15 to 6.54) |
| `after`: with #463 (`f27ef8e8`) | 3.35 s (3.26 to 3.41), +11% | 6.39 s (6.31 to 6.58), +5% | 6.51 s (6.37 to 6.75), +5% |
| `exact`: with #464 as well (`572c2c83`) | 3.37 s (3.23 to 3.42), +12% | 6.37 s (6.29 to 6.39), +5% | 6.45 s (6.33 to 6.68), +4% |

Peak memory: 1,048 → 1,078 → 1,071 MiB for CSV, 2,152 → 2,027 → 2,028 MiB for Parquet. #464 adds nothing measurable: it
moved the code that reads text.

Decision: the difference is accepted. Before #463, a file could be stored with other values than it has.

## Appends of JavaScript objects

Appends of 50,000 objects to a store in memory, without maintenance, in Bun: a time, a whole number for a `bigint`, a
`decimal(12,3)`, a `double`, and a name. Six processes of each build, each with the median of seven appends after three to
warm up. The table has the median of the six. Runs: `runs/objects.jsonl`.

| Client | Times as numbers | Times as ISO strings |
|---|---:|---:|
| `before`: right before #464 (`5bcd1c75`) | 116.9 ms (116.1 to 118.3) | 119.3 ms (118.6 to 120.4) |
| `exact`: with #464 (`572c2c83`) | 127.6 ms (126.3 to 128.3), +9% | 133.0 ms (131.9 to 135.0), +11% |

That is 0.2 to 0.3 µs a row. Whole numbers, decimals, and times are decoded as text first now, and read from it. The first
version read all of them with 128-bit arithmetic, which is slow in WebAssembly, and added twice as much. Numbers of
up to 19 digits are read with 64 bits since then.

Decision: accepted. Before, `1.7` was stored as 1 in a `bigint`, and `1.239` as 1.23 in a `decimal(10,2)`.
