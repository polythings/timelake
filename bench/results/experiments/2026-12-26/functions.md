# Functions on incoming data: how soon results are there, and what they cost (#642)

How long the results of a function in Python take from the arrival of the rows, and how much processor time it needs,
against a job that computes the same from the table every 10 or 60 s ([spec
50](../../../../spec/0050-functions-on-incoming-data.md)).

**Method:** [`functions_speed`](../../../../crates/timelake-ingest/examples/functions_speed.rs) sends one row a second
for each series, a twentieth of them every 50 ms, to a pipeline with one function or none. A commit every second
(`max_age`), or every 250 ms. 70 s for each, of which the first 10 aren't counted; the jobs 130 s. The table is on the
local disk. A machine on AWS with 8 cores (arm64, Amazon Linux 2023) that did nothing else, a release build of
31209e6da, 2026-12-26. **One run of each case.** Raw results: [`runs/functions/`](runs/functions).

- `smooth`: a function with a state, which returns a row for each reading and an incident while the value is high.
- `detect`: the same without rows.
- `mean`: a metric, the mean and the count of the last 5 minutes for each reading.
- `job`: `mean` in SQL over the table, for the rows since the last job.

**Time from the arrival of a row to the commit of its result, p50 / p99 (s).** `detect` returns only incidents, so for
it it's the time from the last arrival of a call to its results:

| | 1,000 series, 1,000 rows/s | 10,000 | 100,000 |
|---|--:|--:|--:|
| Rows, to their own commit | 0.50 / 1.00 | 0.51 / 1.01 | 0.55 / 1.05 |
| `smooth` | 0.53 / 1.03 | 0.69 / 1.19 | **falls behind** |
| `detect`, from the last arrival | 0.02 / 0.17 | 0.15 / 0.29 | **falls behind** |
| `mean` | 0.52 / 1.02 | 0.66 / 1.16 | **falls behind** |
| Job every 10 s | 5.6 / 10.6 | 6.3 / 11.5 | 10.9 / 17.7 |
| Job every 60 s | 27.9 / 59.4 | 28.6 / 60.2 | 31.5 / 56.0 |

With a commit every 250 ms, and 10,000 series: rows 0.15 / 0.26, `smooth` 0.22 / 0.33, `mean` 0.20 / 0.31.

**Processors in use, besides those for storing the rows (0.01, 0.02, and 0.11):**

| | 1,000 rows/s | 10,000 | 100,000 |
|---|--:|--:|--:|
| `smooth` | 0.04 | 0.21 | 1.4 |
| `detect` | 0.02 | 0.15 | 1.3 |
| `mean` | 0.02 | 0.15 | 1.3 |
| Job every 10 s | 0.05 | 0.44 | 3.3 |
| Job every 60 s | 0.01 | 0.10 | 0.9 |

- **Up to about 80,000 rows/s, a function's results are in their table 0.02 to 0.2 s after the rows are.** That is for
  one row per call, the worst case for a loop in Python.
- **The loop over the series in Python is the limit.** It takes 10 to 12 µs for each call, so one process ends at 80,000
  to 95,000 calls/s. At 100,000, `smooth` was 22 s behind at the median, and more every second. The service itself needs
  2 to 2.5 µs for a row.
- **A function costs less than a job every 10 s, and more than one every 60 s**, up to where one process ends. A job
  reads the five minutes before its rows, too. In a longer run that is 31 rows for each result every 10 s, and 6 every
  60 s; here it was less, since the tables had no more than 130 s of rows. So the jobs would cost more than this, and
  `mean` a little.
- Not measured: an object store, where a function writes one file more for each call and reads none; several functions
  at once; a function with rows of many arrivals; memory.
