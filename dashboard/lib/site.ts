export const SITE_URL = "https://timelake.dev"
export const SITE_NAME = "Timelake"
/** What Timelake is, in one sentence: the line under the headline on the share card. */
export const SITE_SUMMARY = "A table format and query engine for time-series data in object storage."
/** The description search results show under the home page title. */
export const SITE_DESCRIPTION =
  `${SITE_SUMMARY} Data is written as Parquet files with Apache Iceberg metadata to an S3 bucket or a local disk, ` +
  "and queried with SQL from the command line, Python, Rust, or the browser."
export const REPO_URL = "https://github.com/polythings/timelake"
export const LICENSE_URL = `${REPO_URL}/blob/main/LICENSE`

/** Where the timebench page says which first runs its harness measured too long, and why. */
export const TOO_LONG_HREF = "/benchmarks/timebench#too-long"
/** Where it says what a time covers for each reader. */
export const WHAT_IS_TIMED_HREF = "/benchmarks/timebench#clock"
/** Where it says what the change of the clock alone does to the times. */
export const CLOCK_EFFECT_HREF = "/benchmarks/timebench#clock-effect"
