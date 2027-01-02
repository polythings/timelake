//! Smoke test of the `timelake` binary on a temporary local warehouse.

#![expect(clippy::unwrap_used, reason = "test code")]

mod common;

use std::path::Path;
use std::process::Command;

use common::{failing, timelake};

#[test]
fn create_import_query_maintain() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("warehouse");
    let csv = dir.path().join("readings.csv");
    std::fs::write(
        &csv,
        "time,device,value\n\
         2026-01-01T00:00:00Z,1,1.5\n\
         2026-01-01T00:01:00Z,1,2.5\n\
         2026-01-01T00:00:00Z,2,10.0\n\
         2026-01-02T00:00:00Z,2,11.0\n",
    )
    .unwrap();
    let csv = csv.to_str().unwrap();

    let (out, _) =
        timelake(&warehouse, &["import", "iot.readings", csv, "--time-column", "time", "--series-key", "device"]);
    assert!(out.contains("iot.readings: appended 4 rows in 1 commits"), "{out}");

    let (out, _) = timelake(&warehouse, &["ls"]);
    assert_eq!(out.trim(), "iot.readings");

    let day_two = "SELECT value FROM iot.readings WHERE time >= '2026-01-02T00:00:00Z'";
    let (out, stats) = timelake(&warehouse, &["sql", "--format", "csv", "--stats", day_two]);
    assert_eq!(out, "value\n11.0\n", "stats go to stderr");
    assert!(stats.contains("files: 2 considered, 1 pruned, 1 opened"), "{stats}");
    let (_, stats) = timelake(&warehouse, &["sql", "--format", "json", "--stats", day_two]);
    let stats: serde_json::Value = serde_json::from_str(stats.trim()).unwrap();
    assert_eq!(stats["scan"]["files_pruned"], 1, "{stats}");

    // Statements are split by the SQL parser, so a ';' inside a string literal stays put.
    let (out, _) = timelake(
        &warehouse,
        &["sql", "--format", "csv", "SELECT 'a;b' AS s; SELECT count(*) AS n FROM iot.readings WHERE device = 2"],
    );
    assert_eq!(out, "s\na;b\nn\n2\n");

    let (out, _) = timelake(&warehouse, &["latest", "iot.readings", "--format", "json"]);
    assert_eq!(out.lines().count(), 2, "{out}");
    assert!(out.contains(r#""value":2.5"#) && out.contains(r#""value":11.0"#), "{out}");

    // Appending the same batch id again is skipped and reported as such.
    let (out, _) = timelake(&warehouse, &["append", "iot.readings", csv, "--batch-id", "b1"]);
    assert!(out.contains("appended 4 rows in 1 commits"), "{out}");
    let (out, err) = timelake(&warehouse, &["append", "iot.readings", csv, "--batch-id", "b1"]);
    assert!(out.contains("appended 0 rows in 0 commits, skipped 1 duplicate batch,"), "{out}");
    assert!(err.contains("duplicate batch, skipped"), "{err}");

    let (out, _) = timelake(&warehouse, &["maintain"]);
    assert!(out.starts_with("iot.readings: compacted 2 partitions"), "{out}");

    let (out, _) = timelake(&warehouse, &["info", "iot.readings", "--json"]);
    let info: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(info["rows"], 4, "{info}");
    assert_eq!(info["series_key"], serde_json::json!(["device"]));
    assert_eq!(info["partitions"].as_array().unwrap().len(), 2);

    let (out, _) = timelake(&warehouse, &["info", "iot.readings"]);
    assert!(out.contains("data       4 rows in 2 files"), "{out}");

    // The metadata file it names for DuckDB is the current one.
    let (out, _) = timelake(&warehouse, &["duckdb", "iot.readings"]);
    let named = out.split('\'').find_map(|s| s.strip_suffix(".metadata.json")).unwrap();
    let version = named.rsplit("/v").next().unwrap();
    let hint = std::fs::read_to_string(warehouse.join("iot/readings/metadata/version-hint.text")).unwrap();
    assert_eq!(version, hint.trim(), "{out}");

    let entries = |dir: &Path| std::fs::read_dir(dir).into_iter().flatten().map(|entry| entry.unwrap().path());
    let files = || entries(&warehouse.join("iot/readings/data")).flat_map(|partition| entries(&partition)).count();
    let before = files();
    let (out, _) = timelake(&warehouse, &["drop", "iot.readings", "--keep-files"]);
    assert_eq!(out.trim(), "dropped iot.readings, and left its files");
    assert_eq!((timelake(&warehouse, &["ls"]).0.trim(), files()), ("", before));
    let (out, _) = timelake(&warehouse, &["drop", "iot.readings", "--keep-files"]);
    assert_eq!(out.trim(), "there is no table iot.readings");
    let (out, _) = timelake(&warehouse, &["drop", "iot.readings"]);
    assert_eq!((out.trim(), files()), ("dropped iot.readings", 0), "{before} files before");
    assert_ne!(before, 0);
}

/// #555: a program that removes orphan files deletes the last-value index. `info` and an append say so, and maintenance
/// builds one unless it is told not to.
#[test]
fn a_deleted_index_is_reported_and_built() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("warehouse");
    let csv = dir.path().join("readings.csv");
    std::fs::write(&csv, "time,device,value\n2026-01-01T00:00:00Z,1,1.5\n2026-01-01T00:01:00Z,1,2.5\n").unwrap();
    let csv = csv.to_str().unwrap();
    timelake(&warehouse, &["import", "iot.readings", csv, "--time-column", "time", "--series-key", "device"]);
    let warns = || timelake(&warehouse, &["info", "iot.readings"]).0.contains("has no last-value index");
    assert!(!warns());

    for file in std::fs::read_dir(warehouse.join("iot/readings/metadata")).unwrap() {
        let file = file.unwrap();
        let name = file.file_name().into_string().unwrap();
        if name.starts_with("lvi-") || name == "timelake-head" {
            std::fs::remove_file(file.path()).unwrap();
        }
    }
    assert!(warns());
    let (_, err) = timelake(&warehouse, &["append", "iot.readings", csv]);
    assert!(err.contains("Warning: ") && err.contains("timelake maintain"), "{err}");
    let (out, _) = timelake(&warehouse, &["maintain", "--no-index"]);
    assert!(!out.contains("built the last-value index") && warns(), "{out}");
    let (out, _) = timelake(&warehouse, &["maintain"]);
    assert!(out.contains("built the last-value index") && !warns(), "{out}");
    let (out, _) = timelake(&warehouse, &["latest", "iot.readings", "--format", "json"]);
    assert_eq!((out.lines().count(), out.contains(r#""value":2.5"#)), (1, true), "{out}");
}

/// After another program swapped the names of two columns, Timelake 0.7.0 can have written the values of one as the
/// other's into the last-value index. Queries don't read it then, and DuckDB isn't sent there either.
#[test]
fn duckdb_is_not_sent_to_an_index_that_does_not_count() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("warehouse");
    let csv = dir.path().join("readings.csv");
    std::fs::write(&csv, "time,device,low,high\n2026-01-01T00:00:00Z,1,1.5,2.5\n").unwrap();
    let csv = csv.to_str().unwrap();
    timelake(&warehouse, &["import", "iot.readings", csv, "--time-column", "time", "--series-key", "device"]);
    let (out, _) = timelake(&warehouse, &["duckdb", "iot.readings"]);
    assert!(out.contains("SELECT * FROM read_parquet('"), "{out}");

    let metadata = warehouse.join("iot/readings/metadata");
    let hint = metadata.join("version-hint.text");
    let version: u64 = std::fs::read_to_string(&hint).unwrap().trim().parse().unwrap();
    let file = |version: u64| metadata.join(format!("v{version}.metadata.json"));
    let mut table: serde_json::Value = serde_json::from_slice(&std::fs::read(file(version)).unwrap()).unwrap();
    let mut schema = table["schemas"][0].clone();
    schema["schema-id"] = 1.into();
    for field in schema["fields"].as_array_mut().unwrap() {
        let swapped = match field["name"].as_str().unwrap() {
            "low" => "high",
            "high" => "low",
            _ => continue,
        };
        field["name"] = swapped.into();
    }
    table["schemas"].as_array_mut().unwrap().push(schema);
    table["current-schema-id"] = 1.into();
    std::fs::write(file(version + 1), table.to_string()).unwrap();
    std::fs::write(hint, (version + 1).to_string()).unwrap();

    let (out, _) = timelake(&warehouse, &["latest", "iot.readings", "--format", "json"]);
    assert!(out.contains(r#""high":1.5,"low":2.5"#) || out.contains(r#""low":2.5,"high":1.5"#), "{out}");
    let (out, _) = timelake(&warehouse, &["duckdb", "iot.readings"]);
    assert!(out.contains(&format!("v{}.metadata.json", version + 1)) && !out.contains("read_parquet"), "{out}");
}

/// Each run with a limit computes a part of what is due, and says whether more is left.
#[test]
fn a_refresh_goes_on_with_the_next_run() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("warehouse");
    let csv = dir.path().join("readings.csv");
    let csv_path = csv.to_str().unwrap();
    std::fs::write(&csv, "time,device,value\n2026-01-09T00:00:00Z,1,1.5\n").unwrap();
    timelake(&warehouse, &["import", "iot.readings", csv_path, "--time-column", "time", "--series-key", "device"]);
    let create = "CREATE MATERIALIZED ROLLUP iot.daily AS SELECT device, time_bucket(INTERVAL '1 day', time) AS day, \
                  max(value) AS peak FROM iot.readings GROUP BY device, day";
    timelake(&warehouse, &["sql", create]);
    let days = [1, 2, 3, 4].map(|day| format!("2026-01-0{day}T00:00:00Z,1,{day}.0\n")).concat();
    std::fs::write(&csv, format!("time,device,value\n{days}")).unwrap();
    timelake(&warehouse, &["append", "iot.readings", csv_path]);

    let more = "; more to refresh, run again";
    for limit in [["--max-refresh-values", "1"], ["--max-refresh-values", "1"], ["--max-refresh-time", "10m"]] {
        let (out, _) = timelake(&warehouse, &[&["maintain", "iot.readings", "--no-compact"], &limit[..]].concat());
        assert_eq!(out.contains(more), limit[1] == "1", "{limit:?}: {out}");
        assert!(out.contains("refreshed 1 rollups"), "{limit:?}: {out}");
    }
    let (out, _) =
        timelake(&warehouse, &["sql", "--format", "csv", "SELECT count(*) AS n, sum(peak) AS s FROM iot.daily"]);
    assert_eq!(out, "n,s\n5,11.5\n");
    let (_, err) = failing(&warehouse, &["maintain", "--max-refresh-time", "soon"]);
    assert!(err.contains("--max-refresh-time"), "{err}");
}

/// A rollup that is only defined is named until maintenance has filled it.
#[test]
fn rollups_without_data() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("warehouse");
    let csv = dir.path().join("readings.csv");
    std::fs::write(&csv, "time,device,value\n2026-01-01T00:00:00Z,1,1.5\n2026-01-02T00:00:00Z,1,2.5\n").unwrap();
    let csv = csv.to_str().unwrap();
    timelake(&warehouse, &["import", "iot.readings", csv, "--time-column", "time", "--series-key", "device"]);
    let create = "CREATE MATERIALIZED ROLLUP IF NOT EXISTS iot.daily AS \
                  SELECT device, time_bucket(INTERVAL '1 day', time) AS day, max(value) AS peak \
                  FROM iot.readings GROUP BY device, day WITH NO DATA";
    let (out, _) = timelake(&warehouse, &["sql", "--format", "csv", create]);
    assert_eq!(out, "rollup,rows,rows_skipped,more_to_refresh\niot.daily,0,0,true\n");
    let (out, _) = timelake(&warehouse, &["info", "iot.readings"]);
    assert!(out.contains("rollup iot.daily: it doesn't have all of its buckets yet"), "{out}");
    let (out, _) = timelake(&warehouse, &["maintain", "iot.readings", "--no-rollups"]);
    assert!(out.contains("rollup iot.daily isn't finished: it doesn't have all of its buckets yet"), "{out}");
    let (out, _) = timelake(&warehouse, &["maintain", "iot.readings", "--max-refresh-time", "1m"]);
    assert!(out.contains("refreshed 1 rollups (2 rows)") && !out.contains("isn't finished"), "{out}");
    let (out, _) = timelake(&warehouse, &["sql", "--format", "csv", create]);
    assert_eq!(out, "rollup,rows,rows_skipped,more_to_refresh\niot.daily,0,0,false\n");
}

#[test]
fn rollups_from_sql() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("warehouse");
    let csv = dir.path().join("readings.csv");
    let write = |rows: &str| std::fs::write(&csv, format!("time,device,value\n{rows}")).unwrap();
    write(
        "2026-01-01T00:00:00Z,1,1.5\n2026-01-01T06:00:00Z,1,2.5\n2026-01-01T00:00:00Z,2,10.0\n2026-01-02T00:00:00Z,2,11.0\n",
    );
    let csv_path = csv.to_str().unwrap();
    timelake(&warehouse, &["import", "iot.readings", csv_path, "--time-column", "time", "--series-key", "device"]);

    let create = "CREATE MATERIALIZED ROLLUP iot.daily AS \
                  SELECT device, time_bucket(INTERVAL '1 day', time) AS day, max(value) AS peak \
                  FROM iot.readings GROUP BY device, day; \
                  SELECT device, peak FROM iot.daily ORDER BY device, day";
    let (out, _) = timelake(&warehouse, &["sql", "--format", "csv", create]);
    assert_eq!(
        out,
        "rollup,rows,rows_skipped,more_to_refresh\niot.daily,3,0,false\ndevice,peak\n1,2.5\n2,10.0\n2,11.0\n"
    );

    write("2026-01-01T12:00:00Z,1,9.0\n");
    timelake(&warehouse, &["append", "iot.readings", csv_path]);
    let (out, _) = timelake(&warehouse, &["maintain", "iot.readings"]);
    // The changed day is recomputed for both devices.
    assert!(out.contains("refreshed 1 rollups (2 rows)"), "{out}");
    let (out, _) = timelake(&warehouse, &["sql", "--format", "csv", "SELECT peak FROM iot.daily WHERE device = 1"]);
    assert_eq!(out, "peak\n9.0\n");

    let (out, _) = timelake(&warehouse, &["info", "iot.daily"]);
    assert!(out.contains("rollup     of iot.readings, buckets of 1d\n") && !out.contains("not used"), "{out}");

    // A rollup that can't be refreshed keeps the rows it lacks. The line of what was done is there, and other tables
    // get their maintenance.
    timelake(&warehouse, &["append", "iot.readings", csv_path]);
    timelake(&warehouse, &["import", "iot.zz", csv_path, "--time-column", "time"]);
    timelake(&warehouse, &["alter", "iot.readings", "--set", "retention=30d"]);
    with_unknown_aggregate(&warehouse.join("iot/daily/metadata"));
    let (out, err) = failing(&warehouse, &["maintain"]);
    assert!(out.contains("iot.readings: compacted") && out.contains("dropped 0 partitions"), "{out}");
    assert!(out.contains("iot.zz: compacted"), "{out}");
    assert!(err.contains("iot.readings: rollup iot.daily was not refreshed"), "{err}");
    assert!(err.contains("keeps 2 partitions past its retention (2026-01-01 to 2026-01-02)"), "{err}");

    let (out, _) = timelake(&warehouse, &["settings", "iot.readings"]);
    assert!(out.lines().any(|l| l.starts_with("rollups") && l.contains("iot.daily")), "{out}");
    // It can still be dropped.
    timelake(&warehouse, &["sql", "DROP MATERIALIZED ROLLUP iot.daily"]);
    let (out, _) = timelake(&warehouse, &["ls"]);
    assert_eq!(out.trim(), "iot.readings\niot.zz");
}

/// Puts an aggregate this version doesn't know into the rollup's newest metadata, as a later version would.
fn with_unknown_aggregate(metadata: &Path) {
    let version = std::fs::read_to_string(metadata.join("version-hint.text")).unwrap();
    let current = metadata.join(format!("v{}.metadata.json", version.trim()));
    let whole = std::fs::read_to_string(&current).unwrap();
    let changed = whole.replace(r#"\"function\":\"max\""#, r#"\"function\":\"later\""#);
    assert_ne!(changed, whole);
    std::fs::write(&current, changed).unwrap();
    std::fs::remove_file(metadata.join("timelake-head")).unwrap();
}

/// Commits the table's metadata again without `timelake.format-version`, as Timelake 0.2 wrote it.
/// Timelake never removes the property itself, so the test edits the metadata files directly.
fn as_written_by_timelake_0_2(metadata: &Path) {
    let version: u64 = std::fs::read_to_string(metadata.join("version-hint.text")).unwrap().trim().parse().unwrap();
    let current = metadata.join(format!("v{version}.metadata.json"));
    let mut doc: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&current).unwrap()).unwrap();
    doc["properties"].as_object_mut().unwrap().remove("timelake.format-version");
    let next = metadata.join(format!("v{}.metadata.json", version + 1));
    std::fs::write(next, doc.to_string()).unwrap();
    std::fs::write(metadata.join("version-hint.text"), (version + 1).to_string()).unwrap();
}

#[test]
fn info_shows_sub_day_retention() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("warehouse");
    let create = ["create", "iot.r", "--schema", "time:timestamp,device:int", "--time-column", "time"];
    timelake(&warehouse, &[&create[..], &["--prop", "retention=12h"]].concat());

    let (out, _) = timelake(&warehouse, &["info", "iot.r"]);
    assert!(out.lines().any(|l| l == "retention  12h"), "{out}");
    let (out, _) = timelake(&warehouse, &["info", "iot.r", "--json"]);
    let info: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(info["retention"], "12h");
}

#[test]
fn settings_and_alter() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("warehouse");
    let create = ["create", "iot.r", "--schema", "time:timestamp,device:int", "--time-column", "time"];
    timelake(&warehouse, &[&create[..], &["--series-key", "device", "--prop", "retention=90d"]].concat());

    let (out, _) = timelake(&warehouse, &["settings"]);
    assert!(out.lines().any(|l| l.starts_with("read-dedup ") && l.contains("table,session")), "{out}");
    timelake(&warehouse, &["alter", "iot.r", "--set", "timelake.read_dedup=false", "--unset", "retention"]);
    let (out, _) = timelake(&warehouse, &["settings", "iot.r", "--json"]);
    let settings: serde_json::Value = serde_json::from_str(&out).unwrap();
    let value = |name: &str| settings.as_array().unwrap().iter().find(|s| s["name"] == name).unwrap()["value"].clone();
    assert_eq!((value("read-dedup"), value("retention")), (serde_json::json!("false"), serde_json::Value::Null));

    let fails = |args: &[&str]| {
        let out = Command::new(env!("CARGO_BIN_EXE_timelake")).arg("-w").arg(&warehouse).args(args).output().unwrap();
        assert!(!out.status.success(), "{args:?} succeeded");
        String::from_utf8(out.stderr).unwrap()
    };
    assert!(fails(&["alter", "iot.r", "--set", "chunk-interval=hour"]).contains("fixed when the table is created"));
    assert!(fails(&["sql", "--set", "timelake.nope=1", "SELECT 1"]).contains("unknown setting"));
    // A query error says its message once, not once per layer that wraps it.
    let err = fails(&["sql", "SELECT nope FROM iot.r"]);
    assert_eq!(err.matches("No field named nope").count(), 1, "{err}");
}

#[test]
fn upgrade_and_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("warehouse");
    let csv = dir.path().join("r.csv");
    std::fs::write(&csv, "time,device,value\n2026-01-01T00:00:00Z,1,1.5\n").unwrap();
    let csv = csv.to_str().unwrap();
    let import = ["import", "iot.r", csv, "--time-column", "time", "--series-key", "device"];
    // A format 0.1.0 table, as Timelake 0.2 wrote them.
    timelake(&warehouse, &import);
    as_written_by_timelake_0_2(&warehouse.join("iot/r/metadata"));
    timelake(&warehouse, &["append", "iot.r", csv]);

    let (out, _) = timelake(&warehouse, &["upgrade", "--dry-run"]);
    assert!(out.contains("iot.r: would:") && out.contains("set table format 0.1.0 → 0.3.1"), "{out}");
    let (out, _) = timelake(&warehouse, &["upgrade", "iot.r"]);
    let undo = out.lines().find_map(|l| l.split("undo: ").nth(1)).unwrap_or_else(|| panic!("{out}"));
    let (out, _) = timelake(&warehouse, &["upgrade", "iot.r"]);
    assert!(out.contains("already current"), "{out}");

    let args: Vec<&str> = undo.split_whitespace().skip(1).collect(); // "timelake rollback iot.r <id>"
    let (out, _) = timelake(&warehouse, &args);
    assert!(out.contains("is current again"), "{out}");
}

/// Runs `timelake -w <warehouse> <args…>`, expecting it to fail; returns stderr.
fn fails(warehouse: &Path, args: &[&str]) -> String {
    failing(warehouse, args).1
}

/// The query fails once its rows are in temporary files, while other threads still write and read some.
#[test]
fn a_failed_query_leaves_no_temporary_files() {
    const QUERY: &str = "SELECT sum(r / (v - 1500000)) FROM (SELECT v, row_number() OVER (ORDER BY v) AS r FROM \
                         (SELECT (value * 7919) % 3000017 AS v FROM generate_series(1, 3000000)))";
    let dir = tempfile::tempdir().unwrap();
    let temporary = dir.path().join("temporary");
    std::fs::create_dir(&temporary).unwrap();
    for _ in 0..5 {
        let mut query = Command::new(env!("CARGO_BIN_EXE_timelake"));
        query.arg("-w").arg(dir.path().join("warehouse")).args(["sql", "--set", "memory-limit=34000000", QUERY]);
        let ended = query.env("TMPDIR", &temporary).output().unwrap();
        let said = String::from_utf8_lossy(&ended.stderr);
        assert!(!ended.status.success() && said.contains("Divide by zero"), "{said}");
        let left: Vec<_> = temporary.read_dir().unwrap().map(|entry| entry.unwrap().path()).collect();
        assert!(left.is_empty(), "{left:?}");
    }
}

#[test]
fn a_warehouse_is_in_the_folder_that_was_named() {
    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("readings.csv");
    std::fs::write(&csv, "time,device,value\n2026-01-01T00:00:00Z,1,1.5\n").unwrap();
    let import = ["import", "iot.r", csv.to_str().unwrap(), "--time-column", "time", "--series-key", "device"];
    let [folder, encoded] = ["my lake", "my%20lake"].map(|name| dir.path().join(name));
    timelake(&folder, &import);
    assert!(folder.join("iot/r/metadata").is_dir() && !encoded.exists());

    // Timelake 0.7.0 would have written it to the other folder.
    std::fs::rename(&folder, &encoded).unwrap();
    let (out, err) = timelake(&folder, &["ls"]);
    assert_eq!(out.trim(), "iot.r");
    assert!(err.starts_with("Warning: the tables are in ") && err.lines().count() == 1, "{err}");
}

#[test]
fn file_names_in_any_case() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("warehouse");
    let csv = dir.path().join("readings.CSV");
    std::fs::write(&csv, "time,device,value\n2026-01-01T00:00:00Z,1,1.5\n").unwrap();
    let csv = csv.to_str().unwrap();
    let (out, _) = timelake(&warehouse, &["import", "iot.r", csv, "--time-column", "time", "--series-key", "device"]);
    assert!(out.contains("appended 1 rows"), "{out}");
}

#[test]
fn empty_results_keep_their_columns() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("warehouse");
    let empty = "SELECT 1 AS a, 'x' AS b WHERE false";
    let (out, _) = timelake(&warehouse, &["sql", "--format", "csv", empty]);
    assert_eq!(out, "a,b\n");
    let (out, _) = timelake(&warehouse, &["sql", empty]);
    assert!(out.contains("| a | b |"), "{out}");
    let (out, _) = timelake(&warehouse, &["sql", "--format", "json", empty]);
    assert_eq!(out, "");
}

#[test]
fn session_settings_take_any_spelling() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("warehouse");
    let show = "SELECT value FROM information_schema.df_settings WHERE name = 'timelake.read_dedup'";
    for key in ["read_dedup", "read-dedup", "timelake.read_dedup"] {
        let (out, _) = timelake(&warehouse, &["sql", "--format", "csv", "--set", &format!("{key}=false"), show]);
        assert_eq!(out, "value\nfalse\n", "{key}");
    }
    assert!(fails(&warehouse, &["sql", "--set", "nope=1", "SELECT 1"]).contains("unknown setting"));
}

/// Not a process that ends without a word.
#[test]
fn a_query_that_is_too_deep_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let sum = |terms: usize| format!("SELECT 1{} AS sum", " + 1".repeat(terms));
    let error = fails(dir.path(), &["sql", &sum(10_000)]);
    assert!(error.contains("more than timelake.max_query_depth"), "{error}");
    let limit = ["--set", "timelake.max_query_depth=20"];
    fails(dir.path(), &[&["sql", &sum(30)][..], &limit].concat());
    assert!(timelake(dir.path(), &["sql", &sum(30)]).0.contains("31"));
}

#[test]
fn options_are_checked_when_parsed() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("warehouse");
    let create = ["create", "iot.r", "--schema", "time:timestamp", "--time-column", "time"];
    let err = fails(&warehouse, &[&create[..], &["--chunk", "fortnight"]].concat());
    assert!(err.contains("invalid value 'fortnight' for '--chunk"), "{err}");
    let err = fails(&warehouse, &[&create[..], &["--retention", "soon"]].concat());
    assert!(err.contains("invalid value 'soon' for '--retention"), "{err}");
}

#[test]
fn info_prints_numbers_and_utc_times() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("warehouse");
    let csv = dir.path().join("r.csv");
    std::fs::write(&csv, "time,device,value\n2026-01-01T00:00:00Z,1,1.5\n").unwrap();
    let csv = csv.to_str().unwrap();
    timelake(&warehouse, &["import", "iot.r", csv, "--time-column", "time", "--series-key", "device"]);
    let (out, _) = timelake(&warehouse, &["info", "iot.r", "--json"]);
    let info: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(info["format_version"], 2, "{info}");
    assert_eq!(info["snapshots"][0]["operation"], "append", "{info}");
    let (out, _) = timelake(&warehouse, &["info", "iot.r"]);
    assert!(out.contains("Iceberg v2"), "{out}");
    let snapshot = out.lines().find(|l| l.contains("← current")).unwrap_or_else(|| panic!("{out}"));
    assert!(snapshot.contains("Z append"), "{snapshot}");
}
