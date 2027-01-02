//! What `timelake import` and `timelake append` make of files.

#![expect(clippy::unwrap_used, reason = "test code")]

mod common;

use std::fmt::Write;
use std::path::{Path, PathBuf};

use common::{failing, timelake};
use tempfile::TempDir;
use timelake::{AppendOptions, Lake};

const TIME: [&str; 2] = ["--time-column", "time"];

/// A folder with a lake and files to load.
struct Place(TempDir);

impl Place {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    fn lake(&self) -> PathBuf {
        self.0.path().join("lake")
    }

    /// Writes a file, and returns its path.
    fn file(&self, name: &str, content: &str) -> String {
        let path = self.path(name);
        std::fs::create_dir_all(Path::new(&path).parent().unwrap()).unwrap();
        std::fs::write(&path, content).unwrap();
        path
    }

    fn path(&self, name: &str) -> String {
        self.0.path().join(name).to_str().unwrap().to_owned()
    }

    /// Runs `timelake` with the arguments of all `parts`, and returns what it writes to stdout and stderr.
    fn run(&self, parts: &[&[&str]]) -> (String, String) {
        timelake(&self.lake(), &parts.concat())
    }

    /// The error of a command that has to fail.
    fn error(&self, parts: &[&[&str]]) -> String {
        failing(&self.lake(), &parts.concat()).1
    }

    /// The lines of a query's result, after the header.
    fn rows(&self, sql: &str) -> Vec<String> {
        let (out, _) = self.run(&[&["sql", "--format", "csv", sql]]);
        out.lines().skip(1).map(str::to_owned).collect()
    }
}

/// `n` readings of one pump, a second apart from 2026-01-05, with `value` for the second given.
fn readings(n: usize, value: impl Fn(usize) -> String) -> String {
    let mut out = "time,device,value\n".to_owned();
    for i in 0..n {
        let (h, m, s) = (i / 3600, i / 60 % 60, i % 60);
        writeln!(out, "2026-01-05T{h:02}:{m:02}:{s:02}Z,pump-1,{}", value(i)).unwrap();
    }
    out
}

/// Texts that look like something else arrive in a text column as they are in the file.
#[test]
fn text_stays_as_it_is_in_the_file() {
    let values = [
        "0012",
        "12",
        "007.50",
        "1.0",
        "1e5",
        "+7",
        "-0",
        "12345678901234567",
        "12345678901234567890",
        "true",
        "NaN",
        "inf",
        "0x1F",
        "2026-01-05",
        "2026-01-05T00:00:00Z",
        " padded ",
        "null",
    ];
    let place = Place::new();
    let mut csv = "time,note\n".to_owned();
    for (i, value) in values.iter().enumerate() {
        writeln!(csv, "2026-01-05T00:00:{i:02}Z,{value}").unwrap();
    }
    let csv = place.file("notes.csv", &csv);
    let schema = ["--schema", "time:timestamptz,note:string"];
    place.run(&[&["import", "a.imported", &csv], &TIME, &schema]);
    place.run(&[&["create", "a.appended"], &TIME, &schema]);
    place.run(&[&["append", "a.appended", &csv]]);
    for table in ["a.imported", "a.appended"] {
        assert_eq!(place.rows(&format!("SELECT note FROM {table} ORDER BY time")), values, "{table}");
    }
}

/// What the first 1,000 rows look like doesn't matter for a column that the table has.
#[test]
fn later_rows_can_look_different() {
    let place = Place::new();
    let mut csv = readings(1_200, |i| if i < 1_100 { "1200" } else { "1200.5" }.to_owned());
    for tenth in 0..10 {
        writeln!(csv, "2026-01-05T01:00:00.{tenth}Z,0012,-1").unwrap();
    }
    let csv = place.file("readings.csv", &csv);
    let schema = "time:timestamptz,device:string,value:double";
    place.run(&[&["import", "a.b", &csv, "--schema", schema, "--series-key", "device"], &TIME]);
    let count = "SELECT device, value, count(*) FROM a.b GROUP BY 1, 2 ORDER BY 1, 2";
    assert_eq!(place.rows(count), ["0012,-1.0,10", "pump-1,1200.0,1100", "pump-1,1200.5,100"]);
}

/// Without a type to go by, a number that begins with a zero is text, and one that comes too late to be seen is an error.
#[test]
fn a_new_table_keeps_the_zeros_of_ids() {
    let place = Place::new();
    let row = |i: usize, device: &str| format!("2026-01-05T00:00:00Z,{device},{i}\n");
    let numbers: String = (0..1_500).map(|i| row(i, &(100 + i).to_string())).collect();

    let early = place.file("early.csv", &format!("time,device,value\n{}{numbers}", row(0, "0012")));
    place.run(&[&["import", "a.early", &early, "--series-key", "device"], &TIME]);
    assert_eq!(place.rows("SELECT device FROM a.early WHERE device LIKE '0%'"), ["0012"]);

    let late = place.file("late.csv", &format!("time,device,value\n{numbers}{}", row(0, "0012")));
    let import = ["import", "a.late", &late, "--series-key", "device"];
    let error = place.error(&[&import, &TIME]);
    assert!(error.contains("late.csv, row 1501: column \"device\": \"0012\" isn't Int64"), "{error}");
    assert!(error.contains("--schema"), "{error}");
    let (tables, _) = place.run(&[&["ls"]]);
    assert_eq!(tables.trim(), "a.early", "the load that failed leaves no table with a wrong type");
    place.run(&[&import, &TIME, &["--schema", "time:timestamptz,device:string,value:long"]]);
    assert_eq!(place.rows("SELECT device FROM a.late WHERE device LIKE '0%'"), ["0012"]);
}

/// Ids can look like floats, dates, or booleans. Each stays a series of its own, under its name.
#[test]
fn a_new_table_has_text_for_ids_that_are_no_whole_numbers() {
    let place = Place::new();
    for (name, ids) in [
        ("exponents", ["12E4", "120000", "13E5"]),
        ("decimals", ["1.10", "1.1", "2"]),
        ("dates", ["2026-01-05", "2026-01-06", "2026-01-07"]),
        ("booleans", ["true", "TRUE", "false"]),
    ] {
        let rows = ids.map(|id| format!("2026-01-05T00:00:00Z,{id},1e2\n")).concat();
        let csv = place.file(&format!("{name}.csv"), &format!("time,device,value\n{rows}"));
        let table = format!("a.{name}");
        place.run(&[&["import", &table, &csv, "--series-key", "device"], &TIME]);
        let mut expected = ids.map(|id| format!("{id},100.0"));
        expected.sort();
        assert_eq!(place.rows(&format!("SELECT device, value FROM {table} ORDER BY device")), expected);
    }
    let numbers =
        place.file("numbers.csv", "time,device,value\n2026-01-05T00:00:00Z,12,1\n2026-01-05T00:00:00Z,-7,1\n");
    place.run(&[&["import", "a.numbers", &numbers, "--series-key", "device"], &TIME]);
    assert_eq!(place.rows("SELECT device + 1 FROM a.numbers ORDER BY device"), ["-6", "13"]);
}

/// Two series, 12 and 0012, don't become one because the table has numbers. Another number may lose its zeros: it is said.
#[test]
fn a_number_in_the_series_key_keeps_its_zeros() {
    let place = Place::new();
    let schema = ["--schema", "time:timestamptz,device:long,value:double", "--series-key", "device"];
    place.run(&[&["create", "a.b"], &TIME, &schema]);
    let id = place.file("id.csv", "time,device,value\n2026-01-05T00:00:00Z,0012,1.5\n");
    let error = place.error(&[&["append", "a.b", &id]]);
    assert!(error.contains("row 1: column \"device\": \"0012\" would lose its zeros"), "{error}");
    let value =
        place.file("value.csv", "time,device,value\n2026-01-05T00:00:00Z,12,01.5\n2026-01-05T00:00:01Z,12,02\n");
    let (_, notes) = place.run(&[&["append", "a.b", &value]]);
    assert_eq!(notes.matches("without its zeros").count(), 1, "{notes}");
    assert_eq!(place.rows("SELECT value FROM a.b ORDER BY time"), ["1.5", "2.0"]);
}

#[test]
fn a_value_that_would_change_is_an_error() {
    let place = Place::new();
    let schema = "time:timestamptz,price:decimal(10,2),day:date,n:long,x:double";
    place.run(&[&["create", "a.b", "--schema", schema], &TIME]);
    let good = "2026-01-05T00:00:00Z,1.20,2026-01-05,3.0,0.1";
    for (column, bad) in [
        ("time", "2026-01-05T00:00:00.1234567Z,1.20,2026-01-05,3,0.1"),
        ("price", "2026-01-05T00:00:00Z,1.239,2026-01-05,3,0.1"),
        ("day", "2026-01-05T00:00:00Z,1.20,2026-01-05T13:00:00Z,3,0.1"),
        ("n", "2026-01-05T00:00:00Z,1.20,2026-01-05,3.5,0.1"),
        ("x", "2026-01-05T00:00:00Z,1.20,2026-01-05,3,9007199254740993"),
    ] {
        let csv = place.file("bad.csv", &format!("time,price,day,n,x\n{good}\n{bad}\n"));
        let error = place.error(&[&["append", "a.b", &csv]]);
        assert!(error.contains(&format!("bad.csv, row 2: column {column:?}: ")), "{error}");
    }
    let csv = place.file("good.csv", &format!("time,price,day,n,x\n{good}\n2026-01-05T00:00:01Z,,,,\n"));
    place.run(&[&["append", "a.b", &csv]]);
    assert_eq!(place.rows("SELECT price, day, n, x FROM a.b ORDER BY time"), ["1.20,2026-01-05,3,0.1", ",,,"]);
}

/// The columns of each file are found by its own header, and an error says which file it is about.
#[test]
fn each_file_has_its_own_header() {
    let place = Place::new();
    place.file("day-1.csv", "time,device,temp,pressure\n2026-01-05T00:00:00Z,a,20.5,1.5\n");
    place.file("day-2.csv", "pressure,time,temp,device\n1.6,2026-01-06T00:00:00Z,20.6,a\n");
    place.file("day-3.csv", "time,device,pressure\n2026-01-07T00:00:00Z,a,1.7\n");
    let days = place.path("day-*.csv");
    let import = ["import", "a.b", &days, "--series-key", "device"];
    place.run(&[&import, &TIME]);
    let rows = ["a,20.5,1.5", "a,20.6,1.6", "a,,1.7"];
    assert_eq!(place.rows("SELECT device, temp, pressure FROM a.b ORDER BY time"), rows);

    place.file("day-4.csv", "time,device,temp,humidity\n2026-01-08T00:00:00Z,a,20.5,40\n");
    let error = place.error(&[&import, &TIME]);
    assert!(error.contains("day-4.csv: column \"humidity\" is not in the table schema"), "{error}");
    place.file("day-4.csv", "device,temp\na,20.5\n");
    let error = place.error(&[&import, &TIME]);
    assert!(error.contains("day-4.csv: ") && error.contains("required column \"time\" is missing"), "{error}");
    place.file("day-4.csv", "time,device,temp,temp\n2026-01-08T00:00:00Z,a,20.5,40\n");
    let error = place.error(&[&import, &TIME]);
    assert!(
        error.contains("day-4.csv: ") && error.contains("duplicate") && error.contains("temp"),
        "a name that is there twice: {error}"
    );
}

/// Of two rows with the same series and time, the later one wins: by its place in a file, by the names of the files that a
/// pattern or a folder finds, and by the order of the arguments.
#[test]
fn a_later_row_wins() {
    let place = Place::new();
    let value = |of: &str| place.rows(&format!("SELECT DISTINCT value FROM {of}"));
    let once = |value: usize| readings(50, |_| value.to_string());
    let both = place.file("both.csv", &format!("{}{}", once(1), once(2).split_once('\n').unwrap().1));
    place.run(&[&["import", "a.file", &both, "--series-key", "device"], &TIME]);
    assert_eq!(value("a.file"), ["2"]);

    for (name, n) in [("part-2.csv", 2), ("part-10.csv", 1)] {
        place.file(name, &once(n));
    }
    let pattern = place.path("part-*.csv");
    place.run(&[&["import", "a.pattern", &pattern, "--series-key", "device"], &TIME]);
    assert_eq!(value("a.pattern"), ["2"], "part-10 comes before part-2");
    let (first, second) = (place.path("part-2.csv"), place.path("part-10.csv"));
    place.run(&[&["import", "a.arguments", &first, &second, "--series-key", "device"], &TIME]);
    assert_eq!(value("a.arguments"), ["1"]);
    let one_each = ["--rows-per-commit", "0"];
    place.run(&[&["import", "a.commits", &first, &second, "--series-key", "device"], &TIME, &one_each]);
    assert_eq!(value("a.commits"), ["1"]);
}

/// A load of rows that are older than the table's retention says that they are gone again, and which setting did it.
#[test]
fn a_load_says_what_the_retention_dropped() {
    let place = Place::new();
    let old = place.file("old.csv", &readings(1_000, |i| i.to_string()));
    let import = ["import", "a.b", &old, "--series-key", "device", "--rows-per-commit", "400"];
    let (out, notes) = place.run(&[&import, &TIME, &["--retention", "90d"]]);
    assert!(out.contains("a.b: appended 1000 rows in 3 commits"), "{out}");
    let commits: Vec<_> = notes.lines().filter(|line| line.contains("  commit ")).collect();
    for (commit, rows) in commits.iter().zip([400, 400, 200]) {
        assert!(commit.contains(&format!(", dropped {rows} rows past the retention [")), "{notes}");
    }
    assert!(notes.contains("a.b: the table's `retention` (90d) dropped 1000 rows that are older."), "{notes}");
    assert_eq!(place.rows("SELECT count(*) FROM a.b"), ["0"]);

    let (_, notes) = place.run(&[&["append", "a.b", &old, "--no-maintain"]]);
    assert!(!notes.contains("retention"), "{notes}");
    let (_, notes) = place.run(&[&["append", "a.b", &old]]);
    assert!(notes.contains("dropped 2000 rows that are older"), "with those that were there before: {notes}");
    place.run(&[&["alter", "a.b", "--unset", "retention"]]);
    let (_, notes) = place.run(&[&["append", "a.b", &old]]);
    assert!(!notes.contains("retention"), "{notes}");
    assert_eq!(place.rows("SELECT count(*) FROM a.b"), ["1000"]);
}

/// A load that was cut short goes on with the rows that aren't there yet, whatever the sizes of the files.
#[test]
fn a_load_goes_on_where_it_was_cut_short() {
    let place = Place::new();
    let all = readings(1_050, |i| i.to_string());
    let (head, rows) = all.split_once('\n').unwrap();
    let lines: Vec<&str> = rows.lines().collect();
    for (i, lines) in [&lines[..130], &lines[130..190], &lines[190..]].into_iter().enumerate() {
        place.file(&format!("part-{i}.csv"), &format!("{head}\n{}\n", lines.join("\n")));
    }
    let files = place.path("part-*.csv");
    let import = ["import", "a.b", &files, "--no-dedup", "--no-maintain", "--batch-id", "load"];
    let by_hundred = ["--rows-per-commit", "100"];
    place.run(&[&import, &TIME, &by_hundred]);
    let expected: Vec<String> = (0..1_050).map(|i| i.to_string()).collect();
    let loaded = || place.rows("SELECT value FROM a.b ORDER BY value");
    assert_eq!(loaded(), expected);

    // Only the first four commits, as if the load had been killed after them.
    let (info, _) = place.run(&[&["info", "a.b", "--json"]]);
    let info: serde_json::Value = serde_json::from_str(&info).unwrap();
    let mut snapshots: Vec<_> = info["snapshots"].as_array().unwrap().iter().collect();
    snapshots.sort_by_key(|s| s["total_records"].as_i64());
    let fourth = snapshots[3]["id"].as_str().unwrap();
    place.run(&[&["rollback", "a.b", fourth]]);
    assert_eq!(loaded(), expected[..400]);

    let error = place.error(&[&import, &TIME, &["--rows-per-commit", "150"]]);
    assert!(error.contains("batch \"load-0\" is in the table with other rows"), "{error}");
    assert!(error.contains("rows 1-100 of 1 files") && error.contains("now rows 1-150 of 2 files"), "{error}");
    assert!(error.contains("load into a new table"), "{error}");
    assert_eq!(loaded(), expected[..400]);

    let (out, _) = place.run(&[&import, &TIME, &by_hundred]);
    assert!(out.contains("appended 650 rows in 7 commits, skipped 4 duplicate batches"), "{out}");
    assert_eq!(loaded(), expected);
    let (out, _) = place.run(&[&import, &TIME, &by_hundred]);
    assert!(out.contains("appended 0 rows in 0 commits, skipped 11 duplicate batches"), "{out}");

    // Also once the snapshots of its commits have expired. The table still knows their rows then, by their ids.
    place.run(&[&["alter", "a.b", "--set", "snapshot-retention=0s", "--set", "min-snapshots=1"]]);
    place.run(&[&["maintain", "a.b"]]);
    let (info, _) = place.run(&[&["info", "a.b", "--json"]]);
    let info: serde_json::Value = serde_json::from_str(&info).unwrap();
    assert_eq!(info["snapshots"].as_array().unwrap().len(), 1);
    let (out, _) = place.run(&[&import, &TIME, &by_hundred]);
    assert!(out.contains("appended 0 rows in 0 commits, skipped 11 duplicate batches"), "{out}");
    let error = place.error(&[&import, &TIME, &["--rows-per-commit", "150"]]);
    assert!(error.contains("nothing says which rows it has; now rows 1-150 of 2 files"), "{error}");
    assert_eq!(loaded(), expected);
}

/// A batch id doesn't say which rows a commit has if an older version, or a program, wrote it.
#[tokio::test]
async fn a_batch_id_of_other_rows_is_an_error() {
    let place = Place::new();
    let csv = place.file("readings.csv", &readings(50, |i| i.to_string()));
    place.run(&[&["import", "a.b", &csv, "--series-key", "device"], &TIME]);
    let lake = Lake::open(place.lake().to_str().unwrap(), std::collections::HashMap::new()).unwrap();
    let table = lake.table("a.b").await.unwrap();
    let rows = timelake::Session::new(lake).sql("SELECT * FROM a.b LIMIT 5").await.unwrap().collect().await.unwrap();
    let options = AppendOptions { batch_id: Some("load-0".into()), ..AppendOptions::default() };
    table.append(&rows, options).await.unwrap();
    timelake::flush().await;

    let error = place.error(&[&["append", "a.b", &csv, "--batch-id", "load"]]);
    assert!(error.contains("nothing says which rows it has"), "{error}");
    assert!(error.contains("load again under a new --batch-id"), "{error}");
    let (out, _) = place.run(&[&["append", "a.b", &csv, "--batch-id", "again"]]);
    assert!(out.contains("appended 50 rows"), "{out}");
    let (out, _) = place.run(&[&["append", "a.b", &csv, "--batch-id", "again"]]);
    assert!(out.contains("skipped 1 duplicate batch"), "{out}");
}

#[test]
fn a_file_that_says_too_little_is_an_error() {
    let place = Place::new();
    let import = |name: &str| place.error(&[&["import", "a.b", &place.path(name)], &TIME]);
    place.file("header.csv", "time,value\n");
    assert!(import("header.csv").contains("no rows to guess the types of the columns from"));
    place.file("empty.csv", "");
    assert!(import("empty.csv").contains("no files found at"));
    assert!(import("none-*.csv").contains("no files found at"));
    place.file("null.csv", "time,note\n2026-01-05T00:00:00Z,\n");
    let error = import("null.csv");
    assert!(error.contains("column \"note\" is empty in the first 1 rows; give its type with --schema"), "{error}");
    let (tables, _) = place.run(&[&["ls"]]);
    assert_eq!(tables, "");
    // With the types given, a file without rows makes a table without rows.
    let header = place.path("header.csv");
    let (out, _) = place.run(&[&["import", "a.b", &header, "--schema", "time:timestamptz,value:double"], &TIME]);
    assert!(out.contains("appended 0 rows"), "{out}");
    assert_eq!(place.rows("SELECT count(*) FROM a.b"), ["0"]);
}

/// The rows of `device`, a reading a minute, with `value`.
fn history(device: &str, minutes: usize, value: &str) -> String {
    let row = |i: usize| format!("2026-01-05T{:02}:{:02}:00Z,{device},{value}\n", i / 60, i % 60);
    "time,device,value\n".to_owned() + &(0..minutes).map(row).collect::<String>()
}

/// `load` shows its rows at once at the end, goes on where it stopped, and doesn't load the same files twice. The table's
/// rows count, unless it is told otherwise.
#[test]
fn history_is_loaded_once_and_at_once() {
    let place = Place::new();
    let live = place.file("live.csv", &history("pump-1", 10, "1.5"));
    place.run(&[&["import", "iot.r", &live, "--series-key", "device"], &TIME]);
    let files =
        [place.file("a.csv", &history("pump-1", 60, "2.5")), place.file("b.csv", &history("pump-2", 60, "3.5"))];
    let load = ["load", "iot.r", &files[0], &files[1], "--rows-per-part", "50"];
    let count = "SELECT device, count(*), sum(value) FROM iot.r GROUP BY device ORDER BY device";

    let (out, _) = place.run(&[&load, &["--id", "x", "--no-publish"]]);
    assert!(out.contains("120 rows are ready: publish them with timelake load iot.r --id x"), "{out}");
    assert_eq!(place.rows(count), ["pump-1,10,15.0"]);
    let (out, _) = place.run(&[&["loads", "iot.r"]]);
    assert!(out.contains("x: 3 parts, 120 rows"), "{out}");
    let (out, err) = place.run(&[&load, &["--id", "x"]]);
    assert_eq!(err.matches("(there already)").count(), 3, "{err}");
    assert!(out.contains("loaded 110 rows in 1 files") && out.contains("left out 10 rows"), "{out}");
    assert_eq!(place.rows(count), ["pump-1,60,140.0", "pump-2,60,210.0"]);

    // The same files under the id that is made of them: a load of its own, and all of its rows are there already.
    let (out, _) = place.run(&[&load]);
    assert!(out.contains("loaded 0 rows"), "{out}");
    let (out, _) = place.run(&[&load]);
    assert!(out.contains("is in the table already"), "{out}");
    let (out, _) = place.run(&[&load, &["--on-conflict", "loaded"]]);
    assert!(out.contains("loaded 120 rows"), "{out}");
    assert_eq!(place.rows(count), ["pump-1,60,150.0", "pump-2,60,210.0"]);
}

/// Parts of files that have changed since aren't published along with those of the files as they are now.
#[test]
fn a_load_of_changed_files_is_not_published() {
    let place = Place::new();
    let live = place.file("live.csv", &history("pump-1", 10, "1.5"));
    place.run(&[&["import", "iot.r", &live, "--series-key", "device"], &TIME]);
    let file = place.file("a.csv", &history("pump-2", 60, "2.5"));
    place.run(&[&["load", "iot.r", &file, "--id", "x", "--no-publish"]]);
    place.file("a.csv", &history("pump-2", 50, "2.5"));
    let error = place.error(&[&["load", "iot.r", &file, "--id", "x"]]);
    assert!(error.contains("also has parts of other files (1)"), "{error}");
    let (out, err) = place.run(&[&["loads", "iot.r", "--discard", "x"]]);
    assert!(err.contains("discarded x") && out.contains("no open loads"), "{out}{err}");
    let (out, _) = place.run(&[&["load", "iot.r", &file, "--id", "x"]]);
    assert!(out.contains("loaded 50 rows"), "{out}");
    let error = place.error(&[&["load", "iot.r", "--id", "y"]]);
    assert!(error.contains("there is no load \"y\""), "{error}");
}
