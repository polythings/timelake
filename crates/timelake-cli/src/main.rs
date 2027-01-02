//! `timelake`: create, load, query, and maintain Timelake tables.

mod ahead;
mod bench;
mod files;
mod info;
mod load;
mod settings;
mod text;

use std::io::{Read, Write};
use std::process::ExitCode;
use std::time::Instant;

use anyhow::{Result, bail};
use clap::{Parser, Subcommand, ValueEnum};
use timelake::arrow::array::RecordBatch;
use timelake::arrow::datatypes::SchemaRef;
use timelake::{Error, Lake, MaintainOptions, MaintainReport, MaintainSteps, Session, TableName, UpgradeOptions};

use crate::load::{Destination, HistoryArgs, LoadArgs, TableDef};

#[derive(Parser)]
#[expect(clippy::doc_markdown, reason = "doc comments are clap help text, shown verbatim")]
#[command(name = "timelake", version, about = "Timelake: the open time-series lakehouse")]
struct Cli {
    /// Warehouse location: s3://bucket/prefix, gs://…, az://…, file:///… or a local path.
    #[arg(short, long, env = "TIMELAKE_WAREHOUSE", global = true, default_value = "./warehouse")]
    warehouse: String,
    /// Storage option, e.g. -o aws_endpoint=http://localhost:9000 -o aws_allow_http=true.
    #[arg(short = 'o', long = "option", value_parser = parse_kv, global = true)]
    options: Vec<(String, String)>,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Create a table. The schema comes from a Parquet/CSV file (--from) or --schema.
    Create {
        table: String,
        #[command(flatten)]
        def: TableDef,
    },
    /// Append Parquet or CSV files (one commit per --rows-per-commit rows, or per file).
    Append {
        table: String,
        files: Vec<String>,
        #[command(flatten)]
        load: LoadArgs,
    },
    /// Create the table if needed (schema inferred from the first file), then append the files.
    Import {
        table: String,
        files: Vec<String>,
        #[command(flatten)]
        def: TableDef,
        #[command(flatten)]
        load: LoadArgs,
    },
    /// Load history from Parquet or CSV files into a table, also while it is written to. Readers see all of it at once, when
    /// everything is there. A load that was cut short goes on when it is run again, and nothing is loaded twice.
    Load {
        table: String,
        files: Vec<String>,
        #[command(flatten)]
        history: HistoryArgs,
    },
    /// List the loads into a table that aren't published, or discard some. Their files stay until then.
    Loads {
        table: String,
        /// Discard the load with this id.
        #[arg(long)]
        discard: Vec<String>,
        /// Discard the loads that got no rows for this long, e.g. 7d.
        #[arg(long, value_parser = timelake::parse_duration)]
        discard_idle: Option<std::time::Duration>,
        /// Machine-readable output.
        #[arg(long)]
        json: bool,
    },
    /// Run SQL (argument or stdin). Tables are `namespace.table`.
    Sql(SqlArgs),
    /// Newest row of every series.
    Latest {
        table: String,
        #[arg(long, value_enum, default_value_t = Format::Table)]
        format: Format,
    },
    /// Compact, apply retention, refresh rollups, expire snapshots. All tables if none given.
    Maintain(MaintainArgs),
    /// Bring tables to the current format: format version, last-value index, sorted and compacted
    /// files, head object. Each step is a commit; no snapshot expires for --keep-snapshots, so
    /// `rollback` brings back the rows and files from before. All tables if none given.
    Upgrade {
        tables: Vec<String>,
        /// Only show what would change.
        #[arg(long)]
        dry_run: bool,
        /// Don't rewrite unsorted or small files.
        #[arg(long)]
        no_compact: bool,
        /// How long every snapshot is kept, so the upgrade can be rolled back.
        #[arg(long, default_value = timelake::format_duration(timelake::DEFAULT_KEEP_SNAPSHOTS), value_parser = timelake::parse_duration)]
        keep_snapshots: std::time::Duration,
    },
    /// Change a table's settings: --set read-dedup=false, --unset retention (back to the default).
    Alter {
        table: String,
        /// Setting or Iceberg property to set, name=value.
        #[arg(long = "set", value_parser = parse_kv)]
        set: Vec<(String, String)>,
        /// Setting or Iceberg property to remove.
        #[arg(long)]
        unset: Vec<String>,
    },
    /// List the settings with their defaults and where they can be set, or a table's values.
    Settings {
        table: Option<String>,
        /// Machine-readable output.
        #[arg(long)]
        json: bool,
    },
    /// Make an earlier snapshot current again (snapshot ids are in `info`).
    Rollback { table: String, snapshot: i64 },
    /// Table details: contract, snapshots, files, partitions.
    Info {
        table: String,
        /// Machine-readable output.
        #[arg(long)]
        json: bool,
    },
    /// List tables.
    Ls {
        /// Machine-readable output.
        #[arg(long)]
        json: bool,
    },
    /// Print the DuckDB SQL that reads a table without Timelake.
    Duckdb { table: String },
    /// Delete a table and all its files, also those that a `DROP TABLE` in another engine left there.
    Drop {
        table: String,
        /// Leave the files, as a `DROP TABLE` in another engine does. They take up storage until a `drop` without this.
        #[arg(long)]
        keep_files: bool,
    },
    /// Rewrite timelake-tables.json, the table index for readers that cannot list (HTTPS, browsers).
    Index,
}

/// Which tables to maintain, and what to leave out.
#[derive(clap::Args)]
struct MaintainArgs {
    tables: Vec<String>,
    /// Don't compact small or unsorted files.
    #[arg(long)]
    no_compact: bool,
    /// Don't drop partitions older than the table's retention.
    #[arg(long)]
    no_retention: bool,
    /// Don't expire old snapshots (nor delete the files only they use).
    #[arg(long)]
    no_expire: bool,
    /// Don't refresh the tables' rollups.
    #[arg(long)]
    no_rollups: bool,
    /// Don't build a last-value index for tables without one. That reads the series and time of every row.
    #[arg(long)]
    no_index: bool,
    /// Stop refreshing rollups after reading about this many values (rows × columns); the next run goes on.
    #[arg(long, value_name = "N")]
    max_refresh_values: Option<u64>,
    /// Stop refreshing rollups after about this time, such as 5m, once the step on its way is done; the next run goes
    /// on.
    #[arg(long, value_name = "TIME", value_parser = timelake::parse_duration)]
    max_refresh_time: Option<std::time::Duration>,
}

impl MaintainArgs {
    fn options(&self) -> MaintainOptions {
        let steps = MaintainSteps {
            compact: !self.no_compact,
            retention: !self.no_retention,
            rollups: !self.no_rollups,
            expire: !self.no_expire,
            index: !self.no_index,
        };
        MaintainOptions { max_values: self.max_refresh_values, max_refresh_time: self.max_refresh_time, ..steps.into() }
    }
}

#[derive(clap::Args)]
#[expect(clippy::doc_markdown, reason = "doc comments are clap help text, shown verbatim")]
struct SqlArgs {
    query: Option<String>,
    #[arg(long, value_enum, default_value_t = Format::Table)]
    format: Format,
    /// Default namespace for unqualified table names.
    #[arg(long, default_value = "default")]
    namespace: String,
    /// Session setting, e.g. --set timelake.read_dedup=false or
    /// --set datafusion.execution.target_partitions=32.
    #[arg(long = "set", value_parser = parse_kv)]
    settings: Vec<(String, String)>,
    /// After each statement, print to stderr what it read: files and row groups read and pruned, cache hits, and
    /// requests by kind. As a JSON object with --format json.
    #[arg(long)]
    stats: bool,
    /// Benchmark mode: run 1 + N times, print {"times": [...], "rows": n} as JSON.
    #[arg(long, hide = true)]
    bench_runs: Option<usize>,
    /// Benchmark mode: s3proxy admin address for request/byte counts.
    #[arg(long, hide = true)]
    proxy_admin: Option<String>,
}

#[derive(Clone, Copy, ValueEnum)]
enum Format {
    Table,
    Csv,
    Json,
    None,
}

fn parse_kv(s: &str) -> Result<(String, String), String> {
    s.split_once('=')
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .ok_or_else(|| format!("expected key=value, got {s:?}"))
}

#[tokio::main]
async fn main() -> ExitCode {
    let result = Box::pin(run(Cli::parse())).await;
    // Version hints are updated in the background: let them land before exiting.
    timelake::flush().await;
    // No `exit`, which ends the tasks of a failed query before they have deleted its temporary files.
    let Err(e) = result else { return ExitCode::SUCCESS };
    eprintln!("Error: {}", report(&e));
    ExitCode::FAILURE
}

/// An error and its causes, joined by ": ", leaving out a cause the message before it ends with: DataFusion's errors
/// repeat their source in their own message.
fn report(e: &anyhow::Error) -> String {
    let mut out = String::new();
    let mut previous = String::new();
    for cause in e.chain() {
        let text = cause.to_string();
        if !previous.ends_with(&text) {
            if !out.is_empty() {
                out.push_str(": ");
            }
            out.push_str(&text);
        }
        previous = text;
    }
    out
}

async fn run(cli: Cli) -> Result<()> {
    let started = Instant::now();
    let lake = Lake::open(&cli.warehouse, cli.options.into_iter().collect())?;
    if let Some(warning) = lake.warning() {
        eprintln!("Warning: {warning}");
    }
    match cli.cmd {
        Cmd::Create { table, def } => create(&lake, &table, &def).await,
        Cmd::Append { table, files, load } => {
            let table = Destination::Table(Box::new(lake.table(&table).await?));
            Box::pin(load::load_files(table, &files, &load)).await
        }
        Cmd::Import { table, files, def, load } => import(&lake, &table, &files, &def, &load).await,
        Cmd::Load { table, files, history } => {
            Box::pin(load::load_history(lake.table(&table).await?, &files, &history)).await
        }
        Cmd::Loads { table, discard, discard_idle, json } => {
            load::loads(&lake.table(&table).await?, &discard, discard_idle, json).await
        }
        Cmd::Sql(args) => sql(lake, args, started).await,
        Cmd::Latest { table, format } => {
            let result = Session::new(lake).latest_with_stats(&table).await?;
            print_batches(result.schema, &result.batches, format)
        }
        Cmd::Maintain(args) => {
            let options = args.options();
            maintain(&lake, args.tables, options).await
        }
        Cmd::Upgrade { tables, dry_run, no_compact, keep_snapshots } => {
            let opts = UpgradeOptions { dry_run, compact: !no_compact, keep_snapshots };
            upgrade(&lake, tables, &opts).await
        }
        Cmd::Alter { table, set, unset } => {
            let changes: Vec<(&str, Option<&str>)> = set
                .iter()
                .map(|(k, v)| (k.as_str(), Some(v.as_str())))
                .chain(unset.iter().map(|k| (k.as_str(), None)))
                .collect();
            anyhow::ensure!(!changes.is_empty(), "nothing to change: pass --set name=value or --unset name");
            let t = lake.table(&table).await?.set_properties(&changes).await?;
            println!("{table}: settings changed → v{}", t.version());
            Ok(())
        }
        Cmd::Settings { table, json } => {
            let table = match table {
                Some(name) => Some(lake.table(&name).await?),
                None => None,
            };
            settings::print(table.as_ref(), json);
            Ok(())
        }
        Cmd::Rollback { table, snapshot } => {
            let t = lake.table(&table).await?.rollback(snapshot).await?;
            println!("{table}: snapshot {snapshot} is current again → v{}", t.version());
            Ok(())
        }
        Cmd::Info { table, json } => {
            let info = lake.table(&table).await?.info().await?;
            if json {
                println!("{}", serde_json::to_string(&info)?);
            } else {
                print!("{}", info::Text(&info));
            }
            Ok(())
        }
        Cmd::Ls { json } => ls(&lake, json).await,
        Cmd::Duckdb { table } => duckdb(&lake, &table).await,
        Cmd::Index => {
            let names = lake.write_tables_index().await?;
            println!("indexed {} tables: {}", names.len(), names.join(", "));
            Ok(())
        }
        Cmd::Drop { table, keep_files: true } => {
            match lake.drop_table_keeping_files(&table).await {
                Ok(()) => println!("dropped {table}, and left its files"),
                Err(timelake::Error::NotFound(_)) => println!("there is no table {table}"),
                Err(e) => return Err(e.into()),
            }
            Ok(())
        }
        Cmd::Drop { table, keep_files: false } => {
            if lake.drop_table(&table).await? {
                println!("dropped {table}");
            } else {
                println!("there is no table {table}, and no files of one");
            }
            Ok(())
        }
    }
}

async fn create(lake: &Lake, table: &str, def: &TableDef) -> Result<()> {
    let columns = def.columns(None).await?;
    let t = lake.create_table(table, &columns.schema, def.options()).await?;
    println!("created {} at {}", t.name(), t.location());
    Ok(())
}

async fn import(lake: &Lake, name: &str, files: &[String], def: &TableDef, load: &LoadArgs) -> Result<()> {
    let destination = match lake.table(name).await {
        Ok(table) => Destination::Table(Box::new(table)),
        Err(timelake::Error::NotFound(_)) => {
            let columns = def.columns(files.first().map(String::as_str)).await?;
            Destination::New { lake, name, columns, options: def.options() }
        }
        Err(e) => return Err(e.into()),
    };
    Box::pin(load::load_files(destination, files, load)).await
}

async fn sql(lake: Lake, args: SqlArgs, started: Instant) -> Result<()> {
    let sql = if let Some(q) = args.query {
        q
    } else {
        let mut s = String::new();
        std::io::stdin().read_to_string(&mut s)?;
        s
    };
    let mut config = Session::config().with_default_catalog_and_schema("timelake", &args.namespace);
    for (k, v) in &args.settings {
        config.options_mut().set(&timelake::session_key(k), v)?;
    }
    let session = Session::with_config(lake, config);
    if let Some(runs) = args.bench_runs {
        return bench::run(&session, &sql, runs, started.elapsed().as_secs_f64(), args.proxy_admin.as_deref()).await;
    }
    for statement in session.parse(&sql)? {
        let result = session.execute_with_stats(statement).await?;
        print_batches(result.schema, &result.batches, args.format)?;
        if args.stats {
            match args.format {
                Format::Json => eprintln!("{}", serde_json::to_string(&result.stats)?),
                _ => eprintln!("{}", result.stats),
            }
        }
    }
    Ok(())
}

/// Each table with the name to print: as the user wrote it, or qualified when listing them all.
async fn targets(lake: &Lake, tables: Vec<String>) -> Result<Vec<(TableName, String)>> {
    if tables.is_empty() {
        return Ok(lake.all_tables().await?.into_iter().map(|name| (name.clone(), name.to_string())).collect());
    }
    Ok(tables.into_iter().map(|t| Ok((t.parse()?, t))).collect::<timelake::Result<_>>()?)
}

async fn upgrade(lake: &Lake, tables: Vec<String>, opts: &UpgradeOptions) -> Result<()> {
    for (name, label) in targets(lake, tables).await? {
        let (t, r) = lake.table(name).await?.upgrade(opts).await?;
        if r.steps.is_empty() {
            println!("{label}: already current (v{})", t.version());
            continue;
        }
        let verb = if opts.dry_run { "would" } else { "did" };
        println!("{label}: {verb}:");
        for step in &r.steps {
            println!("  - {step}");
        }
        if !opts.dry_run {
            let undo = r.snapshot_before.map_or_else(String::new, |s| format!("; undo: timelake rollback {label} {s}"));
            println!("  v{} → v{}{undo}", r.version_before, t.version());
        }
    }
    Ok(())
}

/// The partitions that count as dropped although they are there, and the files that compaction left alone, the first
/// [`LISTED_FILES`] of them.
fn list(r: &MaintainReport) {
    for partition in &r.partitions_taken_for_dropped {
        println!(
            "  took partition {partition} for dropped: rollups can have rows of it that the table hasn't. Their buckets \
             stay as they are"
        );
    }
    if !r.partitions_taken_for_dropped.is_empty() {
        println!(
            "  if the table has all rows of that time again, or if they were deleted: drop the rollup, and create it again"
        );
    }
    for file in r.files_unmatched.iter().take(LISTED_FILES) {
        println!("  left {file}");
    }
    for unfinished in &r.rollups_unfinished {
        println!("  rollup {} isn't finished: {}", unfinished.rollup, unfinished.reason);
    }
}

async fn maintain(lake: &Lake, tables: Vec<String>, opts: MaintainOptions) -> Result<()> {
    let mut failed = 0;
    for (name, label) in targets(lake, tables).await? {
        match lake.table(name).await?.maintain(opts.clone()).await {
            Ok((t, r)) => {
                println!("{label}: {} → v{}", maintained(&r), t.version());
                list(&r);
            }
            // The rest of the run is done, and the other tables don't depend on it.
            Err(Error::RollupNotRefreshed { message, report, .. }) => {
                println!("{label}: {}", maintained(&report));
                list(&report);
                eprintln!("{label}: {message}");
                failed += 1;
            }
            Err(e) => return Err(e.into()),
        }
    }
    if failed > 0 {
        bail!("{failed} tables have rollups that were not refreshed");
    }
    Ok(())
}

/// How many of the files that compaction left alone are printed.
const LISTED_FILES: usize = 20;

/// What a maintenance run did, in one line.
fn maintained(r: &MaintainReport) -> String {
    let waiting = match r.objects_waiting {
        0 => String::new(),
        n => format!(" ({n} more once no running query can need them)"),
    };
    let kept = match r.objects_kept {
        0 => String::new(),
        n => format!(", kept {n} due for deletion but still in use"),
    };
    let outside = match r.objects_outside {
        0 => String::new(),
        n => format!(", left {n} no longer used in another store"),
    };
    let lost = match r.batch_id_files_lost {
        0 => String::new(),
        n => format!(
            ", put empty files in place of {n} with batch ids that another program had deleted (a batch that was in \
             them is written twice if it is sent again)"
        ),
    };
    let repaired = if r.times_put_in_order {
        ", put the table's times in order, which other engines had refused since they went back"
    } else {
        ""
    };
    let more = if r.more_to_compact { "; more to compact, run again" } else { "" };
    let unmatched = match r.files_unmatched.len() {
        0 => String::new(),
        n => format!("; left {n} files whose columns can't be matched with the table's"),
    };
    let skipped = match r.rollup_rows_skipped {
        0 => String::new(),
        n => format!(", up to {n} rows not in them: dropped, or the rest of their bucket was"),
    };
    let by_series = match r.rollup_rows_by_series {
        0 => String::new(),
        n => format!(", {n} of them only for the series that changed"),
    };
    let rows_lost = match r.rows_lost {
        0 => String::new(),
        n => format!(", {n} rows computed for nothing: another process finished first"),
    };
    let refresh_more = if r.more_to_refresh { "; more to refresh, run again" } else { "" };
    let index = if r.index_built {
        format!(", built the last-value index ({:.1} MB read)", info::megabytes(r.index_bytes_read))
    } else {
        String::new()
    };
    format!(
        "compacted {} partitions ({} → {} files, {} rows, {} duplicates removed, {:.1} MB read{more}{unmatched}), \
         dropped {} partitions ({} files, {} rows), refreshed {} rollups ({} rows{by_series}{skipped}{rows_lost}{refresh_more}){index}, expired {} snapshots, deleted {} \
         objects{waiting}{kept}{outside}{lost}{repaired} in {:.2}s",
        r.partitions_compacted,
        r.files_rewritten,
        r.files_written,
        r.rows_rewritten,
        r.duplicates_removed,
        info::megabytes(r.bytes_rewritten),
        r.partitions_dropped,
        r.files_dropped,
        r.rows_dropped,
        r.rollups_refreshed,
        r.rollup_rows,
        r.snapshots_expired,
        r.objects_deleted,
        r.duration.as_secs_f64(),
    )
}

async fn ls(lake: &Lake, json: bool) -> Result<()> {
    let names: Vec<String> = lake.all_tables().await?.iter().map(ToString::to_string).collect();
    if json {
        println!("{}", serde_json::to_string(&names)?);
    } else {
        for name in names {
            println!("{name}");
        }
    }
    Ok(())
}

async fn duckdb(lake: &Lake, table: &str) -> Result<()> {
    let t = lake.table(table).await?;
    println!("INSTALL iceberg; LOAD iceberg;");
    if t.location().starts_with("s3://") {
        println!(
            "-- CREATE SECRET (TYPE s3, KEY_ID '…', SECRET '…', REGION '…' [, ENDPOINT '…', URL_STYLE 'path', USE_SSL false]);"
        );
    }
    println!("SELECT * FROM iceberg_scan('{}');", t.location());
    println!("-- only v{}, without the requests that look up the newest version for every query:", t.version());
    println!("SELECT * FROM iceberg_scan('{}/metadata/v{}.metadata.json');", t.location(), t.version());
    // An index that queries don't read can have another column's values, or lack series.
    let index = t.last_value_index().filter(|_| t.contract().index_counts());
    // Another program can have deleted it.
    if let Some(lvi) = index
        && lake.storage().exists(&lvi).await?
    {
        println!("-- newest row per series (Timelake last-value index for v{}):", t.version());
        println!("SELECT * FROM read_parquet('{lvi}');");
    }
    Ok(())
}

/// Prints a result. A result without rows keeps its columns (a header, an empty table); a statement without columns
/// (`SET`) prints nothing.
fn print_batches(schema: SchemaRef, batches: &[RecordBatch], format: Format) -> Result<()> {
    let mut out = std::io::stdout().lock();
    if schema.fields().is_empty() && !matches!(format, Format::None) {
        return Ok(());
    }
    match format {
        Format::Table => {
            let table = timelake::arrow::util::pretty::pretty_format_batches_with_schema(schema, batches)?;
            writeln!(out, "{table}")?;
        }
        Format::Csv => {
            let mut w = timelake::arrow::csv::Writer::new(out);
            if batches.is_empty() {
                w.write(&RecordBatch::new_empty(schema))?;
            }
            for b in batches {
                w.write(b)?;
            }
        }
        Format::Json => {
            let mut w = timelake::arrow::json::WriterBuilder::new()
                .with_explicit_nulls(true)
                .build::<_, timelake::arrow::json::writer::LineDelimited>(out);
            for b in batches {
                w.write(b)?;
            }
            w.finish()?;
        }
        Format::None => {
            writeln!(out, "{} rows", batches.iter().map(RecordBatch::num_rows).sum::<usize>())?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The maintenance line counts dropped files and says when compaction left work for a next run.
    #[test]
    fn maintenance_lines_say_what_each_step_did() {
        let r = MaintainReport {
            files_dropped: 3,
            rows_dropped: 40,
            bytes_rewritten: 2_500_000,
            more_to_compact: true,
            objects_deleted: 7,
            objects_waiting: 5,
            objects_kept: 2,
            objects_outside: 1,
            ..Default::default()
        };
        let line = maintained(&r);
        assert!(line.contains("2.5 MB read; more to compact, run again)"), "{line}");
        assert!(line.contains("dropped 0 partitions (3 files, 40 rows)"), "{line}");
        let deleted = "deleted 7 objects (5 more once no running query can need them), kept 2 due for deletion but";
        assert!(line.contains(deleted), "{line}");
        assert!(line.contains("still in use, left 1 no longer used in another store in "), "{line}");
        let line = maintained(&MaintainReport { files_unmatched: vec!["a".into(), "b".into()], ..Default::default() });
        assert!(line.contains("0.0 MB read; left 2 files whose columns can't be matched"), "{line}");
        let line = maintained(&MaintainReport { times_put_in_order: true, ..Default::default() });
        assert!(line.contains(", put the table's times in order, which other engines had refused"), "{line}");
        let line = maintained(&MaintainReport { batch_id_files_lost: 1, ..Default::default() });
        let lost =
            "empty files in place of 1 with batch ids that another program had deleted (a batch that was in them is";
        assert!(line.contains(lost), "{line}");
    }

    /// A cause the message before it ends with is left out; one that only appears inside it is kept.
    #[test]
    fn report_leaves_out_repeated_causes() {
        let repeated = anyhow::anyhow!("No field named nope").context("Schema error: No field named nope");
        assert_eq!(report(&repeated), "Schema error: No field named nope");
        let inside = anyhow::anyhow!("iot.r").context("loading iot.r failed");
        assert_eq!(report(&inside), "loading iot.r failed: iot.r");
    }
}
