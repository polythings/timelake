//! Loading Parquet and CSV files: table definitions from flags or files, and appends in commits.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use futures::TryStreamExt;
use timelake::arrow::array::{Array, ArrayRef, RecordBatch, StringArray};
use timelake::arrow::compute::concat_batches;
use timelake::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use timelake::datafusion::prelude::SessionContext;
use timelake::{AppendOptions, AppendResult, Chunk, Contract, Lake, Table, TableOptions};

use crate::files::{self, Input};
use crate::info::megabytes;
use crate::parse_kv;
use crate::text::{self, Misfit};

/// How many rows of a CSV file its columns' types are guessed from.
const ROWS_TO_GUESS_FROM: usize = 1_000;

/// In the summary of a commit with a `--batch-id`: which rows of the load it has.
const LOAD_PART: &str = "timelake.load-part";

/// How to create a table.
#[derive(clap::Args)]
pub(crate) struct TableDef {
    /// Take the schema from this Parquet or CSV file.
    #[arg(long)]
    from: Option<String>,
    /// Schema as "name:type,…": Iceberg types (int, long, double, string, boolean, date, timestamptz, decimal(10,2), …),
    /// also as bigint, text, bool.
    #[arg(long)]
    schema: Option<String>,
    /// The time column (makes this a time-series table).
    #[arg(long)]
    time_column: Option<String>,
    /// Columns identifying a series, comma-separated.
    #[arg(long, value_delimiter = ',')]
    series_key: Vec<String>,
    /// Time partition size: hour, day or month (default day).
    #[arg(long)]
    chunk: Option<Chunk>,
    /// Drop data older than this, e.g. 90d.
    #[arg(long, value_parser = timelake::parse_duration)]
    retention: Option<Duration>,
    /// Disable dedup of identical (series, time) rows during compaction.
    #[arg(long)]
    no_dedup: bool,
    /// Leave out the insertion-time column of a time-series table.
    #[arg(long)]
    no_ingest_time: bool,
    /// Extra table property k=v.
    #[arg(long = "prop", value_parser = parse_kv)]
    props: Vec<(String, String)>,
}

impl TableDef {
    pub(crate) fn options(&self) -> TableOptions {
        TableOptions {
            time_column: self.time_column.clone(),
            series_key: self.series_key.clone(),
            chunk: self.chunk,
            dedup: self.no_dedup.then_some(false),
            ingest_time: self.no_ingest_time.then_some(false),
            retention: self.retention,
            properties: self.props.iter().cloned().collect(),
        }
    }

    /// The columns from `--schema`, else those of the files at `--from` or `fallback`.
    pub(crate) async fn columns(&self, fallback: Option<&str>) -> Result<Columns> {
        if let Some(s) = &self.schema {
            return Ok(Columns { schema: timelake::parse_schema(s)?, guessed: false });
        }
        let path = self.from.as_deref().or(fallback).context("pass --from <file> or --schema")?;
        let ctx = files::session();
        let files = files::find(&ctx, path).await?;
        if !files.iter().any(Input::is_csv) {
            return Ok(Columns { schema: files::parquet_schema(&ctx, &files).await?, guessed: false });
        }
        for file in &files {
            if let Some(schema) = guess(&ctx, file, &self.series_key).await? {
                return Ok(Columns { schema, guessed: true });
            }
        }
        bail!("{path}: no rows to guess the types of the columns from; give them with --schema")
    }
}

/// The columns of a new table.
#[derive(Debug)]
pub(crate) struct Columns {
    pub(crate) schema: SchemaRef,
    /// The types are only what the first rows of a CSV file look like.
    guessed: bool,
}

/// What the first rows of a CSV file look like, or None if it has no rows. Numbers that wouldn't keep all of their digits
/// are text: they are ids. The columns of the series key are ids too, so only whole numbers aren't text there: `12E4` and
/// `2026-01-05` name a series, and are no number and no date.
async fn guess(ctx: &SessionContext, file: &Input, series_key: &[String]) -> Result<Option<SchemaRef>> {
    let Some(rows) = first_rows(ctx, file, ROWS_TO_GUESS_FROM).await? else { return Ok(None) };
    let schema = file.guess(ctx, ROWS_TO_GUESS_FROM).await?;
    let mut fields = vec![];
    for (field, column) in schema.fields().iter().zip(rows.columns()) {
        let (values, to) = (text::strings(column)?, field.data_type());
        if values.null_count() == values.len() {
            let name = field.name();
            bail!(
                "{}: column {name:?} is empty in the first {} rows; give its type with --schema",
                file.name,
                values.len()
            );
        }
        let is_other_id = series_key.contains(field.name()) && *to != DataType::Int64;
        let is_text = is_other_id || to.is_numeric() && !is_kept(&values, to)?;
        fields.push(if is_text { Field::new(field.name(), DataType::Utf8, true) } else { field.as_ref().clone() });
    }
    Ok(Some(Arc::new(Schema::new(fields))))
}

async fn first_rows(ctx: &SessionContext, file: &Input, n: usize) -> Result<Option<RecordBatch>> {
    let mut stream = file.read(ctx).await?;
    let (mut batches, mut rows) = (vec![], 0);
    while rows < n {
        let Some(batch) = stream.try_next().await.with_context(|| file.name.clone())? else { break };
        rows += batch.num_rows();
        batches.push(batch);
    }
    let all = batches.first().map(|b| concat_batches(b.schema_ref(), &batches)).transpose()?;
    Ok(all.filter(|_| rows > 0).map(|all| all.slice(0, rows.min(n))))
}

/// The first row whose value `is_so`.
fn first(values: &StringArray, is_so: impl Fn(&str) -> bool) -> Option<usize> {
    values.iter().position(|value| value.is_some_and(&is_so))
}

/// Whether each value stays what it is as type `to`.
fn is_kept(values: &StringArray, to: &DataType) -> Result<bool> {
    Ok(first(values, |value| !text::is_plain(value, to)).is_none() && text::parse(values, to)?.is_ok())
}

/// How to append.
#[derive(clap::Args)]
pub(crate) struct LoadArgs {
    /// Rows per commit (0 = one commit per input file).
    #[arg(long, default_value_t = 10_000_000)]
    rows_per_commit: usize,
    /// Skip inline auto-maintenance.
    #[arg(long)]
    no_maintain: bool,
    /// Idempotency key (suffixed with the commit number).
    #[arg(long)]
    batch_id: Option<String>,
}

/// Where the rows go.
pub(crate) enum Destination<'a> {
    Table(Box<Table>),
    /// A table that is created with the first commit, so that a file that can't be read leaves nothing behind.
    New {
        lake: &'a Lake,
        name: &'a str,
        columns: Columns,
        options: TableOptions,
    },
}

impl Destination<'_> {
    /// The table's columns and contract.
    fn shape(&self) -> Result<(SchemaRef, Contract)> {
        Ok(match self {
            Self::Table(table) => (table.schema(), table.contract().clone()),
            Self::New { lake, name, columns, options } => lake.new_table(*name, &columns.schema, options)?,
        })
    }

    /// Whether the types of the columns are only guessed.
    fn is_guessed(&self) -> bool {
        matches!(self, Self::New { columns, .. } if columns.guessed)
    }
}

/// Appends files to a table, printing a line per commit and a summary.
pub(crate) async fn load_files(destination: Destination<'_>, paths: &[String], args: &LoadArgs) -> Result<()> {
    if paths.is_empty() {
        bail!("no input files");
    }
    let ctx = files::session();
    let mut inputs = vec![];
    for path in paths {
        inputs.push(files::find(&ctx, path).await?);
    }
    let mut loader = Loader::new(destination, args)?;
    for files in &inputs {
        for file in files {
            loader.load(&ctx, file).await?;
        }
        if args.rows_per_commit == 0 {
            loader.flush().await?;
        }
    }
    loader.finish().await
}

/// Appends the rows of files to a table, in their order, one commit per `--rows-per-commit` rows (or per path).
struct Loader<'a> {
    destination: Destination<'a>,
    schema: SchemaRef,
    contract: Contract,
    is_guessed: bool,
    args: &'a LoadArgs,
    started: Instant,
    pending: Vec<RecordBatch>,
    pending_rows: usize,
    /// The rows of the load in earlier commits.
    earlier_rows: usize,
    /// How many files the rows so far are from, their size, and the last one's name.
    read: (usize, u64, String),
    /// Columns with a number that begins with a zero: it is said once.
    without_zeros: HashSet<String>,
    /// Appends attempted so far; numbers the batch ids.
    appends: usize,
    commits: usize,
    duplicates: usize,
    rows: usize,
}

impl<'a> Loader<'a> {
    fn new(destination: Destination<'a>, args: &'a LoadArgs) -> Result<Self> {
        let (schema, contract) = destination.shape()?;
        Ok(Self {
            is_guessed: destination.is_guessed(),
            destination,
            schema,
            contract,
            args,
            started: Instant::now(),
            pending: vec![],
            pending_rows: 0,
            earlier_rows: 0,
            read: (0, 0, String::new()),
            without_zeros: HashSet::new(),
            appends: 0,
            commits: 0,
            duplicates: 0,
            rows: 0,
        })
    }

    async fn load(&mut self, ctx: &SessionContext, file: &Input) -> Result<()> {
        let (files, bytes, _) = self.read;
        self.read = (files + 1, bytes + file.bytes, file.file_name().to_owned());
        let mut stream = file.read(ctx).await?;
        let mut rows = 0;
        while let Some(batch) = stream.try_next().await.with_context(|| file.name.clone())? {
            let batch = if file.is_csv() { self.parse(file, rows, &batch)? } else { batch };
            let batch = self.fit(&batch).with_context(|| file.name.clone())?;
            rows += batch.num_rows();
            self.push(batch).await?;
        }
        Ok(())
    }

    /// The text of a CSV file as the types of the table's columns. `rows` of the file came before.
    fn parse(&mut self, file: &Input, rows: usize, batch: &RecordBatch) -> Result<RecordBatch> {
        let mut columns: Vec<(String, ArrayRef, bool)> = vec![];
        for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
            let name = field.name();
            let Some((_, to)) = self.schema.column_with_name(name) else {
                bail!("{}: column {name:?} is not in the table schema", file.name);
            };
            let values = text::strings(column)?;
            let misfit = |row: usize, why: &str| {
                anyhow!("{}, row {}: column {name:?}: {:?} {why}", file.name, rows + row + 1, values.value(row))
            };
            if self.is_guessed
                && let Some(row) = first(&values, |value| !text::is_plain(value, to.data_type()))
            {
                return Err(misfit(row, &self.unlike_guess(to.data_type())));
            }
            let parsed = text::parse(&values, to.data_type())?.map_err(|Misfit(row)| {
                let changed =
                    || format!("can't be stored as {}, the table's type, without changing it", to.data_type());
                misfit(row, &if self.is_guessed { self.unlike_guess(to.data_type()) } else { changed() })
            })?;
            if to.data_type().is_numeric()
                && let Some(row) = first(&values, text::begins_with_zero)
            {
                if self.contract.series_key.contains(name) {
                    return Err(misfit(
                        row,
                        "would lose its zeros, since the table has this part of the series key as a number",
                    ));
                }
                if self.without_zeros.insert(name.clone()) {
                    eprintln!("  {}", misfit(row, "is stored without its zeros, since the table's column is a number"));
                }
            }
            columns.push((name.clone(), parsed, true));
        }
        Ok(RecordBatch::try_from_iter_with_nullable(columns)?)
    }

    /// Why a value doesn't fit a column whose type was guessed, and what to do.
    fn unlike_guess(&self, ty: &DataType) -> String {
        let table = if self.commits > 0 { " and into a new table, since this one has the rows before it" } else { "" };
        format!(
            "isn't {ty}, which the first {ROWS_TO_GUESS_FROM} rows look like; load again with the types in --schema{table}"
        )
    }

    /// `batch` with the table's columns. The append adds the insertion time where it is missing.
    fn fit(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let given = batch.schema();
        let is_ingest_time = |name: &str| self.contract.ingest_time_column.as_deref() == Some(name);
        let fields = self.schema.fields().iter().filter_map(|field| match field.name() {
            name if !is_ingest_time(name) => Some(field.clone()),
            name => given.column_with_name(name).map(|_| Arc::new(field.as_ref().clone().with_nullable(true))),
        });
        Ok(timelake::align_batch(batch, &Arc::new(Schema::new(fields.collect::<Vec<_>>())))?)
    }

    /// Adds rows, and appends them whenever they are enough for a commit. Each one ends at a multiple of
    /// `--rows-per-commit`, however the rows come, so that a load that is started again makes the same commits.
    async fn push(&mut self, mut batch: RecordBatch) -> Result<()> {
        let limit = self.args.rows_per_commit;
        while limit > 0 && self.pending_rows + batch.num_rows() >= limit {
            let n = limit - self.pending_rows;
            self.add(batch.slice(0, n));
            batch = batch.slice(n, batch.num_rows() - n);
            self.flush().await?;
        }
        self.add(batch);
        Ok(())
    }

    fn add(&mut self, batch: RecordBatch) {
        self.pending_rows += batch.num_rows();
        self.pending.push(batch);
    }

    /// The table, which is created if it is a new one.
    async fn table(&mut self) -> Result<Table> {
        let table = match &self.destination {
            Destination::Table(table) => return Ok(table.as_ref().clone()),
            Destination::New { lake, name, columns, options } => {
                lake.create_table(*name, &columns.schema, options.clone()).await?
            }
        };
        eprintln!("created {}", table.name());
        self.destination = Destination::Table(Box::new(table.clone()));
        Ok(table)
    }

    /// Appends the pending batches as one commit, if there are any.
    async fn flush(&mut self) -> Result<()> {
        if self.pending_rows == 0 {
            return Ok(());
        }
        let table = self.table().await?;
        let id = self.args.batch_id.as_ref().map(|b| format!("{b}-{}", self.appends));
        let part = self.part();
        let opts = AppendOptions {
            batch_id: id.clone(),
            maintain: self.args.no_maintain.then_some(false),
            properties: id.iter().map(|_| (LOAD_PART.to_owned(), part.clone())).collect(),
        };
        let batches = std::mem::take(&mut self.pending);
        let (table, r) = table.append(&batches, opts).await?;
        if let Some(id) = id.filter(|_| r.commit.duplicate) {
            check_part(&table, &id, &part)?;
        }
        self.report(&r);
        self.destination = Destination::Table(Box::new(table));
        self.appends += 1;
        self.earlier_rows += self.pending_rows;
        self.pending_rows = 0;
        if r.commit.duplicate {
            self.duplicates += 1;
        } else {
            self.commits += 1;
            self.rows += r.rows;
        }
        Ok(())
    }

    /// Which rows of the load are pending, and what they are from: the same for two loads of the same files with the same
    /// rows per commit.
    fn part(&self) -> String {
        let (first, last) = (self.earlier_rows + 1, self.earlier_rows + self.pending_rows);
        let (files, bytes, name) = &self.read;
        format!("rows {first}-{last} of {files} files with {bytes} bytes, up to {name}")
    }

    async fn finish(mut self) -> Result<()> {
        self.flush().await?;
        let table = self.table().await?;
        self.summary(&table);
        Ok(())
    }

    fn report(&self, r: &AppendResult) {
        let maintenance = match &r.maintenance {
            Some(Ok(m)) => format!(", compacted {} partitions", m.partitions_compacted),
            Some(Err(e)) => format!(", maintenance failed (the append is committed): {e}"),
            None => String::new(),
        };
        let duplicate = if r.commit.duplicate { " (duplicate batch, skipped)" } else { "" };
        eprintln!(
            "  commit {}: {} rows, {} files, {:.1} MB, commit {:.0} ms{maintenance}{duplicate} [{:.1}s]",
            self.appends,
            r.rows,
            r.files,
            megabytes(r.bytes),
            r.commit.duration.as_secs_f64() * 1000.0,
            self.started.elapsed().as_secs_f64()
        );
    }

    fn summary(&self, table: &Table) {
        let secs = self.started.elapsed().as_secs_f64();
        let skipped = match self.duplicates {
            0 => String::new(),
            1 => ", skipped 1 duplicate batch".to_owned(),
            n => format!(", skipped {n} duplicate batches"),
        };
        println!(
            "{}: appended {} rows in {} commits{skipped}, {secs:.2}s ({:.0} rows/s) → v{}",
            table.name(),
            self.rows,
            self.commits,
            self.rows as f64 / secs,
            table.version()
        );
    }
}

/// Errs if the commit with batch `id` has other rows than this `part` of the load, which would then be lost.
fn check_part(table: &Table, id: &str, part: &str) -> Result<()> {
    let metadata = table.metadata();
    let mut history = std::iter::successors(metadata.current_snapshot(), |snapshot| {
        metadata.snapshot_by_id(snapshot.parent_snapshot_id()?)
    });
    let there = history.find_map(|snapshot| {
        let summary = &snapshot.summary().additional_properties;
        (summary.get(timelake::summary::BATCH_ID).map(String::as_str) == Some(id)).then(|| summary.get(LOAD_PART))
    });
    let there = there.flatten();
    if there.is_some_and(|there| there == part) {
        return Ok(());
    }
    let there = there.map_or("doesn't say which rows it has", String::as_str);
    let way_out = if table.contract().dedup {
        "load again under a new --batch-id"
    } else {
        "load into a new table, since this one has dedup off and would keep both"
    };
    bail!(
        "batch {id:?} is in the table with other rows, so skipping it would lose some ({there}; now {part}): {way_out}"
    )
}
