//! Loading Parquet and CSV files: table definitions from flags or files, and appends in commits.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use futures::{StreamExt, TryStreamExt};
use timelake::arrow::array::{Array, ArrayRef, RecordBatch, StringArray};
use timelake::arrow::compute::concat_batches;
use timelake::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use timelake::datafusion::prelude::SessionContext;
use timelake::text::{Misfit, is_read_as, parse};
use timelake::{
    AppendOptions, AppendResult, BatchId, Chunk, Contract, Error, INDEX_DELETED, Lake, MaintainReport, OnConflict,
    Table, TableOptions, format_duration,
};

use crate::ahead::{Ahead, Limits};
use crate::files::{self, Input};
use crate::info::megabytes;
use crate::parse_kv;
use crate::text;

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
    Ok(first(values, |value| !text::is_plain(value, to)).is_none() && parse(values, to)?.is_ok())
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

/// How to load history.
#[derive(clap::Args)]
pub(crate) struct HistoryArgs {
    /// The load's id. A load that was cut short goes on under its id, and one that is done isn't done again. Default: made
    /// from the names, sizes, and times of the files, --on-conflict, and --rows-per-part.
    #[arg(long)]
    id: Option<String>,
    /// Which row counts if the table has one with the same series and time: the `existing` one, or the `loaded` one, for
    /// corrections.
    #[arg(long, default_value_t)]
    on_conflict: OnConflict,
    /// Rows that are sorted and written at once: more need more memory, and fewer leave more to merge at the end.
    #[arg(long, default_value_t = 10_000_000, value_parser = clap::value_parser!(u64).range(1..))]
    rows_per_part: u64,
    /// Only write the rows: `timelake load <table> --id <id>` publishes them. So several processes can load different files
    /// under one id.
    #[arg(long, requires = "id")]
    no_publish: bool,
}

/// Loads history from files into a table: readers see nothing of it until all is there, and then everything at once.
/// Without files, publishes what the load has.
pub(crate) async fn load_history(table: Table, paths: &[String], args: &HistoryArgs) -> Result<()> {
    let ctx = files::session();
    let mut inputs = vec![];
    for path in paths {
        inputs.extend(files::find(&ctx, path).await?);
    }
    let id = match &args.id {
        Some(id) => id.clone(),
        None if paths.is_empty() => bail!("no input files, and no --id of a load to publish"),
        None => id_of(&inputs, args),
    };
    let load = table.load(&id).await?.on_conflict(args.on_conflict);
    if !load.is_published() {
        if paths.is_empty() && load.parts().await?.is_empty() {
            bail!("there is no load {id:?} into {}", table.name());
        }
        eprintln!("load {id}");
        let append =
            LoadArgs { rows_per_commit: usize::try_from(args.rows_per_part)?, no_maintain: true, batch_id: None };
        let mut loader = Loader::new(Destination::Table(Box::new(table)), &append)?;
        loader.load = Some(load.clone());
        for file in &inputs {
            loader.load(&ctx, file).await?;
        }
        loader.flush().await?;
        if args.no_publish {
            println!("{} rows are ready: publish them with {}", loader.rows, publish(&load, args));
            return Ok(());
        }
        let others = load.parts().await?.difference(&loader.parts).count();
        if others > 0 && !paths.is_empty() {
            bail!(
                "load {id:?} also has parts of other files ({others}), or of these before they changed. To publish all: \
                 {}. To begin again: timelake loads {} --discard {id}",
                publish(&load, args),
                load.table().name()
            );
        }
    }
    let started = Instant::now();
    let (table, published) = load.publish().await?;
    if published.duplicate {
        println!(
            "{}: load {id} is in the table already; to load the same files again, give another --id",
            table.name()
        );
        return Ok(());
    }
    let left_out = match published.rows_left_out {
        0 => String::new(),
        n => format!(", left out {n} rows whose series and time are there already"),
    };
    println!(
        "{}: loaded {} rows in {} files, {:.1} MB{left_out}, published in {:.1}s, {} rollup rows → v{}",
        table.name(),
        published.rows,
        published.files,
        megabytes(published.bytes),
        started.elapsed().as_secs_f64(),
        published.rollups.rollup_rows,
        table.version()
    );
    Ok(())
}

/// The command that publishes `load`.
fn publish(load: &timelake::Load, args: &HistoryArgs) -> String {
    let on_conflict = match args.on_conflict {
        OnConflict::Existing => "",
        OnConflict::Loaded => " --on-conflict loaded",
    };
    format!("timelake load {} --id {}{on_conflict}", load.table().name(), load.id())
}

/// The id of a load of `files`: the same if it is started again, and another one if a file has changed.
fn id_of(files: &[Input], args: &HistoryArgs) -> String {
    let mut hash = blake3::Hasher::new();
    hash.update(format!("{} {}", args.on_conflict, args.rows_per_part).as_bytes());
    for file in files {
        hash.update(format!("\n{} {} {}", file.name, file.bytes, file.modified.timestamp_micros()).as_bytes());
    }
    format!("files-{}", &hash.finalize().to_hex()[..16])
}

/// Prints the loads into a table that aren't published, after it discarded those that it was told to.
pub(crate) async fn loads(table: &Table, discard: &[String], discard_idle: Option<Duration>, json: bool) -> Result<()> {
    let mut discarded = vec![];
    for id in discard {
        if !table.loads().await?.iter().any(|load| load.id == *id) {
            bail!("there is no load {id:?} into {}", table.name());
        }
        table.load(id).await?.discard().await?;
        discarded.push(id.clone());
    }
    if let Some(idle) = discard_idle {
        discarded.extend(table.discard_loads(idle).await?.into_iter().map(|load| load.id));
    }
    for id in discarded {
        eprintln!("discarded {id}");
    }
    let loads = table.loads().await?;
    if json {
        println!("{}", serde_json::to_string_pretty(&loads)?);
        return Ok(());
    }
    for load in &loads {
        println!(
            "{}: {} parts, {} rows, {:.1} MB, begun {}, last part {}{}",
            load.id,
            load.parts,
            load.rows,
            megabytes(load.bytes),
            load.begun_at.format("%Y-%m-%dT%H:%M:%SZ"),
            load.added_at.format("%Y-%m-%dT%H:%M:%SZ"),
            if load.publishing { ", publishing has begun: run it again to end it" } else { "" }
        );
    }
    if loads.is_empty() {
        println!("no open loads into {}", table.name());
    }
    Ok(())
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

/// Makes the table's types of the text of CSV files.
struct Converter {
    schema: SchemaRef,
    series_key: Vec<String>,
    /// The types of the columns are only guessed.
    is_guessed: bool,
}

/// A batch of a CSV file with the table's types.
struct Converted {
    batch: RecordBatch,
    /// The columns that lose the zeros at the start of a number, each with the message about the first one.
    without_zeros: Vec<(String, String)>,
}

impl Converter {
    /// `rows` of the `file` came before the `batch`.
    fn convert(&self, file: &str, rows: usize, batch: &RecordBatch) -> Result<Converted> {
        let mut columns: Vec<(String, ArrayRef, bool)> = vec![];
        let mut without_zeros = vec![];
        for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
            let name = field.name();
            let Some((_, to)) = self.schema.column_with_name(name) else {
                bail!("{file}: column {name:?} is not in the table schema");
            };
            let values = text::strings(column)?;
            let misfit = |row: usize, why: &str| {
                format!("{file}, row {}: column {name:?}: {:?} {why}", rows + row + 1, values.value(row))
            };
            if self.is_guessed
                && let Some(row) = first(&values, |value| !text::is_plain(value, to.data_type()))
            {
                bail!(misfit(row, &unlike_guess(to.data_type())));
            }
            let parsed = if is_read_as(to.data_type()) {
                parse(&values, to.data_type())?.map_err(|Misfit(row)| {
                    let changed =
                        || format!("can't be stored as {}, the table's type, without changing it", to.data_type());
                    anyhow!(misfit(row, &if self.is_guessed { unlike_guess(to.data_type()) } else { changed() }))
                })?
            } else {
                Arc::new(values.clone())
            };
            if to.data_type().is_numeric()
                && let Some(row) = first(&values, text::begins_with_zero)
            {
                if self.series_key.contains(name) {
                    bail!(misfit(
                        row,
                        "would lose its zeros, since the table has this part of the series key as a number",
                    ));
                }
                let message = misfit(row, "is stored without its zeros, since the table's column is a number");
                without_zeros.push((name.clone(), message));
            }
            columns.push((name.clone(), parsed, true));
        }
        Ok(Converted { batch: RecordBatch::try_from_iter_with_nullable(columns)?, without_zeros })
    }
}

/// Why a value doesn't fit a column whose type was guessed, and what to do.
fn unlike_guess(ty: &DataType) -> String {
    format!(
        "isn't {ty}, which the first {ROWS_TO_GUESS_FROM} rows look like; load again with the types in --schema, and into \
         a new table if this one has rows already"
    )
}

/// Appends the rows of files to a table, in their order, one commit per `--rows-per-commit` rows (or per path).
struct Loader<'a> {
    destination: Destination<'a>,
    schema: SchemaRef,
    contract: Contract,
    converter: Arc<Converter>,
    /// How far a CSV file is read ahead of its conversion.
    ahead: Limits,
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
    /// Rows that the table's retention dropped after these commits.
    dropped: u64,
    /// The load that gets the rows instead of the table, and the parts of it that they are.
    load: Option<timelake::Load>,
    parts: HashSet<String>,
}

impl<'a> Loader<'a> {
    fn new(destination: Destination<'a>, args: &'a LoadArgs) -> Result<Self> {
        let (schema, contract) = destination.shape()?;
        let converter = Converter {
            schema: schema.clone(),
            series_key: contract.series_key.clone(),
            is_guessed: destination.is_guessed(),
        };
        Ok(Self {
            converter: Arc::new(converter),
            ahead: Limits::default(),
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
            dropped: 0,
            load: None,
            parts: HashSet::new(),
        })
    }

    async fn load(&mut self, ctx: &SessionContext, file: &Input) -> Result<()> {
        let (files, bytes, _) = self.read;
        self.read = (files + 1, bytes + file.bytes, file.file_name().to_owned());
        if file.is_csv() {
            return self.load_text(ctx, file).await;
        }
        let mut stream = file.read(ctx).await?;
        while let Some(batch) = stream.try_next().await.with_context(|| file.name.clone())? {
            self.push(file, &batch).await?;
        }
        Ok(())
    }

    /// Loads a CSV file.
    async fn load_text(&mut self, ctx: &SessionContext, file: &Input) -> Result<()> {
        let (converter, name, of) = (Arc::clone(&self.converter), file.name.clone(), file.name.clone());
        let batches = file.read(ctx).await?.map(move |batch| batch.with_context(|| of.clone())).boxed();
        let convert = move |rows, batch: RecordBatch| converter.convert(&name, rows, &batch);
        let mut batches = Ahead::new(batches, self.ahead, convert);
        while let Some(Converted { batch, without_zeros }) = batches.next().await? {
            for (column, message) in without_zeros {
                if self.without_zeros.insert(column) {
                    eprintln!("  {message}");
                }
            }
            self.push(file, &batch).await?;
        }
        Ok(())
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

    /// Adds rows of `file`, and appends them whenever they are enough for a commit. Each one ends at a multiple of
    /// `--rows-per-commit`, however the rows come, so that a load that is started again makes the same commits.
    async fn push(&mut self, file: &Input, batch: &RecordBatch) -> Result<()> {
        let mut batch = self.fit(batch).with_context(|| file.name.clone())?;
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
        if let Some(load) = self.load.clone() {
            return self.add_part(&load).await;
        }
        let table = self.table().await?;
        let id = self.args.batch_id.as_ref().map(|b| format!("{b}-{}", self.appends));
        let part = self.part();
        let opts = AppendOptions {
            // The table knows ids for longer than the snapshot that says which rows a commit has.
            batch_ids: id.iter().flat_map(|id| [id.clone(), format!("{id}: {part}")]).map(BatchId::from).collect(),
            maintain: self.args.no_maintain.then_some(false),
            properties: id.iter().map(|_| (LOAD_PART.to_owned(), part.clone())).collect(),
            ..AppendOptions::default()
        };
        let batches = std::mem::take(&mut self.pending);
        let (table, r) = match (table.append(&batches, opts).await, id) {
            (Err(Error::BatchesKnown(_)), Some(id)) => return Err(has_other_rows(&table, &id, &part).await),
            (appended, _) => appended?,
        };
        self.report(&r);
        self.dropped += r.maintenance.as_ref().map_or(0, rows_dropped);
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

    /// Writes the pending batches as a part of `load`.
    async fn add_part(&mut self, load: &timelake::Load) -> Result<()> {
        let part = self.part();
        let added = load.add(&part, &std::mem::take(&mut self.pending)).await?;
        let there = if added.duplicate { " (there already)" } else { "" };
        eprintln!("  {part}{there} [{:.1}s]", self.started.elapsed().as_secs_f64());
        self.parts.insert(part);
        self.earlier_rows += self.pending_rows;
        self.rows += self.pending_rows;
        self.pending_rows = 0;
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
        let dropped = match r.maintenance.as_ref().map_or(0, rows_dropped) {
            0 => String::new(),
            n => format!(", dropped {n} rows past the retention"),
        };
        let duplicate = if r.commit.duplicate { " (duplicate batch, skipped)" } else { "" };
        eprintln!(
            "  commit {}: {} rows, {} files, {:.1} MB, commit {:.0} ms{maintenance}{dropped}{duplicate} [{:.1}s]",
            self.appends,
            r.rows,
            r.files,
            megabytes(r.bytes),
            r.commit.duration.as_secs_f64() * 1000.0,
            self.started.elapsed().as_secs_f64()
        );
        if r.commit.index_deleted {
            eprintln!("Warning: {INDEX_DELETED}");
        }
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
        if self.dropped > 0 {
            let retention = table.contract().retention.map_or_else(|| "off now".to_owned(), format_duration);
            eprintln!(
                "{name}: the table's `retention` ({retention}) dropped {} rows that are older. To load rows that old, make it \
                 longer first (timelake alter {name} --set retention=<duration>) or turn it off (--unset retention)",
                self.dropped,
                name = table.name(),
            );
        }
    }
}

/// How many rows retention dropped in a run of maintenance, also if it couldn't refresh a rollup.
fn rows_dropped(maintenance: &timelake::Result<MaintainReport>) -> u64 {
    match maintenance {
        Ok(report) => report.rows_dropped,
        Err(Error::RollupNotRefreshed { report, .. }) => report.rows_dropped,
        Err(_) => 0,
    }
}

/// The error for a commit with the batch `id` that has other rows than this `part` of the load, which would be lost if it
/// was skipped.
async fn has_other_rows(table: &Table, id: &str, part: &str) -> anyhow::Error {
    let there = rows_there(table, id).await.ok().flatten();
    let there = there.unwrap_or_else(|| "nothing says which rows it has".to_owned());
    let way_out = if table.contract().dedup {
        "load again under a new --batch-id"
    } else {
        "load into a new table, since this one has dedup off and would keep both"
    };
    anyhow!(
        "batch {id:?} is in the table with other rows, so skipping it would lose some ({there}; now {part}): {way_out}"
    )
}

/// Which rows of a load the commit with the batch `id` has, if its snapshot is still there and says so.
async fn rows_there(table: &Table, id: &str) -> timelake::Result<Option<String>> {
    let table = table.refresh().await?;
    let snapshot = table.find_batches(&[id.to_owned()]).await?.remove(id).flatten();
    let snapshot = snapshot.and_then(|id| table.metadata().snapshot_by_id(id));
    Ok(snapshot.and_then(|snapshot| snapshot.summary().additional_properties.get(LOAD_PART).cloned()))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fmt::Write;

    use super::*;

    /// Loads a CSV file of 60,000 rows in commits of 10,000, reading ahead by `ahead`, and returns the error and what the
    /// table has afterwards. Rows 35,000 and 50,000 have a value that isn't a number.
    async fn load_until_error(ahead: Limits) -> (String, String) {
        let dir = tempfile::tempdir().unwrap();
        let mut csv = "time,device,value\n".to_owned();
        for row in 1..=60_000_i64 {
            let time = time_of(row);
            let value = if [35_000, 50_000].contains(&row) { "broken".to_owned() } else { row.to_string() };
            writeln!(csv, "{time},pump-{},{value}", row % 7).unwrap();
        }
        let path = dir.path().join("readings.csv");
        std::fs::write(&path, csv).unwrap();
        let lake = Lake::open(dir.path().join("lake").to_str().unwrap(), HashMap::new()).unwrap();
        let schema = timelake::parse_schema("time:timestamptz,device:string,value:long").unwrap();
        let options = TableOptions { time_column: Some("time".into()), ..TableOptions::default() };
        let table = lake.create_table("a.b", &schema, options).await.unwrap();
        let args = LoadArgs { rows_per_commit: 10_000, no_maintain: true, batch_id: Some("load".into()) };
        let mut loader = Loader::new(Destination::Table(Box::new(table)), &args).unwrap();
        loader.ahead = ahead;
        let ctx = files::session();
        let file = files::find(&ctx, path.to_str().unwrap()).await.unwrap().remove(0);
        let error = loader.load(&ctx, &file).await.unwrap_err();
        let table = lake.table("a.b").await.unwrap();
        let mut commits: Vec<_> = table.metadata().snapshots().collect();
        commits.sort_by_key(|snapshot| snapshot.sequence_number());
        let mut state = String::new();
        for commit in commits {
            let summary = &commit.summary().additional_properties;
            writeln!(state, "{}", summary[LOAD_PART]).unwrap();
        }
        let sql = "SELECT count(*), min(value), max(value), sum(value) FROM a.b";
        let rows = timelake::Session::new(lake).sql(sql).await.unwrap().collect().await.unwrap();
        writeln!(state, "{}", timelake::arrow::util::pretty::pretty_format_batches(&rows).unwrap()).unwrap();
        (format!("{error:#}").replace(dir.path().to_str().unwrap(), ""), state)
    }

    /// The time of a row, a second after the one before.
    fn time_of(row: i64) -> String {
        format!("2026-01-05T{:02}:{:02}:{:02}Z", row / 3_600, row / 60 % 60, row % 60)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_load_that_fails_leaves_the_same_as_with_one_batch_at_a_time() {
        let one_by_one = load_until_error(Limits { batches: 1, ..Limits::default() }).await;
        assert!(one_by_one.0.contains("readings.csv, row 35000: column \"value\": \"broken\""), "{}", one_by_one.0);
        assert_eq!(one_by_one.1.matches("rows ").count(), 3, "{}", one_by_one.1);
        for _ in 0..5 {
            assert_eq!(load_until_error(Limits::default()).await, one_by_one);
        }
    }
}
