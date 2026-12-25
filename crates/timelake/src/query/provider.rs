//! A Timelake table as a DataFusion table: pruned Parquet scans, or the last-value index.

use std::any::Any;
use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::{Session as DfSession, TableProvider};
use datafusion::common::config::TableParquetOptions;
use datafusion::common::stats::Precision;
use datafusion::common::{DFSchema, ScalarValue, Statistics};
use datafusion::common::{JoinType, NullEquality};
use datafusion::datasource::DefaultTableSource;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::table_schema::TableSchema;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::utils::conjunction;
use datafusion::logical_expr::{Expr, LogicalPlan, TableProviderFilterPushDown, TableScan, TableType};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion::physical_optimizer::pruning::PruningPredicateBuilder;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::union::UnionExec;
use futures::{StreamExt, TryStreamExt};
use parquet::arrow::RowNumber;
use parquet::file::metadata::ParquetMetaData;
use timelake_format::rows::ASCENDING;
use timelake_format::{Contract, ReadDedupStrategy};

use super::dedup::{DedupExec, InOrder, Keep, Split, SplitBy, order_of_groups, overlapping_groups, series_values};
use super::in_list::{InList, SplitInLists, access_plan, long_in_lists};
use super::nested::with_nested_casts;
use super::newest::{Newest, NewestFirstExec};
use super::query_stats::PlanCounters;
use super::scan_files::ScanFiles;
use super::series_order::Order;
use super::settings::{FILTER_PUSHDOWN, IN_LIST_PRUNING, READ_DEDUP, READ_DEDUP_STRATEGY};
use super::stats::{FileStats, file_statistics};
use crate::error::Error;
use crate::storage::Storage;
use crate::summary;
use crate::table::{LiveEntry, Table};

/// The table scan under `plan`, walking down through aliases, projections of columns, and the
/// nodes `through` gives the input of (recording what it passes); `None` if another node is in the
/// way.
pub(super) fn scan_under<'a>(
    plan: &'a LogicalPlan,
    mut through: impl FnMut(&'a LogicalPlan) -> Option<&'a LogicalPlan>,
) -> Option<&'a TableScan> {
    let mut node = plan;
    loop {
        node = match node {
            LogicalPlan::TableScan(scan) => return Some(scan),
            LogicalPlan::SubqueryAlias(alias) => &alias.input,
            LogicalPlan::Projection(p) if p.expr.iter().all(|e| matches!(e, Expr::Column(_))) => &p.input,
            other => through(other)?,
        };
    }
}

/// What a [`TimelakeProvider`] reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    /// The table's data files.
    Data,
    /// The last-value index: the newest row of every series.
    Latest,
    /// The data files for `ORDER BY time DESC LIMIT k`: time partitions newest first, stopping once
    /// older ones can't hold any of the `k` newest rows ([`super::newest`]).
    Newest(Newest),
}

/// A Timelake table at the version loaded during planning.
#[derive(Clone)]
pub(crate) struct TimelakeProvider {
    table: Table,
    kind: Kind,
    /// Rollup routing has dealt with this scan (spec 27).
    routed: bool,
    /// Under a signal aggregate: how each series' rows come in time order ([`super::series_order`]).
    series_order: Option<Order>,
}

impl TimelakeProvider {
    pub(super) fn data(table: Table) -> Self {
        Self { table, kind: Kind::Data, routed: false, series_order: None }
    }

    pub(super) fn latest(table: Table) -> Self {
        Self { table, kind: Kind::Latest, routed: false, series_order: None }
    }

    pub(super) fn newest(table: Table, newest: Newest) -> Self {
        Self { table, kind: Kind::Newest(newest), routed: false, series_order: None }
    }

    /// This scan, marked as dealt with by rollup routing.
    pub(super) fn routed(&self) -> Self {
        Self { routed: true, ..self.clone() }
    }

    /// This scan, reading each series in time order as `order` says.
    pub(super) fn in_series_order(&self, order: Order) -> Self {
        Self { series_order: Some(order), ..self.clone() }
    }

    pub(super) fn reads_in_series_order(&self) -> bool {
        self.series_order.is_some()
    }

    pub(super) fn is_routed(&self) -> bool {
        self.routed
    }

    pub(super) fn table(&self) -> &Table {
        &self.table
    }

    pub(super) fn kind(&self) -> Kind {
        self.kind
    }

    /// The Timelake table `scan` reads, if it reads one.
    pub(super) fn of_scan(scan: &TableScan) -> Option<&Self> {
        let source = (scan.source.as_ref() as &dyn Any).downcast_ref::<DefaultTableSource>()?;
        (source.table_provider.as_ref() as &dyn Any).downcast_ref()
    }

    /// Where a query's columns, those at `projection` and in `filters`, are in the newer version `current`. An error if one
    /// of them isn't the same column there: the query was planned with this version, and can mean another one by the name.
    fn columns_in(&self, current: &Table, projection: Option<&Vec<usize>>, filters: &[Expr]) -> DfResult<Vec<usize>> {
        let (planned, current) = (self.table.schema(), current.schema());
        let find = |name: &str| match current.column_with_name(name) {
            // The field id and the type are the same too.
            Some((i, field)) if planned.field_with_name(name).is_ok_and(|planned| planned == field) => Ok(i),
            _ => Err(DataFusionError::from(Error::Outdated(format!("the column {name} of {}", self.table.name())))),
        };
        for column in filters.iter().flat_map(Expr::column_refs) {
            find(&column.name)?;
        }
        let read = projection.map_or_else(|| (0..planned.fields().len()).collect(), Clone::clone);
        read.into_iter().map(|i| find(planned.field(i).name())).collect()
    }

    /// Plans the scan of `table`, the version this provider was planned with or a newer one that has the columns at
    /// `projection` too, and counts what that considers and skips.
    async fn scan_version(
        &self,
        table: &Table,
        state: &dyn DfSession,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<(Arc<dyn ExecutionPlan>, PlanCounters)> {
        keys_known(table)?;
        let scan = Scan::new(table, state, projection, filters)?;
        let plan = match self.kind {
            Kind::Latest => scan_latest(table, projection).await?,
            Kind::Data => scan.data(&table.files().await?, limit, self.series_order).await?,
            Kind::Newest(newest) => scan.newest(newest).await?,
        };
        Ok((plan, scan.counters))
    }
}

/// Refuses to read the table if it can't be told which columns are its key: readings of two series could count as copies
/// of one, also when the columns named exist, and Timelake 0.7.0 may have left series out of the last-value index.
pub(super) fn keys_known(table: &Table) -> DfResult<()> {
    table.contract().check_keys().map_err(|why| DataFusionError::Plan(format!("{}: {why}", table.name())))
}

async fn scan_latest(table: &Table, projection: Option<&Vec<usize>>) -> DfResult<Arc<dyn ExecutionPlan>> {
    let uri = table.index_by_series().ok_or_else(|| {
        // The query was planned with an earlier version.
        DataFusionError::Plan(format!("another program changed {}: run the query again", table.name()))
    })?;
    let batch = crate::lvi::read(table, &uri).await?;
    Ok(MemorySourceConfig::try_new_exec(&[vec![batch]], table.schema(), projection.cloned())?)
}

/// One scan of a table version: the table, the session planning it, and what the query asks of it,
/// which every part of the plan reads with.
struct Scan<'a> {
    table: &'a Table,
    state: &'a dyn DfSession,
    /// The requested columns (all for `None`).
    projection: Option<&'a Vec<usize>>,
    /// The query's filters.
    filters: &'a [Expr],
    /// Where DataFusion finds the table's store.
    url: ObjectStoreUrl,
    /// Opens the files read, their footers in hand.
    opened: Arc<ScanFiles>,
    /// What planning it considered and skipped.
    counters: PlanCounters,
}

/// How [`Scan::files`] spreads files over partitions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Spread {
    /// Biggest first, round-robin: roughly balanced partitions.
    BySize,
    /// Consecutive files of about equal size per partition, each a stretch of time in time order.
    InTime,
}

/// A scan's files by how they are read.
#[derive(Default)]
struct Reads {
    /// As they are, spread over partitions by size.
    plain: Vec<LiveEntry>,
    /// Stretches of time, each read in time order.
    stretches: Vec<Vec<LiveEntry>>,
    /// Merged in series order, every row kept.
    in_series_order: Vec<LiveEntry>,
    /// Merged in series order, the newest write of each key kept.
    deduplicated: Vec<LiveEntry>,
}

impl Reads {
    /// The reads for a signal aggregate, whose runs join exactly only if no partition has readings
    /// of a series inside another partition's run of it ([`super::series_order`]). The files that
    /// must be merged (`deduplicated`, or overlapping or unsorted ones) are merged with every file
    /// in the time they span; the files before and after that time are read in time order.
    fn in_series_order(
        scan: &Scan<'_>,
        mut plain: Vec<LiveEntry>,
        deduplicated: Vec<LiveEntry>,
        order: Order,
    ) -> DfResult<Self> {
        let dedup = !deduplicated.is_empty();
        let mut merged = deduplicated;
        if order == Order::Merge {
            merged.append(&mut plain);
        } else if !dedup {
            let merge = if order == Order::Auto { out_of_order(scan, &plain)? } else { vec![false; plain.len()] };
            let (now, alone): (Vec<_>, Vec<_>) = plain.into_iter().zip(merge).partition(|(_, m)| *m);
            (merged, plain) = (now.into_iter().map(|(f, _)| f).collect(), alone.into_iter().map(|(f, _)| f).collect());
        }
        let (inside, before, after) = around(scan.table, merged, plain);
        let stretches = vec![before, after];
        Ok(if dedup {
            Self { stretches, deduplicated: inside, ..Self::default() }
        } else {
            Self { stretches, in_series_order: inside, ..Self::default() }
        })
    }
}

impl<'a> Scan<'a> {
    fn new(
        table: &'a Table,
        state: &'a dyn DfSession,
        projection: Option<&'a Vec<usize>>,
        filters: &'a [Expr],
    ) -> DfResult<Self> {
        let url = ObjectStoreUrl::parse(table.lake().storage().url())?;
        let used = used_columns(table, state, projection, filters);
        let opened = Arc::new(ScanFiles::new(state.runtime_env().object_store(&url)?, used));
        Ok(Self { table, state, projection, filters, url, opened, counters: PlanCounters::default() })
    }

    /// A scan of `files`, data files of `table`; with `series_order`, for a signal aggregate.
    async fn data(
        &self,
        files: &[LiveEntry],
        limit: Option<usize>,
        series_order: Option<Order>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let Scan { table, projection, .. } = *self;
        let considered = files.len();
        let (mut files, groups, key_filters) = self.select_files(files)?;
        // Keys never repeat across groups (different partitions or key ranges), so one scan serves all.
        let mut merged: Vec<LiveEntry> = groups.into_iter().flatten().collect();
        self.counters.add_files(considered, files.len() + merged.len());
        self.read_footers(files.iter().chain(&merged)).await?;
        if deduplicates(table, self.state) && !table.contract().sort_columns().is_empty() {
            // A file can hold copies of its own rows, as those of other engines may.
            let (once, copies): (Vec<_>, Vec<_>) =
                files.into_iter().partition(|f| self.says(f, Contract::in_key_order_once));
            files = once;
            merged.extend(copies);
        }
        let series_order = series_order.and_then(|order| order.for_files(files.iter().chain(&merged)));
        let reads = match series_order {
            Some(order) => Reads::in_series_order(self, files, merged, order)?,
            None => Reads { plain: files, deduplicated: merged, ..Reads::default() },
        };
        let mut plans = self.plans(reads, limit, series_order.is_some(), &key_filters)?;
        match plans.len() {
            0 => {
                let schema = table.schema();
                let projected = match projection {
                    Some(p) => Arc::new(schema.project(p)?),
                    None => schema,
                };
                Ok(Arc::new(EmptyExec::new(projected)))
            }
            1 => Ok(plans.swap_remove(0)),
            _ => UnionExec::try_new(plans),
        }
    }

    /// Gets the footers of `files` for the scan.
    async fn read_footers(&self, files: impl Iterator<Item = &LiveEntry>) -> DfResult<()> {
        let prefetch = self.state.table_options().parquet.global.metadata_size_hint;
        Ok(self.opened.read_footers(self.table, files, prefetch).await?)
    }

    /// Whether the rows of `file` are in the order of the key. If its footer wasn't read, they aren't.
    fn in_key_order(&self, file: &LiveEntry) -> bool {
        self.says(file, Contract::in_key_order)
    }

    /// Whether `order` is true of `file` by its manifest entry and its footer.
    fn says(&self, file: &LiveEntry, order: fn(&Contract, Option<i32>, &ParquetMetaData) -> bool) -> bool {
        let (table, file) = (self.table, &file.data_file);
        let footer = table.lake().storage().path(file.file_path()).ok().and_then(|path| self.opened.footer(&path));
        footer.is_some_and(|footer| order(table.contract(), file.sort_order_id(), &footer))
    }

    /// The scans of `reads`; `in_series_order` for a signal aggregate. `key_filters` are the
    /// filters on key columns only.
    fn plans(
        &self,
        reads: Reads,
        limit: Option<usize>,
        in_series_order: bool,
        key_filters: &[Expr],
    ) -> DfResult<Vec<Arc<dyn ExecutionPlan>>> {
        let mut plans = vec![];
        if !reads.plain.is_empty() {
            plans.push(self.files(reads.plain, limit, Spread::BySize)?);
        }
        for stretch in reads.stretches.into_iter().filter(|s| !s.is_empty()) {
            plans.push(self.files(stretch, limit, Spread::InTime)?);
        }
        if !reads.in_series_order.is_empty() {
            plans.push(self.in_series_order(reads.in_series_order)?);
        }
        if !reads.deduplicated.is_empty() {
            // Keys-first doesn't read each series in order.
            let sorted = reads.deduplicated.iter().all(|f| self.in_key_order(f));
            let strategy = if in_series_order || !sorted {
                ReadDedupStrategy::Merge
            } else {
                READ_DEDUP_STRATEGY.of(self.state.config().options(), self.table.contract())
            };
            plans.push(match strategy {
                ReadDedupStrategy::Merge => self.deduplicated(reads.deduplicated, key_filters, in_series_order)?,
                ReadDedupStrategy::KeysFirst => self.keys_first(reads.deduplicated, key_filters)?,
            });
        }
        Ok(plans)
    }

    /// A scan of each time partition, newest first, that stops once the `k` newest rows so far are
    /// newer than any row an older partition holds. Partitions that the filters rule out aren't in it.
    async fn newest(&self, newest: Newest) -> DfResult<Arc<dyn ExecutionPlan>> {
        let Scan { table, .. } = *self;
        let files = table.files().await?;
        let mut partitions: BTreeMap<Option<i32>, (i64, Vec<LiveEntry>)> = BTreeMap::new();
        for f in files.iter().cloned() {
            let entry = partitions.entry(crate::write::file_partition(&f.data_file)).or_insert((i64::MIN, vec![]));
            entry.0 = entry.0.max(if newest.nulls_first && may_lack_times(table, &f) {
                i64::MAX
            } else {
                time_bounds(table, &f).1
            });
            entry.1.push(f);
        }
        let mut partitions: Vec<(i64, Vec<LiveEntry>)> = partitions.into_values().collect();
        partitions.sort_by_key(|(newest, _)| std::cmp::Reverse(*newest));
        let scans = partitions
            .into_iter()
            .map(|(last, files)| async move { Ok::<_, DataFusionError>((self.data(&files, None, None).await?, last)) });
        let mut waves =
            futures::stream::iter(scans).buffered(CONCURRENT_PARTITION_SCANS).try_collect::<Vec<_>>().await?;
        waves.retain(|(scan, _)| !(scan.as_ref() as &dyn Any).is::<EmptyExec>());
        if waves.is_empty() {
            return self.data(&[], None, None).await;
        }
        let time = table.contract().time_column.clone().unwrap_or_default();
        Ok(Arc::new(NewestFirstExec::try_new(waves, newest, &time)?))
    }

    /// Every row of `files`, each series in one slice and in `(series…, time)` order: the dedup scan's
    /// merge, keeping every copy.
    fn in_series_order(&self, files: Vec<LiveEntry>) -> DfResult<Arc<dyn ExecutionPlan>> {
        let Scan { table, state, projection, filters, .. } = *self;
        let schema = table.schema();
        let order = table.contract().write_order();
        let (requested, read) = read_columns(&schema, projection, &order)?;
        let ranked = Ranked::new(self, files)?;
        let plan = ranked.scan(self, read, filters, true)?;
        let read_schema = plan.schema();
        let keys = table.contract().sort_columns();
        let key_positions = keys.iter().map(|k| read_schema.index_of(k)).collect::<Result<Vec<_>, _>>()?;
        let ordering = ranked.ordering(&read_schema, &order)?;
        // The dedup operator's split and merge, keeping every row: declared, so the optimizer keeps
        // the order (a bare repartition it would drop and split the files again).
        let split = Split { slices: state.config().target_partitions(), by: SplitBy::Series };
        let merged = Arc::new(DedupExec::try_new(plan, key_positions, ordering, split, Keep::All)?);
        project(merged, requested.len())
    }

    /// The files a scan reads: those that can match `filters` and share no key with another file, and
    /// the groups of files that may share keys (dedup on), read together and deduplicated; and the
    /// filters on key columns only, which can apply before dedup. Whether a file has copies of its own rows is for its
    /// footer to say, which isn't read yet.
    ///
    /// Rows are deduplicated before the filters apply, so files that may share keys are only pruned
    /// by filters on the key columns: an older copy of a row must not outlive a newer one that a
    /// filter on another column would have pruned.
    fn select_files(&self, files: &[LiveEntry]) -> DfResult<Selection> {
        let Scan { table, state, filters, .. } = *self;
        let keys = table.contract().sort_columns();
        if !deduplicates(table, state) || keys.is_empty() {
            let keep = self.prune(files, filters)?;
            return Ok((kept(files, &keep), vec![], vec![]));
        }
        let on_keys: Vec<Expr> =
            filters.iter().filter(|e| e.column_refs().iter().all(|c| keys.contains(&c.name))).cloned().collect();
        let keep = self.prune(files, &on_keys)?;
        let files = kept(files, &keep);
        let schema = table.schema();
        let key_indices = keys.iter().map(|k| schema.index_of(k)).collect::<Result<Vec<_>, _>>()?;
        let overlapping = overlapping_groups(&schema, &key_indices, &files);
        let mut grouped = vec![false; files.len()];
        for &i in overlapping.iter().flatten() {
            grouped[i] = true;
        }
        let keep = self.prune(&files, filters)?;
        let mut groups = vec![];
        for members in overlapping {
            if members.iter().any(|&i| keep[i]) {
                groups.push(members.iter().map(|&i| files[i].clone()).collect());
            }
        }
        let singles =
            files.into_iter().enumerate().filter_map(|(i, f)| (keep[i] && !grouped[i]).then_some(f)).collect();
        Ok((singles, groups, on_keys))
    }

    /// Scans files that share no key with each other: a plain pruned Parquet scan, its partitions
    /// spread as `spread` says.
    fn files(&self, files: Vec<LiveEntry>, limit: Option<usize>, spread: Spread) -> DfResult<Arc<dyn ExecutionPlan>> {
        let Scan { table, state, projection, filters, .. } = *self;
        let schema = table.schema();
        let target = state.config().target_partitions().max(1);
        let n_groups = files.len().min(target);
        let total_rows: u64 = files.iter().map(|f| f.data_file.record_count()).sum();
        // Another engine's files may be unsorted.
        let sorted = files.iter().all(|f| self.in_key_order(f));
        let groups = self.file_groups(files, n_groups, spread)?;
        let one_file_per_group = groups.iter().all(|g| g.len() == 1);
        let mut groups: Vec<FileGroup> = groups.into_iter().map(FileGroup::new).collect();
        if spread == Spread::InTime {
            // With fewer partitions than cores, DataFusion would deal the batches out to all of them in turns, and each
            // would have pieces of every stretch.
            groups.resize_with(target, FileGroup::default);
        }

        let mut options = state.table_options().parquet.clone();
        let pushdown = self.filter_pushdown();
        options.global.pushdown_filters = pushdown;
        options.global.reorder_filters = pushdown;
        let mut stats = Statistics::new_unknown(&schema);
        stats.num_rows = Precision::Exact(usize::try_from(total_rows).unwrap_or(usize::MAX));
        let mut builder = self
            .parquet(ParquetSource::new(schema.clone()), options)
            .with_file_groups(groups)
            .with_statistics(stats)
            .with_projection_indices(projection.cloned())?
            .with_limit(if filters.is_empty() { limit } else { None })
            // DataFusion lets an idle partition take files from the others unless told the order matters.
            .with_preserve_order(spread == Spread::InTime);
        // Timelake's files are sorted by (series…, time). Declaring it lets DataFusion skip sorts, but it
        // also keeps one partition per file (no byte-range splits), which costs more than it saves when
        // a few large compacted files hold the data. Only declare it when there are enough files.
        let sort_columns = table.contract().sort_columns();
        if sorted
            && n_groups >= target
            && one_file_per_group
            && let Some(ordering) = key_ordering(&schema, &sort_columns)?
        {
            builder = builder.with_output_ordering(vec![order_of_groups(&schema, ordering)]);
        }
        if !pushdown && let Some(split) = self.split_adapter() {
            builder = builder.with_expr_adapter(with_nested_casts(&schema, Some(split)));
        }
        Ok(DataSourceExec::from_data_source(builder.build()))
    }

    /// A scan of the table's store by `source` with `options`, which opens files with the footers read for it.
    fn parquet(&self, source: ParquetSource, options: TableParquetOptions) -> FileScanConfigBuilder {
        let source = source.with_table_parquet_options(options).with_parquet_file_reader_factory(self.opened.clone());
        FileScanConfigBuilder::new(self.url.clone(), Arc::new(source))
            .with_expr_adapter(with_nested_casts(&self.table.schema(), None))
    }

    /// `files` as `n` groups, one per partition. By size: biggest first, round-robin, for roughly
    /// balanced groups. In time: consecutive files of about equal size per group (DataFusion's split
    /// into byte ranges keeps the order).
    fn file_groups(&self, mut files: Vec<LiveEntry>, n: usize, spread: Spread) -> DfResult<Vec<Vec<PartitionedFile>>> {
        let Scan { table, filters, .. } = *self;
        let (schema, storage) = (table.schema(), table.lake().storage());
        let lists = self.in_lists(filters);
        let size = |f: &LiveEntry| f.data_file.file_size_in_bytes();
        let per_group = files.iter().map(size).sum::<u64>().div_ceil(n.max(1) as u64).max(1);
        match spread {
            Spread::InTime => files.sort_by_cached_key(|f| time_bounds(table, f)),
            Spread::BySize => files.sort_by_key(|f| std::cmp::Reverse(size(f))),
        }
        let mut groups: Vec<Vec<PartitionedFile>> = vec![vec![]; n];
        let mut before = 0u64;
        for (i, f) in files.iter().enumerate() {
            let pf = scanned(storage, f)?.with_statistics(Arc::new(file_statistics(&schema, f)));
            let group = match spread {
                Spread::InTime => usize::try_from(before / per_group).unwrap_or(usize::MAX).min(n - 1),
                Spread::BySize => i % n,
            };
            groups[group].push(self.with_access_plan(&schema, &lists, pf));
            before += size(f);
        }
        groups.retain(|g| !g.is_empty());
        Ok(groups)
    }

    /// Whether the scan prunes with long `IN` lists itself (setting `in-list-pruning`).
    fn in_list_pruning(&self) -> bool {
        IN_LIST_PRUNING.of(self.state.config().options(), self.table.contract())
    }

    /// The long `IN` lists among `filters` that the scan prunes with itself, if the setting is on.
    fn in_lists(&self, filters: &[Expr]) -> Vec<InList> {
        if self.in_list_pruning() { long_in_lists(filters) } else { vec![] }
    }

    /// The predicate adapter that lets runtime filters' long `IN` lists prune, if the setting is on.
    /// Only for scans that don't filter rows while decoding: those would evaluate the added lists on
    /// every row too, which cost more than the pruning saved in the industrial benchmark
    /// (`daily-stats` 469 → 712 ms, where the filter's bounds already pruned as well).
    fn split_adapter(&self) -> Option<Arc<dyn PhysicalExprAdapterFactory>> {
        self.in_list_pruning().then(|| Arc::new(SplitInLists) as _)
    }

    /// Whether the scan filters rows while decoding (setting `filter-pushdown`); `auto` is on for
    /// local files and off on object storage.
    fn filter_pushdown(&self) -> bool {
        let Scan { table, state, .. } = *self;
        FILTER_PUSHDOWN.of(state.config().options(), table.contract()).is_on(|| !table.lake().storage().is_remote())
    }

    /// Scans files that may share keys, strategy merge: each file's rows with its commit rank, split
    /// by a hash of the series so every copy of a key lands in the same slice, each slice merged by
    /// `(series…, time, rank)` on its own, and the newest write of each key kept. `key_filters` (on
    /// key columns only) remove rows before the merge, and prune row groups and pages. `in_series_order`: each series
    /// whole in one slice, also if that leaves others without rows.
    fn deduplicated(
        &self,
        files: Vec<LiveEntry>,
        key_filters: &[Expr],
        in_series_order: bool,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let Scan { table, state, projection, .. } = *self;
        let schema = table.schema();
        let keys = table.contract().sort_columns();
        let ranked = Ranked::new(self, files)?;
        let order = table.contract().write_order();
        let (requested, read) = read_columns(&schema, projection, &order)?;
        let plan = ranked.scan(self, read, key_filters, true)?;
        let read_schema = plan.schema();
        let key_positions = keys.iter().map(|k| read_schema.index_of(k)).collect::<Result<Vec<_>, _>>()?;
        let ordering = ranked.ordering(&read_schema, &order)?;
        let series = &keys[..keys.len().saturating_sub(usize::from(table.contract().time_column.is_some()))];
        let slices = state.config().target_partitions();
        // One key column, the time or that of a table without a time column, isn't split by the others.
        let few_series = keys.len() == 1 || series_values(key_filters, series).is_some_and(|n| n < slices);
        let by = if few_series && !in_series_order { SplitBy::Key } else { SplitBy::Series };
        let plan = Arc::new(DedupExec::try_new(plan, key_positions, ordering, Split { slices, by }, Keep::Latest)?);
        project(plan, requested.len())
    }

    /// Scans files that may share keys, strategy keys-first. Pass 1 reads only the key columns, merges
    /// them like [`Scan::deduplicated`], and lists the older copies by file and row. Pass 2 reads the
    /// files like any scan, every filter pruning and removing rows, and leaves out the rows on that
    /// list: the list was built from all rows, so filters on other columns are safe before it.
    fn keys_first(&self, files: Vec<LiveEntry>, key_filters: &[Expr]) -> DfResult<Arc<dyn ExecutionPlan>> {
        let Scan { table, state, projection, filters, .. } = *self;
        let schema = table.schema();
        let keys = table.contract().sort_columns();
        let ranked = Ranked::new(self, files)?;
        let order = table.contract().write_order();
        let (rank, row) = (schema.fields().len(), schema.fields().len() + 1);
        let key_read: Vec<usize> =
            order.iter().map(|k| schema.index_of(k)).chain([Ok(rank), Ok(row)]).collect::<Result<_, _>>()?;
        let pass1 = ranked.scan(self, key_read, key_filters, true)?;
        let pass1_schema = pass1.schema();
        let ordering = ranked.ordering(&pass1_schema, &order)?;
        let key_positions: Vec<usize> = (0..keys.len()).collect();
        let slices = state.config().target_partitions();
        let older: Arc<dyn ExecutionPlan> = Arc::new(DedupExec::try_new(
            pass1,
            key_positions,
            ordering,
            Split { slices, by: SplitBy::Key },
            Keep::Older,
        )?);

        let (requested, mut read) = read_columns(&schema, projection, &[])?;
        read.push(row);
        let pass2 = ranked.scan(self, read, filters, false)?;
        let pass2_schema = pass2.schema();
        let on = [&ranked.rank, &ranked.row].into_iter().map(|c| {
            let left = Arc::new(Column::new(c, pass1_schema.index_of(c)?)) as Arc<dyn PhysicalExpr>;
            let right = Arc::new(Column::new(c, pass2_schema.index_of(c)?)) as Arc<dyn PhysicalExpr>;
            Ok((left, right))
        });
        let join = HashJoinExec::try_new(
            older,
            pass2,
            on.collect::<DfResult<_>>()?,
            None,
            &JoinType::RightAnti,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNull,
            false,
        )?;
        project(Arc::new(join), requested.len())
    }

    /// Which of `files` can match `filters` on their Iceberg column bounds.
    fn prune(&self, files: &[LiveEntry], filters: &[Expr]) -> DfResult<Vec<bool>> {
        let Scan { table, state, .. } = *self;
        let Some(predicate) = conjunction(filters.iter().cloned()) else { return Ok(vec![true; files.len()]) };
        let schema = table.schema();
        let df_schema = DFSchema::try_from(schema.as_ref().clone())?;
        let predicate = PruningPredicateBuilder::new()
            .with_file_schema(schema.clone())
            .try_build(state.create_physical_expr(predicate, &df_schema)?)?;
        predicate.prune(&FileStats::new(&schema, files))
    }

    /// `file` with the row groups and pages `lists` leave to read as its access plan, from its footer.
    fn with_access_plan(&self, schema: &Schema, lists: &[InList], file: PartitionedFile) -> PartitionedFile {
        if lists.is_empty() {
            return file;
        }
        let footer = self.opened.footer(&file.object_meta.location);
        match footer.and_then(|footer| access_plan(&footer, schema, lists)) {
            Some(plan) => {
                self.counters.add_pruned_row_groups(plan.inner().iter().filter(|access| !access.should_scan()).count());
                file.with_extension(plan)
            }
            None => file,
        }
    }
}

/// Whether a scan of `table` leaves out older copies of a reading.
fn deduplicates(table: &Table, state: &dyn DfSession) -> bool {
    let contract = table.contract();
    contract.dedup && READ_DEDUP.of(state.config().options(), contract)
}

/// The names of the columns that a scan reads: those requested, those in its filters, and those that tell copies of a
/// reading apart.
fn used_columns(
    table: &Table,
    state: &dyn DfSession,
    projection: Option<&Vec<usize>>,
    filters: &[Expr],
) -> HashSet<String> {
    let schema = table.schema();
    let requested = |i: &usize| schema.field(*i).name().clone();
    let mut used: HashSet<String> = match projection {
        Some(columns) => columns.iter().map(requested).collect(),
        None => schema.fields().iter().map(|f| f.name().clone()).collect(),
    };
    used.extend(filters.iter().flat_map(|e| e.column_refs()).map(|c| c.name.clone()));
    if deduplicates(table, state) {
        used.extend(table.contract().write_order());
    }
    used
}

/// `file` for a scan, under its path in the store. (`PartitionedFile::new` takes the path as text and encodes it, a second
/// time then: a space would become `%2520`.)
fn scanned(storage: &Storage, file: &LiveEntry) -> DfResult<PartitionedFile> {
    let mut scanned = PartitionedFile::new("", file.data_file.file_size_in_bytes());
    scanned.object_meta.location = storage.path(file.data_file.file_path())?;
    Ok(scanned)
}

/// The `files` that `keep` says to keep.
fn kept(files: &[LiveEntry], keep: &[bool]) -> Vec<LiveEntry> {
    files.iter().zip(keep).filter(|(_, k)| **k).map(|(f, _)| f.clone()).collect()
}

/// Time partitions a newest-first scan plans at once: each reads the footers of its files.
const CONCURRENT_PARTITION_SCANS: usize = 16;

/// Which of `files` could give a series' rows out of time order: they overlap another on the series
/// and time, or aren't sorted.
fn out_of_order(scan: &Scan<'_>, files: &[LiveEntry]) -> DfResult<Vec<bool>> {
    let table = scan.table;
    let mut merge: Vec<bool> = files.iter().map(|f| !scan.in_key_order(f)).collect();
    let schema = table.schema();
    let keys = table.contract().sort_columns();
    let key_indices = keys.iter().map(|k| schema.index_of(k)).collect::<Result<Vec<_>, _>>()?;
    for &i in overlapping_groups(&schema, &key_indices, files).iter().flatten() {
        merge[i] = true;
    }
    Ok(merge)
}

/// `merged` and every file of `files` in the time it spans (which grows with each file added),
/// then the files before that time and those after it.
fn around(
    table: &Table,
    mut merged: Vec<LiveEntry>,
    files: Vec<LiveEntry>,
) -> (Vec<LiveEntry>, Vec<LiveEntry>, Vec<LiveEntry>) {
    if merged.is_empty() {
        return (merged, files, vec![]);
    }
    let bounds = |f: &LiveEntry| time_bounds(table, f);
    let (mut lo, mut hi) = merged.iter().map(bounds).fold((i64::MAX, i64::MIN), |(l, h), (a, b)| (l.min(a), h.max(b)));
    let mut rest = files;
    loop {
        let (inside, outside): (Vec<_>, Vec<_>) = rest.into_iter().partition(|f| {
            let (a, b) = bounds(f);
            a <= hi && b >= lo
        });
        rest = outside;
        if inside.is_empty() {
            break;
        }
        for (a, b) in inside.iter().map(bounds) {
            (lo, hi) = (lo.min(a), hi.max(b));
        }
        merged.extend(inside);
    }
    let (before, after) = rest.into_iter().partition(|f| bounds(f).1 < lo);
    (merged, before, after)
}

/// The bounds of `f`'s time column (the widest where its manifest entry lacks them).
pub(super) fn time_bounds(table: &Table, f: &LiveEntry) -> (i64, i64) {
    let (lo, hi) = table.time_field_id().map_or((None, None), |id| f.time_bounds(id));
    (lo.unwrap_or(i64::MIN), hi.unwrap_or(i64::MAX))
}

/// Whether rows of the file may have no time: the table allows it, and the file's manifest entry doesn't say that none is
/// null.
fn may_lack_times(table: &Table, f: &LiveEntry) -> bool {
    let schema = table.schema();
    let time = table.contract().time_column.as_ref().and_then(|time| schema.field_with_name(time).ok());
    time.is_some_and(Field::is_nullable)
        && table.time_field_id().is_some_and(|id| f.data_file.null_value_counts().get(&id) != Some(&0))
}

/// What [`Scan::select_files`] picks: the files to scan as they are, the groups of files to
/// deduplicate together, and the filters on key columns only.
type Selection = (Vec<LiveEntry>, Vec<Vec<LiveEntry>>, Vec<Expr>);

/// The requested columns (all without a projection), and those plus the key columns and the rank
/// (at the index after the table's columns): what a deduplicating scan reads.
fn read_columns(
    schema: &SchemaRef,
    projection: Option<&Vec<usize>>,
    keys: &[String],
) -> DfResult<(Vec<usize>, Vec<usize>)> {
    let requested: Vec<usize> = projection.cloned().unwrap_or_else(|| (0..schema.fields().len()).collect());
    let mut read = requested.clone();
    for k in keys {
        let i = schema.index_of(k)?;
        if !read.contains(&i) {
            read.push(i);
        }
    }
    read.push(schema.fields().len());
    Ok((requested, read))
}

/// The first `n` columns of `plan`.
fn project(plan: Arc<dyn ExecutionPlan>, n: usize) -> DfResult<Arc<dyn ExecutionPlan>> {
    let schema = plan.schema();
    let output = (0..n).map(|i| {
        let name = schema.field(i).name();
        (Arc::new(Column::new(name, i)) as Arc<dyn PhysicalExpr>, name.clone())
    });
    Ok(Arc::new(ProjectionExec::try_new(output, plan)?))
}

/// `name`, or a longer one if `schema` has a column of that name: for the columns that a plan adds to a table's.
pub(super) fn unused_name(schema: &Schema, name: &str) -> String {
    let mut name = name.to_string();
    while schema.index_of(&name).is_ok() {
        name.push('_');
    }
    name
}

/// Files that may share keys, older commits first, each its own scan group with its commit rank
/// as a constant column (the last of equal keys is then the newest write).
struct Ranked {
    groups: Vec<FileGroup>,
    rows: u64,
    /// Whether every file is in the order of the key.
    sorted: bool,
    /// The name of the column with the commit rank of a row's file (dropped before output).
    rank: String,
    /// The name of the column with a row's number in its file, which the Parquet reader counts.
    row: String,
}

impl Ranked {
    fn new(scan: &Scan<'_>, mut files: Vec<LiveEntry>) -> DfResult<Self> {
        let storage = scan.table.lake().storage();
        // Older commits first, as compaction orders them.
        files.sort_by(|a, b| {
            (a.sequence_number, a.data_file.file_path()).cmp(&(b.sequence_number, b.data_file.file_path()))
        });
        let sorted = files.iter().all(|f| scan.in_key_order(f));
        let (mut groups, mut rows) = (vec![], 0u64);
        for (rank, f) in files.iter().enumerate() {
            rows += f.data_file.record_count();
            let rank = u32::try_from(rank).map_err(|e| DataFusionError::External(Box::new(e)))?;
            let pf = scanned(storage, f)?.with_partition_values(vec![ScalarValue::UInt32(Some(rank))]);
            groups.push(FileGroup::new(vec![pf]));
        }
        let schema = scan.table.schema();
        let [rank, row] = ["__timelake_rank", "__timelake_row"].map(|name| unused_name(&schema, name));
        Ok(Self { groups, rows, sorted, rank, row })
    }

    /// `(series…, time, insertion time, rank)` ascending (`order` is the write order), over `schema`.
    fn ordering(&self, schema: &SchemaRef, order: &[String]) -> DfResult<LexOrdering> {
        let ranked: Vec<String> = order.iter().chain([&self.rank]).cloned().collect();
        key_ordering(schema, &ranked)?.ok_or_else(|| DataFusionError::Internal("dedup scan without a key".into()))
    }

    /// A Parquet scan of the files reading `read` (table column indices, then the `rank`, then the `row`), whose rows
    /// `filters` remove (and prune row groups and pages); `ordered`: each file's rows come sorted by `(series…, time,
    /// rank)`, sorting them if the files aren't. A file can then hold a key more than once: its copies stay in the
    /// file's order, so the last one counts, as in compaction.
    fn scan(
        &self,
        scan: &Scan<'_>,
        mut read: Vec<usize>,
        filters: &[Expr],
        ordered: bool,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let Scan { table, state, .. } = *scan;
        let schema = table.schema();
        // A Timelake file has each key once, so sorted by the key it is also sorted by the key and
        // the insertion time; with the rank (constant per file) that is the merge order.
        let order = table.contract().write_order();
        let rank_field = Arc::new(Field::new(&self.rank, DataType::UInt32, false));
        let sort = ordered && !self.sorted;
        let row = schema.fields().len() + 1;
        if sort {
            read.push(row);
        }
        let mut columns = TableSchema::builder(schema.clone()).with_table_partition_cols(vec![rank_field]);
        if read.contains(&row) {
            let number = Field::new(&self.row, DataType::Int64, false).with_extension_type(RowNumber);
            columns = columns.with_virtual_columns(vec![Arc::new(number)]);
        }
        let table_schema = columns.build();
        let with_rank = table_schema.table_schema().clone();
        let mut source = ParquetSource::new(table_schema);
        if let Some(predicate) = conjunction(filters.iter().cloned()) {
            let df_schema = DFSchema::try_from(schema.as_ref().clone())?;
            source = source.with_predicate(state.create_physical_expr(predicate, &df_schema)?);
        }
        let mut stats = Statistics::new_unknown(&with_rank);
        stats.num_rows = Precision::Inexact(usize::try_from(self.rows).unwrap_or(usize::MAX));
        let lists = scan.in_lists(filters);
        let groups = self
            .groups
            .iter()
            .map(|g| FileGroup::new(g.iter().map(|pf| scan.with_access_plan(&schema, &lists, pf.clone())).collect()));
        // The filters remove rows, not only prune row groups: merging fewer rows saves more than
        // filtering them costs (a join's runtime filters on the key included). It's also required:
        // DataFusion takes a column a predicate fixes (`device = 4`) as constant and leaves it out
        // of the merge order.
        let mut options = state.table_options().parquet.clone();
        options.global.pushdown_filters = true;
        let mut builder = scan
            .parquet(source, options)
            .with_file_groups(groups.collect())
            .with_statistics(stats)
            .with_projection_indices(Some(read))?;
        if ordered && self.sorted {
            builder = builder.with_output_ordering(vec![self.ordering(&with_rank, &order)?]);
        }
        let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(builder.build());
        if !sort {
            return Ok(plan);
        }
        let read_schema = plan.schema();
        let mut ordering = self.ordering(&read_schema, &order)?;
        ordering.push(PhysicalSortExpr::new(Arc::new(Column::new_with_schema(&self.row, &read_schema)?), ASCENDING));
        // A filter can fix a float in the order without telling its two zeros apart (#343).
        let floats = order_of_groups(&read_schema, ordering.clone()) != ordering;
        let plan = if floats { Arc::new(InOrder::new(plan, None)) } else { plan };
        let sorted = Arc::new(SortExec::new(ordering, plan).with_preserve_partitioning(true));
        project(sorted, read_schema.fields().len() - 1)
    }
}

/// Ascending order by `columns` of `schema` (`None` if `columns` is empty).
fn key_ordering(schema: &SchemaRef, columns: &[String]) -> DfResult<Option<LexOrdering>> {
    let exprs = columns
        .iter()
        .map(|c| Ok(PhysicalSortExpr::new(datafusion::physical_expr::expressions::col(c, schema)?, ASCENDING)))
        .collect::<DfResult<Vec<_>>>()?;
    Ok(LexOrdering::new(exprs))
}

impl fmt::Debug for TimelakeProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TimelakeProvider({}, v{}, {:?})", self.table.name(), self.table.version(), self.kind)
    }
}

#[async_trait]
impl TableProvider for TimelakeProvider {
    fn schema(&self) -> SchemaRef {
        self.table.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn DfSession,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        // A version loaded from the head is checked for a newer one while it is planned; an
        // outdated plan is replaced by one of the current version.
        let (stale, planned) =
            tokio::join!(self.table.is_stale(), self.scan_version(&self.table, state, projection, filters, limit));
        let (plan, counters) = if stale.map_err(|e| DataFusionError::External(Box::new(e)))? {
            let current = self.table.lake().load(self.table.name()).await?;
            if current.schema() == self.table.schema() {
                self.scan_version(&current, state, projection, filters, limit).await?
            } else {
                let projection = self.columns_in(&current, projection, filters)?;
                self.scan_version(&current, state, Some(&projection), filters, limit).await?
            }
        } else {
            planned?
        };
        if let Some(query) = state.config().get_extension::<PlanCounters>() {
            query.add(&counters);
        }
        Ok(plan)
    }

    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> DfResult<Vec<TableProviderFilterPushDown>> {
        let support = match self.kind {
            Kind::Data | Kind::Newest(_) => TableProviderFilterPushDown::Inexact,
            Kind::Latest => TableProviderFilterPushDown::Unsupported,
        };
        Ok(vec![support; filters.len()])
    }

    fn statistics(&self) -> Option<Statistics> {
        let rows = self.table.summary_value(summary::TOTAL_RECORDS)?.parse().ok()?;
        let mut s = Statistics::new_unknown(&self.table.schema());
        s.num_rows = Precision::Inexact(rows);
        Some(s)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, AsArray, Int64Array, RecordBatch};
    use arrow::datatypes::Float64Type;
    use datafusion::prelude::{SessionConfig, ident};
    use timelake_format::rows::sort_and_split;

    use crate::testing::{
        T0, answer, append_by_sort_order, append_unsorted, batch, faulty_lake, no_maintenance, opts, schema,
    };
    use crate::{Session, TableOptions};

    fn values(out: &[RecordBatch]) -> Vec<f64> {
        out.iter().flat_map(|b| b.column(0).as_primitive::<Float64Type>().values().to_vec()).collect()
    }

    /// A file another engine wrote unsorted isn't declared sorted, so `ORDER BY` still sorts it (in
    /// the order a sorted file would be declared in, nulls first).
    #[tokio::test]
    async fn an_unsorted_file_is_sorted_for_order_by() {
        let (lake, _store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let day = sort_and_split(&t.schema(), t.contract(), &[batch(&[(T0, 1, 0.0)])], 0).unwrap()[0].0;
        append_unsorted(&t, day, batch(&[(T0 + 5, 2, 3.0), (T0, 1, 1.0), (T0 + 1, 2, 2.0)])).await;
        let session = crate::Session::with_config(lake, SessionConfig::new().with_target_partitions(1));
        session.sql("SET timelake.read_dedup = false").await.unwrap();
        let out = session
            .sql("SELECT value FROM iot.r ORDER BY device NULLS FIRST, time NULLS FIRST")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(values(&out), [1.0, 2.0, 3.0]);
    }

    /// The answers of a table whose key and other columns have these `names`: from the files, whose copies are removed by
    /// each strategy, from a rollup, and the newest rows.
    async fn answers_with_names(names: [&str; 7]) -> Vec<String> {
        let [a, b, c, rest @ ..] = names;
        let rows = |readings: &[(i64, i32, f64)]| {
            let rows = batch(readings);
            let device = rows.column(1).clone();
            // These count down, so that sorting by them gives other rows.
            let down: ArrayRef =
                Arc::new(Int64Array::from_iter_values((0..i64::try_from(readings.len()).unwrap()).rev()));
            let columns = [("time", rows.column(0).clone()), ("value", rows.column(2).clone())];
            let keys = [a, b, c].map(|name| (name, device.clone()));
            RecordBatch::try_from_iter(columns.into_iter().chain(keys).chain(rest.map(|name| (name, down.clone()))))
                .unwrap()
        };
        let hour = 3_600_000_000;
        // A query is answered from the states of a rollup only if each stands for many rows.
        let first: Vec<_> = (0..400).map(|i| (T0 + i64::from(i) * hour / 100, i % 2, f64::from(i % 40))).collect();
        let first = rows(&first);
        let options = TableOptions { series_key: [a, b, c].map(String::from).to_vec(), ..opts() };
        let table = faulty_lake().0.create_table("iot.r", &first.schema(), options).await.unwrap();
        let (table, _) = table.append(&[first], no_maintenance()).await.unwrap();
        // Both copies of a reading in one file, the later one last.
        let twice = rows(&[(T0 + 1, 0, 50.0), (T0 + 1, 0, 60.0), (T0 + 4 * hour, 1, 70.0), (T0 + 4 * hour, 1, 80.0)]);
        let day = sort_and_split(&table.schema(), table.contract(), std::slice::from_ref(&twice), 0).unwrap()[0].0;
        let table = append_by_sort_order(&table, day, twice).await;

        let session = Session::new(table.lake().clone());
        let rollup = format!(
            "CREATE MATERIALIZED ROLLUP iot.r_1h AS
             SELECT {a}, {b}, {c}, time_bucket(INTERVAL '1 hour', time) AS bucket, max(value) AS top,
                    time_weighted_mean(time, value) AS mean
             FROM iot.r GROUP BY {a}, {b}, {c}, bucket WITH (refresh_interval = 'off')"
        );
        session.sql(&rollup).await.unwrap().collect().await.unwrap();
        let columns: Vec<String> = names.iter().enumerate().map(|(i, name)| format!("{name} AS c{i}")).collect();
        let all = format!("SELECT time, value, {} FROM iot.r ORDER BY 1, 3", columns.join(", "));
        let grouped = format!(
            "SELECT {}, max(value) AS top, integral(time, value) AS area, counter_diff(time, value) AS grew
             FROM iot.r GROUP BY {a}, {b}, {c} ORDER BY 1",
            columns[..3].join(", ")
        );
        assert!(answer(&session, &format!("EXPLAIN {grouped}")).await.unwrap().contains("r_1h"));
        let mut answers = vec![];
        for routed in [true, false] {
            session.sql(&format!("SET timelake.rollup_routing = {routed}")).await.unwrap();
            for strategy in ["merge", "keys-first"] {
                session.sql(&format!("SET timelake.read_dedup_strategy = '{strategy}'")).await.unwrap();
                answers.push(answer(&session, &all).await.unwrap());
                answers.push(answer(&session, &grouped).await.unwrap());
            }
        }
        let newest = session.newest_rows(table, "time").unwrap();
        let newest = newest.select([ident(a).alias("c0"), ident("value")]).unwrap();
        let newest = newest.sort_by(vec![ident("c0")]).unwrap().collect().await.unwrap();
        answers.push(arrow::util::pretty::pretty_format_batches(&newest).unwrap().to_string());
        answers
    }

    /// Plans add columns to those of the table. A table that has columns of the same names gives the same answers.
    #[tokio::test]
    async fn a_table_can_have_the_names_of_a_plans_own_columns() {
        let plain = answers_with_names(["a", "b", "c", "d", "e", "f", "g"]).await;
        assert!(plain[0].contains("60.0") && !plain[0].contains("50.0") && !plain[0].contains("70.0"), "{}", plain[0]);
        let same = answers_with_names([
            "__part0",
            "__bucket",
            "__timelake_signal_state_0",
            "__timelake_rank",
            "__timelake_row",
            "__timelake_row_",
            "__timelake_row_number",
        ]);
        assert_eq!(same.await, plain);
    }
}
