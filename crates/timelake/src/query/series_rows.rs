//! Reading only the rows of the series that a query asks for (spec 24).
//!
//! Files are sorted by series, so the rows of one are together, but a page has those of many: of a minute of 20,000
//! series, a page has thousands. DataFusion reads a page with a row it needs whole, and looks at every row of it, as
//! text if the series is one. Here a scan reads the series' columns first, as the numbers that Parquet's dictionaries
//! have for the texts, so a condition is checked once for each text and not for each row. What it finds is the rows to
//! read of the other columns. Conditions dealt with like this, and those on the time that hold for all of a file by its
//! footer, are left out of what DataFusion checks.

use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, PrimitiveArray, RecordBatch};
use arrow::buffer::BooleanBuffer;
use arrow::compute::{and, take};
use arrow::datatypes::{DataType, FieldRef, Int32Type, Schema, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::{ParquetAccessPlan, RowGroupAccess};
use datafusion::datasource::physical_plan::{
    FileOpener, FileScanConfig, FileSource, ParquetFileReaderFactory, ParquetSource,
};
use datafusion::datasource::table_schema::TableSchema;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, InListExpr, Literal};
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::utils::reassign_expr_columns;
use datafusion::physical_expr::{
    EquivalenceProperties, PhysicalExpr, PhysicalSortExpr, conjunction, split_conjunction,
};
use datafusion::physical_plan::filter_pushdown::FilterPushdownPropagation;
use datafusion::physical_plan::metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder, PruningMetrics};
use datafusion::physical_plan::{DisplayFormatType, SortOrderPushdownResult};
use datafusion_datasource::morsel::{MorselPlan, MorselPlanner, Morselizer};
use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStore;
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, RowSelection, RowSelector};
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::arrow::{ParquetRecordBatchStreamBuilder, ProjectionMask};
use parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use timelake_format::Contract;

use super::in_list::statistics;
use super::scan_files::ScanFiles;

/// Rows of the series' columns decoded at once.
const BATCH: usize = 64 * 1024;

/// The rows a file must have left, after its pages are pruned, for a lookup. It waits for the store once more before
/// the other columns are read, which a query of a few series doesn't get back.
const MANY_ROWS: usize = 1_000_000;

/// The same for a small file with a cache of blocks, where what is read for the series has the other columns too.
const MANY_ROWS_OF_SMALL: usize = 50_000;

/// A small file: about two blocks of the cache.
const SMALL_FILE: u64 = 2 * 1024 * 1024;

/// Conditions that hold together, those of the series with the name of their column.
type Conjuncts = Vec<Arc<dyn PhysicalExpr>>;
type OfSeries = Vec<(String, Arc<dyn PhysicalExpr>)>;

/// A Parquet scan that looks up the rows of the series first.
pub(super) struct SeriesRows {
    parquet: Arc<dyn FileSource>,
    files: Arc<ScanFiles>,
    /// Whether the store keeps the blocks it reads.
    cached: bool,
    kept: Arc<Mutex<Kept>>,
    /// The names of the series' columns, and of the time.
    series: Arc<[String]>,
    time: Option<String>,
}

impl SeriesRows {
    /// The scan `parquet`, which opens its files with `files`.
    pub(super) fn new(parquet: ParquetSource, files: Arc<ScanFiles>, cached: bool, contract: &Contract) -> Self {
        let (series, time) = (contract.series_key.as_slice().into(), contract.time_column.clone());
        Self { parquet: Arc::new(parquet), files, cached, kept: Arc::default(), series, time }
    }

    fn with(&self, parquet: Arc<dyn FileSource>) -> Arc<dyn FileSource> {
        let Self { files, cached, series, time, .. } = self;
        let (files, series) = (Arc::clone(files), Arc::clone(series));
        Arc::new(Self { parquet, files, cached: *cached, kept: Arc::default(), series, time: time.clone() })
    }

    /// The scan's conditions that compare one column of the series with values, and the others.
    fn conditions(&self) -> (OfSeries, Conjuncts) {
        let (mut of_series, mut others) = (vec![], vec![]);
        for condition in self.parquet.filter().iter().flat_map(split_conjunction) {
            match compared(condition) {
                Some(column) if self.series.iter().any(|s| s == column.name()) => {
                    of_series.push((column.name().to_owned(), Arc::clone(condition)));
                }
                _ => others.push(Arc::clone(condition)),
            }
        }
        (of_series, others)
    }
}

/// The column that `condition` compares with fixed values: `column = value` or `column IN (values)`.
fn compared(condition: &Arc<dyn PhysicalExpr>) -> Option<&Column> {
    let literal = |e: &Arc<dyn PhysicalExpr>| e.downcast_ref::<Literal>().is_some();
    if let Some(list) = condition.downcast_ref::<InListExpr>() {
        return list.expr().downcast_ref::<Column>().filter(|_| !list.negated() && list.list().iter().all(literal));
    }
    let binary = condition.downcast_ref::<BinaryExpr>().filter(|b| *b.op() == Operator::Eq)?;
    match (binary.left().downcast_ref::<Column>(), binary.right().downcast_ref::<Column>()) {
        (Some(column), _) if literal(binary.right()) => Some(column),
        (_, Some(column)) if literal(binary.left()) => Some(column),
        _ => None,
    }
}

impl FileSource for SeriesRows {
    fn create_file_opener(
        &self,
        store: Arc<dyn ObjectStore>,
        config: &FileScanConfig,
        partition: usize,
    ) -> DfResult<Arc<dyn FileOpener>> {
        self.parquet.create_file_opener(store, config, partition)
    }

    fn create_morselizer(
        &self,
        store: Arc<dyn ObjectStore>,
        config: &FileScanConfig,
        partition: usize,
    ) -> DfResult<Box<dyn Morselizer>> {
        let every = self.parquet.create_morselizer(Arc::clone(&store), config, partition)?;
        let (conditions, others) = self.conditions();
        let Some(parquet) = self.parquet.downcast_ref::<ParquetSource>().filter(|_| !conditions.is_empty()) else {
            return Ok(every);
        };
        let schema = self.parquet.table_schema().file_schema();
        let conditions = conditions
            .iter()
            .map(|(column, of_it)| OfColumn::new(of_it, column, schema))
            .collect::<DfResult<Vec<_>>>()?;
        let with = |conditions: &[Arc<dyn PhysicalExpr>]| {
            let of_others = conjunction(conditions.iter().cloned());
            parquet.with_predicate(of_others).create_morselizer(Arc::clone(&store), config, partition)
        };
        let of_time = |e: &Arc<dyn PhysicalExpr>| Bound::of(e).filter(|b| Some(&b.column) == self.time.as_ref());
        let times: Vec<Bound> = others.iter().filter_map(of_time).collect();
        let timeless: Vec<_> = others.iter().filter(|e| of_time(e).is_none()).cloned().collect();
        Ok(Box::new(Lookup {
            every: every.into(),
            others: with(&others)?.into(),
            timeless: with(&timeless)?.into(),
            rows: Arc::new(Rows {
                schema: Arc::clone(schema),
                conditions,
                times,
                files: Arc::clone(&self.files),
                metrics: self.parquet.metrics().clone(),
                cached: self.cached,
                kept: Arc::clone(&self.kept),
                pruned: MetricBuilder::new(self.parquet.metrics())
                    .pruning_metrics("row_groups_pruned_statistics", partition),
                lookups: MetricBuilder::new(self.parquet.metrics()).counter("series_row_lookups", partition),
                partition,
            }),
        }))
    }

    fn table_schema(&self) -> &TableSchema {
        self.parquet.table_schema()
    }

    fn with_batch_size(&self, batch_size: usize) -> Arc<dyn FileSource> {
        self.with(self.parquet.with_batch_size(batch_size))
    }

    fn filter(&self) -> Option<Arc<dyn PhysicalExpr>> {
        self.parquet.filter()
    }

    fn projection(&self) -> Option<&ProjectionExprs> {
        self.parquet.projection()
    }

    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        self.parquet.metrics()
    }

    fn file_type(&self) -> &str {
        self.parquet.file_type()
    }

    fn fmt_extra(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (conditions, _) = self.conditions();
        if !conditions.is_empty() && !matches!(t, DisplayFormatType::TreeRender) {
            let columns: Vec<_> = conditions.iter().map(|(column, _)| column.as_str()).collect();
            write!(f, ", rows_by=[{}]", columns.join(", "))?;
        }
        self.parquet.fmt_extra(t, f)
    }

    fn supports_repartitioning(&self) -> bool {
        self.parquet.supports_repartitioning()
    }

    fn try_pushdown_filters(
        &self,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        config: &ConfigOptions,
    ) -> DfResult<FilterPushdownPropagation<Arc<dyn FileSource>>> {
        let pushed = self.parquet.try_pushdown_filters(filters, config)?;
        let updated_node = pushed.updated_node.map(|parquet| self.with(parquet));
        Ok(FilterPushdownPropagation { filters: pushed.filters, updated_node })
    }

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
        properties: &EquivalenceProperties,
    ) -> DfResult<SortOrderPushdownResult<Arc<dyn FileSource>>> {
        Ok(self.parquet.try_pushdown_sort(order, properties)?.map(|parquet| self.with(parquet)))
    }

    fn reorder_files(&self, files: Vec<PartitionedFile>) -> Vec<PartitionedFile> {
        self.parquet.reorder_files(files)
    }

    fn try_pushdown_projection(&self, projection: &ProjectionExprs) -> DfResult<Option<Arc<dyn FileSource>>> {
        Ok(self.parquet.try_pushdown_projection(projection)?.map(|parquet| self.with(parquet)))
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        self.parquet.apply_expressions(f)
    }
}

/// Opens the files of a partition of the scan.
struct Lookup {
    /// With all conditions, for a file that [`Rows`] can't look at.
    every: Arc<dyn Morselizer>,
    /// Without those of the series.
    others: Arc<dyn Morselizer>,
    /// And without those of the time.
    timeless: Arc<dyn Morselizer>,
    rows: Arc<Rows>,
}

impl fmt::Debug for Lookup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lookup").field("others", &self.others).finish_non_exhaustive()
    }
}

impl Morselizer for Lookup {
    fn plan_file(&self, file: PartitionedFile) -> DfResult<Box<dyn MorselPlanner>> {
        let Some(readable) = self.rows.readable(&file)? else { return self.every.plan_file(file) };
        let then = if readable.in_time { &self.timeless } else { &self.others };
        Ok(Box::new(Find { rows: Arc::clone(&self.rows), readable, then: Arc::clone(then), file }))
    }
}

/// Finds the rows of a file, and has `then` read them.
struct Find {
    rows: Arc<Rows>,
    readable: Readable,
    then: Arc<dyn Morselizer>,
    file: PartitionedFile,
}

impl fmt::Debug for Find {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Find").field("file", &self.file.object_meta.location).finish_non_exhaustive()
    }
}

impl MorselPlanner for Find {
    fn plan(self: Box<Self>) -> DfResult<Option<MorselPlan>> {
        let Self { rows, readable, then, mut file } = *self;
        Ok(Some(MorselPlan::new().with_pending_planner(async move {
            let plan = rows.find(readable, &file).await?;
            // The plan already has only the row groups of the range.
            file.range = None;
            then.plan_file(file.with_extension(plan))
        })))
    }
}

/// A condition on a column of the series.
struct OfColumn {
    field: FieldRef,
    /// On a batch that has only that column.
    condition: Arc<dyn PhysicalExpr>,
}

impl OfColumn {
    fn new(condition: &Arc<dyn PhysicalExpr>, column: &str, schema: &SchemaRef) -> DfResult<Self> {
        let field = Arc::new(schema.field_with_name(column)?.clone());
        let alone = Schema::new(vec![Arc::clone(&field)]);
        Ok(Self { field, condition: reassign_expr_columns(Arc::clone(condition), &alone)? })
    }
}

/// `column op value`, for an `op` of an order.
struct Bound {
    column: String,
    op: Operator,
    value: ScalarValue,
}

impl Bound {
    fn of(condition: &Arc<dyn PhysicalExpr>) -> Option<Self> {
        let binary = condition.downcast_ref::<BinaryExpr>()?;
        let column = binary.left().downcast_ref::<Column>()?.name().to_owned();
        let value = binary.right().downcast_ref::<Literal>()?.value().clone();
        let op = *binary.op();
        matches!(op, Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq).then_some(Self {
            column,
            op,
            value,
        })
    }

    /// The statistics of its column in a file with the columns `written`; `None` if they don't compare with its value.
    fn statistics<'a>(
        &self,
        footer: &'a ParquetMetaData,
        written: &Schema,
        schema: &'a Schema,
    ) -> Option<StatisticsConverter<'a>> {
        let in_table = schema.field_with_name(&self.column).ok()?.data_type();
        let same = match (in_table, written.field_with_name(&self.column).ok()?.data_type()) {
            (DataType::Timestamp(unit, _), DataType::Timestamp(of_file, _)) => unit == of_file,
            (in_table, of_file) => in_table == of_file,
        };
        if same && *in_table == self.value.data_type() { statistics(footer, schema, &self.column) } else { None }
    }

    fn is_upper(&self) -> bool {
        matches!(self.op, Operator::Lt | Operator::LtEq)
    }

    /// Whether `values[i]` is within the bound; `None` if that isn't known.
    fn has(&self, values: &ArrayRef, i: usize) -> Option<bool> {
        let value = ScalarValue::try_from_array(values, i).ok().filter(|value| !value.is_null())?;
        let order = value.partial_cmp(&self.value)?;
        let beyond = if self.is_upper() { order.is_lt() } else { order.is_gt() };
        Some(beyond || order.is_eq() && matches!(self.op, Operator::LtEq | Operator::GtEq))
    }

    /// Whether all rows of the row groups are within the bound.
    fn holds(&self, statistics: &StatisticsConverter<'_>, groups: &[&RowGroupMetaData]) -> bool {
        let groups = || groups.iter().copied();
        let Ok(nulls) = statistics.row_group_null_counts(groups()) else { return false };
        if nulls.null_count() > 0 || nulls.values().iter().any(|&n| n > 0) {
            return false;
        }
        let farthest =
            if self.is_upper() { statistics.row_group_maxes(groups()) } else { statistics.row_group_mins(groups()) };
        farthest.is_ok_and(|ends| (0..ends.len()).all(|i| self.has(&ends, i) == Some(true)))
    }

    /// Leaves out the row groups and pages without a row within the bound.
    fn prune(&self, statistics: &StatisticsConverter<'_>, footer: &ParquetMetaData, groups: &mut [RowGroupAccess]) {
        let all = footer.row_groups();
        let nearest = if self.is_upper() { statistics.row_group_mins(all) } else { statistics.row_group_maxes(all) };
        let Ok(nearest) = nearest else { return };
        for (i, access) in groups.iter_mut().enumerate().filter(|(_, access)| access.should_scan()) {
            if self.has(&nearest, i) == Some(false) {
                *access = RowGroupAccess::Skip;
            } else if let Some(pages) = self.pages(statistics, footer, i) {
                let rows = match access {
                    RowGroupAccess::Selection(rows) => rows.intersection(&pages),
                    _ => pages,
                };
                *access = if rows.selects_any() { RowGroupAccess::Selection(rows) } else { RowGroupAccess::Skip };
            }
        }
    }

    /// The pages of a row group that may have a row within the bound; `None` if the file has no index of its pages.
    fn pages(&self, statistics: &StatisticsConverter<'_>, footer: &ParquetMetaData, i: usize) -> Option<RowSelection> {
        let (columns, offsets) = footer.column_index().zip(footer.offset_index())?;
        let nearest = if self.is_upper() {
            statistics.data_page_mins(columns, offsets, [&i]).ok()?
        } else {
            statistics.data_page_maxes(columns, offsets, [&i]).ok()?
        };
        let counts = statistics.data_page_row_counts(offsets, footer.row_groups(), [&i]).ok()??;
        let selectors = counts.values().iter().enumerate().map(|(page, &rows)| {
            let rows = usize::try_from(rows).ok()?;
            let none = self.has(&nearest, page) == Some(false);
            Some(if none { RowSelector::skip(rows) } else { RowSelector::select(rows) })
        });
        Some(RowSelection::from(selectors.collect::<Option<Vec<_>>>()?))
    }
}

/// Looks up which rows of a file the conditions on the series keep.
struct Rows {
    /// The table's columns in its files.
    schema: SchemaRef,
    conditions: Vec<OfColumn>,
    times: Vec<Bound>,
    files: Arc<ScanFiles>,
    metrics: ExecutionPlanMetricsSet,
    partition: usize,
    cached: bool,
    /// Of files, or of their parts if several partitions read one, for `EXPLAIN ANALYZE`.
    lookups: Count,
    /// The row groups left out by their times, which the scan doesn't see and can't count.
    pruned: PruningMetrics,
    /// What the last dictionary said, of all partitions of the scan.
    kept: Arc<Mutex<Kept>>,
}

/// A file whose columns of the series can be read by themselves.
struct Readable {
    metadata: ArrowReaderMetadata,
    /// The positions of their columns in the file.
    columns: Vec<usize>,
    /// What to read of each row group, before the lookup.
    groups: Vec<RowGroupAccess>,
    /// Whether the conditions on the time hold for each row of these.
    in_time: bool,
}

impl Rows {
    /// The file with the texts of the series as numbers; `None` if it has a column in another type than the table, or
    /// too few rows for a lookup to pay.
    fn readable(&self, file: &PartitionedFile) -> DfResult<Option<Readable>> {
        let Some(footer) = self.files.footer(&file.object_meta.location) else { return Ok(None) };
        // Of the whole file, though other partitions may read parts of it: they all wait at the same time.
        let plan = file.extensions.get::<ParquetAccessPlan>().cloned();
        let mut groups = plan.unwrap_or_else(|| ParquetAccessPlan::new_all(footer.num_row_groups())).into_inner();
        let small = self.cached && file.object_meta.size <= SMALL_FILE;
        let many = if small { MANY_ROWS_OF_SMALL } else { MANY_ROWS };
        if rows_of(&footer, &groups) < many {
            return Ok(None);
        }
        let as_written = ArrowReaderMetadata::try_new(Arc::clone(&footer), ArrowReaderOptions::new())?;
        let planned = groups.clone();
        let statistics = |bound: &Bound| bound.statistics(&footer, as_written.schema(), &self.schema);
        for (bound, statistics) in self.times.iter().filter_map(|bound| Some((bound, statistics(bound)?))) {
            bound.prune(&statistics, &footer, &mut groups);
        }
        if rows_of(&footer, &groups) < many {
            return Ok(None);
        }
        let planned = Self::in_range(planned, &footer, file);
        let groups = Self::in_range(groups, &footer, file);
        let left: Vec<&RowGroupMetaData> = read_of(&footer, &groups).collect();
        let in_time = self.times.iter().all(|bound| statistics(bound).is_some_and(|s| bound.holds(&s, &left)));
        let pruned = read_of(&footer, &planned).count() - left.len();
        let mut fields = as_written.schema().fields().to_vec();
        let mut columns = vec![];
        for OfColumn { field, .. } in &self.conditions {
            let Some(i) = fields.iter().position(|f| f.name() == field.name()) else { return Ok(None) };
            let same = match fields[i].data_type() {
                DataType::Dictionary(_, values) => columns.contains(&i) && **values == *field.data_type(),
                t => t == field.data_type() && !t.is_nested(),
            };
            if !same {
                return Ok(None);
            }
            if field.data_type().is_string() {
                let numbers = DataType::Dictionary(Box::new(DataType::Int32), Box::new(field.data_type().clone()));
                fields[i] = Arc::new(fields[i].as_ref().clone().with_data_type(numbers));
            }
            columns.push(i);
        }
        let schema = Arc::new(Schema::new_with_metadata(fields, as_written.schema().metadata().clone()));
        let metadata = ArrowReaderMetadata::try_new(footer, ArrowReaderOptions::new().with_schema(schema))?;
        self.pruned.add_pruned(pruned);
        Ok(Some(Readable { metadata, columns, groups, in_time }))
    }

    /// What to read of each row group, and none of those outside the file's range.
    fn in_range(
        mut groups: Vec<RowGroupAccess>,
        footer: &ParquetMetaData,
        file: &PartitionedFile,
    ) -> Vec<RowGroupAccess> {
        if let Some(range) = &file.range {
            for (access, group) in groups.iter_mut().zip(footer.row_groups()) {
                // Each row group is in the range that its first page begins in.
                let first = group.column(0);
                let offset = first.dictionary_page_offset().unwrap_or_else(|| first.data_page_offset());
                if !(range.start..range.end).contains(&offset) {
                    *access = RowGroupAccess::Skip;
                }
            }
        }
        groups
    }

    /// The rows that all conditions on the series keep.
    async fn find(&self, readable: Readable, file: &PartitionedFile) -> DfResult<ParquetAccessPlan> {
        self.lookups.add(1);
        let Readable { metadata, columns, mut groups, .. } = readable;
        let footer = Arc::clone(metadata.metadata());
        let rows = |i: usize| usize::try_from(footer.row_group(i).num_rows()).unwrap_or(0);
        let read: Vec<usize> = (0..groups.len()).filter(|&i| groups[i].should_scan()).collect();
        if read.is_empty() {
            return Ok(ParquetAccessPlan::new(groups));
        }
        let mut before = vec![];
        for &i in &read {
            match &groups[i] {
                RowGroupAccess::Selection(selection) => before.extend(selection.iter().copied()),
                _ => before.push(RowSelector::select(rows(i))),
            }
        }
        let before = RowSelection::from(before);
        let reader: Box<dyn AsyncFileReader> =
            self.files.create_reader(self.partition, file.clone(), None, &self.metrics)?;
        let mask = ProjectionMask::roots(footer.file_metadata().schema_descr(), columns);
        let batches = ParquetRecordBatchStreamBuilder::new_with_metadata(reader, metadata)
            .with_projection(mask)
            .with_row_groups(read.clone())
            .with_row_selection(before.clone())
            .with_batch_size(BATCH)
            .build()?
            .boxed();
        let mut dictionaries: Kept = vec![None; self.conditions.len()];
        let keeps = batches
            .map_err(DataFusionError::from)
            .and_then(|batch| futures::future::ready(self.keeps(&batch, &mut dictionaries)))
            .try_collect::<Vec<BooleanArray>>()
            .await?;
        let mut found = before.and_then(&RowSelection::from_filters(&keeps));
        for i in read {
            let of_group = found.split_off(rows(i));
            groups[i] = if of_group.selects_any() { RowGroupAccess::Selection(of_group) } else { RowGroupAccess::Skip };
        }
        Ok(ParquetAccessPlan::new(groups))
    }

    /// Which texts of the dictionary `values` condition `i` keeps. The files of a table often have the same one, and then
    /// what was found for another file is right for this one too.
    fn kept_texts(&self, i: usize, values: &ArrayRef) -> DfResult<Arc<Vec<bool>>> {
        let known = || self.kept.lock().unwrap_or_else(PoisonError::into_inner);
        let last = known().get(i).cloned().flatten();
        if let Some((_, keep)) = last.filter(|(of, _)| of.len() == values.len() && of == values) {
            return Ok(keep);
        }
        let OfColumn { field, condition } = &self.conditions[i];
        let keep = evaluate(field, condition, Arc::clone(values))?;
        let keep = Arc::new(keep.iter().map(|keep| keep == Some(true)).collect::<Vec<_>>());
        let mut known = known();
        known.resize(self.conditions.len(), None);
        known[i] = Some((Arc::clone(values), Arc::clone(&keep)));
        Ok(keep)
    }

    /// Which rows of `batch`, which has the columns of the conditions, they all keep. `dictionaries` has what each
    /// condition said of the dictionary before: a row group has one.
    fn keeps(&self, batch: &RecordBatch, dictionaries: &mut Kept) -> DfResult<BooleanArray> {
        let mut all: Option<BooleanArray> = None;
        for (i, (OfColumn { field, condition }, known)) in self.conditions.iter().zip(dictionaries).enumerate() {
            let missing = || DataFusionError::Internal(format!("the column {} wasn't read", field.name()));
            let column = batch.column_by_name(field.name()).ok_or_else(missing)?;
            let keep = if let Some(numbers) = column.as_dictionary_opt::<Int32Type>() {
                let values = numbers.values();
                let keep = match known {
                    Some((of, keep)) if Arc::ptr_eq(of, values) => keep,
                    _ => &mut known.insert((Arc::clone(values), self.kept_texts(i, values)?)).1,
                };
                of_numbers(numbers.keys(), keep)
            } else {
                of_runs(field, condition, column)?
            };
            all = Some(match all {
                Some(others) => and(&others, &keep)?,
                None => keep,
            });
        }
        Ok(all.unwrap_or_else(|| BooleanArray::new(BooleanBuffer::new_set(batch.num_rows()), None)))
    }
}

/// The texts of a dictionary and which of them each condition keeps, by the place of the condition.
type Kept = Vec<Option<(ArrayRef, Arc<Vec<bool>>)>>;

/// The row groups of which something is to be read.
fn read_of<'a>(
    footer: &'a ParquetMetaData,
    groups: &'a [RowGroupAccess],
) -> impl Iterator<Item = &'a RowGroupMetaData> {
    footer.row_groups().iter().zip(groups).filter(|(_, access)| access.should_scan()).map(|(group, _)| group)
}

/// How many rows are to be read of a file.
fn rows_of(footer: &ParquetMetaData, groups: &[RowGroupAccess]) -> usize {
    let rows = footer.row_groups().iter().zip(groups).map(|(group, access)| match access {
        RowGroupAccess::Skip => 0,
        RowGroupAccess::Scan => usize::try_from(group.num_rows()).unwrap_or(0),
        RowGroupAccess::Selection(rows) => rows.row_count(),
    });
    rows.sum()
}

/// Whether `condition` keeps each of `values` of the column `field`.
fn evaluate(field: &FieldRef, condition: &Arc<dyn PhysicalExpr>, values: ArrayRef) -> DfResult<BooleanArray> {
    let rows = values.len();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![Arc::clone(field)])), vec![values])?;
    Ok(condition.evaluate(&batch)?.into_array(rows)?.as_boolean().clone())
}

/// The rows whose number in the dictionary is one to keep. Those without a text aren't equal to any.
fn of_numbers(numbers: &PrimitiveArray<Int32Type>, keep: &[bool]) -> BooleanArray {
    let kept = BooleanBuffer::collect_bool(numbers.len(), |i| {
        numbers.is_valid(i) && usize::try_from(numbers.value(i)).is_ok_and(|n| keep[n])
    });
    BooleanArray::new(kept, None)
}

/// Whether `condition` keeps each row of `column`, checked once for each run of equal values.
fn of_runs(field: &FieldRef, condition: &Arc<dyn PhysicalExpr>, column: &ArrayRef) -> DfResult<BooleanArray> {
    let runs: Vec<Range<usize>> = arrow::compute::partition(&[Arc::clone(column)])?.ranges();
    let starts: arrow::array::UInt64Array = runs.iter().map(|run| run.start as u64).collect();
    let kept = evaluate(field, condition, take(column, &starts, None)?)?;
    let mut rows = arrow::array::BooleanBufferBuilder::new(column.len());
    for (run, keep) in runs.iter().zip(&kept) {
        rows.append_n(run.len(), keep == Some(true));
    }
    Ok(BooleanArray::new(rows.finish(), None))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::ops::Range;
    use std::sync::Arc;

    use arrow::array::{
        ArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
    };

    use crate::testing::{T0, answer, change_fields, no_maintenance, opts};
    use crate::{Lake, Session, TableOptions, property};

    const MINUTE: i64 = 60_000_000;
    const TAGS: i64 = 100;

    /// 1,000 minutes of each tag, of lines 0 to 3, from minute `from` on. Every tenth tag has no name.
    fn minutes(from: i64, value: f64) -> RecordBatch {
        readings(TAGS, from..from + 1000, MINUTE, value)
    }

    /// A reading of each tag at each of `times`, which are so many of `unit` after the start.
    fn readings(tags: i64, times: Range<i64>, unit: i64, value: f64) -> RecordBatch {
        let rows = || (0..tags).flat_map(|tag| times.clone().map(move |time| (tag, time)));
        let time = TimestampMicrosecondArray::from_iter_values(rows().map(|(_, time)| T0 + time * unit));
        let tag: StringArray = rows().map(|(tag, _)| (tag % 10 != 9).then(|| format!("tag-{tag:02}"))).collect();
        let line = Int32Array::from_iter_values(rows().map(|(tag, _)| i32::try_from(tag % 4).unwrap()));
        let value = Float64Array::from_iter_values(rows().map(|(tag, time)| value + (tag * 7 + time) as f64));
        RecordBatch::try_from_iter_with_nullable([
            ("time", Arc::new(time.with_timezone("UTC")) as ArrayRef, false),
            ("tag", Arc::new(tag) as ArrayRef, true),
            ("line", Arc::new(line) as ArrayRef, true),
            ("value", Arc::new(value) as ArrayRef, true),
        ])
        .unwrap()
    }

    fn cached() -> HashMap<String, String> {
        HashMap::from([("timelake_cache".to_owned(), "memory".to_owned())])
    }

    /// A lake with a cache, and `iot.r` with two files of which the second has half of the first one's minutes again.
    async fn lake(folder: &std::path::Path, key: &[&str], properties: &[(&str, &str)]) -> Lake {
        let lake = Lake::open(folder.to_str().unwrap(), cached()).unwrap();
        let mut o = TableOptions { series_key: key.iter().map(ToString::to_string).collect(), ..opts() };
        o.properties.extend(properties.iter().map(|(name, value)| ((*name).to_owned(), (*value).to_owned())));
        let first = minutes(0, 0.0);
        let table = lake.create_table("iot.r", &first.schema(), o).await.unwrap();
        let (table, _) = table.append(&[first], no_maintenance()).await.unwrap();
        table.append(&[minutes(500, 0.5)], no_maintenance()).await.unwrap();
        lake
    }

    async fn session(lake: &Lake, settings: &[&str]) -> Session {
        let session = Session::new(lake.clone());
        for setting in settings {
            session.sql(&format!("SET {setting}")).await.unwrap();
        }
        session
    }

    /// How many lookups a query did, at least one for each file or part of one.
    async fn looked_up(session: &Session, sql: &str) -> usize {
        let plan = answer(session, &format!("EXPLAIN ANALYZE {sql}")).await.unwrap();
        let counts = plan.split("series_row_lookups=").skip(1);
        counts.map(|rest| rest.split(|c: char| !c.is_ascii_digit()).next().unwrap().parse::<usize>().unwrap()).sum()
    }

    fn some_tags() -> String {
        (0..TAGS).step_by(7).map(|tag| format!("'tag-{tag:02}'")).collect::<Vec<_>>().join(", ")
    }

    /// Conditions on the series, and whether a scan looks up rows with them.
    fn conditions() -> Vec<(String, bool)> {
        let tags = some_tags();
        let all = (0..TAGS).map(|tag| format!("'tag-{tag:02}'")).collect::<Vec<_>>().join(", ");
        let until = |minute: i64| format!("time < to_timestamp_micros({})", T0 + minute * MINUTE);
        vec![
            (format!("tag IN ({tags})"), true),
            (format!("tag IN ({all}) AND line = 2"), true),
            (format!("tag IN ({tags}) AND line IN (0, 3)"), true),
            (format!("tag IN ({tags}) AND value > 300"), true),
            // Holds for all of the first file, and for some of the second.
            (format!("tag IN ({tags}) AND {}", until(1200)), true),
            (format!("tag IN ({tags}, 'none', NULL)"), true),
            (format!("tag IN ({tags}) AND line = 7"), false),
            (format!("tag NOT IN ({tags})"), false),
            (format!("tag IN ({tags}) OR tag IS NULL"), false),
            // One page of each file.
            ("tag = 'tag-50'".to_owned(), false),
        ]
    }

    #[tokio::test]
    async fn answers_are_the_same_with_and_without_the_lookup() {
        for key in [&["tag", "line"][..], &["line", "tag"]] {
            let folder = tempfile::tempdir().unwrap();
            let lake = lake(folder.path(), key, &[]).await;
            for settings in [
                &["timelake.filter_pushdown = false"][..],
                &["timelake.filter_pushdown = true"],
                &["timelake.read_dedup = false"],
                &["timelake.read_dedup_strategy = 'keys-first'"],
                &["timelake.in_list_pruning = false"],
            ] {
                let with = session(&lake, settings).await;
                let without = session(&lake, &[settings, &["timelake.series_row_lookup = false"]].concat()).await;
                for (condition, _) in conditions() {
                    for select in [
                        "SELECT count(*), count(tag), sum(value), sum(line), min(time), max(time) FROM iot.r WHERE",
                        "SELECT tag, line, time_bucket(INTERVAL '1 hour', time) AS b, avg(value), count(*) FROM iot.r \
                         WHERE",
                    ] {
                        let end =
                            if select.contains("bucket") { " GROUP BY tag, line, b ORDER BY tag, line, b" } else { "" };
                        let sql = format!("{select} {condition}{end}");
                        let expected = answer(&without, &sql).await.unwrap();
                        assert_eq!(answer(&with, &sql).await.unwrap(), expected, "{key:?} {settings:?} {sql}");
                    }
                }
                let newest =
                    format!("SELECT * FROM iot.r WHERE tag IN ({}) ORDER BY time DESC, tag LIMIT 40", some_tags());
                let expected = answer(&without, &newest).await.unwrap();
                assert_eq!(answer(&with, &newest).await.unwrap(), expected, "{settings:?}");
            }
        }
    }

    #[tokio::test]
    async fn rows_are_looked_up_where_it_pays() {
        let folder = tempfile::tempdir().unwrap();
        let lake = lake(folder.path(), &["tag", "line"], &[]).await;
        let with = session(&lake, &[]).await;
        let without = session(&lake, &["timelake.series_row_lookup = false"]).await;
        for (condition, pays) in conditions() {
            let sql = format!("SELECT sum(value) FROM iot.r WHERE {condition}");
            assert_eq!(looked_up(&with, &sql).await > 0, pays, "{sql}");
            assert_eq!(looked_up(&without, &sql).await, 0, "{sql}");
        }
        // Without a cache, the lookup of a small file is one more request to wait for.
        let uncached = session(&Lake::open(folder.path().to_str().unwrap(), HashMap::new()).unwrap(), &[]).await;
        let sql = format!("SELECT sum(value) FROM iot.r WHERE tag IN ({})", some_tags());
        assert_eq!(looked_up(&uncached, &sql).await, 0);
    }

    /// Pages of other times don't count, and aren't looked at.
    #[tokio::test]
    async fn a_short_time_is_not_worth_a_lookup() {
        const SECOND: i64 = 1_000_000;
        let folder = tempfile::tempdir().unwrap();
        let lake = Lake::open(folder.path().to_str().unwrap(), cached()).unwrap();
        // 10,000 seconds of each tag, in about 10 pages.
        let rows = readings(10, 0..10_000, SECOND, 0.0);
        let mut o = opts_by_tag();
        o.properties.insert(property::DATA_PAGE_ROWS.into(), "1000".into());
        let table = lake.create_table("iot.r", &rows.schema(), o).await.unwrap();
        table.append(&[rows], no_maintenance()).await.unwrap();
        let with = session(&lake, &[]).await;
        let without = session(&lake, &["timelake.series_row_lookup = false"]).await;
        for (from, until, pays) in [(0, 10_000, true), (0, 1500, false), (8500, 10_000, false), (1000, 9000, true)] {
            let time = |second: i64| format!("to_timestamp_micros({})", T0 + second * SECOND);
            let sql = format!(
                "SELECT count(*), sum(value), min(time), max(time) FROM iot.r WHERE \
                 tag IN ('tag-00', 'tag-01', 'tag-02', 'tag-03', 'tag-04', 'tag-05', 'tag-06', 'tag-07', 'tag-08') \
                 AND time >= {} AND time < {}",
                time(from),
                time(until)
            );
            assert_eq!(looked_up(&with, &sql).await > 0, pays, "{from} to {until}");
            assert_eq!(answer(&with, &sql).await.unwrap(), answer(&without, &sql).await.unwrap(), "{from} to {until}");
        }
    }

    /// The bounds of the time are those of its own column, also in a file that has it in another place than the table.
    #[tokio::test]
    async fn times_are_found_in_files_with_columns_dropped_since() {
        let folder = tempfile::tempdir().unwrap();
        let lake = Lake::open(folder.path().to_str().unwrap(), cached()).unwrap();
        let rows = minutes(0, 0.0);
        // A column before the time with low numbers: as times, they are all before any limit.
        let low: ArrayRef = Arc::new(Int64Array::from_iter_values(0..i64::try_from(rows.num_rows()).unwrap()));
        let mut columns = vec![("low", low, true)];
        let schema = rows.schema();
        columns.extend(
            schema
                .fields()
                .iter()
                .zip(rows.columns())
                .map(|(f, c)| (f.name().as_str(), Arc::clone(c), f.is_nullable())),
        );
        let rows = RecordBatch::try_from_iter_with_nullable(columns).unwrap();
        let table = lake.create_table("iot.r", &rows.schema(), opts_by_tag()).await.unwrap();
        let (table, _) = table.append(&[rows], no_maintenance()).await.unwrap();
        // As another engine drops it.
        change_fields(&table, |fields| drop(fields.remove(0))).await;
        let lake = Lake::open(folder.path().to_str().unwrap(), cached()).unwrap();
        let s = session(&lake, &[]).await;
        let sql = format!(
            "SELECT count(*) AS n FROM iot.r WHERE tag IN ({}) AND time < to_timestamp_micros({})",
            some_tags(),
            T0 + 300 * MINUTE
        );
        assert!(looked_up(&s, &sql).await > 0);
        // 14 tags with a name.
        let rows = answer(&s, &sql).await.unwrap();
        assert!(rows.contains("| 4200 |"), "{rows}");
    }

    fn opts_by_tag() -> TableOptions {
        TableOptions { series_key: vec!["tag".into(), "line".into()], ..opts() }
    }

    /// Row groups are read by several partitions of a scan, each by its range of the file.
    #[tokio::test]
    async fn each_row_group_is_read_once() {
        let folder = tempfile::tempdir().unwrap();
        let lake = lake(folder.path(), &["tag", "line"], &[(property::ROW_GROUP_ROWS, "9000")]).await;
        for partitions in [1, 3, 16] {
            let partitions = format!("datafusion.execution.target_partitions = {partitions}");
            let small = "datafusion.optimizer.repartition_file_min_size = 0";
            let s = session(&lake, &[&partitions, small, "timelake.read_dedup = false"]).await;
            let sql = format!("SELECT count(*) AS n FROM iot.r WHERE tag IN ({})", some_tags());
            // 15 tags, of which 49 has no name, in two files.
            assert!(answer(&s, &sql).await.unwrap().contains("| 28000 |"), "{partitions}");
            assert!(looked_up(&s, &sql).await >= 2, "{partitions}");
        }
    }

    /// So are those of a file that is merged with another one, also if the first ones and some in the middle have none of
    /// the series, and if a series goes on in the next part. Older copies stay out, by whichever strategy.
    #[tokio::test]
    async fn a_large_file_is_merged_in_parts() {
        let folder = tempfile::tempdir().unwrap();
        let lake = lake(folder.path(), &["tag", "line"], &[(property::ROW_GROUP_ROWS, "7500")]).await;
        let tags = (20..46).chain(70..99).map(|tag| format!("'tag-{tag:02}'")).collect::<Vec<_>>().join(", ");
        let sql = format!(
            "SELECT tag, count(*) AS n, sum(value) AS v FROM iot.r WHERE tag IN ({tags}) GROUP BY tag ORDER BY tag"
        );
        let plain =
            session(&lake, &["timelake.series_row_lookup = false", "timelake.read_dedup_in_parts = false"]).await;
        let expected = answer(&plain, &sql).await.unwrap();
        for (partitions, strategy) in [1, 3, 16].into_iter().flat_map(|n| [(n, "merge"), (n, "keys-first")]) {
            let target = format!("datafusion.execution.target_partitions = {partitions}");
            let strategy = format!("timelake.read_dedup_strategy = '{strategy}'");
            // DataFusion would split them as well.
            let unsplit = "datafusion.optimizer.repartition_file_scans = false";
            let whole = session(&lake, &[&target, &strategy, unsplit, "timelake.read_dedup_in_parts = false"]).await;
            let parts = session(&lake, &[&target, &strategy, unsplit]).await;
            let context = format!("{target}, {strategy}");
            assert_eq!(answer(&whole, &sql).await.unwrap(), expected, "{context}");
            assert_eq!(answer(&parts, &sql).await.unwrap(), expected, "{context}");
            let (whole, parts) = (looked_up(&whole, &sql).await, looked_up(&parts, &sql).await);
            assert!(if partitions == 1 { parts == whole } else { parts > whole }, "{context}: {parts}, {whole}");
            // Each file has 14 row groups.
            assert!(!context.contains("merge") || parts < 28, "{context}: {parts}");
        }
    }
}
