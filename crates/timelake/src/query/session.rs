use std::fmt;
use std::sync::{Arc, PoisonError};
use std::time::{Duration, Instant};

use arrow::array::{ArrayRef, BooleanArray, RecordBatch, StringArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::tree_node::TransformedResult;
use datafusion::common::{DFSchema, TableReference};
use datafusion::config::ConfigOptions;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::functions_window::expr_fn::row_number;
use datafusion::logical_expr::{AggregateUDF, Expr, ExprFunctionExt, LogicalPlan};
use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;
use datafusion::prelude::{DataFrame, SessionConfig, SessionContext, ident, lit};
use datafusion::sql::sqlparser::dialect::{Dialect, dialect_from_str};

use super::CATALOG;
use super::catalog::{INFORMATION_SCHEMA, LakeCatalog};
use super::decimal_literals::decimal_literals;
use super::depth::{self, MaxDepth};
use super::external_files::ParquetFiles;
use super::join_keys::keeping_join_keys;
use super::join_waits::NoWaitForSkipped;
use super::limits::{QueryLimits, SessionMemory, check_time_buckets, query_timeout, within};
use super::map_entries::split_map_entries;
use super::one_side_orders::forgetting_order;
use super::provider::{TimelakeProvider, keys_known};
use super::query_stats::{PlanCounters, QueryResult, ScanStats, Shared};
use super::rewrite::LatestRewrite;
use super::rollup::{definition_of, refresh_session, rollup_frame};
use super::route::{RollupRewrite, RouteMap, prepare};
use super::settings::{SessionSettings, VERSION_CHECK_INTERVAL, session};
use super::statement::{self, Options, RollupStatement, Statement, only};
use super::time_zones::{AtTimeZone, utc_without_zone};
use super::true_keys::{TrueKeys, TrueKeysInFrom, relying_on_true_keys};
use crate::error::{Error, Result};
use crate::lake::Lake;
use crate::lvi;
use crate::rollup::{Definition, Limits, New, Part, Refresh};
use crate::{Chunk, TableOptions, parse_duration, property};
use crate::{DEFAULT_NAMESPACE, Table, TableName};
use timelake_format::rollup::{FunctionFamily, Weight};

/// Name of the helper column of [`Session::latest`]'s fallback query.
const ROW_NUMBER: &str = "__timelake_row_number";
/// Scan partitions per core on remote object storage, where scans wait on requests, not CPU.
const REMOTE_PARTITIONS_PER_CORE: usize = 4;
const MIN_REMOTE_PARTITIONS: usize = 32;

/// A SQL session over a lake. Tables are addressed as `namespace.table` (or just `table` in the
/// `default` namespace) and always read at their latest committed version.
///
/// ```no_run
/// # async fn demo(lake: timelake::Lake) -> timelake::Result<()> {
/// let session = timelake::Session::new(lake);
/// let batches = session.sql("SELECT count(*) FROM iot.readings").await?.collect().await?;
/// # Ok(()) }
/// ```
#[derive(Clone)]
pub struct Session {
    lake: Lake,
    ctx: SessionContext,
    catalog: Arc<LakeCatalog>,
    /// What rollup routing may use, worked out before each query is planned.
    pub(super) routes: RouteMap,
    memory: SessionMemory,
}

impl Session {
    /// A session with DataFusion's default configuration.
    pub fn new(lake: Lake) -> Self {
        let config = Self::config();
        #[cfg(test)]
        let config = crate::testing::in_parts(config);
        Self::with_config(lake, config)
    }

    /// DataFusion's default configuration with Timelake's own defaults, and with its settings registered, so `timelake.*`
    /// keys can be set on it ([`SessionSettings`]).
    ///
    /// The default number of partitions depends on the lake, so until there is a session it is 0: one per core on local
    /// disk, and four per core, at least 32, on object storage. A number set here counts, whatever it is.
    pub fn config() -> SessionConfig {
        let mut config = SessionConfig::new().with_option_extension(SessionSettings::default());
        config.options_mut().execution.target_partitions = PARTITIONS_BY_STORAGE;
        config.options_mut().optimizer.repartition_file_min_size = FILE_MIN_SIZE;
        config
    }

    /// A session with a custom DataFusion configuration, best one from [`Session::config`], which has Timelake's defaults.
    /// Its default schema, if set, is the namespace unqualified table names resolve in.
    pub fn with_config(lake: Lake, config: SessionConfig) -> Self {
        let config = session_config(&lake, config);
        let routes = RouteMap::default();
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_expr_planners(vec![Arc::new(AtTimeZone)])
            .with_default_features()
            .with_analyzer_rules(depth::analyzer_rules())
            .with_optimizer_rules(relying_on_true_keys(keeping_join_keys(depth::optimizer_rules())))
            .with_relation_planners(vec![Arc::new(TrueKeysInFrom)])
            .with_physical_optimizer_rules(forgetting_order(PhysicalOptimizer::new().rules))
            .with_physical_optimizer_rule(Arc::new(NoWaitForSkipped))
            .with_optimizer_rule(Arc::new(LatestRewrite))
            .with_optimizer_rule(Arc::new(super::newest::NewestFirst))
            // Before the rule that sorts readings: rollups answer aggregates of a scan, not of rows that are sorted.
            .with_optimizer_rule(Arc::new(RollupRewrite { routes: routes.clone() }))
            .with_optimizer_rule(Arc::new(super::series_order::SeriesOrder))
            .with_optimizer_rule(Arc::new(super::shared_state::SharedState))
            .with_optimizer_rule(Arc::new(super::asof::AsofFilterPushdown))
            .with_analyzer_rule(Arc::new(super::asof::AsofRule))
            .with_analyzer_rule(Arc::new(TrueKeys))
            .with_query_planner(Arc::new(Planner))
            .with_table_factory("PARQUET", Arc::new(ParquetFiles))
            .build();
        let ctx = SessionContext::new_with_state(state);
        ctx.register_object_store(lake.storage().url(), lake.storage().object_store());
        let catalog = Arc::new(LakeCatalog::new(lake.clone()));
        ctx.register_catalog(CATALOG, catalog.clone());
        register_functions(&ctx);
        Self { lake, ctx, catalog, routes, memory: SessionMemory::default() }
    }

    /// The lake this session reads.
    pub fn lake(&self) -> &Lake {
        &self.lake
    }

    /// The underlying DataFusion context, for registering more tables or functions.
    pub fn context(&self) -> &SessionContext {
        &self.ctx
    }

    /// Plans one SQL statement.
    pub async fn sql(&self, sql: &str) -> Result<DataFrame> {
        let statement = only(self.parse(sql)?).ok_or_else(|| Error::invalid("expected one SQL statement"))?;
        self.execute(statement).await
    }

    /// Runs one SQL statement and counts what it read (see [`Self::execute_with_stats`]).
    pub async fn sql_with_stats(&self, sql: &str) -> Result<QueryResult> {
        let statement = only(self.parse(sql)?).ok_or_else(|| Error::invalid("expected one SQL statement"))?;
        self.execute_with_stats(statement).await
    }

    /// Splits SQL text into statements (so a `;` inside a string literal or comment doesn't
    /// split), for running a script one statement at a time with [`Self::execute`].
    pub fn parse(&self, sql: &str) -> Result<Vec<Statement>> {
        self.with_options(|options| parse(options, sql))
    }

    /// Plans the SQL expression `sql`, such as a condition, on rows with the columns of `schema`.
    pub fn expression(&self, sql: &str, schema: &DFSchema) -> Result<Expr> {
        let (state, max_depth) = (self.ctx.state(), self.max_depth());
        let tokens = statement::tokens(sql, dialect(state.config().options())?.as_ref())?;
        depth::parsing(max_depth.check_tokens(&tokens)?, || {
            let mut parsed = state.sql_to_expr_with_alias(sql, &state.config().options().sql_parser.dialect)?;
            depth::balance_condition(&mut parsed.expr);
            let steps = max_depth.check_expression(&parsed.expr)?;
            Ok(depth::with_steps(steps, || {
                let expr = state.create_logical_expr_from_sql_expr(parsed, schema)?;
                utc_without_zone(decimal_literals(expr, schema).data()?, schema).data()
            })?)
        })
    }

    /// The limit of the setting `max-query-depth`.
    fn max_depth(&self) -> MaxDepth {
        self.with_options(MaxDepth::of)
    }

    /// Plans one parsed statement. Statements about rollups run here and return a summary.
    pub async fn execute(&self, statement: Statement) -> Result<DataFrame> {
        self.plan(statement, Duration::ZERO).await
    }

    /// Plans `statement` for a query that has already taken `spent` of its timeout.
    async fn plan(&self, statement: Statement, spent: Duration) -> Result<DataFrame> {
        match statement {
            Statement::Sql(s) => self.limited(self.plan_sql(s), spent).await,
            Statement::Rollup(r) => self.execute_rollup(r).await,
        }
    }

    /// Runs one parsed statement and counts what it read: files and row groups, cache hits, and requests. Statements
    /// about rollups count no scan, though `CREATE` and `REFRESH` read the table: only the requests and cache lookups.
    ///
    /// If another program changes a column of the query while it's planned, this plans it again ([`Error::Outdated`]).
    ///
    /// ```no_run
    /// # async fn demo(session: timelake::Session) -> timelake::Result<()> {
    /// for statement in session.parse("SELECT count(*) FROM iot.readings")? {
    ///     let result = session.execute_with_stats(statement).await?;
    ///     println!("{} files pruned", result.stats.scan.files_pruned);
    /// }
    /// # Ok(()) }
    /// ```
    pub async fn execute_with_stats(&self, statement: Statement) -> Result<QueryResult> {
        self.collected(|spent| self.plan(statement.clone(), spent)).await
    }

    /// Runs the query that `plan` makes, and once more if it was outdated. `plan` is told how much of the query's
    /// timeout is gone, so both share one.
    async fn collected<P>(&self, plan: impl Fn(Duration) -> P) -> Result<QueryResult>
    where
        P: Future<Output = Result<DataFrame>>,
    {
        let (before, started) = (Shared::now(&self.lake), tokio::time::Instant::now());
        match self.collect(plan(Duration::ZERO).await?, &before).await {
            Err(Error::Outdated(_)) => self.collect(plan(started.elapsed()).await?, &before).await,
            result => result,
        }
    }

    async fn collect(&self, query: DataFrame, before: &Shared) -> Result<QueryResult> {
        let (mut state, plan) = query.into_parts();
        let schema = Arc::new(plan.schema().as_arrow().clone());
        let planned = Arc::new(PlanCounters::default());
        state.config_mut().set_extension(planned.clone());
        let plan = state.create_physical_plan(&plan).await?;
        let batches = datafusion::physical_plan::collect(plan.clone(), state.task_ctx()).await?;
        let stats = before.until_now(&self.lake, ScanStats::of(&planned, &plan));
        Ok(QueryResult { schema, batches, stats })
    }

    async fn plan_sql(&self, statement: Arc<datafusion::sql::parser::Statement>) -> Result<DataFrame> {
        let steps = self.max_depth().check_statement(&statement)?;
        depth::planning(steps, self.plan_statement(&statement)).await
    }

    async fn plan_statement(&self, statement: &datafusion::sql::parser::Statement) -> Result<DataFrame> {
        let started = Instant::now();
        let tables = self.load_tables(statement).await?;
        let plan = match self.ctx.state().statement_to_plan(statement.clone()).await {
            // It can name a column that a table only has in a newer version. No scan is there to look for one.
            Err(_) if self.lake.any_newer(&tables, started).await? => {
                self.load_tables(statement).await?;
                self.ctx.state().statement_to_plan(statement.clone()).await?
            }
            plan => plan?,
        };
        self.max_depth().check_plan(&plan)?;
        let frame = self.ctx.execute_logical_plan(plan).await?;
        let is_explain = matches!(statement, datafusion::sql::parser::Statement::Explain(e) if !e.options.analyze);
        if !is_explain || !statement::aggregates(statement, self.ctx.state().aggregate_functions()) {
            return Ok(frame);
        }
        self.with_unused_rollups(frame, &tables).await
    }

    /// The rows of an `EXPLAIN`, and one more with the rollups of `tables` that no query uses for now, and why, by the
    /// last [`prepare`].
    async fn with_unused_rollups(&self, explained: DataFrame, tables: &[Table]) -> Result<DataFrame> {
        let unused: Vec<_> = {
            let routes = self.routes.read().unwrap_or_else(PoisonError::into_inner);
            let of = tables.iter().filter_map(|t| routes.get(t.name()));
            of.flat_map(|r| r.unused.iter().map(|(name, problem)| format!("{name}: {problem}"))).collect()
        };
        if unused.is_empty() {
            return Ok(explained);
        }
        // An `EXPLAIN` has to be the whole plan, so it can't be joined with other rows before it runs.
        let schema = Arc::new(explained.schema().as_arrow().clone());
        let mut rows = explained.collect().await?;
        let row: [ArrayRef; 2] = [vec!["unused_rollups".to_string()], vec![unused.join("\n")]]
            .map(|of| Arc::new(StringArray::from(of)) as _);
        rows.push(RecordBatch::try_new(schema, row.to_vec())?);
        Ok(self.ctx.read_batches(rows)?)
    }

    /// Loads what planning `statement` needs into the lake's caches, and returns the tables it reads.
    ///
    /// DataFusion resolves tables one after another; on object storage each costs several round trips (version hint,
    /// metadata, manifest list, manifests). This loads them all at once.
    async fn load_tables(&self, statement: &datafusion::sql::parser::Statement) -> Result<Vec<Table>> {
        let state = self.ctx.state();
        let Ok(references) = state.resolve_table_references(statement) else { return Ok(vec![]) };
        // DataFusion lists namespaces and tables synchronously; list them up front instead.
        let create = matches!(statement, datafusion::sql::parser::Statement::CreateExternalTable(_));
        if create || references.iter().any(|r| r.schema() == Some(INFORMATION_SCHEMA)) {
            self.catalog.refresh_listing().await?;
        }
        let default_namespace = &state.config().options().catalog.default_schema;
        let names: Vec<TableName> = references
            .iter()
            .filter(|r| r.catalog().is_none_or(|c| c == CATALOG))
            .filter_map(|r| TableName::new(r.schema().unwrap_or(default_namespace), r.table()).ok())
            .collect();
        let interval = self.version_check_interval();
        self.catalog.set_interval(interval);
        let tables = futures::future::join_all(names.iter().map(|n| self.prefetch(n, interval))).await;
        // Finding a table's rollups takes another round trip.
        if statement::aggregates(statement, state.aggregate_functions()) {
            let options = state.config().options();
            let routes = names.iter().map(|n| prepare(&self.lake, n, options, &self.routes));
            futures::future::join_all(routes).await;
        }
        Ok(tables.into_iter().flatten().collect())
    }

    /// `CREATE`, `DROP` or `REFRESH MATERIALIZED ROLLUP`: one row with the rollup, the rows
    /// it took, the rows of the raw table it will never have, and whether it still lacks others ([`Refresh`]).
    async fn execute_rollup(&self, statement: RollupStatement) -> Result<DataFrame> {
        let (name, Refresh { rows, skipped, more, .. }) = match statement {
            RollupStatement::Create { name, query, options, if_not_exists, with_data } => {
                let name = self.table_name(&name)?;
                let how = (if_not_exists, with_data);
                let done = match self.lake.table(&name).await {
                    Ok(there) => self.create_again(&name, &query, how, &there).await?,
                    Err(Error::NotFound(_)) => match self.create_rollup(&name, &query, (options, with_data)).await {
                        // Another process was faster.
                        Err(Error::AlreadyExists(_)) if if_not_exists => {
                            let there = self.lake.load(&name).await?;
                            self.create_again(&name, &query, how, &there).await?
                        }
                        done => done?,
                    },
                    Err(e) => return Err(e),
                };
                (name, done)
            }
            RollupStatement::Drop { name, if_exists } => {
                let name = self.table_name(&name)?;
                match crate::rollup::drop(&self.lake, &name).await {
                    Ok(()) => {}
                    Err(Error::NotFound(_)) if if_exists => {}
                    Err(e) => return Err(e),
                }
                (name, Refresh::default())
            }
            RollupStatement::Refresh { name } => {
                let name = self.table_name(&name)?;
                let memory = self.with_options(|options| session::<u64>(options, property::MEMORY_LIMIT));
                let limits = Limits { memory: memory.filter(|bytes| *bytes > 0), ..Limits::default() };
                let done = crate::rollup::refresh_listed(&self.lake, &name, limits).await?;
                (name, done)
            }
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("rollup", DataType::Utf8, false),
            Field::new("rows", DataType::UInt64, false),
            Field::new("rows_skipped", DataType::UInt64, false),
            Field::new("more_to_refresh", DataType::Boolean, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![name.to_string()])),
                Arc::new(UInt64Array::from(vec![rows])),
                Arc::new(UInt64Array::from(vec![skipped])),
                Arc::new(BooleanArray::from(vec![more])),
            ],
        )?;
        Ok(self.ctx.read_batch(batch)?)
    }

    /// What `CREATE` does if there is a table `there` with the name: nothing or an error, unless it is the rollup, and its
    /// creation isn't finished.
    async fn create_again(
        &self,
        name: &TableName,
        query: &str,
        (if_not_exists, with_data): (bool, bool),
        there: &Table,
    ) -> Result<Refresh> {
        let waits_for = crate::rollup::waits_for(there).await;
        if !if_not_exists {
            let why = waits_for.ok().flatten().map(|why| format!(", and its creation isn't finished: {why}"));
            return Err(Error::AlreadyExists(format!("{name}{}", why.unwrap_or_default())));
        }
        if waits_for?.is_none() {
            return Ok(Refresh::default());
        }
        let (raw, def, _) = self.definition(name, query).await?;
        crate::rollup::go_on(&raw, there, &def, with_data).await
    }

    /// Creates rollup `name` defined by `query`, and computes it if it is to have data.
    async fn create_rollup(
        &self,
        name: &TableName,
        query: &str,
        (options, with_data): (Options, bool),
    ) -> Result<Refresh> {
        let (raw, def, order) = self.definition(name, query).await?;
        let session = refresh_session(&raw, name, None).await?;
        let order: Vec<&str> = order.iter().map(String::as_str).collect();
        let frame = rollup_frame(session.context(), &raw, &def, &Part::whole(Some(0..0)))?.select_columns(&order)?;
        let schema = frame.schema().as_arrow().clone();
        let opts = rollup_options(&def, options)?;
        crate::rollup::create(&raw, New { name, def: &def, schema: &schema, opts, with_data }).await
    }

    /// The raw table and the rollup `name` that `query` defines, with its columns in the query's order.
    async fn definition(&self, name: &TableName, query: &str) -> Result<(Table, Definition, Vec<String>)> {
        // Plan the definition as written: not routed to another rollup, and each function on its own.
        let mut config = self.ctx.copied_config();
        config.options_mut().set("timelake.rollup_routing", "false")?;
        config.options_mut().set("timelake.shared_signal_state", "false")?;
        let planner = Session::with_config(self.lake.clone(), config);
        let Some(Statement::Sql(select)) = only(planner.parse(query)?) else {
            return Err(Error::invalid(format!("rollup {name}: AS must be followed by one SELECT")));
        };
        let plan = planner.plan_sql(select).await?.into_optimized_plan()?;
        definition_of(&plan, name)
    }

    /// A table of the lake, in the session's default namespace when `name` has none.
    fn table_name(&self, name: &TableReference) -> Result<TableName> {
        if name.catalog().is_some_and(|c| c != CATALOG) {
            return Err(Error::invalid(format!("{name} isn't in the lake's catalog, {CATALOG}")));
        }
        let default = || self.with_options(|options| options.catalog.default_schema.clone());
        let namespace = name.schema().map_or_else(default, str::to_owned);
        Ok(TableName::new(&namespace, name.table())?)
    }

    /// Reads the session's options, without a copy of the session with every function in it, as [`SessionContext::state`]
    /// makes one.
    fn with_options<T>(&self, read: impl FnOnce(&ConfigOptions) -> T) -> T {
        read(self.ctx.state_ref().read().config().options())
    }

    /// The session's `version-check-interval`, if it sets one.
    fn version_check_interval(&self) -> Option<Duration> {
        self.with_options(|options| VERSION_CHECK_INTERVAL.session(options))
    }

    /// Loads a table's metadata, file list and last-value index into the lake's caches: the
    /// query's first lookup of the table, so it decides whether to check for a newer version.
    /// Errors are left for planning to report.
    async fn prefetch(&self, name: &TableName, interval: Option<Duration>) -> Option<Table> {
        let table = self.lake.table_recent(name, interval, Duration::ZERO).await.ok()?;
        let _ = tokio::join!(table.files(), lvi::for_query(&table));
        Some(table)
    }

    /// The newest row of every series (from the last-value index when available).
    pub async fn latest<N>(&self, table: N) -> Result<DataFrame>
    where
        N: TryInto<TableName>,
        Error: From<N::Error>,
    {
        self.limited(self.plan_latest(table.try_into()?), Duration::ZERO).await
    }

    /// The rows of [`Self::latest`], and what it took to read them (see [`Self::execute_with_stats`]).
    pub async fn latest_with_stats<N>(&self, table: N) -> Result<QueryResult>
    where
        N: TryInto<TableName>,
        Error: From<N::Error>,
    {
        let table = table.try_into()?;
        self.collected(|spent| self.limited(self.plan_latest(table.clone()), spent)).await
    }

    /// The query `plan` makes, to run within the session's limits. It has already taken `spent` of its timeout.
    fn limited(
        &self,
        plan: impl Future<Output = Result<DataFrame>>,
        spent: Duration,
    ) -> impl Future<Output = Result<DataFrame>> {
        // On the heap: planning's future is large, and would be part of every caller's.
        let plan = Box::pin(plan);
        async move {
            let started = tokio::time::Instant::now();
            let timeout = self.with_options(query_timeout);
            let query = within(timeout, spent, plan).await?;
            self.memory.limited(query, spent + started.elapsed())
        }
    }

    /// This session with at most one partition per `bytes` of its memory limit.
    pub(super) fn with_partitions_of(mut self, bytes: usize) -> Self {
        self.memory = SessionMemory::with_partitions_of(bytes);
        self
    }

    /// The rows of `frame`, a query of this session, computed within its memory limit.
    pub(crate) async fn rows_of(&self, frame: DataFrame) -> Result<Vec<RecordBatch>> {
        Ok(self.memory.limited(frame, Duration::ZERO)?.collect().await?)
    }

    async fn plan_latest(&self, table: TableName) -> Result<DataFrame> {
        let interval = self.version_check_interval();
        self.catalog.set_interval(interval);
        let table = self.lake.table_recent(&table, interval, Duration::ZERO).await?;
        keys_known(&table)?;
        let Some(time_column) = table.contract().time_column.clone() else {
            return Err(Error::invalid(format!("{} has no time column", table.name())));
        };
        if lvi::for_query(&table).await?.is_some() {
            return Ok(self.ctx.read_table(Arc::new(TimelakeProvider::latest(table)))?);
        }
        self.newest_rows(table, &time_column)
    }

    /// The newest row of every series among the files of `table`, which are all read, and what it took.
    pub(crate) async fn read_newest_rows(&self, table: Table, time_column: &str) -> Result<QueryResult> {
        self.collect(self.newest_rows(table, time_column)?, &Shared::now(&self.lake)).await
    }

    fn newest_rows(&self, table: Table, time_column: &str) -> Result<DataFrame> {
        let keys = table.contract().series_key.iter().map(ident).collect();
        let rn = row_number().partition_by(keys).order_by(vec![ident(time_column).sort(false, true)]).build()?;
        let df = self
            .ctx
            .read_table(Arc::new(TimelakeProvider::data(table)))?
            .window(vec![rn.alias(ROW_NUMBER)])?
            .filter(ident(ROW_NUMBER).eq(lit(1u64)))?
            .drop_columns(&[ROW_NUMBER])?;
        Ok(df)
    }
}

/// The number of partitions in a configuration that nobody has set it in. DataFusion doesn't take 0 for a number: it
/// means one per core there, and is replaced when it is set.
const PARTITIONS_BY_STORAGE: usize = 0;

/// The smallest scan that is split into byte ranges, as in DataFusion before 55 (now 1 MiB): a Timelake file holds few
/// row groups, a range without one reads nothing, and a smaller scan runs on more cores with its batches spread after it.
const FILE_MIN_SIZE: usize = 10 * 1024 * 1024;

/// `config` with what a Timelake session needs: its settings, the lake's catalog with the default schema as the namespace
/// of unqualified names, and as many partitions as suit the lake's storage, if it has no number yet.
fn session_config(lake: &Lake, config: SessionConfig) -> SessionConfig {
    let namespace = match config.options().catalog.default_schema.as_str() {
        "public" => DEFAULT_NAMESPACE.to_string(),
        s => s.to_string(),
    };
    let config = if config.options().execution.target_partitions == PARTITIONS_BY_STORAGE {
        let cores = std::thread::available_parallelism().map_or(8, std::num::NonZero::get);
        let remote = (cores * REMOTE_PARTITIONS_PER_CORE).max(MIN_REMOTE_PARTITIONS);
        config.with_target_partitions(if lake.storage().is_remote() { remote } else { cores })
    } else {
        config
    };
    let mut config = if config.options().extensions.get::<SessionSettings>().is_some() {
        config
    } else {
        config.with_option_extension(SessionSettings::default())
    };
    // Rollup routing unions a raw table's rows with a rollup's, whose columns carry other Iceberg
    // field ids: DataFusion's logical union drops metadata its inputs disagree on, the physical
    // union merges it, and its check of an aggregate's input schema rejects the difference.
    config.options_mut().execution.skip_physical_aggregate_schema_check = true;
    config.with_information_schema(true).with_default_catalog_and_schema(CATALOG, namespace)
}

/// Registers Timelake's SQL functions with `ctx`.
fn register_functions(ctx: &SessionContext) {
    // time_bucket(width, ts [, origin]) is the name time-series users know for date_bin.
    let time_bucket = datafusion::functions::datetime::date_bin().as_ref().clone().with_aliases(["time_bucket"]);
    ctx.register_udf(time_bucket);
    ctx.register_udf(super::time_zones::in_zone());
    ctx.register_udf(super::asof::marker_udf());
    ctx.register_udaf(super::m4::m4_udaf());
    ctx.register_udaf(super::ohlc::udaf());
    ctx.register_udaf(super::lttb::udaf());
    ctx.register_udaf(super::histogram::udaf());
    for f in super::selection::udafs().into_iter().chain(super::moments::udafs()).chain(super::quantile::udafs()) {
        ctx.register_udaf(f);
    }
    // pandas' names for DataFusion's sample standard deviation and covariance.
    ctx.register_udaf(datafusion::functions_aggregate::stddev::stddev_udaf().as_ref().clone().with_aliases(["std"]));
    ctx.register_udaf(
        datafusion::functions_aggregate::covariance::covar_samp_udaf().as_ref().clone().with_aliases(["cov"]),
    );
    ctx.register_udtf("time_buckets", Arc::new(super::gapfill::TimeBuckets));
    for f in super::gapfill::window_udfs()
        .into_iter()
        .chain(super::changes::window_udfs())
        .chain(super::rolling::window_udfs())
    {
        ctx.register_udwf(f);
    }
    for by in [Weight::Rows, Weight::Time] {
        ctx.register_udaf(super::distribution::udaf(by));
    }
    for f in super::distribution::readers() {
        ctx.register_udf(f);
    }
    register_family(ctx, super::signal::udaf);
    register_family(ctx, super::gaps::udaf);
    register_family(ctx, super::flatline::udaf);
}

/// Registers an aggregate for each function of family `F`, made by `udaf`.
fn register_family<F: FunctionFamily>(ctx: &SessionContext, udaf: fn(F) -> AggregateUDF) {
    for &f in F::ALL {
        ctx.register_udaf(udaf(f));
    }
}

/// The rollup table's options: bucket and keys from the definition, dedup on, no insertion time,
/// and the `WITH` options (`chunk_interval`, `retention`, `refresh_interval`, or any table setting).
fn rollup_options(def: &Definition, options: Options) -> Result<TableOptions> {
    let mut opts = TableOptions {
        time_column: Some(def.bucket.clone()),
        series_key: def.keys.clone(),
        chunk: Some(if def.width < super::time::HOUR_MICROS { Chunk::Day } else { Chunk::Month }),
        dedup: Some(true),
        ingest_time: Some(false),
        ..Default::default()
    };
    for (key, value) in options {
        match key.trim().to_ascii_lowercase().replace('_', "-").as_str() {
            "chunk-interval" | "chunk" => opts.chunk = Some(value.parse()?),
            "retention" => opts.retention = Some(parse_duration(&value)?),
            "refresh-interval" => {
                opts.properties.insert(property::ROLLUP_REFRESH_INTERVAL.into(), value);
            }
            _ => {
                opts.properties.insert(crate::alter::property_key(&key)?, value);
            }
        }
    }
    Ok(opts)
}

impl fmt::Debug for Session {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Session").field("lake", &self.lake).finish_non_exhaustive()
    }
}

/// DataFusion's physical planner, with Timelake's own nodes (the ASOF join).
#[derive(Debug)]
struct Planner;

#[async_trait::async_trait]
impl datafusion::execution::context::QueryPlanner for Planner {
    async fn create_physical_plan(
        &self,
        logical_plan: &datafusion::logical_expr::LogicalPlan,
        session: &dyn datafusion::catalog::Session,
    ) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
        let planner = DefaultPhysicalPlanner::with_extension_planners(vec![
            Arc::new(super::asof::AsofPlanner),
            Arc::new(super::in_time_order::InTimeOrderPlanner),
        ]);
        let plan = async {
            check_time_buckets(logical_plan, session.config_options()).await?;
            let plan = split_map_entries(logical_plan)?;
            depth::physical_planning(&plan, planner.create_physical_plan(&plan, session)).await
        };
        QueryLimits::of(session.config()).enforce(plan).await
    }
}

/// Plans one SQL query for a DataFusion session of one's own, made from the state of [`Session::context`]. Like
/// [`Session::sql`], it refuses a query that is too deep, and doesn't need more stack for a longer one. The tables of the lake
/// aren't loaded ahead, all at once.
pub async fn plan_query(state: &SessionState, sql: &str) -> Result<LogicalPlan> {
    let Some(Statement::Sql(statement)) = only(parse(state.config().options(), sql)?) else {
        return Err(Error::invalid("expected one SQL query"));
    };
    let max_depth = MaxDepth::of(state.config().options());
    let steps = max_depth.check_statement(&statement)?;
    let plan = async {
        let plan = state.statement_to_plan(statement.as_ref().clone()).await?;
        max_depth.check_plan(&plan).map(|()| plan)
    };
    depth::planning(steps, plan).await
}

/// Splits `sql` into statements, as the settings of a session say.
fn parse(options: &ConfigOptions, sql: &str) -> Result<Vec<Statement>> {
    let recursion_limit = options.sql_parser.recursion_limit.get();
    statement::parse(sql, dialect(options)?.as_ref(), recursion_limit, MaxDepth::of(options))
}

/// The SQL dialect that the settings of a session name.
fn dialect(options: &ConfigOptions) -> Result<Box<dyn Dialect>> {
    let name = options.sql_parser.dialect;
    dialect_from_str(name).ok_or_else(|| Error::config(format!("unsupported SQL dialect {name}")))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Float64Array, Int32Array, RecordBatch, TimestampMicrosecondArray};
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};

    use super::*;
    use crate::TableOptions;
    use crate::storage::Storage;
    use crate::testing::{FaultyStore, T0, append_without_index, faulty_lake};

    /// Without a last-value index, `latest` runs a window query; odd column and table names must
    /// not break it.
    #[tokio::test]
    async fn latest_without_index_quotes_names() {
        let (lake, _store) = faulty_lake();
        let schema = Arc::new(Schema::new(vec![
            Field::new("the time", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false),
            Field::new("dev\"ice", DataType::Int32, true),
            Field::new("value", DataType::Float64, true),
        ]));
        let opts = TableOptions {
            time_column: Some("the time".into()),
            series_key: vec!["dev\"ice".into()],
            ..Default::default()
        };
        let t = lake.create_table("iot.my-readings", &schema, opts).await.unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(TimestampMicrosecondArray::from(vec![T0, T0 + 1, T0, T0 + 2]).with_timezone("UTC")),
                Arc::new(Int32Array::from(vec![1, 1, 2, 2])),
                Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])),
            ],
        )
        .unwrap();
        let t = append_without_index(&t, &[batch]).await;
        assert!(t.last_value_index().is_none());

        let df = Session::new(lake).latest("iot.my-readings").await.unwrap();
        let batches = df.sort(vec![ident("dev\"ice").sort(true, true)]).unwrap().collect().await.unwrap();
        let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
        assert_eq!(batch.num_columns(), 4, "time, device, value and the insertion time");
        let values = batch.column(2).as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(values.values(), &[2.0, 4.0]);
    }

    /// A query looks up the table's rollups only if one could answer it: with rollup routing on, and if it aggregates.
    #[tokio::test]
    async fn rollups_are_looked_up_for_queries_they_could_answer() {
        let (lake, _store) = faulty_lake();
        let t = lake.create_table("iot.r", &crate::testing::schema(), crate::testing::opts()).await.unwrap();
        t.append(&[crate::testing::batch(&[(T0, 1, 1.0)])], crate::AppendOptions::default()).await.unwrap();
        let s = Session::new(lake);
        let create = "CREATE MATERIALIZED ROLLUP iot.r_1h AS SELECT device, time_bucket(INTERVAL '1 hour', time) AS \
                      bucket, count(value) AS n FROM iot.r GROUP BY device, bucket";
        s.sql(create).await.unwrap().collect().await.unwrap();
        let query = "SELECT device, time_bucket(INTERVAL '1 hour', time) AS b, count(value) FROM iot.r GROUP BY 1, 2";
        let prepared = || s.routes.read().unwrap().contains_key(&"iot.r".parse::<TableName>().unwrap());
        s.sql("SET timelake.rollup_routing = false").await.unwrap();
        s.sql(query).await.unwrap().collect().await.unwrap();
        assert!(!prepared());
        s.sql("SET timelake.rollup_routing = true").await.unwrap();
        for (query, looked_up) in [
            ("SELECT * FROM iot.r WHERE device = 1", false),
            ("SELECT time_bucket(INTERVAL '1 hour', time), abs(value) FROM iot.r ORDER BY 1", false),
            ("SELECT max(value) FROM iot.r", true),
            ("SELECT DISTINCT device FROM iot.r", true),
            ("SELECT * FROM (SELECT device FROM iot.r GROUP BY device) WHERE device > 0", true),
            ("SELECT 1 UNION ALL SELECT COUNT(value) FROM iot.r", true),
            ("EXPLAIN SELECT avg(value) FROM iot.r", true),
            (query, true),
        ] {
            s.routes.write().unwrap().clear();
            s.sql(query).await.unwrap().collect().await.unwrap();
            assert_eq!(prepared(), looked_up, "{query}");
        }
    }

    /// Scans are split into byte ranges from 10 MiB on, unless the caller chose otherwise, DataFusion's own default too.
    #[tokio::test]
    async fn files_split_from_ten_mib_unless_set() {
        let min_size = |s: &Session| s.context().state().config().options().optimizer.repartition_file_min_size;
        assert_eq!(min_size(&Session::with_config(faulty_lake().0, Session::config())), FILE_MIN_SIZE);
        for size in [4096, SessionConfig::new().options().optimizer.repartition_file_min_size] {
            let mut config = Session::config();
            config.options_mut().optimizer.repartition_file_min_size = size;
            assert_eq!(min_size(&Session::with_config(faulty_lake().0, config)), size);
        }
    }

    /// A caller's number of partitions counts, the default ones of any storage and any machine too (#429).
    #[tokio::test]
    async fn as_many_partitions_as_the_caller_asks_for() {
        let partitions = |s: &Session| s.context().state().config().target_partitions();
        let cores = std::thread::available_parallelism().unwrap().get();
        let (local, _store) = faulty_lake();
        let remote =
            Lake::with_storage(Storage::from_store(Arc::new(FaultyStore::default()), "s3://bucket"), "s3://bucket/wh");
        for (lake, default) in [(local, cores), (remote, (4 * cores).max(32))] {
            assert_eq!(partitions(&Session::with_config(lake.clone(), Session::config())), default);
            for asked in [1, cores, default, default + 1] {
                let mut config = Session::config();
                config.options_mut().set("datafusion.execution.target_partitions", &asked.to_string()).unwrap();
                assert_eq!(partitions(&Session::with_config(lake.clone(), config)), asked);
                let config = Session::config().with_target_partitions(asked);
                let session = Session::with_config(lake.clone(), config);
                assert_eq!(partitions(&session), asked);
                // A session with the configuration of another one.
                let config = session.context().copied_config();
                assert_eq!(partitions(&Session::with_config(lake.clone(), config)), asked);
            }
        }
    }

    /// Planning can run on a multi-threaded runtime (the Python package's does), DDL included.
    #[tokio::test]
    async fn sql_future_is_send() {
        fn assert_send<T: Send>(_: &T) {}
        let s = Session::new(faulty_lake().0);
        assert_send(&s.sql("DROP MATERIALIZED ROLLUP iot.r_1h"));
    }

    #[tokio::test]
    async fn parse_splits_statements_outside_literals() {
        let (lake, _store) = faulty_lake();
        let s = Session::new(lake);
        let statements = s.parse("SELECT 'a;b'; -- c;d\nSELECT 2;;").unwrap();
        assert_eq!(statements.len(), 2);
        assert!(s.parse("SELECT 'unterminated").is_err());
    }
}
