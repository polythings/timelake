//! Python bindings: `timelake.Lake` and `timelake.Table`, Arrow in and out.
//!
//! Every call that does I/O runs on one shared Tokio runtime with the GIL released.

use std::collections::{BTreeMap, HashMap};
use std::ffi::CString;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use arrow_array::ffi_stream::RecordBatchStreamReader;
use arrow_pyarrow::{FromPyArrow, IntoPyArrow};
use pyo3::create_exception;
use pyo3::exceptions::{PyFileExistsError, PyKeyError, PyRuntimeError, PyUserWarning, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyMapping};
use timelake::arrow::array::{RecordBatch, RecordBatchIterator, RecordBatchReader};
use timelake::arrow::datatypes::{DataType, FieldRef, Fields, Schema, SchemaRef};
use timelake::arrow::error::ArrowError;
use timelake::datafusion::prelude::SessionConfig;
use timelake::{
    AppendOptions, BatchId, BatchNumber, Chunk, Error, MaintainOptions, MaintainSteps, QueryResult, Session,
    TableOptions, UpgradeOptions,
};

create_exception!(
    timelake,
    ConflictError,
    PyRuntimeError,
    "Another writer committed first and the operation could not be rebased onto its commit."
);
create_exception!(
    timelake,
    RollupError,
    PyRuntimeError,
    "Maintenance could not refresh a rollup, or read one before dropping partitions. `report` says what it did."
);

create_exception!(
    timelake,
    BatchesKnownError,
    PyRuntimeError,
    "The table has some of an append's batches already (`known`), and others not. Nothing was written."
);

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("failed to start the Tokio runtime")
    })
}

/// Runs a future on the shared runtime with the GIL released.
fn run<T: Send>(py: Python<'_>, future: impl Future<Output = timelake::Result<T>> + Send) -> PyResult<T> {
    py.detach(|| runtime().block_on(future)).map_err(to_py_err)
}

/// Maps engine errors to the closest built-in Python exception.
fn to_py_err(err: Error) -> PyErr {
    match err {
        Error::NotFound(msg) => PyKeyError::new_err(msg),
        Error::AlreadyExists(msg) => PyFileExistsError::new_err(msg),
        Error::Conflict(msg) => ConflictError::new_err(msg),
        Error::BatchesKnown(known) => batches_known(known),
        Error::RollupNotRefreshed { message, .. } => RollupError::new_err(message),
        Error::Invalid(msg) | Error::Config(msg) => PyValueError::new_err(msg),
        Error::Format(err) => PyValueError::new_err(err.to_string()),
        Error::Arrow(err) => arrow_err(err),
        err => PyRuntimeError::new_err(err.to_string()),
    }
}

/// The exception for an append of which the table has some batches, `known`.
fn batches_known(known: Vec<String>) -> PyErr {
    Python::attach(|py| {
        let err = BatchesKnownError::new_err(Error::BatchesKnown(known.clone()).to_string());
        err.value(py).setattr("known", known).map_or_else(|failed| failed, |()| err)
    })
}

/// The exception for maintenance that failed: with what it did as `report`, if only a rollup wasn't refreshed.
fn maintain_err(py: Python<'_>, err: Error) -> PyErr {
    let Error::RollupNotRefreshed { report, .. } = &err else { return to_py_err(err) };
    let report = report_dict(py, report);
    let raised = to_py_err(err);
    match report.and_then(|report| raised.value(py).setattr("report", report)) {
        Ok(()) => raised,
        Err(failed) => failed,
    }
}

/// Bad input data (a cast that can't be done, a schema that doesn't fit) is a `ValueError`.
fn arrow_err(err: ArrowError) -> PyErr {
    match err {
        ArrowError::CastError(_)
        | ArrowError::SchemaError(_)
        | ArrowError::InvalidArgumentError(_)
        | ArrowError::ParseError(_)
        | ArrowError::ComputeError(_) => PyValueError::new_err(err.to_string()),
        err => PyRuntimeError::new_err(err.to_string()),
    }
}

/// Locks a handle's state. Poisoning is harmless here: the state is only ever replaced whole.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Reads any Arrow-compatible object (pyarrow Table/RecordBatch/RecordBatchReader, polars,
/// anything with `__arrow_c_stream__`) into record batches.
fn read_batches(data: &Bound<'_, PyAny>) -> PyResult<Vec<RecordBatch>> {
    if let Ok(batch) = RecordBatch::from_pyarrow_bound(data) {
        return Ok(vec![batch]);
    }
    RecordBatchStreamReader::from_pyarrow_bound(data)?.collect::<Result<_, _>>().map_err(arrow_err)
}

/// A `dict`, or any other `collections.abc.Mapping`, with string keys; `None` is empty.
fn mapping<T>(map: Option<&Bound<'_, PyMapping>>) -> PyResult<HashMap<String, T>>
where
    for<'a, 'py> (String, T): FromPyObject<'a, 'py, Error = PyErr>,
{
    let Some(map) = map else { return Ok(HashMap::new()) };
    map.items()?.iter().map(|item| item.extract()).collect()
}

/// Reads a pyarrow schema, or the `.schema` of an object that has one, such as a pyarrow Table.
fn read_schema(schema: &Bound<'_, PyAny>) -> PyResult<Schema> {
    Schema::from_pyarrow_bound(schema).or_else(|_| Schema::from_pyarrow_bound(&schema.getattr("schema")?))
}

/// Runs a query and returns its result as a `pyarrow.Table`.
fn collect(py: Python<'_>, query: impl Future<Output = timelake::Result<QueryResult>> + Send) -> PyResult<Py<PyAny>> {
    let QueryResult { schema, batches, .. } = run(py, query)?;
    into_table(py, schema, batches)
}

/// The batches as a `pyarrow.Table`. pyarrow reads their memory as the types of `schema` without a check of its own.
fn into_table(py: Python<'_>, schema: SchemaRef, batches: Vec<RecordBatch>) -> PyResult<Py<PyAny>> {
    batches.iter().try_for_each(|batch| check_types(&schema, batch)).map_err(PyRuntimeError::new_err)?;
    let reader: Box<dyn RecordBatchReader + Send> =
        Box::new(RecordBatchIterator::new(batches.into_iter().map(Ok), schema));
    Ok(reader.into_pyarrow(py)?.call_method0("read_all")?.unbind())
}

/// Errs unless `batch` has the columns of `schema`, by their types. Their names may differ.
fn check_types(schema: &Schema, batch: &RecordBatch) -> Result<(), String> {
    let (expected, given) = (schema.fields(), batch.schema_ref().fields());
    if expected.len() != given.len() {
        let names = |fields: &Fields| fields.iter().map(|field| field.name().as_str()).collect::<Vec<_>>().join(", ");
        return Err(format!("the result has the columns {} instead of {}", names(given), names(expected)));
    }
    for (field, column) in expected.iter().zip(batch.columns()) {
        let (expected, given) = (field.data_type(), column.data_type());
        if !reads_as(given, expected) {
            return Err(format!("column {:?} of the result is {given} instead of {expected}", field.name()));
        }
    }
    Ok(())
}

/// Whether the memory of values of type `given` can be read as `expected`, with the same meaning. What lists and maps
/// call their elements, keys, and values differs between writers, and whether a value may be null changes nothing.
fn reads_as(given: &DataType, expected: &DataType) -> bool {
    use DataType::{Decimal32, Decimal64, Decimal128, Decimal256, Dictionary};
    use DataType::{FixedSizeList, LargeList, LargeListView, List, ListView, Map, Struct, Timestamp};
    let same = |(given, expected): (&FieldRef, &FieldRef)| reads_as(given.data_type(), expected.data_type());
    match (given, expected) {
        (List(a), List(b))
        | (LargeList(a), LargeList(b))
        | (ListView(a), ListView(b))
        | (LargeListView(a), LargeListView(b)) => same((a, b)),
        (FixedSizeList(a, length), FixedSizeList(b, expected)) => length == expected && same((a, b)),
        (Struct(a), Struct(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.name() == b.name() && same((a, b)))
        }
        (Map(a, _), Map(b, _)) => match (a.data_type(), b.data_type()) {
            (Struct(a), Struct(b)) => a.len() == b.len() && a.iter().zip(b).all(same),
            _ => false,
        },
        (Dictionary(keys, a), Dictionary(other, b)) => keys == other && reads_as(a, b),
        // An instant is the same in every time zone, and UTC has several names.
        (Timestamp(a, zone), Timestamp(b, other)) => a == b && zone.is_some() == other.is_some(),
        // The precision is only a limit, the scale changes the number.
        (Decimal32(_, a), Decimal32(_, b))
        | (Decimal64(_, a), Decimal64(_, b))
        | (Decimal128(_, a), Decimal128(_, b))
        | (Decimal256(_, a), Decimal256(_, b)) => a == b,
        _ => given == expected,
    }
}

/// A warehouse of Timelake tables on any object store or local disk.
#[pyclass(frozen, module = "timelake")]
struct Lake {
    inner: timelake::Lake,
    /// Session configuration with the lake's `settings`, for every namespace's session.
    config: SessionConfig,
    /// One query session per namespace, so catalog caches survive between `sql` calls.
    sessions: Mutex<HashMap<String, Session>>,
}

impl Lake {
    fn session(&self, namespace: &str) -> Session {
        lock(&self.sessions)
            .entry(namespace.to_owned())
            .or_insert_with(|| {
                let config = self.config.clone().with_default_catalog_and_schema("timelake", namespace);
                Session::with_config(self.inner.clone(), config)
            })
            .clone()
    }
}

#[pymethods]
impl Lake {
    #[new]
    #[pyo3(signature = (location, storage_options=None, settings=None))]
    fn new(
        py: Python<'_>,
        location: &str,
        storage_options: Option<&Bound<'_, PyMapping>>,
        settings: Option<&Bound<'_, PyMapping>>,
    ) -> PyResult<Self> {
        let mut config = Session::config();
        for (key, value) in mapping::<String>(settings)? {
            config
                .options_mut()
                .set(&timelake::session_key(&key), &value)
                .map_err(|err| PyValueError::new_err(err.to_string()))?;
        }
        // Opening an object store may spawn tasks, so it needs a runtime context.
        let _guard = runtime().enter();
        let inner = timelake::Lake::open(location, mapping(storage_options)?).map_err(to_py_err)?;
        if let Some(warning) = inner.warning() {
            PyErr::warn(py, &py.get_type::<PyUserWarning>(), &CString::new(warning)?, 1)?;
        }
        Ok(Self { inner, config, sessions: Mutex::default() })
    }

    /// The warehouse URL, with its path as it is, not percent-encoded.
    #[getter]
    fn location(&self) -> &str {
        self.inner.location()
    }

    /// Creates a table from a pyarrow schema (or anything with `.schema`).
    #[pyo3(signature = (
        name, schema, time_column=None, series_key=None, chunk=None, retention=None, dedup=None, ingest_time=None,
        properties=None
    ))]
    #[expect(clippy::too_many_arguments, reason = "mirrors the Python keyword arguments")]
    fn create_table(
        &self,
        py: Python<'_>,
        name: String,
        schema: &Bound<'_, PyAny>,
        time_column: Option<String>,
        series_key: Option<Vec<String>>,
        chunk: Option<&str>,
        retention: Option<&str>,
        dedup: Option<bool>,
        ingest_time: Option<bool>,
        properties: Option<&Bound<'_, PyMapping>>,
    ) -> PyResult<Table> {
        let schema = read_schema(schema)?;
        let options = TableOptions {
            time_column,
            series_key: series_key.unwrap_or_default(),
            chunk: chunk.map(str::parse::<Chunk>).transpose().map_err(|err| to_py_err(err.into()))?,
            dedup,
            ingest_time,
            retention: retention.map(timelake::parse_duration).transpose().map_err(|err| to_py_err(err.into()))?,
            properties: mapping(properties)?,
        };
        let lake = self.inner.clone();
        let table = run(py, async move { lake.create_table(&name, &schema, options).await })?;
        warn_unwritten(py, &table);
        Ok(Table::new(table))
    }

    /// Opens an existing table at its latest version.
    fn table(&self, py: Python<'_>, name: String) -> PyResult<Table> {
        let lake = self.inner.clone();
        let table = run(py, async move { lake.table(&name).await })?;
        Ok(Table::new(table))
    }

    /// Names of all tables as "namespace.table", without dropped ones.
    fn tables(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        let lake = self.inner.clone();
        let names = run(py, async move { lake.all_tables().await })?;
        Ok(names.iter().map(ToString::to_string).collect())
    }

    /// Deletes a table and its files. A marker and the version hint stay, for processes that still write to it.
    /// If a drop was cut short, dropping the table again deletes the rest. With `keep_files`, all files stay.
    #[pyo3(signature = (name, keep_files = false))]
    fn drop_table(&self, py: Python<'_>, name: String, keep_files: bool) -> PyResult<()> {
        let lake = self.inner.clone();
        run(py, async move {
            if !keep_files {
                return lake.drop_table(&name).await.map(|_| ());
            }
            match lake.drop_table_keeping_files(&name).await {
                Err(Error::NotFound(_)) => Ok(()),
                dropped => dropped,
            }
        })
    }

    /// Runs SQL and returns a pyarrow Table. Unqualified names resolve in `namespace`.
    #[pyo3(signature = (query, namespace="default"))]
    fn sql(&self, py: Python<'_>, query: String, namespace: &str) -> PyResult<Py<PyAny>> {
        let session = self.session(namespace);
        collect(py, async move { session.sql_with_stats(&query).await })
    }

    /// Runs SQL like `sql`, and returns the pyarrow Table with what the query read.
    #[pyo3(signature = (query, namespace="default"))]
    fn sql_with_stats<'py>(
        &self,
        py: Python<'py>,
        query: String,
        namespace: &str,
    ) -> PyResult<(Py<PyAny>, Bound<'py, PyAny>)> {
        let session = self.session(namespace);
        let result = run(py, async move { session.sql_with_stats(&query).await })?;
        let table = into_table(py, result.schema, result.batches)?;
        Ok((table, pythonize::pythonize(py, &result.stats)?))
    }

    /// The requests sent to the object store since the lake was opened, by kind.
    fn request_stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        Ok(pythonize::pythonize(py, &self.inner.storage().request_stats())?)
    }

    /// What the block cache did since the lake was opened, or None with the cache off.
    fn cache_stats(&self) -> Option<CacheSummary> {
        self.inner.storage().cache_stats().map(|s| CacheSummary {
            memory_hits: s.memory_hits,
            disk_hits: s.disk_hits,
            misses: s.misses,
            bytes_fetched: s.bytes_fetched,
        })
    }

    /// The newest row of every series of a table, as a pyarrow Table.
    fn latest(&self, py: Python<'_>, table: String) -> PyResult<Py<PyAny>> {
        let session = self.session(timelake::DEFAULT_NAMESPACE);
        collect(py, async move { session.latest_with_stats(&table).await })
    }

    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        // Python's quoting of the location, as `repr` of a str gives it.
        let location = pyo3::types::PyString::new(py, self.inner.location()).repr()?;
        Ok(format!("Lake({location})"))
    }
}

/// A Timelake table. Methods that commit (append, maintain) advance this handle to the new version.
/// After "commit outcome unknown" it is at the newest one.
#[pyclass(frozen, module = "timelake")]
struct Table {
    inner: Mutex<timelake::Table>,
}

impl Table {
    fn new(table: timelake::Table) -> Self {
        Self { inner: Mutex::new(table) }
    }

    /// A snapshot of the handle, so the lock isn't held while a call runs.
    fn get(&self) -> timelake::Table {
        lock(&self.inner).clone()
    }

    /// [`Table::try_commit`], with the call's own error raised as [`to_py_err`] has it.
    fn commit<T, F>(&self, py: Python<'_>, call: impl FnOnce(timelake::Table) -> F + Send) -> PyResult<T>
    where
        T: Send,
        F: Future<Output = timelake::Result<(timelake::Table, T)>> + Send,
    {
        self.try_commit(py, call)?.map_err(to_py_err)
    }

    /// Runs a call that commits, and advances the handle to the version it made. If the outcome is
    /// unknown, or maintenance did all but a rollup's refresh, the error has no version: the handle
    /// goes on from the table's newest one.
    fn try_commit<T, F>(
        &self,
        py: Python<'_>,
        call: impl FnOnce(timelake::Table) -> F + Send,
    ) -> PyResult<timelake::Result<T>>
    where
        T: Send,
        F: Future<Output = timelake::Result<(timelake::Table, T)>> + Send,
    {
        let from = self.get();
        let (table, done) = run(py, async move {
            Ok(match call(from.clone()).await {
                Ok((table, done)) => (table, Ok(done)),
                Err(err @ (Error::CommitUnknown(_) | Error::RollupNotRefreshed { .. })) => {
                    (from.caught_up().await, Err(err))
                }
                Err(err) => (from, Err(err)),
            })
        })?;
        if done.is_ok() {
            warn_unwritten(py, &table);
        }
        self.advance(&table.clone(), table);
        Ok(done)
    }

    /// Advances the handle to `table`, which a call that began on `from` got. Calls on one handle
    /// from several threads can finish in any order, so a handle on a newer version stays there.
    /// So does one that went on to another table, created in the place of a dropped one: versions
    /// of the two don't compare.
    fn advance(&self, from: &timelake::Table, table: timelake::Table) {
        let same = |a: &timelake::Table, b: &timelake::Table| a.metadata().uuid() == b.metadata().uuid();
        let mut inner = lock(&self.inner);
        let ahead = if same(&inner, &table) { inner.version() <= table.version() } else { same(&inner, from) };
        if ahead {
            *inner = table;
        }
    }
}

#[pymethods]
impl Table {
    /// The full name, "namespace.table".
    #[getter]
    fn name(&self) -> String {
        lock(&self.inner).name().to_string()
    }

    /// The table's root URL.
    #[getter]
    fn location(&self) -> String {
        lock(&self.inner).location().to_string()
    }

    /// The version this handle is at.
    #[getter]
    fn version(&self) -> u64 {
        lock(&self.inner).version()
    }

    /// The table's pyarrow schema.
    #[getter]
    fn schema(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let schema = lock(&self.inner).schema();
        Ok(Arc::unwrap_or_clone(schema).into_pyarrow(py)?.unbind())
    }

    /// The number of the last batch of `input` that this version of the table has.
    fn batch_number(&self, input: &str) -> Option<u64> {
        lock(&self.inner).batch_number(input)
    }

    /// Appends Arrow data in one commit and returns commit statistics.
    #[pyo3(signature = (data, batch_id=None, maintain=None, batch_ids=None, batch_number=None))]
    fn append<'py>(
        &self,
        py: Python<'py>,
        data: &Bound<'py, PyAny>,
        batch_id: Option<String>,
        maintain: Option<bool>,
        batch_ids: Option<Vec<String>>,
        batch_number: Option<(String, u64)>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let batches = read_batches(data)?;
        let number = batch_number.map(|(of, number)| BatchNumber { of, number });
        let batch = match (batch_id, number) {
            (None, Some(_)) => return Err(PyValueError::new_err("batch_number is the number of the batch batch_id")),
            (id, number) => id.map(|id| BatchId { id, number }),
        };
        let batch_ids = batch.into_iter().chain(batch_ids.into_iter().flatten().map(BatchId::from)).collect();
        let options = AppendOptions { batch_ids, maintain, ..AppendOptions::default() };
        let (version, result) = self.commit(py, |table| async move {
            let (table, result) = table.append(&batches, options).await?;
            let version = table.version();
            Ok((table, (version, result)))
        })?;
        let summary = AppendSummary {
            rows: result.rows,
            files: result.files,
            bytes: result.bytes,
            version,
            commit_ms: result.commit.duration.as_secs_f64() * 1000.0,
            attempts: result.commit.attempts,
            duplicate: result.commit.duplicate,
            index_deleted: result.commit.index_deleted,
        };
        let dict = summary.into_pyobject(py)?;
        // `maintenance` is only present when inline maintenance ran. A failed one doesn't undo the committed append:
        // report it instead of raising, with what it did if only a rollup failed.
        match &result.maintenance {
            Some(Ok(report)) => dict.set_item("maintenance", report_dict(py, report)?)?,
            Some(Err(err)) => {
                dict.set_item("maintenance_error", err.to_string())?;
                if let Error::RollupNotRefreshed { report, .. } = err {
                    dict.set_item("maintenance", report_dict(py, report)?)?;
                }
            }
            None => {}
        }
        Ok(dict)
    }

    /// Begins a load in parts, or goes on with it.
    #[pyo3(signature = (load_id, on_conflict="existing"))]
    fn load(&self, py: Python<'_>, load_id: &str, on_conflict: &str) -> PyResult<Load> {
        let (table, on_conflict) = (self.get(), on_conflict.parse().map_err(to_py_err)?);
        Ok(Load { inner: run(py, async move { table.load(load_id).await })?.on_conflict(on_conflict) })
    }

    /// The loads that aren't published.
    fn loads(&self, py: Python<'_>) -> PyResult<Vec<OpenLoad>> {
        let table = self.get();
        Ok(run(py, async move { table.loads().await })?.into_iter().map(OpenLoad::from).collect())
    }

    /// Discards the loads that got no part for a while.
    fn discard_loads(&self, py: Python<'_>, idle: &str) -> PyResult<Vec<OpenLoad>> {
        let (table, idle) = (self.get(), timelake::parse_duration(idle).map_err(|err| to_py_err(err.into()))?);
        Ok(run(py, async move { table.discard_loads(idle).await })?.into_iter().map(OpenLoad::from).collect())
    }

    /// Compaction (sort + dedup), retention, rollup refresh, a last-value index if there is none, and snapshot expiry.
    /// Returns what was done.
    #[pyo3(signature = (compact=true, retention=true, expire=true, rollups=true, index=true, *, max_refresh_values=None, max_refresh_time=None))]
    #[expect(clippy::fn_params_excessive_bools, reason = "Python keyword arguments, each a step to skip")]
    #[expect(clippy::too_many_arguments, reason = "mirrors the Python keyword arguments")]
    fn maintain<'py>(
        &self,
        py: Python<'py>,
        compact: bool,
        retention: bool,
        expire: bool,
        rollups: bool,
        index: bool,
        max_refresh_values: Option<u64>,
        max_refresh_time: Option<&str>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let max_refresh_time =
            max_refresh_time.map(timelake::parse_duration).transpose().map_err(|err| to_py_err(err.into()))?;
        let steps = MaintainSteps { compact, retention, rollups, expire, index };
        let options = MaintainOptions { max_values: max_refresh_values, max_refresh_time, ..steps.into() };
        let done = self.try_commit(py, |table| async move { table.maintain(options).await })?;
        let report = done.map_err(|err| maintain_err(py, err))?;
        report_dict(py, &report)
    }

    /// Brings the table to the current format; returns the steps, and the snapshot from before.
    #[pyo3(signature = (dry_run=false, compact=true, keep_snapshots="7d"))]
    fn upgrade(&self, py: Python<'_>, dry_run: bool, compact: bool, keep_snapshots: &str) -> PyResult<UpgradeSummary> {
        let keep_snapshots = timelake::parse_duration(keep_snapshots).map_err(|err| to_py_err(err.into()))?;
        let options = UpgradeOptions { dry_run, compact, keep_snapshots };
        let report = self.commit(py, |table| async move { table.upgrade(&options).await })?;
        Ok(UpgradeSummary {
            steps: report.steps.iter().map(ToString::to_string).collect(),
            version_before: report.version_before,
            snapshot_before: report.snapshot_before,
            keep_snapshots_until_ms: report.keep_snapshots_until_ms,
        })
    }

    /// Sets table settings and properties; `None` removes one (back to its default).
    fn set_properties(&self, py: Python<'_>, properties: &Bound<'_, PyMapping>) -> PyResult<()> {
        let properties = mapping::<Option<String>>(Some(properties))?;
        self.commit(py, |table| async move {
            let changes: Vec<(&str, Option<&str>)> =
                properties.iter().map(|(k, v)| (k.as_str(), v.as_deref())).collect();
            Ok((table.set_properties(&changes).await?, ()))
        })
    }

    /// Makes an earlier snapshot current again.
    fn rollback(&self, py: Python<'_>, snapshot_id: i64) -> PyResult<()> {
        self.commit(py, |table| async move { Ok((table.rollback(snapshot_id).await?, ())) })
    }

    /// Reloads the latest committed version; of the new table, if this one was dropped and created
    /// again.
    fn refresh(&self, py: Python<'_>) -> PyResult<()> {
        let from = self.get();
        let table = from.clone();
        let table = run(py, async move { table.refresh().await })?;
        self.advance(&from, table);
        Ok(())
    }

    /// Contract, size and layout of the current version, as `timelake info --json` gives them.
    fn info<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let table = self.get();
        let info = run(py, async move { table.info().await })?;
        Ok(pythonize::pythonize(py, &info)?)
    }

    fn __repr__(&self) -> String {
        let table = lock(&self.inner);
        format!("Table({}, v{})", table.name(), table.version())
    }
}

/// `Table.append` result (a dict in Python; keys are part of the documented API).
#[derive(IntoPyObject)]
struct AppendSummary {
    rows: usize,
    files: usize,
    bytes: u64,
    version: u64,
    commit_ms: f64,
    attempts: usize,
    duplicate: bool,
    index_deleted: bool,
}

/// A load in parts, which readers see at once.
#[pyclass(frozen, module = "timelake")]
struct Load {
    inner: timelake::Load,
}

#[pymethods]
impl Load {
    /// The id it was begun with.
    #[getter]
    fn id(&self) -> &str {
        self.inner.id()
    }

    /// Whether it was published when this handle was made.
    #[getter]
    fn published(&self) -> bool {
        self.inner.is_published()
    }

    /// The names of its parts.
    fn parts(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        let mut parts: Vec<_> = run(py, self.inner.parts())?.into_iter().collect();
        parts.sort_unstable();
        Ok(parts)
    }

    /// Writes rows as a part.
    fn add(&self, py: Python<'_>, name: &str, data: &Bound<'_, PyAny>) -> PyResult<AddedSummary> {
        let batches = read_batches(data)?;
        let added = run(py, self.inner.add(name, &batches))?;
        Ok(AddedSummary { rows: added.rows, files: added.files, bytes: added.bytes, duplicate: added.duplicate })
    }

    /// Commits the parts at once, and refreshes the table's rollups.
    fn publish<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let (table, published) = run(py, self.inner.publish())?;
        let summary = PublishedSummary {
            rows: published.rows,
            files: published.files,
            bytes: published.bytes,
            version: table.version(),
            files_merged: published.files_merged,
            rows_left_out: published.rows_left_out,
            commit_ms: published.commit.as_secs_f64() * 1000.0,
            duplicate: published.duplicate,
        };
        let dict = summary.into_pyobject(py)?;
        dict.set_item("maintenance", report_dict(py, &published.rollups)?)?;
        Ok(dict)
    }

    /// Deletes what it has written.
    fn discard(&self, py: Python<'_>) -> PyResult<()> {
        run(py, self.inner.discard())
    }

    fn __repr__(&self) -> String {
        format!("Load({:?})", self.inner.id())
    }
}

/// An entry of `Table.loads`.
#[derive(IntoPyObject)]
struct OpenLoad {
    id: String,
    parts: usize,
    rows: u64,
    bytes: u64,
    begun_at_ms: i64,
    added_at_ms: i64,
    publishing: bool,
}

impl From<timelake::LoadInfo> for OpenLoad {
    fn from(load: timelake::LoadInfo) -> Self {
        Self {
            id: load.id,
            parts: load.parts,
            rows: load.rows,
            bytes: load.bytes,
            begun_at_ms: load.begun_at.timestamp_millis(),
            added_at_ms: load.added_at.timestamp_millis(),
            publishing: load.publishing,
        }
    }
}

/// `Load.add` result.
#[derive(IntoPyObject)]
struct AddedSummary {
    rows: u64,
    files: usize,
    bytes: u64,
    duplicate: bool,
}

/// `Load.publish` result, beside `maintenance`.
#[derive(IntoPyObject)]
struct PublishedSummary {
    rows: u64,
    files: usize,
    bytes: u64,
    version: u64,
    files_merged: usize,
    rows_left_out: u64,
    commit_ms: f64,
    duplicate: bool,
}

/// `Table.maintain` result, also `maintenance` in an append result: the report's fields, as
/// `timelake_format` serializes them (`duration` as `seconds`).
fn report_dict<'py>(py: Python<'py>, report: &timelake::MaintainReport) -> PyResult<Bound<'py, PyAny>> {
    Ok(pythonize::pythonize(py, report)?)
}

/// `Lake.cache_stats` result.
#[derive(IntoPyObject)]
struct CacheSummary {
    memory_hits: u64,
    disk_hits: u64,
    misses: u64,
    bytes_fetched: u64,
}

/// `Table.upgrade` result.
#[derive(IntoPyObject)]
struct UpgradeSummary {
    steps: Vec<String>,
    version_before: u64,
    snapshot_before: Option<i64>,
    keep_snapshots_until_ms: Option<i64>,
}

/// Warns about a version hint or a head that a commit should have waited for. The commit is done: a program that turns
/// warnings into errors must not take it for one that failed, and send its rows again.
fn warn_unwritten(py: Python<'_>, table: &timelake::Table) {
    let unwritten = table.unwritten();
    if unwritten.is_empty() {
        return;
    }
    let what: Vec<_> = unwritten.iter().map(|(uri, why)| format!("{uri} ({why})")).collect();
    let message = format!("the commit is done, but this isn't written: {}", what.join(", ")).replace('\0', "");
    let warned = CString::new(message)
        .map_err(PyErr::from)
        .and_then(|message| PyErr::warn(py, &py.get_type::<PyUserWarning>(), &message, 1));
    if let Err(err) = warned {
        err.write_unraisable(py, None);
    }
}

/// `timelake.flush` result.
#[derive(IntoPyObject)]
struct FlushSummary {
    complete: bool,
    unfinished: Vec<String>,
    failed: BTreeMap<String, String>,
}

/// Waits for the version hints and heads that this process's commits still write in the background. Also runs at exit.
#[pyfunction]
#[pyo3(signature = (timeout=None))]
fn flush(py: Python<'_>, timeout: Option<f64>) -> PyResult<FlushSummary> {
    let limit = timeout.map(Duration::try_from_secs_f64).transpose();
    let limit = limit.map_err(|e| PyValueError::new_err(format!("timeout: {e}")))?;
    let flushed = py.detach(|| {
        runtime().block_on(async {
            match limit {
                Some(limit) => timelake::flush_within(limit).await,
                None => timelake::flush().await,
            }
        })
    });
    Ok(FlushSummary { complete: flushed.complete(), unfinished: flushed.unfinished, failed: flushed.failed })
}

#[pymodule]
#[pyo3(name = "_timelake")]
fn timelake_module(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Lake>()?;
    m.add_class::<Table>()?;
    m.add_class::<Load>()?;
    m.add("BatchesKnownError", m.py().get_type::<BatchesKnownError>())?;
    m.add("ConflictError", m.py().get_type::<ConflictError>())?;
    m.add("RollupError", m.py().get_type::<RollupError>())?;
    let flush = wrap_pyfunction!(flush, m)?;
    m.py().import("atexit")?.call_method1("register", (&flush,))?;
    m.add_function(flush)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use timelake::arrow::array::new_null_array;
    use timelake::arrow::datatypes::Field;
    use timelake::arrow::datatypes::TimeUnit::{Microsecond, Nanosecond};

    use super::*;

    fn list(element: &str, of: DataType) -> DataType {
        DataType::List(Arc::new(Field::new(element, of, true)))
    }

    fn structure(fields: &[(&str, DataType)]) -> DataType {
        DataType::Struct(fields.iter().map(|(name, of)| Field::new(*name, of.clone(), true)).collect())
    }

    fn map(names: [&str; 3], value: DataType) -> DataType {
        let fields = [Field::new(names[1], DataType::Utf8, false), Field::new(names[2], value, true)];
        DataType::Map(Arc::new(Field::new(names[0], DataType::Struct(fields.into_iter().collect()), false)), false)
    }

    /// pyarrow would read the memory of these batches as what the schema says.
    #[test]
    fn a_batch_that_is_not_what_the_schema_says_is_an_error() {
        use DataType::{Decimal128, Decimal256, Float32, Float64, Int32, Int64};
        let time = |unit, zone: Option<&str>| DataType::Timestamp(unit, zone.map(Into::into));
        let (utc, zero) = (time(Microsecond, Some("UTC")), time(Microsecond, Some("+00:00")));
        let schema = |fields: &[(&str, DataType)]| {
            Schema::new(fields.iter().map(|(name, of)| Field::new(*name, of.clone(), true)).collect::<Vec<_>>())
        };
        let check = |given: &[(&str, DataType)], expected: &[(&str, DataType)]| {
            let columns = given.iter().map(|(_, of)| new_null_array(of, 2)).collect();
            check_types(&schema(expected), &RecordBatch::try_new(Arc::new(schema(given)), columns).unwrap())
        };
        for (given, expected) in [
            (Int32, Int64),
            (Float32, Float64),
            (list("item", Int32), list("item", Int64)),
            (structure(&[("x", Int32)]), structure(&[("x", Int64)])),
            (structure(&[("x", Int32), ("y", Int32)]), structure(&[("y", Int32), ("x", Int32)])),
            (structure(&[("x", Int32)]), structure(&[("x", Int32), ("y", Int32)])),
            (map(["entries", "keys", "values"], Int32), map(["entries", "keys", "values"], Int64)),
            (list("item", structure(&[("x", Int32)])), list("item", structure(&[("x", Int64)]))),
            (utc.clone(), time(Microsecond, None)),
            (time(Microsecond, None), utc.clone()),
            (utc.clone(), time(Nanosecond, Some("UTC"))),
            (Decimal128(9, 2), Decimal128(9, 3)),
            (Decimal128(9, 2), Decimal256(9, 2)),
            (list("item", utc.clone()), list("item", time(Microsecond, None))),
            (structure(&[("x", Decimal128(9, 2))]), structure(&[("x", Decimal128(9, 3))])),
        ] {
            let error = check(&[("a", Int32), ("b", given.clone())], &[("a", Int32), ("b", expected.clone())]);
            assert_eq!(error.unwrap_err(), format!("column \"b\" of the result is {given} instead of {expected}"));
        }
        let error = check(&[("a", Int32), ("b", Int32)], &[("b", Int32)]).unwrap_err();
        assert_eq!(error, "the result has the columns a, b instead of b");

        for (given, expected) in [
            (Int32, Int32),
            (list("item", Int32), list("element", Int32)),
            (map(["entries", "keys", "values"], Int32), map(["key_value", "key", "value"], Int32)),
            (list("item", structure(&[("x", Int32)])), list("element", structure(&[("x", Int32)]))),
            (utc.clone(), zero.clone()),
            (Decimal128(9, 2), Decimal128(38, 2)),
            (list("item", utc.clone()), list("item", zero.clone())),
            (structure(&[("x", utc), ("y", Decimal128(9, 2))]), structure(&[("x", zero), ("y", Decimal128(38, 2))])),
        ] {
            assert_eq!(check(&[("count(*)", given)], &[("n", expected)]), Ok(()));
        }
        let required = DataType::List(Arc::new(Field::new("item", Int32, false)));
        assert_eq!(check(&[("a", required)], &[("a", list("item", Int32))]), Ok(()));
    }

    /// The stub's default for `Table.upgrade(keep_snapshots=…)` is the engine's. Python signatures need a literal, so
    /// the module repeats it; `tests/test_package.py` checks the module against the stub.
    #[test]
    fn upgrade_keeps_snapshots_as_long_as_the_engine() {
        let stub = include_str!("../python/timelake/_timelake.pyi");
        let default = timelake::format_duration(timelake::DEFAULT_KEEP_SNAPSHOTS);
        assert!(stub.contains(&format!("keep_snapshots: str = \"{default}\"")), "the stub's default isn't {default}");
    }
}
