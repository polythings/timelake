//! The JSON of requests and answers, as the API describes it.

use std::collections::{BTreeMap, HashMap};

use axum::Json;
use axum::http::{Method, header};
use axum::response::{IntoResponse, Response};
use iceberg::spec::{Schema, SortOrder, TableMetadata, UnboundPartitionSpec};
use iceberg::{TableRequirement, TableUpdate};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use timelake::{Table, TableName};
use timelake_format::layout::metadata_uri;

use crate::commit::Commit;
use crate::create::NewTable;
use crate::error::{Error, Result};
use crate::namespace::{Properties, can_have_tables};
use crate::plan::{Scan, ScannedFile};

/// Separates the levels of a namespace in a path.
const LEVELS: char = '\u{1f}';

#[derive(Debug, Serialize)]
pub(super) struct ErrorBody {
    error: ErrorModel,
}

#[derive(Debug, Serialize)]
struct ErrorModel {
    message: String,
    r#type: &'static str,
    code: u16,
}

impl ErrorBody {
    pub(super) fn new(code: u16, r#type: &'static str, message: String) -> Self {
        Self { error: ErrorModel { message, r#type, code } }
    }

    /// What the API has for operations that a server doesn't support, whichever they are.
    pub(super) fn unsupported(method: &Method, path: &str) -> Self {
        Self::new(406, "UnsupportedOperationException", format!("This catalog doesn't support {method} {path}"))
    }

    pub(super) fn code(&self) -> u16 {
        self.error.code
    }

    pub(super) fn message(&self) -> &str {
        &self.error.message
    }
}

#[derive(Debug, Deserialize)]
pub(super) struct ConfigQuery {
    pub(super) warehouse: Option<String>,
}

/// What a client sets up before anything else.
#[derive(Debug, Serialize)]
pub(super) struct Config {
    defaults: BTreeMap<String, String>,
    overrides: BTreeMap<String, String>,
    endpoints: &'static [&'static str],
}

impl Config {
    pub(super) fn with(endpoints: &'static [&'static str]) -> Self {
        Self { defaults: BTreeMap::new(), overrides: BTreeMap::new(), endpoints }
    }
}

#[derive(Debug, Deserialize)]
pub(super) struct NamespacesQuery {
    pub(super) parent: Option<String>,
}

#[derive(Debug, Serialize)]
pub(super) struct ListNamespaces {
    namespaces: Vec<Namespace>,
}

impl ListNamespaces {
    pub(super) fn of(names: Vec<String>) -> Self {
        Self { namespaces: names.into_iter().map(Namespace::of).collect() }
    }
}

/// A namespace: its levels, of which there is one here.
#[derive(Debug, Deserialize, Serialize)]
pub(super) struct Namespace(Vec<String>);

impl Namespace {
    pub(super) fn of(name: impl Into<String>) -> Self {
        Self(vec![name.into()])
    }

    /// Its levels as a path has them. With more than one it is no namespace here.
    pub(super) fn path(&self) -> String {
        self.0.join(&LEVELS.to_string())
    }
}

#[derive(Debug, Serialize)]
pub(super) struct NamespaceProperties {
    pub(super) namespace: Namespace,
    pub(super) properties: Properties,
}

#[derive(Debug, Deserialize)]
pub(super) struct CreateNamespace {
    pub(super) namespace: Namespace,
    #[serde(default)]
    pub(super) properties: Properties,
}

/// The table `table` in `namespace`, both from a path. A name that no table here can have is one that
/// doesn't exist.
pub(super) fn table_name(namespace: &str, table: &str) -> Result<TableName> {
    TableName::new(namespace, table)
        .map_err(|_| Error::NoSuchTable(format!("{}.{table}", namespace.replace(LEVELS, "."))))
}

/// A table's name, in its namespace.
#[derive(Debug, Deserialize, Serialize)]
struct Identifier {
    namespace: Namespace,
    name: String,
}

#[derive(Debug, Serialize)]
pub(super) struct ListTables {
    identifiers: Vec<Identifier>,
}

impl ListTables {
    pub(super) fn of(tables: &[TableName]) -> Self {
        let identifier = |t: &TableName| Identifier { namespace: Namespace::of(t.namespace()), name: t.name().into() };
        Self { identifiers: tables.iter().map(identifier).collect() }
    }
}

/// Which snapshots a loaded table comes with.
#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Snapshots {
    /// Every one that the table has.
    #[default]
    All,
    /// Those that a branch or a tag refers to.
    Refs,
}

#[derive(Clone, Copy, Debug, Default, Deserialize)]
pub(super) struct LoadQuery {
    #[serde(default)]
    snapshots: Snapshots,
}

impl LoadQuery {
    /// Names the answer for this version of a table (`ETag`). Another one is another version, also of another table that
    /// had the name.
    pub(super) fn tag(self, table: &Table) -> String {
        let (metadata, version) = (table.metadata(), table.version());
        let which = if matches!(self.snapshots, Snapshots::Refs) { "-refs" } else { "" };
        // Weak: the fields of an object are in no order.
        format!("W/\"{}-{version}-{}{which}\"", metadata.uuid(), metadata.last_updated_ms())
    }
}

/// The answer to loading a table.
#[derive(Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(super) struct LoadTable {
    /// Missing if the table isn't there yet.
    #[serde(skip_serializing_if = "Option::is_none")]
    metadata_location: Option<String>,
    metadata: Value,
    config: BTreeMap<String, String>,
    #[serde(skip)]
    tag: Option<String>,
}

impl IntoResponse for LoadTable {
    fn into_response(mut self) -> Response {
        let tag = self.tag.take().map(|tag| [(header::ETAG, tag)]);
        (tag, Json(self)).into_response()
    }
}

impl LoadTable {
    pub(super) fn of(table: &Table, query: LoadQuery) -> Result<Self> {
        let mut metadata = to_json(table.metadata())?;
        if matches!(query.snapshots, Snapshots::Refs) {
            keep_referenced(&mut metadata);
        }
        // The oldest first, as they were committed: the library has them in no order.
        if let Some(snapshots) = snapshots_mut(&mut metadata) {
            snapshots.sort_by_key(|s| s["sequence-number"].as_i64());
        }
        let metadata_location = Some(metadata_uri(table.location(), table.version()));
        Ok(Self { metadata_location, metadata, config: BTreeMap::new(), tag: Some(query.tag(table)) })
    }

    /// One that the client creates with its first commit.
    pub(super) fn staged(metadata: &TableMetadata) -> Result<Self> {
        Ok(Self { metadata_location: None, metadata: to_json(metadata)?, config: BTreeMap::new(), tag: None })
    }
}

fn to_json(metadata: &TableMetadata) -> Result<Value> {
    serde_json::to_value(metadata).map_err(|e| Error::Internal(e.to_string()))
}

/// A table to create, in the namespace of the path.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(super) struct CreateTable {
    name: String,
    location: Option<String>,
    schema: Schema,
    partition_spec: Option<UnboundPartitionSpec>,
    write_order: Option<SortOrder>,
    /// Whether the client creates it with its first commit, and only wants to know what it will be.
    #[serde(default)]
    stage_create: bool,
    #[serde(default)]
    properties: HashMap<String, String>,
}

impl CreateTable {
    /// The table's name, what it is to be, and whether it is only staged.
    pub(super) fn in_namespace(self, namespace: &str) -> Result<(TableName, NewTable, bool)> {
        let name = TableName::new(namespace, &self.name).map_err(|e| {
            // Its namespace isn't there, whatever the table's name is.
            if can_have_tables(namespace) {
                Error::BadRequest(e.to_string())
            } else {
                Error::NoSuchNamespace(namespace.replace(LEVELS, "."))
            }
        })?;
        let new = NewTable {
            schema: self.schema,
            partition_spec: self.partition_spec,
            sort_order: self.write_order,
            location: self.location,
            properties: self.properties,
        };
        Ok((name, new, self.stage_create))
    }
}

/// A scan to plan. What the client only hints at (`select`, `stats-fields`, `min-rows-requested`) isn't read.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(super) struct PlanScan {
    snapshot_id: Option<i64>,
    start_snapshot_id: Option<i64>,
    end_snapshot_id: Option<i64>,
    filter: Option<Value>,
    case_sensitive: Option<bool>,
    #[serde(default)]
    use_snapshot_schema: bool,
}

impl PlanScan {
    pub(super) fn scan(self) -> Result<Scan> {
        if self.start_snapshot_id.or(self.end_snapshot_id).is_some() {
            let why = "This catalog doesn't plan incremental scans (start-snapshot-id, end-snapshot-id)";
            return Err(Error::Unsupported(why.into()));
        }
        Ok(Scan {
            snapshot_id: self.snapshot_id,
            filter: self.filter,
            case_sensitive: self.case_sensitive.unwrap_or(true),
            use_snapshot_schema: self.use_snapshot_schema,
        })
    }
}

/// The plan of a scan, complete.
#[derive(Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(super) struct Planned<'a> {
    status: &'static str,
    /// The API asks for one. Nothing is kept under it.
    plan_id: uuid::Uuid,
    file_scan_tasks: Vec<FileScanTask<'a>>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
struct FileScanTask<'a> {
    data_file: ScanFile<'a>,
    /// What the client has to filter the file's rows by. A client may take a file without it for one whose rows are all
    /// wanted, as `PyIceberg` does when it counts.
    #[serde(skip_serializing_if = "Option::is_none")]
    residual_filter: Option<&'a Value>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
struct ScanFile<'a> {
    content: &'static str,
    file_path: &'a str,
    file_format: String,
    spec_id: i32,
    partition: &'a [Value],
    file_size_in_bytes: u64,
    record_count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    split_offsets: Option<&'a [i64]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sort_order_id: Option<i32>,
}

impl<'a> Planned<'a> {
    pub(super) fn of(files: &'a [ScannedFile], scan: &'a Scan) -> Self {
        let task = |ScannedFile { file, spec_id, partition }: &'a ScannedFile| FileScanTask {
            data_file: ScanFile {
                content: "data",
                file_path: file.file_path(),
                file_format: file.file_format().to_string(),
                spec_id: *spec_id,
                partition,
                file_size_in_bytes: file.file_size_in_bytes(),
                record_count: file.record_count(),
                split_offsets: file.split_offsets(),
                sort_order_id: file.sort_order_id(),
            },
            residual_filter: scan.filter.as_ref(),
        };
        let file_scan_tasks = files.iter().map(task).collect();
        Self { status: "completed", plan_id: uuid::Uuid::now_v7(), file_scan_tasks }
    }
}

#[derive(Debug, Deserialize)]
pub(super) struct DropQuery {
    /// Whether the table's files are to be deleted. The specification has no default: `false`, as they can't be brought
    /// back.
    #[serde(default, rename = "purgeRequested", deserialize_with = "bool_in_any_case")]
    pub(super) purge_requested: bool,
}

/// `true` or `false`, also as `True` or `False`, which `PyIceberg` sends. Anything else is an error: it may mean either.
fn bool_in_any_case<'de, D: Deserializer<'de>>(value: D) -> Result<bool, D::Error> {
    let text = String::deserialize(value)?;
    match text.to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(D::Error::custom(format!("purgeRequested is true or false, and not {text:?}"))),
    }
}

/// A change to a table; in a transaction, with the table's name.
#[derive(Debug, Deserialize)]
pub(super) struct CommitTable {
    identifier: Option<Identifier>,
    requirements: Vec<TableRequirement>,
    updates: Vec<TableUpdate>,
}

impl CommitTable {
    pub(super) fn name(&self) -> Result<TableName> {
        let Some(Identifier { namespace, name }) = &self.identifier else {
            return Err(Error::BadRequest("a table change in a transaction needs the table's identifier".into()));
        };
        table_name(&namespace.path(), name)
    }

    pub(super) fn commit(self, rebase: Option<bool>) -> Commit {
        Commit { requirements: self.requirements, updates: self.updates, rebase }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(super) struct CommitTransaction {
    pub(super) table_changes: Vec<CommitTable>,
}

/// The snapshots in a table's metadata. One without any has no such field, and `null`, which `metadata["snapshots"]` would
/// leave behind, is an error to `PyIceberg`.
fn snapshots_mut(metadata: &mut Value) -> Option<&mut Vec<Value>> {
    metadata.get_mut("snapshots")?.as_array_mut()
}

/// Leaves the snapshots in a table's metadata that its branches and tags refer to.
fn keep_referenced(metadata: &mut Value) {
    let refs = metadata["refs"].as_object().into_iter().flat_map(|refs| refs.values());
    let referenced: Vec<i64> = refs.filter_map(|r| r["snapshot-id"].as_i64()).collect();
    if let Some(snapshots) = snapshots_mut(metadata) {
        snapshots.retain(|s| s["snapshot-id"].as_i64().is_some_and(|id| referenced.contains(&id)));
    }
}
