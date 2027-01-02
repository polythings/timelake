//! What the REST specification (`rest-catalog-open-api.yaml`, December 2026) says about the objects in the catalog's
//! answers. The tests' client holds every answer to it, since clients do: `PyIceberg`, for one, can't load a table with a
//! `null` where the specification has an optional array.

use axum::http::Method;
use serde_json::Value;

/// The objects: each field and its type. `*` is a required one. An optional one without a value is left out: none of them
/// can be `null`. `[…]` is a list, `{…}` an object whose fields have any name.
const OBJECTS: &[(&str, &[(&str, &str)])] = &[
    ("CatalogConfig", &[("*defaults", "{string}"), ("*overrides", "{string}"), ("endpoints", "[string]")]),
    ("ErrorResponse", &[("*error", "Error")]),
    ("Error", &[("*message", "string"), ("*type", "string"), ("*code", "integer"), ("stack", "[string]")]),
    ("ListNamespaces", &[("namespaces", "[Namespace]")]),
    ("GetNamespace", &[("*namespace", "Namespace"), ("properties", "{string}")]),
    ("ListTables", &[("identifiers", "[Identifier]")]),
    ("Identifier", &[("*namespace", "Namespace"), ("*name", "string")]),
    ("LoadTable", &[("metadata-location", "string"), ("*metadata", "TableMetadata"), ("config", "{string}")]),
    ("CommitTable", &[("*metadata-location", "string"), ("*metadata", "TableMetadata"), ("config", "{string}")]),
    (
        "TableMetadata",
        &[
            ("*format-version", "integer"),
            ("*table-uuid", "string"),
            ("location", "string"),
            ("last-updated-ms", "integer"),
            ("next-row-id", "integer"),
            ("properties", "{string}"),
            ("schemas", "[Schema]"),
            ("current-schema-id", "integer"),
            ("last-column-id", "integer"),
            ("partition-specs", "[PartitionSpec]"),
            ("default-spec-id", "integer"),
            ("last-partition-id", "integer"),
            ("sort-orders", "[SortOrder]"),
            ("default-sort-order-id", "integer"),
            ("encryption-keys", "[EncryptedKey]"),
            ("snapshots", "[Snapshot]"),
            ("refs", "{SnapshotReference}"),
            ("current-snapshot-id", "integer"),
            ("last-sequence-number", "integer"),
            ("snapshot-log", "[SnapshotLogEntry]"),
            ("metadata-log", "[MetadataLogEntry]"),
            ("statistics", "[StatisticsFile]"),
            ("partition-statistics", "[PartitionStatisticsFile]"),
            // Of format version 1, in the table specification only.
            ("schema", "Schema"),
            ("partition-spec", "[PartitionField]"),
        ],
    ),
    (
        "Schema",
        &[
            ("*type", "string"),
            ("*fields", "[StructField]"),
            ("schema-id", "integer"),
            ("identifier-field-ids", "[integer]"),
        ],
    ),
    (
        "StructField",
        &[
            ("*id", "integer"),
            ("*name", "string"),
            ("*type", "Type"),
            ("*required", "boolean"),
            ("doc", "string"),
            ("initial-default", "any"),
            ("write-default", "any"),
        ],
    ),
    ("struct", &[("*type", "string"), ("*fields", "[StructField]")]),
    (
        "list",
        &[("*type", "string"), ("*element-id", "integer"), ("*element", "Type"), ("*element-required", "boolean")],
    ),
    (
        "map",
        &[
            ("*type", "string"),
            ("*key-id", "integer"),
            ("*key", "Type"),
            ("*value-id", "integer"),
            ("*value", "Type"),
            ("*value-required", "boolean"),
        ],
    ),
    ("PartitionSpec", &[("spec-id", "integer"), ("*fields", "[PartitionField]")]),
    (
        "PartitionField",
        &[("field-id", "integer"), ("*source-id", "integer"), ("*name", "string"), ("*transform", "string")],
    ),
    ("SortOrder", &[("*order-id", "integer"), ("*fields", "[SortField]")]),
    (
        "SortField",
        &[("*source-id", "integer"), ("*transform", "string"), ("*direction", "string"), ("*null-order", "string")],
    ),
    (
        "EncryptedKey",
        &[
            ("*key-id", "string"),
            ("*encrypted-key-metadata", "string"),
            ("encrypted-by-id", "string"),
            ("properties", "{string}"),
        ],
    ),
    (
        "Snapshot",
        &[
            ("*snapshot-id", "integer"),
            ("parent-snapshot-id", "integer"),
            ("sequence-number", "integer"),
            ("*timestamp-ms", "integer"),
            ("*manifest-list", "string"),
            ("first-row-id", "integer"),
            ("added-rows", "integer"),
            ("*summary", "{string}"),
            ("schema-id", "integer"),
        ],
    ),
    (
        "SnapshotReference",
        &[
            ("*type", "string"),
            ("*snapshot-id", "integer"),
            ("max-ref-age-ms", "integer"),
            ("max-snapshot-age-ms", "integer"),
            ("min-snapshots-to-keep", "integer"),
        ],
    ),
    ("SnapshotLogEntry", &[("*snapshot-id", "integer"), ("*timestamp-ms", "integer")]),
    ("MetadataLogEntry", &[("*metadata-file", "string"), ("*timestamp-ms", "integer")]),
    (
        "StatisticsFile",
        &[
            ("*snapshot-id", "integer"),
            ("*statistics-path", "string"),
            ("*file-size-in-bytes", "integer"),
            ("*file-footer-size-in-bytes", "integer"),
            ("key-metadata", "string"),
            ("*blob-metadata", "[BlobMetadata]"),
        ],
    ),
    (
        "PartitionStatisticsFile",
        &[("*snapshot-id", "integer"), ("*statistics-path", "string"), ("*file-size-in-bytes", "integer")],
    ),
    (
        "BlobMetadata",
        &[
            ("*type", "string"),
            ("*snapshot-id", "integer"),
            ("*sequence-number", "integer"),
            ("*fields", "[integer]"),
            ("properties", "{string}"),
        ],
    ),
    (
        "PlanTableScan",
        &[
            ("*status", "string"),
            ("*plan-id", "string"),
            ("file-scan-tasks", "[FileScanTask]"),
            ("plan-tasks", "[string]"),
            ("delete-files", "[DataFile]"),
        ],
    ),
    (
        "FileScanTask",
        &[("*data-file", "DataFile"), ("delete-file-references", "[integer]"), ("residual-filter", "any")],
    ),
    (
        "DataFile",
        &[
            ("*spec-id", "integer"),
            ("*partition", "[any]"),
            ("*content", "string"),
            ("*file-path", "string"),
            ("*file-format", "string"),
            ("*file-size-in-bytes", "integer"),
            ("*record-count", "integer"),
            ("split-offsets", "[integer]"),
            ("sort-order-id", "integer"),
        ],
    ),
];

/// Panics unless `answer` is what the specification has for the request.
pub(crate) fn check(method: &Method, path: &str, status: u16, answer: &Value) {
    let path = path.split('?').next().unwrap();
    let parts: Vec<&str> = path.trim_matches('/').split('/').collect();
    let what = match (method.as_str(), parts.as_slice()) {
        // An answer without a body: to HEAD, and 204.
        _ if answer.is_null() => return,
        _ if status >= 400 => "ErrorResponse",
        (_, ["v1", "config"]) => "CatalogConfig",
        ("GET", ["v1", "namespaces"]) => "ListNamespaces",
        // The answer to creating one has the same fields.
        ("POST", ["v1", "namespaces"]) | ("GET", ["v1", "namespaces", _]) => "GetNamespace",
        ("GET", ["v1", "namespaces", _, "tables"]) => "ListTables",
        ("POST", ["v1", "namespaces", _, "tables"]) | ("GET", ["v1", "namespaces", _, "tables", _]) => "LoadTable",
        ("POST", ["v1", "namespaces", _, "tables", _]) => "CommitTable",
        ("POST", ["v1", "namespaces", _, "tables", _, "plan"]) => "PlanTableScan",
        _ => panic!("{method} {path} isn't in the specification as the tests have it"),
    };
    if let Err(why) = fits(answer, what) {
        panic!("{method} {path}: {what}{why}\n{answer:#}");
    }
}

/// Whether `value` is of the type `what`, or where it isn't.
fn fits(value: &Value, what: &str) -> Result<(), String> {
    let is = |fits: bool| if fits { Ok(()) } else { Err(format!(" is {value}, and not {what}")) };
    if let Some(item) = what.strip_prefix('[').and_then(|w| w.strip_suffix(']')) {
        is(value.is_array())?;
        let mut items = value.as_array().unwrap().iter().enumerate();
        return items.try_for_each(|(i, v)| fits(v, item).map_err(|why| format!("[{i}]{why}")));
    }
    if let Some(field) = what.strip_prefix('{').and_then(|w| w.strip_suffix('}')) {
        is(value.is_object())?;
        let mut fields = value.as_object().unwrap().iter();
        return fields.try_for_each(|(name, v)| fits(v, field).map_err(|why| format!(".{name}{why}")));
    }
    match what {
        "string" => is(value.is_string()),
        "integer" => is(value.is_i64()),
        "boolean" => is(value.is_boolean()),
        "any" => is(!value.is_null()),
        "Namespace" => fits(value, "[string]"),
        "Type" if value.is_string() => Ok(()),
        "Type" => fits(value, value["type"].as_str().unwrap_or("struct")),
        object => {
            is(value.is_object())?;
            let (_, fields) = OBJECTS.iter().find(|(name, _)| *name == object).unwrap();
            for (field, what) in *fields {
                let name = field.trim_start_matches('*');
                match value.get(name) {
                    Some(value) => fits(value, what).map_err(|why| format!(".{name}{why}"))?,
                    None if field.starts_with('*') => return Err(format!(".{name} is missing")),
                    None => {}
                }
            }
            let is_known = |name: &str| fields.iter().any(|(field, _)| field.trim_start_matches('*') == name);
            let unknown = value.as_object().unwrap().keys().find(|name| !is_known(name));
            unknown.map_or(Ok(()), |name| Err(format!(".{name} isn't in the specification")))
        }
    }
}

#[test]
fn a_wrong_answer_is_found() {
    let metadata =
        |snapshots: Value| serde_json::json!({"format-version": 2, "table-uuid": "", "snapshots": snapshots});
    let snapshot = serde_json::json!({"snapshot-id": 1, "timestamp-ms": 1, "manifest-list": "", "summary": {"a": 1}});
    for (metadata, why) in [
        (metadata(Value::Null), ".snapshots is null, and not [Snapshot]"),
        (metadata(serde_json::json!([snapshot])), ".snapshots[0].summary.a is 1, and not string"),
        (serde_json::json!({"format-version": 2}), ".table-uuid is missing"),
        (serde_json::json!({"format-version": 2, "table-uuid": "", "extra": 1}), ".extra isn't in the specification"),
    ] {
        assert_eq!(fits(&metadata, "TableMetadata"), Err(why.into()));
    }
    assert_eq!(fits(&metadata(serde_json::json!([])), "TableMetadata"), Ok(()));
}
