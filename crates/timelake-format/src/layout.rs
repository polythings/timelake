//! Where a table's objects live: the Hadoop-catalog layout other Iceberg engines read (`DuckDB`'s
//! `iceberg_scan('<table dir>')`, Spark's `HadoopCatalog`), and the names Timelake gives the files
//! it writes. The engine, the WebAssembly reader and writer, and the TypeScript client (through
//! the WASM) all build paths here.
//!
//! ```text
//! <warehouse>/timelake-tables.json                                  table index, for stores that can't list
//! <warehouse>/_timelake/                                            what isn't a table's (see below)
//! <warehouse>/<namespace>/<table>/metadata/v<N>.metadata.json       the commit point, written if absent
//! <warehouse>/<namespace>/<table>/metadata/version-hint.text        "<N>", best effort
//! <warehouse>/<namespace>/<table>/metadata/timelake-head            version N for readers (spec 7)
//! <warehouse>/<namespace>/<table>/metadata/snap-<id>-<uuid>.avro    manifest list of snapshot <id>
//! <warehouse>/<namespace>/<table>/metadata/<uuid>-<kind>-m.avro     manifest
//! <warehouse>/<namespace>/<table>/metadata/lvi-<id>-<uuid>.parquet  last-value index of snapshot <id>
//! <warehouse>/<namespace>/<table>/metadata/timelake-expired-<ms>-<uuid>.json  files to delete after <ms> (spec 20)
//! <warehouse>/<namespace>/<table>/metadata/batch-ids-<uuid>.parquet the batch ids of an append, or of expired snapshots
//! <warehouse>/<namespace>/<table>/data/<time>_<chunk>=<label>/<uuid>.parquet
//! ```
//!
//! Namespaces that begin with `_` are Timelake's own: no table can be in one, and nobody lists them. `_timelake/` has what
//! outlives a table or belongs to none, such as the rule sets of a pipeline ([`rule_sets_dir`]).

use std::fmt::{Display, Write as _};

use crate::name::TableName;
use crate::{Chunk, Contract, TABLES_INDEX};

/// Name of the version hint in a table's `metadata/` directory.
const HINT_FILE: &str = "version-hint.text";
/// Name of the head object in a table's `metadata/` directory.
pub const HEAD_FILE: &str = "timelake-head";

/// The folder in a warehouse for what isn't a table's.
const OWN: &str = "_timelake";

/// How the names of the lists of expired files start.
const EXPIRED_FILES: &str = "timelake-expired-";

/// `<warehouse>/<namespace>/<table>`, for a warehouse URI without a trailing slash.
pub fn table_location(warehouse: &str, name: &TableName) -> String {
    format!("{warehouse}/{}/{}", name.namespace(), name.name())
}

/// `<warehouse>/timelake-tables.json`.
pub fn tables_index_uri(warehouse: &str) -> String {
    format!("{warehouse}/{TABLES_INDEX}")
}

/// `<location>/metadata`.
pub fn metadata_dir(location: &str) -> String {
    format!("{location}/metadata")
}

/// `<location>/metadata/v<version>.metadata.json`.
pub fn metadata_uri(location: &str, version: u64) -> String {
    format!("{location}/metadata/v{version}.metadata.json")
}

/// The prefix every metadata file's URI starts with: list it to find the versions.
pub fn metadata_prefix(location: &str) -> String {
    format!("{location}/metadata/v")
}

/// The version of a `…/v<N>.metadata.json` URI.
pub fn metadata_version(uri: &str) -> Option<u64> {
    uri.rsplit('/').next()?.strip_prefix('v')?.strip_suffix(".metadata.json")?.parse().ok()
}

/// `<location>/metadata/version-hint.text`.
pub fn hint_uri(location: &str) -> String {
    format!("{location}/metadata/{HINT_FILE}")
}

/// `<location>/metadata/timelake-head`.
pub fn head_uri(location: &str) -> String {
    format!("{location}/metadata/{HEAD_FILE}")
}

/// A new manifest list of snapshot `snapshot_id`; `unique` (a UUID) keeps retries apart.
pub fn manifest_list_uri(location: &str, snapshot_id: i64, unique: impl Display) -> String {
    format!("{location}/metadata/snap-{snapshot_id}-{unique}.avro")
}

/// A new manifest; `kind` says what it holds (`added`, `merged`, `deleted`, …).
pub fn manifest_uri(location: &str, unique: impl Display, kind: &str) -> String {
    format!("{location}/metadata/{unique}-{kind}-m.avro")
}

/// A new last-value index of snapshot `snapshot_id`.
pub fn last_value_index_uri(location: &str, snapshot_id: i64, unique: impl Display) -> String {
    format!("{location}/metadata/lvi-{snapshot_id}-{unique}.parquet")
}

/// The prefix of the lists of files only expired snapshots used: list it to find them.
pub fn expired_files_prefix(location: &str) -> String {
    format!("{location}/metadata/{EXPIRED_FILES}")
}

/// A new list of files only expired snapshots used, to delete at `due_ms` (ms since the epoch).
pub fn expired_files_uri(location: &str, due_ms: i64, unique: impl Display) -> String {
    format!("{}{due_ms}-{unique}.json", expired_files_prefix(location))
}

/// When the files a `…/timelake-expired-<ms>-<uuid>.json` URI lists may be deleted.
pub fn expired_files_due(uri: &str) -> Option<i64> {
    let name = uri.rsplit('/').next()?.strip_prefix(EXPIRED_FILES)?.strip_suffix(".json")?;
    name.split_once('-')?.0.parse().ok()
}

/// Whether `uri` is in the store (`scheme://authority/`) that `location` is in. Another engine can
/// have added a file from elsewhere to the table by its path.
pub fn in_store(location: &str, uri: &str) -> bool {
    let authority = location.find("://").map_or(0, |i| i + 3);
    let end = location[authority..].find('/').map_or(location.len(), |i| authority + i);
    uri.strip_prefix(&location[..end]).is_some_and(|rest| rest.starts_with('/'))
}

/// A new file of batch ids: an append's, or a table's record of those of expired snapshots.
pub fn batch_ids_uri(location: &str, unique: impl Display) -> String {
    format!("{}{unique}.parquet", batch_ids_prefix(location))
}

/// What the URIs of all files of batch ids start with.
pub fn batch_ids_prefix(location: &str) -> String {
    format!("{location}/metadata/batch-ids-")
}

/// The directory of a partition's data files: `<location>/data/<time>_<chunk>=<label>`
/// (`time_day=2026-01-01`), or `<location>/data` for unpartitioned tables.
pub fn partition_dir(location: &str, contract: &Contract, partition: Option<i32>) -> String {
    match (partition, &contract.time_column, contract.chunk) {
        (Some(v), Some(time_column), Some(chunk)) => {
            format!("{location}/data/{time_column}_{chunk}={}", chunk.label(v))
        }
        _ => format!("{location}/data"),
    }
}

/// A new data file in `dir` (see [`partition_dir`]); `unique` is a time-ordered UUID (v7).
pub fn data_file_uri(dir: &str, unique: impl Display) -> String {
    format!("{dir}/{unique}.parquet")
}

/// Where the pipeline `pipeline` of `timelake-ingest` keeps `what` belongs to the table at `location` with the id
/// `table`, such as the state of its `rules`: numbered files in folders of their own. Another table that gets the
/// location later has another folder, so a pipeline that still runs for the first one doesn't touch it.
pub fn ingest_dir(location: &str, pipeline: &str, what: &str, table: impl Display) -> String {
    format!("{location}/ingest/{pipeline}/{what}/{table}")
}

/// Where the rule sets of the pipeline `pipeline` of `timelake-ingest` for the table `table` are: numbered files in a
/// folder for each. People write them, so they aren't in the table's folder, and stay if somebody drops it.
pub fn rule_sets_dir(warehouse: &str, table: &TableName, pipeline: &str) -> String {
    format!("{warehouse}/{OWN}/ingest/{table}/{pipeline}/rule-sets")
}

/// Whether the file at `uri` has a name that Timelake gives to a file of the table at `location`. Any other file
/// there is another program's.
pub fn is_timelakes(location: &str, uri: &str) -> bool {
    let Some(path) = uri.strip_prefix(location).and_then(|path| path.strip_prefix('/')) else { return false };
    if let Some(name) = path.strip_prefix("metadata/") {
        return !name.contains('/') && is_metadata_name(name);
    }
    if let Some(path) = path.strip_prefix("ingest/") {
        return is_ingest_path(path);
    }
    let Some(path) = path.strip_prefix("data/") else { return false };
    let (dir, name) = path.rsplit_once('/').unwrap_or(("", path));
    let id = name.strip_suffix(".parquet").filter(|id| is_uuid(id));
    (dir.is_empty() || is_partition_name(dir)) && id.is_some_and(|id| id.as_bytes()[14] == b'7')
}

/// Whether a file in `metadata/` with this name is one of Timelake's.
fn is_metadata_name(name: &str) -> bool {
    let numbered = |start: &str, end: &str| {
        let parts =
            name.strip_prefix(start).and_then(|name| name.strip_suffix(end)).and_then(|name| name.split_once('-'));
        parts.is_some_and(|(number, unique)| number.parse::<i64>().is_ok() && is_uuid(unique))
    };
    let manifest = || {
        let parts = name.strip_suffix("-m.avro").and_then(|name| name.split_at_checked(36));
        parts.is_some_and(|(unique, kind)| is_uuid(unique) && kind.starts_with('-'))
    };
    [HINT_FILE, HEAD_FILE].contains(&name)
        || metadata_version(name).is_some()
        || numbered("snap-", ".avro")
        || numbered("lvi-", ".parquet")
        || numbered(EXPIRED_FILES, ".json")
        || manifest()
}

/// Whether `path` is that of a file in a folder of [`ingest_dir`]: `<pipeline>/<what>/<table>/<folder>/v<number>`, with one or
/// more folders, and the end of a name that such files have. Or one with rows, in `<folder>/rows`.
fn is_ingest_path(path: &str) -> bool {
    let mut parts = path.splitn(4, '/').skip(2);
    let (table, file) = (parts.next(), parts.next().and_then(|path| path.rsplit_once('/')));
    let number = file.and_then(|(_, name)| name.strip_suffix(".parquet").or_else(|| name.strip_suffix(".json")));
    let number = number.and_then(|name| name.strip_prefix('v'));
    let has_rows =
        |(folder, name): (&str, &str)| folder.ends_with("/rows") && name.strip_suffix(".arrows").is_some_and(is_uuid);
    table.is_some_and(is_uuid)
        && (number.is_some_and(|number| number.parse::<u64>().is_ok()) || file.is_some_and(has_rows))
}

/// Whether `dir` is `<time>_<chunk>=<label>`.
fn is_partition_name(dir: &str) -> bool {
    let field = dir.rsplit_once('=').and_then(|(field, _)| field.rsplit_once('_'));
    !dir.contains('/') && field.is_some_and(|(_, chunk)| chunk.parse::<Chunk>().is_ok())
}

/// Whether `s` is a UUID as Timelake writes it: in lowercase, with hyphens.
fn is_uuid(s: &str) -> bool {
    let digit = |b: u8| matches!(b, b'0'..=b'9' | b'a'..=b'f');
    s.len() == 36
        && s.bytes().enumerate().all(|(i, b)| if matches!(i, 8 | 13 | 18 | 23) { b == b'-' } else { digit(b) })
}

/// The name of a time-series table's partition field, `<time>_<chunk>` as a valid Avro name:
/// manifests record it as an Avro field, which readers reject otherwise.
pub fn partition_field_name(time_column: &str, chunk: Chunk) -> String {
    avro_name(&format!("{time_column}_{chunk}"))
}

/// `name` as a valid Avro name, by the rule Iceberg's Avro schemas use: a leading digit gets a
/// `_` before it, and any other character outside `[A-Za-z0-9_]` becomes `_x` and its code in
/// uppercase hex (`event-time` → `event_x2Dtime`). Valid names are unchanged.
pub fn avro_name(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for (i, c) in name.chars().enumerate() {
        match c {
            'A'..='Z' | 'a'..='z' | '_' => out.push(c),
            '0'..='9' if i > 0 => out.push(c),
            '0'..='9' => {
                out.push('_');
                out.push(c);
            }
            _ => write!(out, "_x{:X}", u32::from(c)).expect("writing to a String can't fail"),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::property;

    #[test]
    fn table_paths() {
        let name: TableName = "iot.readings".parse().unwrap();
        let t = table_location("s3://b/lake", &name);
        assert_eq!(t, "s3://b/lake/iot/readings");
        assert_eq!(tables_index_uri("s3://b/lake"), "s3://b/lake/timelake-tables.json");
        assert_eq!(metadata_uri(&t, 12), "s3://b/lake/iot/readings/metadata/v12.metadata.json");
        assert!(metadata_uri(&t, 12).starts_with(&metadata_prefix(&t)));
        assert_eq!(hint_uri(&t), "s3://b/lake/iot/readings/metadata/version-hint.text");
        assert_eq!(head_uri(&t), "s3://b/lake/iot/readings/metadata/timelake-head");
        assert_eq!(manifest_list_uri(&t, 7, "u"), "s3://b/lake/iot/readings/metadata/snap-7-u.avro");
        assert_eq!(manifest_uri(&t, "u", "added"), "s3://b/lake/iot/readings/metadata/u-added-m.avro");
        assert_eq!(last_value_index_uri(&t, 7, "u"), "s3://b/lake/iot/readings/metadata/lvi-7-u.parquet");
        assert_eq!(batch_ids_uri(&t, "u"), "s3://b/lake/iot/readings/metadata/batch-ids-u.parquet");
    }

    #[test]
    fn a_store_is_a_scheme_and_an_authority() {
        let inside = [
            ("s3://lake/iot/t", "s3://lake/other/x.parquet"),
            ("s3://lake", "s3://lake/x"),
            ("file:///tmp/wh/iot/t", "file:///elsewhere/x"),
        ];
        for (location, uri) in inside {
            assert!(in_store(location, uri), "{location}, {uri}");
        }
        for uri in ["s3://lake-2/x", "s3://lak/x", "gs://lake/x", "s3://lake", "/lake/x", ""] {
            assert!(!in_store("s3://lake/iot/t", uri), "{uri}");
        }
    }

    #[test]
    fn metadata_versions() {
        assert_eq!(metadata_version("s3://b/t/metadata/v12.metadata.json"), Some(12));
        assert_eq!(metadata_version("v3.metadata.json"), Some(3));
        for other in ["s3://b/t/metadata/version-hint.text", "s3://b/t/metadata/vx.metadata.json", "v1.metadata"] {
            assert_eq!(metadata_version(other), None, "{other}");
        }
    }

    #[test]
    fn data_paths() {
        let contract = Contract::from_properties(&HashMap::from([
            (property::TIME_COLUMN.to_string(), "time".to_string()),
            (property::CHUNK.to_string(), "day".to_string()),
        ]))
        .unwrap();
        assert_eq!(partition_dir("s3://b/t", &contract, Some(20_454)), "s3://b/t/data/time_day=2026-01-01");
        assert_eq!(partition_dir("s3://b/t", &contract, None), "s3://b/t/data");
        let plain = Contract::from_properties(&HashMap::new()).unwrap();
        assert_eq!(partition_dir("s3://b/t", &plain, Some(1)), "s3://b/t/data");
        assert_eq!(data_file_uri("s3://b/t/data", "u"), "s3://b/t/data/u.parquet");
        assert_eq!(partition_field_name("event-time", Chunk::Hour), "event_x2Dtime_hour");
    }

    /// Of the files at a table's location, those whose names say that Timelake wrote them.
    #[test]
    fn own_files() {
        let t = "s3://b/lake/iot/readings";
        let (v4, v7) = ("0b0a7f63-6d0e-4a0c-9a43-0b8f5f3d9c11", "01941f29-7c00-7000-8000-0123456789ab");
        let day = Contract::from_properties(&HashMap::from([
            (property::TIME_COLUMN.to_string(), "event-time".to_string()),
            (property::CHUNK.to_string(), "day".to_string()),
        ]))
        .unwrap();
        let own = [
            metadata_uri(t, 12),
            hint_uri(t),
            head_uri(t),
            manifest_list_uri(t, 7, v4),
            manifest_uri(t, v4, "added"),
            last_value_index_uri(t, 7, v4),
            expired_files_uri(t, 1_766_000_000_000, v4),
            data_file_uri(&partition_dir(t, &day, Some(20_454)), v7),
            data_file_uri(&partition_dir(t, &day, None), v7),
            format!("{}/_all/v12.parquet", ingest_dir(t, "gateways", "rules", v4)),
            format!("{}/shard-1/v3.json", ingest_dir(t, "gateways", "telemetry", v4)),
            format!("{}/too_warm/v0.json", ingest_dir(t, "gateways", "functions", v4)),
            format!("{}/too_warm/v7.parquet", ingest_dir(t, "gateways", "functions", v4)),
            format!("{}/_all/rows/{v4}.arrows", ingest_dir(t, "gateways", "rules", v4)),
        ];
        for uri in own {
            assert!(is_timelakes(t, &uri), "{uri}");
        }
        let others = [
            // Of a table in another Iceberg catalog.
            format!("metadata/00005-{v4}.metadata.json"),
            format!("metadata/snap-7-1-{v4}.avro"),
            format!("metadata/{v4}-m0.avro"),
            format!("data/time_day=2026-01-01/00000-0-{v4}.parquet"),
            // Of no table.
            format!("{v7}.parquet"),
            format!("data/{v4}.parquet"),
            format!("data/site=7/{v7}.parquet"),
            format!("data/a/time_day=2026-01-01/{v7}.parquet"),
            format!("metadata/old/{v4}-added-m.avro"),
            "data/readings.parquet".to_string(),
            "metadata/old/v1.metadata.json".to_string(),
            "ingest/v1.parquet".to_string(),
            "ingest/gateways/v1.parquet".to_string(),
            "ingest/gateways/rules/_all/v1.parquet".to_string(),
            format!("ingest/gateways/{v4}/_all/v1.parquet"),
            format!("ingest/gateways/rules/{v4}/v1.parquet"),
            format!("ingest/gateways/rules/{v4}/_all/readings.parquet"),
            format!("ingest/gateways/rules/{v4}/_all/{v4}.arrows"),
            format!("ingest/gateways/rules/{v4}/_all/rows/readings.arrows"),
            format!("ingest/gateways/rules/{v4}/_all/v1.csv"),
            "notes.txt".to_string(),
        ];
        for path in others {
            assert!(!is_timelakes(t, &format!("{t}/{path}")), "{path}");
        }
        assert!(!is_timelakes(t, &hint_uri("s3://b/lake/iot/readings2")));
    }

    #[test]
    fn avro_names() {
        assert_eq!(avro_name("time_day"), "time_day");
        assert_eq!(avro_name("event-time_day"), "event_x2Dtime_day");
        assert_eq!(avro_name("1st"), "_1st");
        assert_eq!(avro_name("a b\"é"), "a_x20b_x22_xE9");
    }
}
