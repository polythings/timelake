//! The times in a table's metadata. Each version has one, `last-updated-ms`, and two logs have those of the versions
//! before it and of the snapshots that were current. They come from the clocks of the machines that made the changes.
//!
//! Readers rely on their order: Iceberg for Java and iceberg-rust [refuse](others_refuse) a table whose times go back by
//! more than a minute. So a change that is made by a machine whose clock is behind gets a time [just after](after) the
//! change before it, and a table where that wasn't done, by Timelake up to 0.7.0 or by another program, is read with its
//! times [put in order](put_in_order). The next version is written so, and `maintain` writes one if others refuse the
//! newest.

use serde_json::{Value, json};

const LOGS: [&str; 2] = ["snapshot-log", "metadata-log"];
const TIME: &str = "timestamp-ms";
const UPDATED: &str = "last-updated-ms";
/// How far a time may be before the one that was logged before it, for the readers that look.
const ALLOWED_MS: i64 = 60_000;

/// The time of a change by a machine whose clock says `now_ms`, to a table whose last change was at `last_ms`. It is always
/// a later one: if two snapshots have the same time, Iceberg for Java takes the first of them for a query as of that time,
/// and as of any time until the next change.
pub fn after(last_ms: i64, now_ms: i64) -> i64 {
    now_ms.max(last_ms.saturating_add(1))
}

/// Whether no time in `metadata`, the content of a metadata file, is before one that was logged before it.
pub fn is_in_order(metadata: &Value) -> bool {
    LOGS.iter().all(|log| logged(metadata, log).is_sorted())
}

/// Whether Iceberg for Java and iceberg-rust refuse `metadata` because its times go back too far.
pub fn others_refuse(metadata: &Value) -> bool {
    LOGS.iter().any(|log| {
        let next = logged(metadata, log).skip(1);
        logged(metadata, log).zip(next).any(|(time, next)| time.saturating_sub(next) > ALLOWED_MS)
    })
}

/// The times in `log`, and then the one of the version.
fn logged<'a>(metadata: &'a Value, log: &str) -> impl Iterator<Item = i64> + 'a {
    let entries = metadata.get(log).and_then(Value::as_array).into_iter().flatten();
    entries.map(|entry| &entry[TIME]).chain([&metadata[UPDATED]]).filter_map(Value::as_i64)
}

/// Gives each time in `metadata` that is before one that was logged before it that other one. No time gets earlier, and
/// those of the snapshots themselves stay as they are.
pub fn put_in_order(metadata: &mut Value) {
    let mut latest = i64::MIN;
    for log in LOGS {
        let mut last = i64::MIN;
        let entries = metadata.get_mut(log).and_then(Value::as_array_mut).into_iter().flatten();
        for time in entries.filter_map(|entry| entry.get_mut(TIME)) {
            last = raise(time, last);
        }
        latest = latest.max(last);
    }
    if let Some(updated) = metadata.get_mut(UPDATED) {
        raise(updated, latest);
    }
}

/// Makes `metadata`, whose file is `previous` and whose times are [in order](put_in_order), that of the next version, with
/// nothing changed but its time, and an entry for `previous` in the log of versions. Nothing is dropped, also if the log
/// is longer than the table wants it then. The next change shortens it.
pub fn put_next_in_order(metadata: &mut Value, previous: &str, now_ms: i64) {
    put_in_order(metadata);
    let before = json!({"timestamp-ms": metadata[UPDATED], "metadata-file": previous});
    let at = metadata[UPDATED].as_i64().map_or(now_ms, |last_ms| after(last_ms, now_ms));
    if let Some(metadata) = metadata.as_object_mut() {
        let log = metadata.entry("metadata-log").or_insert_with(|| json!([]));
        if let Some(log) = log.as_array_mut() {
            log.push(before);
        }
        metadata.insert(UPDATED.into(), at.into());
    }
}

/// `time`, which is `earliest` afterwards if it was before that.
fn raise(time: &mut Value, earliest: i64) -> i64 {
    let Some(found) = time.as_i64() else { return earliest };
    if found < earliest {
        *time = earliest.into();
    }
    found.max(earliest)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn metadata(snapshots: &[i64], versions: &[i64], updated: i64) -> Value {
        let log = |times: &[i64]| -> Vec<Value> { times.iter().map(|time| json!({"timestamp-ms": time})).collect() };
        json!({"last-updated-ms": updated, "snapshot-log": log(snapshots), "metadata-log": log(versions)})
    }

    #[test]
    fn the_next_version_has_the_same_table_and_a_longer_log() {
        let mut found = metadata(&[10, 200], &[10], 100);
        found["snapshots"] = json!([{"snapshot-id": 1, "timestamp-ms": 10}, {"snapshot-id": 2, "timestamp-ms": 200}]);
        let mut next = found.clone();
        put_next_in_order(&mut next, "v3", 150);
        let mut expected = metadata(&[10, 200], &[10, 200], 201);
        expected["metadata-log"][1]["metadata-file"] = json!("v3");
        expected["snapshots"] = found["snapshots"].clone();
        assert_eq!(next, expected);

        let mut first = json!({"last-updated-ms": 100});
        put_next_in_order(&mut first, "v1", 300);
        let log = json!([{"timestamp-ms": 100, "metadata-file": "v1"}]);
        assert_eq!(first, json!({"last-updated-ms": 300, "metadata-log": log}));
    }

    #[test]
    fn a_minute_back_is_allowed() {
        for (metadata, refused) in [
            (metadata(&[0, 100_000], &[0, 100_000], 100_000), false),
            (metadata(&[0, 100_000], &[0], 40_000), false),
            (metadata(&[0, 100_000], &[0], 39_999), true),
            (metadata(&[0], &[0, 100_000], 39_999), true),
            // By a version before it.
            (metadata(&[0], &[100_000, 0], 200_000), true),
            // Each a bit, compared with the one before it.
            (metadata(&[0], &[100_000, 50_000], 10_000), false),
        ] {
            assert_eq!(others_refuse(&metadata), refused, "{metadata}");
        }
        assert!(!others_refuse(&json!({})));
    }

    /// So a query for an earlier time finds the same snapshot as before, also through other readers.
    #[test]
    fn tables_of_all_releases_are_in_order_and_stay_as_they_are() {
        let mut files = 0;
        let mut folders =
            vec![std::path::PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/upgrade"))];
        while let Some(folder) = folders.pop() {
            for path in std::fs::read_dir(&folder).unwrap().map(|entry| entry.unwrap().path()) {
                if path.is_dir() {
                    folders.push(path);
                } else if path.to_str().unwrap().ends_with(".metadata.json") {
                    let found: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
                    let mut metadata = found.clone();
                    put_in_order(&mut metadata);
                    assert!(is_in_order(&found) && metadata == found, "{}", path.display());
                    files += 1;
                }
            }
        }
        assert!(files > 50, "{files}");
    }

    #[test]
    fn times_are_put_in_order() {
        for (found, expected) in [
            (metadata(&[10, 20], &[10, 15, 20], 20), None),
            (metadata(&[], &[], 5), None),
            // The version is from a machine whose clock is behind.
            (metadata(&[10, 20], &[10, 30], 25), Some(metadata(&[10, 20], &[10, 30], 30))),
            (metadata(&[10, 40], &[10, 30], 35), Some(metadata(&[10, 40], &[10, 30], 40))),
            // As one before it was.
            (metadata(&[10, 5, 20], &[10, 5, 7, 20], 20), Some(metadata(&[10, 10, 20], &[10, 10, 10, 20], 20))),
        ] {
            assert_eq!(is_in_order(&found), expected.is_none(), "{found}");
            let mut metadata = found.clone();
            put_in_order(&mut metadata);
            assert_eq!(metadata, expected.unwrap_or(found));
            assert!(is_in_order(&metadata));
        }
        let mut other = json!({"snapshot-log": 7, "metadata-log": [{}, {"timestamp-ms": "x"}]});
        assert!(is_in_order(&other));
        put_in_order(&mut other);
        assert_eq!(other, json!({"snapshot-log": 7, "metadata-log": [{}, {"timestamp-ms": "x"}]}));
    }
}
