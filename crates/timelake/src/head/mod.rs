//! The head object (spec 7, P1): `<table>/metadata/timelake-head`, one object holding what a
//! reader needs to plan a query at the current version: the table metadata, the live data files
//! with their column statistics, and the last-value index and footers when they fit. A cold query
//! reads it instead of following the version hint, metadata, manifest list and manifests one by
//! one. Its layout and sections are `timelake_format::head`'s, shared with the WASM reader and
//! writer.
//!
//! The head is a cache of a commit, not part of it. `vN.metadata.json` stays the commit point, so
//! other Iceberg engines see no change. The head is written in the background after each commit
//! and never replaces a newer one; readers check that `vN+1.metadata.json` doesn't exist before
//! they rely on it, and load the table the slow way when it does.

mod codec;

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;

pub(crate) use self::codec::Codecs;
use crate::TableName;
use crate::error::Result;
use crate::lake::Lake;
use crate::maintain::is_not_found;
use crate::storage::VersionedWrite;
use crate::table::{LiveEntry, Table};
use crate::{footer, lvi, times};
pub use timelake_format::FormatError;
use timelake_format::head::content::{Contents, HeadBuilder, footer_order};
pub use timelake_format::head::{ArrowCodec, HeadCodec, HeadDoc, JsonCodec};
use timelake_format::head::{Header, MAX_HEADER};
use timelake_format::iceberg::Entry;
use timelake_format::layout::{head_uri, metadata_uri};
use timelake_format::maintain::Owner;

/// Attempts to replace a head that other writers keep changing. Each time, one of them has written its own, which can be
/// older than this one, but is newer than the one before. So a writer is only late as often as others write at that time.
const WRITE_ATTEMPTS: usize = 20;
/// Footers read from the store at once while writing a head.
const FOOTER_READS: usize = 16;

/// The table version the stored head describes, if there is a head this process can parse.
pub(crate) async fn stored_version(table: &Table) -> Result<Option<u64>> {
    let prefix = table.lake().storage().read_prefix_versioned(&head_uri(table.location()), MAX_HEADER).await?;
    Ok(prefix.and_then(|(bytes, _)| Header::parse(&bytes).map(|h| h.version)))
}

/// Writes `table`'s head now (commits have it written by [`crate::pointers`], in the background).
pub(crate) async fn write(table: &Table) -> Result<()> {
    let lake = table.lake();
    // The head would have the times in order that other engines refuse in the metadata file, and hide that from
    // `maintain`, which repairs it.
    if table.others_refuse() || lake.has_newer(table.name(), table.version()) {
        return Ok(());
    }
    let storage = lake.storage();
    let uri = head_uri(table.location());
    let contract = table.contract();
    let deleted = &lake.caches().deleted_heads;
    let Some(codec) = contract.head_format.as_deref().and_then(|f| lake.head_codecs().get(f)) else {
        // Turned off, or a codec this process doesn't have: leave no head behind that could go
        // stale. Once is enough, not a request on every commit.
        if deleted.get(&uri).is_none() {
            storage.delete(&uri).await?;
            deleted.insert(uri, ());
        }
        return Ok(());
    };
    deleted.remove(&uri);
    let chunk = table.contract().chunk;
    let files = table.files().await?.iter().map(|e| e.to_shared(chunk)).collect::<Result<Vec<_>>>()?;
    let json = serde_json::to_string(table.metadata())?;
    let mut head = HeadBuilder::new(table.version(), codec.as_ref(), json, &files, contract.head_inline_bytes)?;
    if let Some(index) = table.last_value_index() {
        match lvi::read(table, &index).await {
            Ok(index) => _ = head.last_values(&index)?,
            // Another program deleted it (#555). Readers need the head without it as well.
            Err(e) if is_not_found(&e) => {}
            Err(e) => return Err(e),
        }
    }
    add_footers(table, &uri, &footer_order(&files), &mut head).await?;
    write_if_newer(table, &uri, Bytes::from(head.finish()?)).await
}

/// Adds the footers of `files`, in this order, until one doesn't fit. Those that neither this process nor the stored
/// head has are read from the store (by the background task that writes the head).
async fn add_footers(table: &Table, uri: &str, files: &[&Entry], head: &mut HeadBuilder<'_>) -> Result<()> {
    let stored = stored_footers(table, uri, files).await?;
    let mut at_once = FOOTER_READS;
    for run in files.chunk_by(|a, b| stored.contains_key(&a.file.path) == stored.contains_key(&b.file.path)) {
        for chunk in run.chunks(at_once) {
            let footers = chunk.iter().map(async |e| match stored.get(&e.file.path) {
                Some(bytes) => Ok(bytes.clone()),
                None => footer::encoded(table.lake(), &e.file.path, e.file.file_size).await,
            });
            for (e, bytes) in chunk.iter().zip(futures::future::try_join_all(footers).await?) {
                if !head.footer(&e.file.path, &bytes) {
                    return Ok(());
                }
            }
        }
        // The stored head ended where the next footer didn't fit, so the first one read after its own is likely the
        // last: read no others with it.
        if stored.contains_key(&run[0].file.path) {
            at_once = 1;
        }
    }
    Ok(())
}

/// The footers in the head that this one is about to replace, by path, if several of the first of `files` that an earlier
/// commit added aren't in the lake's cache, as in a process that keeps little or no metadata: one read instead of one
/// for each file. Empty otherwise.
async fn stored_footers(table: &Table, uri: &str, files: &[&Entry]) -> Result<HashMap<String, Bytes>> {
    let lake = table.lake();
    let committed = table.current_snapshot().map(|s| s.snapshot_id());
    let missing = |e: &&&Entry| Some(e.snapshot_id) != committed && lake.caches().metadata.peek(&e.file.path).is_none();
    if files.iter().take(FOOTER_READS).filter(missing).count() < 2 {
        return Ok(HashMap::new());
    }
    let Some(bytes) = lake.storage().read_opt(uri).await? else { return Ok(HashMap::new()) };
    // One this process can't decode is replaced all the same.
    let footers = Contents::decode(&bytes, |codec| lake.head_codecs().get(codec)).map(|head| head.footers);
    Ok(footers.unwrap_or_default().into_iter().map(|(path, footer)| (path, footer.into())).collect())
}

/// Writes the head `bytes` of `table` unless the stored one is for its version or a newer one. The write is
/// conditional on the stored head being unchanged since it was read, so two writers can't move it backwards.
/// One of a dropped table is replaced whatever its version is.
async fn write_if_newer(table: &Table, uri: &str, bytes: Bytes) -> Result<()> {
    let storage = table.lake().storage();
    for _ in 0..WRITE_ATTEMPTS {
        let stored = storage.read_prefix_versioned(uri, MAX_HEADER).await?;
        let version = stored.as_ref().and_then(|(prefix, _)| Header::parse(prefix)).map(|h| h.version);
        let keep = match version {
            Some(version) => match version.cmp(&table.version()) {
                Ordering::Less => false,
                Ordering::Equal => is_head_of(table).await?,
                Ordering::Greater => !is_left_over(table, version).await?,
            },
            None => false,
        };
        if keep {
            return Ok(());
        }
        let expected = stored.map(|(_, stored)| stored);
        if storage.write_versioned(uri, bytes.clone(), expected).await? != VersionedWrite::Changed {
            break;
        }
        // Another writer's came first. By the time the store takes the next one, this process can have a newer one.
        tokio::time::sleep(storage.overwrite_interval()).await;
        if table.lake().has_newer(table.name(), table.version()) {
            break;
        }
    }
    Ok(())
}

/// Whether the stored head is of `table`. One of the same version can be another table's, which was dropped
/// without a marker (spec 3).
async fn is_head_of(table: &Table) -> Result<bool> {
    let head = read(table.lake(), table.name(), table.location()).await?;
    Ok(head.is_some_and(|head| head.same_table(table)))
}

/// Whether the stored head (or version hint), of a version above `table`'s, was left by a table that was dropped without
/// a marker, and is not of a commit after `table`'s.
///
/// Usually that version's metadata file is this table's. If it isn't there, it can have expired: expiry deletes many
/// versions with one request, in no order that is known, so an older one can still be there. A listing tells, since
/// no version is newer than `table`'s if the head was left. The file of `table`'s version has to be its own, too:
/// if the table was dropped itself, it is gone, or the next one's, and so is the head.
pub(crate) async fn is_left_over(table: &Table, version: u64) -> Result<bool> {
    let owner = async |version| table.owner_of(&metadata_uri(table.location(), version)).await;
    let own = Some(Owner::Table);
    if owner(version).await? == own {
        return Ok(false);
    }
    let newest = table.lake().newest_listed(table.location()).await?;
    Ok(newest == Some(table.version()) && owner(table.version()).await? == own)
}

/// Loads a table from its head, without checking for newer versions. `None` if the table has no
/// head, or one this process can't decode (an unknown codec or layout).
pub(crate) async fn read(lake: &Lake, name: &TableName, location: &str) -> Result<Option<Table>> {
    let Some(bytes) = lake.storage().read_opt(&head_uri(location)).await? else { return Ok(None) };
    Ok(decode(lake, name, location, &bytes).ok())
}

fn decode(lake: &Lake, name: &TableName, location: &str, bytes: &[u8]) -> Result<Table> {
    let head = Contents::decode(bytes, |codec| lake.head_codecs().get(codec))?;
    let (metadata, others_refuse) = times::read(head.metadata_json.as_bytes())?;
    let table = Table::new(lake.clone(), name.clone(), location.to_string(), head.version, metadata)?
        .refused_by_others(others_refuse);
    let files = head.files.iter().map(|e| LiveEntry::from_shared(e, table.metadata())).collect::<Result<Vec<_>>>()?;
    if let (Some(uri), Some(index)) = (table.last_value_index(), &head.last_values) {
        lvi::keep(lake, uri, index.clone());
    }
    for (path, encoded) in head.footers {
        footer::keep_encoded(lake, path, encoded.into());
    }
    Ok(table.with_files(Arc::new(files)))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use arrow::array::{AsArray, Int64Array, RecordBatch};
    use arrow::datatypes::Float64Type;
    use datafusion::prelude::col;
    use timelake_format::head::encode;

    use super::*;
    use crate::Error;
    use crate::testing::{
        FaultyStore, Op, T0, batch, faulty_lake, no_maintenance, opts, reopen, reopen_caching_metadata,
        reopen_hint_lookup, schema,
    };
    use crate::{Session, TableOptions, property};

    fn with_properties(kv: &[(&str, &str)]) -> TableOptions {
        let mut o = opts();
        o.properties = kv.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())).collect();
        o
    }

    async fn stored_header(lake: &Lake, table: &Table) -> Option<(u64, String)> {
        let bytes = lake.storage().read_opt(&head_uri(table.location())).await.unwrap()?;
        let h = Header::parse(&bytes).unwrap();
        Some((h.version, h.codec.to_string()))
    }

    fn paths(files: &[LiveEntry]) -> Vec<String> {
        let mut v: Vec<String> = files.iter().map(|e| e.data_file.file_path().to_string()).collect();
        v.sort();
        v
    }

    /// A table loaded from its head has the same version, files, statistics and last-value index
    /// as one loaded through the manifests.
    #[tokio::test]
    async fn head_describes_the_table() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let (t, _) = t.append(&[batch(&[(T0, 1, 1.0), (T0 + 1, 2, 2.0)])], no_maintenance()).await.unwrap();
        let (t, _) = t.append(&[batch(&[(T0 + 86_400_000_000, 1, 3.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        assert_eq!(stored_header(&lake, &t).await, Some((3, "arrow".into())));

        let cold = reopen(&store);
        let from_head = cold.table("iot.r").await.unwrap();
        assert_eq!(from_head.version(), 3);
        let files = from_head.known_files().expect("files from the head").to_vec();
        // The same version read through its manifests.
        let metadata = t.metadata().clone();
        let manifests = Table::new(lake.clone(), t.name().clone(), t.location().to_string(), 3, metadata).unwrap();
        let mut expected = manifests.files().await.unwrap().to_vec();
        expected.sort_by(|a, b| a.data_file.file_path().cmp(b.data_file.file_path()));
        let mut got = files.clone();
        got.sort_by(|a, b| a.data_file.file_path().cmp(b.data_file.file_path()));
        assert_eq!(paths(&got), paths(&expected));
        for (g, e) in got.iter().zip(&expected) {
            assert_eq!(g.data_file.as_ref(), e.data_file.as_ref());
            assert_eq!((g.snapshot_id, g.sequence_number), (e.snapshot_id, e.sequence_number));
        }
        let index = from_head.last_value_index().unwrap();
        assert!(cold.caches().metadata.peek(&index).is_some(), "index inline");
    }

    /// Round trips a cold query waits for, one after another, on a store where each request
    /// takes 100 ms of (paused) time: `None` runs `latest`, `Some(sql)` a query. The memory store
    /// stands in for object storage, so filter pushdown is off as `auto` would have it there.
    async fn cold_round_trips(head_format: &str, sql: Option<&str>) -> u128 {
        cold_round_trips_with(&[(property::HEAD_FORMAT, head_format)], sql, reopen).await
    }

    async fn cold_round_trips_with(
        properties: &[(&str, &str)],
        sql: Option<&str>,
        open: fn(&Arc<FaultyStore>) -> Lake,
    ) -> u128 {
        const RTT: Duration = Duration::from_millis(100);
        let (lake, store) = faulty_lake();
        let o = with_properties(&[&[(property::FILTER_PUSHDOWN, "false")], properties].concat());
        let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        t.append(&[batch(&[(T0, 1, 1.0), (T0 + 1, 2, 2.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;

        store.set_latency(RTT);
        let session = Session::new(open(&store));
        let started = tokio::time::Instant::now();
        let df = match sql {
            None => session.latest("iot.r").await.unwrap(),
            Some(sql) => session.sql(sql).await.unwrap(),
        };
        assert_ne!(df.collect().await.unwrap().len(), 0);
        started.elapsed().as_millis() / RTT.as_millis()
    }

    /// With the head, a cold `latest` reads the head and checks for a newer version; a filtered
    /// scan also reads footers (alongside the check) and data. Without it, the version hint,
    /// metadata, manifest list and manifests come first.
    #[tokio::test(start_paused = true)]
    async fn cold_queries_read_the_head_first() {
        let scan = Some("SELECT value FROM iot.r WHERE device = 2");
        assert_eq!(cold_round_trips("arrow", None).await, 1);
        assert_eq!(cold_round_trips("arrow", scan).await, 2);
        // `timelake_version_lookup=hint`: the version hint instead of a listing, then the check.
        assert_eq!(cold_round_trips_with(&[], None, reopen_hint_lookup).await, 2);
        assert_eq!(cold_round_trips_with(&[], scan, reopen_hint_lookup).await, 3);
        assert_eq!(cold_round_trips("none", None).await, 3);
        assert_eq!(cold_round_trips("none", scan).await, 6);
        // Filter pushdown reads the filter column, then the others.
        let pushdown = [(property::FILTER_PUSHDOWN, "true")];
        assert_eq!(cold_round_trips_with(&pushdown, scan, reopen).await, 3);
    }

    /// A head that is behind (its write failed, and so did the version hint's) is noticed, and
    /// the newest version is read.
    #[tokio::test]
    async fn readers_notice_a_stale_head() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let (t, _) = t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        store.fail(Op::Put, "timelake-head");
        store.fail(Op::Put, "version-hint");
        let (t, _) = t.append(&[batch(&[(T0 + 1, 2, 2.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        assert_eq!(stored_header(&lake, &t).await.unwrap().0, 2);

        assert_eq!(reopen(&store).table("iot.r").await.unwrap().version(), 3);
        let session = Session::new(reopen(&store));
        // Rows only in version 3: one in total, with device 2.
        for (sql, expected) in [("SELECT count(*) FROM iot.r", 2), ("SELECT count(*) FROM iot.r WHERE device = 2", 1)] {
            let rows = session.sql(sql).await.unwrap().collect().await.unwrap();
            let n = rows[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
            assert_eq!(n, expected, "{sql}");
        }
        let latest = session.latest("iot.r").await.unwrap().collect().await.unwrap();
        assert_eq!(latest.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    }

    /// A reader that already has a version confirms it with one request (no head download), and
    /// sees a commit made by another process.
    #[tokio::test(start_paused = true)]
    async fn warm_queries_check_for_newer_versions() {
        const RTT: Duration = Duration::from_millis(100);
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let (t, _) = t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        let session = Session::new(reopen(&store));
        let count = || async {
            let rows = session.sql("SELECT count(*) FROM iot.r").await.unwrap().collect().await.unwrap();
            rows[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0)
        };
        assert_eq!(count().await, 1);

        // Past the planning cache's second (wall-clock time).
        std::thread::sleep(Duration::from_millis(1100));
        store.set_latency(RTT);
        let started = tokio::time::Instant::now();
        session.latest("iot.r").await.unwrap().collect().await.unwrap();
        assert_eq!(started.elapsed().as_millis() / RTT.as_millis(), 1);

        store.set_latency(Duration::ZERO);
        t.append(&[batch(&[(T0 + 1, 2, 2.0)])], no_maintenance()).await.unwrap();
        std::thread::sleep(Duration::from_millis(1100));
        assert_eq!(count().await, 2);
    }

    /// Within `version-check-interval` a reader uses its version without a request, and doesn't
    /// see other processes' commits; a session's value overrides the table's.
    #[tokio::test(start_paused = true)]
    async fn version_check_interval_skips_the_check() {
        const RTT: Duration = Duration::from_millis(100);
        let (lake, store) = faulty_lake();
        let o = with_properties(&[(property::VERSION_CHECK_INTERVAL, "1h")]);
        let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        let (t, _) = t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        let session_with = |interval: Option<&str>| {
            let mut config = Session::config();
            if let Some(v) = interval {
                config.options_mut().set("timelake.version_check_interval", v).unwrap();
            }
            Session::with_config(reopen(&store), config)
        };
        let count = |session: &Session| {
            let session = session.clone();
            async move {
                let rows = session.sql("SELECT count(*) FROM iot.r").await.unwrap().collect().await.unwrap();
                rows[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0)
            }
        };
        let (trusting, checking) = (session_with(None), session_with(Some("0s")));
        assert_eq!((count(&trusting).await, count(&checking).await), (1, 1));

        // Past the default second (wall-clock time): only the session with `0s` checks.
        std::thread::sleep(Duration::from_millis(1100));
        store.set_latency(RTT);
        let round_trips = |session: Session| async move {
            let started = tokio::time::Instant::now();
            session.latest("iot.r").await.unwrap().collect().await.unwrap();
            started.elapsed().as_millis() / RTT.as_millis()
        };
        assert_eq!(round_trips(trusting.clone()).await, 0);
        assert_eq!(round_trips(checking.clone()).await, 1);

        store.set_latency(Duration::ZERO);
        t.append(&[batch(&[(T0 + 1, 2, 2.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        assert_eq!((count(&trusting).await, count(&checking).await), (1, 2));
    }

    /// Writers that finish out of order never move the head back.
    #[tokio::test]
    async fn head_never_moves_back() {
        let (lake, _) = faulty_lake();
        let storage = lake.storage();
        let uri = "memory://test/wh/h";
        let v1 = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let (v2, _) = v1.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        let (v3, _) = v2.append(&[batch(&[(T0 + 1, 1, 1.0)])], no_maintenance()).await.unwrap();
        assert_eq!([v1.version(), v2.version(), v3.version()], [1, 2, 3]);
        let head = |v: u64| Bytes::from(encode(v, &JsonCodec, &HeadDoc::default()).unwrap());
        write_if_newer(&v2, uri, head(2)).await.unwrap();
        write_if_newer(&v1, uri, head(1)).await.unwrap();
        assert_eq!(Header::parse(&storage.read(uri).await.unwrap()).unwrap().version, 2);
        write_if_newer(&v3, uri, head(3)).await.unwrap();
        assert_eq!(Header::parse(&storage.read(uri).await.unwrap()).unwrap().version, 3);
    }

    /// JSON has no NaN. If a head gave null for it, the next commit would write the null into its last-value index.
    #[tokio::test]
    async fn the_latest_value_stays_nan_with_any_head() {
        for format in ["arrow", "json", "none"] {
            let (lake, store) = faulty_lake();
            let options = with_properties(&[(property::HEAD_FORMAT, format)]);
            let mut table = lake.create_table("iot.r", &schema(), options).await.unwrap();
            for (device, value) in [(1, f64::NAN), (2, 2.0), (3, f64::INFINITY)] {
                table.append(&[batch(&[(T0, device, value)])], no_maintenance()).await.unwrap();
                crate::flush().await;
                table = reopen(&store).table("iot.r").await.unwrap();
            }
            let latest = Session::new(table.lake().clone()).latest("iot.r").await.unwrap();
            let latest = latest.sort_by(vec![col("device")]).unwrap().collect().await.unwrap();
            let values: Vec<_> = latest
                .iter()
                .flat_map(|rows| rows.column_by_name("value").unwrap().as_primitive::<Float64Type>())
                .map(|v| v.map(|v| v.to_string()))
                .collect();
            assert_eq!(values, ["NaN", "2", "inf"].map(|v| Some(v.to_string())), "{format}");
        }
    }

    #[tokio::test]
    async fn format_is_a_table_property() {
        let (lake, store) = faulty_lake();
        let t =
            lake.create_table("iot.j", &schema(), with_properties(&[(property::HEAD_FORMAT, "json")])).await.unwrap();
        let (t, _) = t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        assert_eq!(stored_header(&lake, &t).await, Some((2, "json".into())));
        let cold = reopen(&store).table("iot.j").await.unwrap();
        assert_eq!((cold.version(), cold.known_files().map(|f| f.len())), (2, Some(1)));

        let off = with_properties(&[(property::HEAD_FORMAT, "none")]);
        let t = lake.create_table("iot.off", &schema(), off).await.unwrap();
        let (t, _) = t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        assert_eq!(stored_header(&lake, &t).await, None);
        assert_eq!(reopen(&store).table("iot.off").await.unwrap().version(), 2);

        // The head is deleted once, not again on every commit.
        let (t, _) = t.append(&[batch(&[(T0 + 1, 1, 1.0)])], no_maintenance()).await.unwrap();
        t.append(&[batch(&[(T0 + 2, 1, 1.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        let head = head_uri(t.location());
        let head = head.trim_start_matches("memory://test/");
        assert!(store.deleted().iter().filter(|p| *p == head).count() <= 1, "{:?}", store.deleted());

        let err = lake.create_table("iot.x", &schema(), with_properties(&[(property::HEAD_FORMAT, "bson")])).await;
        assert!(matches!(err, Err(Error::Invalid(_))), "{err:?}");
    }

    /// A codec registered by the application: here JSON, stored reversed.
    #[derive(Debug)]
    struct Reversed;

    impl HeadCodec for Reversed {
        fn name(&self) -> &'static str {
            "reversed"
        }
        fn encode(&self, doc: &HeadDoc) -> Result<Vec<u8>, FormatError> {
            Ok(JsonCodec.encode(doc)?.into_iter().rev().collect())
        }
        fn decode(&self, bytes: &[u8]) -> Result<HeadDoc, FormatError> {
            JsonCodec.decode(&bytes.iter().rev().copied().collect::<Vec<_>>())
        }
    }

    /// Custom codecs work like the built-in ones; a reader without the codec loads the table
    /// through the metadata chain instead.
    #[tokio::test]
    async fn custom_codecs_can_be_registered() {
        let (lake, store) = faulty_lake();
        lake.register_head_codec(Arc::new(Reversed));
        let o = with_properties(&[(property::HEAD_FORMAT, "reversed")]);
        let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        let (t, _) = t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        assert_eq!(stored_header(&lake, &t).await, Some((2, "reversed".into())));

        let with_codec = reopen(&store);
        with_codec.register_head_codec(Arc::new(Reversed));
        assert!(with_codec.table("iot.r").await.unwrap().known_files().is_some());
        let without = reopen(&store).table("iot.r").await.unwrap();
        assert_eq!((without.version(), without.known_files().is_some()), (2, false));
    }

    /// A new head has the footers of the one it replaces, also from a process that keeps no metadata: a commit reads the
    /// footer of its own file, and no other, whether they all fit or not.
    #[tokio::test]
    async fn a_commit_without_a_cache_takes_the_footers_of_the_stored_head() {
        let (commits, bytes) = footers_read_by_commits(1 << 20).await;
        assert_eq!(commits, [(1, true), (1, true)]);
        assert_eq!(footers_read_by_commits(bytes / 2).await.0, [(1, false), (1, false)]);
    }

    /// How many footers an append reads from data files, and whether the head has all of them after it, with 0 and 4,096
    /// bytes for metadata and `inline` bytes for the head's optional sections; and how many those take at the end.
    async fn footers_read_by_commits(inline: u64) -> ([(usize, bool); 2], u64) {
        const DAY: i64 = 86_400_000_000;
        let (lake, store) = faulty_lake();
        let options = with_properties(&[(property::HEAD_INLINE_BYTES, &inline.to_string())]);
        let mut table = lake.create_table("iot.r", &schema(), options).await.unwrap();
        for day in 0..5 {
            table = table.append(&[batch(&[(T0 + day * DAY, 1, 1.0)])], no_maintenance()).await.unwrap().0;
        }
        crate::flush().await;
        let (mut commits, mut optional) = ([(0, false); 2], 0);
        for (day, (bytes, commit)) in (5..).zip([0, 4096].into_iter().zip(&mut commits)) {
            let table = reopen_caching_metadata(&store, bytes).table("iot.r").await.unwrap();
            let before = store.gets();
            let (table, _) = table.append(&[batch(&[(T0 + day * DAY, 1, 1.0)])], no_maintenance()).await.unwrap();
            crate::flush().await;
            let read = store.read()[before..].iter().filter(|path| path.contains("/data/")).count();
            let head = lake.storage().read(&head_uri(table.location())).await.unwrap();
            let head = Contents::decode(&head, |codec| lake.head_codecs().get(codec)).unwrap();
            assert_eq!(head.version, table.version());
            assert_ne!(head.footers, []);
            *commit = (read, head.footers.len() == head.files.len());
            let index = head.last_values.map_or(0, |rows| rows.get_array_memory_size());
            optional = index + head.footers.iter().map(|(_, footer)| footer.len()).sum::<usize>();
        }
        (commits, optional as u64)
    }

    /// A process that is slow can write the head of a table that was dropped over that of the one created again under its
    /// name. The next commit takes no footers from it, and replaces it.
    #[tokio::test]
    async fn a_dropped_tables_head_has_nothing_for_the_new_one() {
        const DAY: i64 = 86_400_000_000;
        let (lake, store) = faulty_lake();
        let with_days = async |days| {
            let mut table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
            for day in 0..days {
                table = table.append(&[batch(&[(T0 + day * DAY, 1, 1.0)])], no_maintenance()).await.unwrap().0;
            }
            crate::flush().await;
            (head_uri(table.location()), lake.storage().read(&head_uri(table.location())).await.unwrap())
        };
        let decode = |bytes: &[u8]| Contents::decode(bytes, |codec| lake.head_codecs().get(codec)).unwrap();
        let (_, dropped) = with_days(2).await;
        lake.drop_table("iot.r").await.unwrap();
        let (uri, _) = with_days(4).await;
        lake.storage().write(&uri, dropped.clone()).await.unwrap();

        let table = reopen_caching_metadata(&store, 0).table("iot.r").await.unwrap();
        let (table, _) = table.append(&[batch(&[(T0 + 4 * DAY, 1, 1.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        let head = decode(&lake.storage().read(&uri).await.unwrap());
        assert_eq!((head.version, head.files.len(), head.footers.len()), (table.version(), 5, 5));
        let old = decode(&dropped).footers;
        for (path, footer) in &head.footers {
            assert!(old.iter().all(|(dropped, _)| dropped != path), "{path}");
            let size = head.files.iter().find(|e| e.file.path == *path).unwrap().file.file_size;
            let read = footer::encoded(&reopen_caching_metadata(&store, 0), path, size).await.unwrap();
            assert_eq!(*footer, read, "{path}");
        }
    }

    /// The last-value index and footers are inline only while they fit the table's budget.
    #[tokio::test]
    async fn optional_sections_fit_the_budget() {
        let (lake, store) = faulty_lake();
        let o = with_properties(&[(property::HEAD_INLINE_BYTES, "0")]);
        let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        let cold = reopen(&store);
        let table = cold.table("iot.r").await.unwrap();
        assert!(cold.caches().metadata.peek(&table.last_value_index().unwrap()).is_none());
        let file = table.files().await.unwrap()[0].data_file.file_path().to_string();
        assert!(cold.caches().metadata.peek(&file).is_none());

        // With the default budget, both come with the head.
        let t = lake.create_table("iot.d", &schema(), opts()).await.unwrap();
        t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        let cold = reopen(&store);
        let table = cold.table("iot.d").await.unwrap();
        assert!(cold.caches().metadata.peek(&table.last_value_index().unwrap()).is_some());
        let file = table.files().await.unwrap()[0].data_file.file_path().to_string();
        assert!(cold.caches().metadata.peek(&file).is_some());
    }

    /// When commits of one process follow each other faster than heads are written, those that a newer commit exists for
    /// make no request. The last one writes its head, in whatever order the writes run.
    #[tokio::test]
    async fn the_last_commit_of_a_process_writes_its_head() {
        let (lake, store) = faulty_lake();
        let mut table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let mut commits = vec![];
        for i in 0..4 {
            table = table.append(&[batch(&[(T0 + i, 1, 1.0)])], no_maintenance()).await.unwrap().0;
            commits.push(table.clone());
        }
        crate::flush().await;
        for last_at in 0..commits.len() {
            let mut order = commits.clone();
            let last = order.pop().unwrap();
            order.insert(last_at, last);
            lake.storage().delete(&head_uri(table.location())).await.unwrap();
            for commit in &order {
                let before = store.requests();
                write(commit).await.unwrap();
                assert_eq!(store.requests() > before, commit.version() == table.version(), "v{}", commit.version());
            }
            assert_eq!(stored_version(&table).await.unwrap(), Some(table.version()), "written at {last_at}");
        }
    }

    /// The first `n` versions of a table, each as a process has it that knows of no newer one.
    async fn versions(open: impl Fn() -> Lake, n: usize) -> Vec<Table> {
        let mut table = open().create_table("iot.r", &schema(), opts()).await.unwrap();
        let mut versions = vec![table.clone()];
        for i in 1..n {
            let lake = open();
            table = lake.table("iot.r").await.unwrap();
            let row = batch(&[(T0 + i64::try_from(i).unwrap(), 1, 1.0)]);
            versions.push(table.append(&[row], no_maintenance()).await.unwrap().0);
            crate::flush().await;
        }
        versions
    }

    /// Writes the heads of all `versions` at once, `rounds` times, and says how often another one than the newest was
    /// left. No write fails.
    async fn left_behind(versions: &[Table], rounds: usize) -> usize {
        let newest = versions.last().unwrap();
        let mut behind = 0;
        for _ in 0..rounds {
            newest.lake().storage().delete(&head_uri(newest.location())).await.unwrap();
            let writes = versions.iter().cloned().map(|t| tokio::spawn(async move { write(&t).await }));
            for written in futures::future::join_all(writes).await {
                written.unwrap().unwrap();
            }
            behind += usize::from(stored_version(newest).await.unwrap() != Some(newest.version()));
        }
        behind
    }

    /// Writers of several versions write their heads at the same time, on the local disk and on an object store. The one
    /// of the newest version stays, however often it was too late with a write.
    #[tokio::test(flavor = "multi_thread")]
    async fn heads_written_at_once_leave_the_newest() {
        let dir = tempfile::tempdir().unwrap();
        let on_disk = || Lake::open(dir.path().to_str().unwrap(), HashMap::new()).unwrap();
        let (_, store) = faulty_lake();
        let (on_disk, in_store) = (versions(on_disk, 16).await, versions(|| reopen(&store), 16).await);
        store.set_latency(Duration::from_millis(1));
        let mut behind = vec![];
        for n in [2, 4, 8, 16] {
            behind.push((n, left_behind(&on_disk[..n], 200).await, left_behind(&in_store[..n], 200).await));
        }
        assert_eq!(behind, [(2, 0, 0), (4, 0, 0), (8, 0, 0), (16, 0, 0)], "writers, on disk, in the store");
    }
}
