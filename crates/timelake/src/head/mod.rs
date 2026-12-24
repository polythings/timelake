//! The head object (spec 7, P1): `<table>/metadata/timelake-head`, one object holding what a
//! reader needs to plan a query at the current version: the table metadata, the live data files
//! with their column statistics, and the last-value index and footers when they fit. A cold query
//! reads it instead of following the version hint, metadata, manifest list and manifests one by
//! one. Its layout and sections are `timelake_format::head`'s, shared with the WASM reader and
//! writer.
//!
//! The head is a cache of a commit, not part of it. `vN.metadata.json` stays the commit point, so
//! other Iceberg engines see no change. The head is written in the background after each commit
//! and never replaces a newer one of the same table; readers check that `vN+1.metadata.json`
//! doesn't exist, and that `vN.metadata.json` is the file the head describes, before they rely on
//! it, and load the table the slow way when not. A table dropped and created again can find the
//! old one's head in its place, or get it later: a head names its table and the `ETag` of its
//! metadata file.

mod codec;
#[cfg(test)]
mod recreated;

use std::sync::Arc;

use bytes::Bytes;
use iceberg::spec::TableMetadata;

pub(crate) use self::codec::Codecs;
use crate::TableName;
use crate::background;
use crate::commit::verify::{BaseFile, look};
use crate::error::Result;
use crate::lake::Lake;
use crate::storage::{ETag, VersionedWrite};
use crate::table::{LiveEntry, Table};
use crate::{footer, lvi};
use object_store::UpdateVersion;
pub use timelake_format::FormatError;
use timelake_format::head::content::{Contents, Described, HeadBuilder, Stored, footer_order};
pub use timelake_format::head::{ArrowCodec, HeadCodec, HeadDoc, JsonCodec};
use timelake_format::head::{HEAD_PREFIX, Header, MAX_HEADER};
use timelake_format::layout::{head_uri, hint_uri};
use timelake_format::rows::align_batch;

/// Attempts to replace a head that other writers keep changing; they write newer ones anyway.
const WRITE_ATTEMPTS: usize = 5;
/// Footers read from the store at once while writing a head.
const FOOTER_READS: usize = 16;

/// Points readers at `table`, a version just committed: writes the version hint and the head, in the
/// background. The commit is done: readers find a newer version than either names, and the next
/// commit writes both, so a failure is ignored rather than turning a committed version into an error
/// (the caller would delete files it uses).
pub(crate) fn point_at(table: &Table) {
    let table = table.clone();
    background::spawn(async move {
        let _ = put(&table, true).await;
    });
}

/// Writes `table`'s head in the background, as [`point_at`] does.
pub(crate) fn update(table: &Table) {
    let table = table.clone();
    background::spawn(async move {
        let _ = put(&table, false).await;
    });
}

/// The table version the stored head describes, if there is a head this process can parse.
pub(crate) async fn stored_version(table: &Table) -> Result<Option<u64>> {
    let prefix = table.lake().storage().read_prefix_versioned(&head_uri(table.location()), MAX_HEADER).await?;
    Ok(prefix.and_then(|(bytes, _)| Header::parse(&bytes).map(|h| h.version)))
}

/// Writes `table`'s head now (see [`update`] for the background version).
pub(crate) async fn write(table: &Table) -> Result<()> {
    put(table, false).await
}

/// Writes `table`'s head, and the version hint if `hint` says so. Another process may have dropped
/// the table since the commit, and created it again: then neither is written.
async fn put(table: &Table, hint: bool) -> Result<()> {
    let lake = table.lake();
    // A newer commit from this process writes its own.
    if lake.has_newer(table.name(), table.version()) {
        return Ok(());
    }
    let uri = head_uri(table.location());
    let codec = table.contract().head_format.as_deref().and_then(|name| lake.head_codecs().get(name));
    let deleted = &lake.caches().deleted_heads;
    let Some(codec) = codec else {
        if hint {
            write_hint(table).await?;
        }
        // Turned off, or a codec this process doesn't have: leave no head behind that could go
        // stale. Once is enough, not a request on every commit.
        if deleted.get(&uri).is_none() {
            lake.storage().delete(&uri).await?;
            deleted.insert(uri, ());
        }
        return Ok(());
    };
    deleted.remove(&uri);
    let place = place(table, &uri).await;
    let hint = hint && !matches!(place, Ok(Place::Gone | Place::Taken));
    let hint = async { if hint { write_hint(table).await } else { Ok(()) } };
    let head = async {
        let Ok(Place::Free(stored)) = &place else { return Ok(()) };
        replace(table, &uri, stored.clone(), encode(table, codec.as_ref()).await?).await
    };
    let (hint, head) = tokio::join!(hint, head);
    place?;
    hint.and(head)
}

/// Points the version hint at `table`'s version.
async fn write_hint(table: &Table) -> Result<()> {
    let version = Bytes::from(table.version().to_string());
    table.lake().storage().write(&hint_uri(table.location()), version).await
}

/// The head of `table`.
async fn encode(table: &Table, codec: &dyn HeadCodec) -> Result<Bytes> {
    let contract = table.contract();
    let files = table.files().await?.iter().map(|e| e.to_shared(contract.chunk)).collect::<Result<Vec<_>>>()?;
    let described = Described {
        version: table.version(),
        metadata_json: serde_json::to_string(table.metadata())?,
        table_uuid: table.metadata().uuid().to_string(),
        metadata_e_tag: table.e_tag().as_str().map(str::to_string),
    };
    let mut head = HeadBuilder::new(described, codec, &files, contract.head_inline_bytes)?;
    if let Some(index) = table.last_value_index() {
        head.last_values(&lvi::read(table, &index).await?)?;
    }
    // Footers fetched a few at a time; ones this process just wrote cost no request.
    'budget: for few in footer_order(&files).chunks(FOOTER_READS) {
        let read = few.iter().map(|e| footer::read(table.lake(), &e.file.path, e.file.file_size));
        for (e, footer) in few.iter().zip(futures::future::try_join_all(read).await?) {
            if !head.footer(&e.file.path, &footer) {
                break 'budget;
            }
        }
    }
    Ok(Bytes::from(head.finish()?))
}

/// What a writer finds where it is about to store its head.
#[derive(Debug, PartialEq, Eq)]
enum Place {
    /// Nothing, or a head that the new one replaces if it is still this one.
    Free(Option<UpdateVersion>),
    /// The head of a version as new.
    Taken,
    /// The table was dropped, or the version has expired.
    Gone,
}

/// Where `table`'s head goes. A stored head of another table, or none, says that this one or the
/// other was dropped: `table`'s metadata file tells which.
async fn place(table: &Table, uri: &str) -> Result<Place> {
    let (storage, codecs) = (table.lake().storage(), table.lake().head_codecs());
    let found = storage.read_prefix_versioned(uri, HEAD_PREFIX).await?;
    let stored = found.as_ref().and_then(|(prefix, _)| Stored::read(prefix, |codec| codecs.get(codec)));
    let free = Place::Free(found.map(|(_, version)| version));
    let uuid = table.metadata().uuid().to_string();
    let as_new = stored.as_ref().is_some_and(|stored| stored.version >= table.version());
    match stored.and_then(|stored| stored.table_uuid) {
        Some(stored) if stored == uuid => return Ok(if as_new { Place::Taken } else { free }),
        _ if matches!(look(table).await?, BaseFile::Gone) => return Ok(Place::Gone),
        None if as_new => {}
        _ => return Ok(free),
    }
    // Its first bytes don't say which table it is of.
    let Some(bytes) = storage.read_opt(uri).await? else { return Ok(Place::Free(None)) };
    let head = Contents::decode(&bytes, |codec| codecs.get(codec)).ok();
    let other = head.is_some_and(|head| table.owns(head.metadata_json.as_bytes()) == Some(false));
    Ok(if other { free } else { Place::Taken })
}

/// Stores `bytes`, the head of `table`, in the place of `stored`. The write is conditional on the
/// stored head being unchanged since it was read, so two writers can't move it backwards.
async fn replace(table: &Table, uri: &str, mut stored: Option<UpdateVersion>, bytes: Bytes) -> Result<()> {
    for _ in 0..WRITE_ATTEMPTS {
        if table.lake().storage().write_versioned(uri, bytes.clone(), stored).await? == VersionedWrite::Written {
            break;
        }
        match place(table, uri).await? {
            Place::Free(found) => stored = found,
            Place::Taken | Place::Gone => break,
        }
    }
    Ok(())
}

/// Loads a table from its head, without checking for newer versions, or whether the head is of a
/// table dropped since. `None` if the table has no head, or one this process can't decode (an
/// unknown codec or layout).
pub(crate) async fn read(lake: &Lake, name: &TableName, location: &str) -> Result<Option<Table>> {
    let Some(bytes) = lake.storage().read_opt(&head_uri(location)).await? else { return Ok(None) };
    Ok(decode(lake, name, location, &bytes).ok())
}

fn decode(lake: &Lake, name: &TableName, location: &str, bytes: &[u8]) -> Result<Table> {
    let head = Contents::decode(bytes, |codec| lake.head_codecs().get(codec))?;
    let metadata: TableMetadata = serde_json::from_str(&head.metadata_json)?;
    let table = Table::new(lake.clone(), name.clone(), location.to_string(), head.version, metadata)?
        .read_from(ETag::new(head.metadata_e_tag));
    let files = head.files.iter().map(|e| LiveEntry::from_shared(e, table.metadata())).collect::<Result<Vec<_>>>()?;
    if let (Some(uri), Some(index)) = (table.last_value_index(), &head.last_values) {
        lake.caches().last_value_indexes.insert(uri, align_batch(index, &table.schema())?);
    }
    for (path, footer) in head.footers {
        lake.caches().footers.insert(path, Bytes::from(footer));
    }
    Ok(table.with_files(Arc::new(files)))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use arrow::array::{Int64Array, RecordBatch};

    use super::*;
    use crate::Error;
    use crate::testing::{
        FaultyStore, Op, T0, batch, faulty_lake, no_maintenance, opts, reopen, reopen_hint_lookup, schema,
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
        assert!(cold.caches().last_value_indexes.get(&index).is_some(), "index inline");
    }

    /// Round trips a cold query waits for, one after another, on a store where each request
    /// takes 100 ms of (paused) time: `None` runs `latest`, `Some(sql)` a query. The memory store
    /// stands in for object storage, so filter pushdown is off as `auto` would have it there.
    async fn cold_round_trips(head_format: &str, sql: Option<&str>) -> u128 {
        cold_round_trips_with(&[(property::HEAD_FORMAT, head_format)], sql, reopen, async |_| {}).await
    }

    /// `prepare` runs after the table is written.
    async fn cold_round_trips_with(
        properties: &[(&str, &str)],
        sql: Option<&str>,
        open: fn(&Arc<FaultyStore>) -> Lake,
        prepare: impl AsyncFnOnce(&Arc<FaultyStore>),
    ) -> u128 {
        const RTT: Duration = Duration::from_millis(100);
        let (lake, store) = faulty_lake();
        let o = with_properties(&[&[(property::FILTER_PUSHDOWN, "false")], properties].concat());
        let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        t.append(&[batch(&[(T0, 1, 1.0), (T0 + 1, 2, 2.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        prepare(&store).await;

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
        assert_eq!(cold_round_trips_with(&[], None, reopen_hint_lookup, async |_| {}).await, 2);
        assert_eq!(cold_round_trips_with(&[], scan, reopen_hint_lookup, async |_| {}).await, 3);
        assert_eq!(cold_round_trips("none", None).await, 3);
        assert_eq!(cold_round_trips("none", scan).await, 6);
        // Filter pushdown reads the filter column, then the others.
        let pushdown = [(property::FILTER_PUSHDOWN, "true")];
        assert_eq!(cold_round_trips_with(&pushdown, scan, reopen, async |_| {}).await, 3);
        // A head that doesn't name its metadata file's `ETag`: the file is read beside the data.
        let plain = recreated::without_identity;
        assert_eq!(cold_round_trips_with(&[], None, reopen, plain).await, 2);
        assert_eq!(cold_round_trips_with(&[], scan, reopen, plain).await, 2);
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
        for format in ["arrow", "json"] {
            let (lake, store) = faulty_lake();
            let o = with_properties(&[(property::HEAD_FORMAT, format)]);
            let mut t = lake.create_table("iot.r", &schema(), o).await.unwrap();
            for i in 0..2 {
                t = t.append(&[batch(&[(T0 + i, 1, 1.0)])], no_maintenance()).await.unwrap().0;
            }
            crate::flush().await;
            // Each in a process that doesn't know of newer versions.
            for (version, stored) in [(2, 3), (1, 3)] {
                let old = reopen(&store).load_version(t.name(), version).await.unwrap();
                write(&old).await.unwrap();
                assert_eq!(stored_header(&lake, &t).await.unwrap().0, stored, "{format}: after version {version}");
            }
            t.append(&[batch(&[(T0 + 2, 1, 1.0)])], no_maintenance()).await.unwrap();
            crate::flush().await;
            assert_eq!(stored_header(&lake, &t).await.unwrap().0, 4, "{format}");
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
        assert!(cold.caches().last_value_indexes.get(&table.last_value_index().unwrap()).is_none());
        let file = table.files().await.unwrap()[0].data_file.file_path().to_string();
        assert!(cold.caches().footers.get(&file).is_none());

        // With the default budget, both come with the head.
        let t = lake.create_table("iot.d", &schema(), opts()).await.unwrap();
        t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        let cold = reopen(&store);
        let table = cold.table("iot.d").await.unwrap();
        assert!(cold.caches().last_value_indexes.get(&table.last_value_index().unwrap()).is_some());
        let file = table.files().await.unwrap()[0].data_file.file_path().to_string();
        assert!(cold.caches().footers.get(&file).is_some());
    }
}
