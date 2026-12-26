//! The lake as a DataFusion catalog: namespaces are schemas, tables are tables.

use std::collections::BTreeMap;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::error::Result as DfResult;

use super::PLANNING_REUSE;
use super::provider::TimelakeProvider;
use crate::TableName;
use crate::error::{Error, Result};
use crate::lake::Lake;

pub(super) const INFORMATION_SCHEMA: &str = "information_schema";

/// Namespace → table names, as of the last listing.
type Listing = RwLock<BTreeMap<String, Vec<String>>>;

/// The session's `version-check-interval`, if it sets one, as of the query being planned.
type Interval = Arc<RwLock<Option<Duration>>>;

/// DataFusion asks for schema and table names synchronously (for `information_schema` and `SHOW
/// TABLES`), so listing can't do I/O there: [`Session`](super::Session) lists the lake
/// asynchronously first, and these callbacks answer from that snapshot.
#[derive(Debug)]
pub(super) struct LakeCatalog {
    lake: Lake,
    listing: Arc<Listing>,
    interval: Interval,
}

impl LakeCatalog {
    pub(super) fn new(lake: Lake) -> Self {
        Self { lake, listing: Arc::default(), interval: Interval::default() }
    }

    /// Sets the session's `version-check-interval` for the lookups of the query about to be
    /// planned (DataFusion's lookups don't see the session's settings).
    pub(super) fn set_interval(&self, interval: Option<Duration>) {
        *self.interval.write().unwrap_or_else(PoisonError::into_inner) = interval;
    }

    /// Lists namespaces and tables for the synchronous callbacks.
    pub(super) async fn refresh_listing(&self) -> Result<()> {
        let namespaces = self.lake.namespaces().await?;
        let tables = futures::future::try_join_all(namespaces.iter().map(|ns| self.lake.tables(ns))).await?;
        let listing = namespaces
            .into_iter()
            .zip(tables)
            .map(|(ns, names)| (ns, names.iter().map(|n| n.name().to_string()).collect()))
            .collect();
        *self.listing.write().unwrap_or_else(PoisonError::into_inner) = listing;
        Ok(())
    }
}

impl CatalogProvider for LakeCatalog {
    fn schema_names(&self) -> Vec<String> {
        self.listing.read().unwrap_or_else(PoisonError::into_inner).keys().cloned().collect()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        let (listing, interval) = (self.listing.clone(), self.interval.clone());
        Some(Arc::new(NamespaceSchema { lake: self.lake.clone(), namespace: name.to_string(), listing, interval }))
    }
}

/// One namespace as a DataFusion schema.
#[derive(Debug)]
struct NamespaceSchema {
    lake: Lake,
    namespace: String,
    listing: Arc<Listing>,
    interval: Interval,
}

#[async_trait]
impl SchemaProvider for NamespaceSchema {
    fn table_names(&self) -> Vec<String> {
        let listing = self.listing.read().unwrap_or_else(PoisonError::into_inner);
        listing.get(&self.namespace).cloned().unwrap_or_default()
    }

    async fn table(&self, name: &str) -> DfResult<Option<Arc<dyn TableProvider>>> {
        let Ok(name) = TableName::new(&self.namespace, name) else { return Ok(None) };
        let interval = *self.interval.read().unwrap_or_else(PoisonError::into_inner);
        match self.lake.table_recent(&name, interval, PLANNING_REUSE).await {
            Ok(t) => Ok(Some(Arc::new(TimelakeProvider::data(t)))),
            Err(Error::NotFound(_)) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// From the last listing, or the tables this process has loaded since: it can't do I/O.
    fn table_exist(&self, name: &str) -> bool {
        let loaded = TableName::new(&self.namespace, name).is_ok_and(|n| self.lake.caches().tables.get(&n).is_some());
        loaded || self.table_names().iter().any(|t| t == name)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use arrow::array::RecordBatch;
    use serde_json::json;

    use crate::testing::{Op, T0, answer, batch, change_fields, faulty_lake, no_maintenance, opts, reopen, schema};
    use crate::{Error, Session, TableOptions};

    /// A table counts as existing before any query listed the lake.
    #[tokio::test]
    async fn tables_exist_without_a_listing() {
        let (lake, store) = faulty_lake();
        lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let session = Session::new(lake);
        assert!(session.context().table_exist("iot.r").unwrap());
        assert!(!session.context().table_exist("iot.missing").unwrap());
        // In another process, `CREATE EXTERNAL TABLE IF NOT EXISTS` of an existing table does nothing.
        let session = Session::new(reopen(&store));
        let create = "CREATE EXTERNAL TABLE IF NOT EXISTS iot.r STORED AS PARQUET LOCATION 'memory://test/x/'";
        session.sql(create).await.unwrap().collect().await.unwrap();
    }

    /// Queries that start together on a table the process hasn't loaded read its metadata once, whether from the head
    /// or through the manifests. With `version-check-interval` at 0, a query that starts later doesn't take a version
    /// looked up before it.
    #[tokio::test(start_paused = true)]
    async fn queries_that_start_together_load_a_table_once() {
        let query = "SELECT max(value) FROM iot.r WHERE device = 1";
        for head_format in ["arrow", "none"] {
            let (lake, store) = faulty_lake();
            // Only the store's time is paused. If planning 20 queries takes a busy machine longer than the interval, the
            // later ones check for a newer version.
            let interval = ("timelake.version-check-interval".into(), "1h".into());
            let properties = [("timelake.head-format".into(), head_format.into()), interval].into();
            let table = lake.create_table("iot.r", &schema(), TableOptions { properties, ..opts() }).await.unwrap();
            for day in 0..3 {
                let rows = [(T0 + day * 86_400_000_000, 1, 1.0)];
                table.append(&[batch(&rows)], no_maintenance()).await.unwrap();
            }
            crate::flush().await;
            store.set_latency(Duration::from_millis(100));
            let plan = |session: Session| async move {
                session.sql(query).await.unwrap().create_physical_plan().await.unwrap()
            };
            let gets = |queries: usize| {
                let (session, store) = (Session::new(reopen(&store)), store.clone());
                async move {
                    let before = store.gets();
                    futures::future::join_all((0..queries).map(|_| plan(session.clone()))).await;
                    store.gets() - before
                }
            };
            let one = gets(1).await;
            assert!(one > 0);
            assert_eq!(gets(20).await, one, "{head_format}");

            let session = Session::new(reopen(&store));
            session.sql("SET timelake.version_check_interval = '0s'").await.unwrap();
            let before = store.gets();
            let later = async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                plan(session.clone()).await
            };
            tokio::join!(plan(session.clone()), later);
            assert!(store.gets() - before > one, "{head_format}");
        }
    }

    /// With `version-check-interval` at 0, a query that starts after another process's commit sees it, though a load
    /// whose version lookup was answered before the commit is still running. The session or the table can ask for it.
    #[tokio::test(start_paused = true)]
    async fn a_query_does_not_join_a_load_that_misses_an_earlier_commit() {
        for (session_interval, table_interval) in [(Some("0s"), "1s"), (None, "0s")] {
            let (writer, store) = faulty_lake();
            let properties = [("timelake.version-check-interval".into(), table_interval.into())].into();
            let table = writer.create_table("iot.r", &schema(), TableOptions { properties, ..opts() }).await.unwrap();
            let (table, _) = table.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
            crate::flush().await;
            let session = Session::new(reopen(&store));
            if let Some(interval) = session_interval {
                session.sql(&format!("SET timelake.version_check_interval = '{interval}'")).await.unwrap();
            }
            store.set_latency(Duration::from_millis(100));
            let count = || async {
                let rows = session.sql("SELECT device FROM iot.r").await.unwrap().collect().await.unwrap();
                rows.iter().map(RecordBatch::num_rows).sum::<usize>()
            };
            // The first query's listing is answered at once, and reaches it after 100 ms. The commit comes in between,
            // and its head isn't written, so nothing later tells that load of it.
            let later = async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                store.set_latency(Duration::ZERO);
                store.fail(Op::Put, "timelake-head");
                table.append(&[batch(&[(T0 + 1, 2, 2.0)])], no_maintenance()).await.unwrap();
                store.set_latency(Duration::from_millis(100));
                count().await
            };
            let (_, later) = tokio::join!(count(), later);
            assert_eq!(later, 2, "session {session_interval:?}, table {table_interval}");
        }
    }

    /// Another program adds a column after a query's load of the table has looked for the newest version. A query that
    /// names it, and joins that load since the interval allows it, still looks for a newer version, and finds the column.
    #[tokio::test]
    async fn a_query_that_joined_a_load_finds_a_column_added_since() {
        let (writer, store) = faulty_lake();
        let table = writer.create_table("iot.r", &schema(), opts()).await.unwrap();
        let (table, _) = table.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        let session = Session::new(reopen(&store));
        session.sql("SET timelake.version_check_interval = '1h'").await.unwrap();
        // The load has listed the versions, and waits for the head.
        let mut held = store.hold(Op::Get, "timelake-head");
        let later = async {
            held.arrived().await;
            change_fields(&table, |fields| {
                fields.push(json!({"id": 9, "name": "added", "required": false, "type": "double"}));
            })
            .await;
            let release = async {
                let (name, loading) = ("iot.r".parse().unwrap(), &session.lake().caches().loading);
                for _ in 0..1000 {
                    tokio::task::yield_now().await;
                }
                assert_eq!(loading.tables.waiting(&name), 2, "the second query joined the first one's load");
                held.release();
            };
            tokio::join!(answer(&session, "SELECT count(*) AS n, count(added) AS added FROM iot.r"), release).0
        };
        let (first, later) = tokio::join!(answer(&session, "SELECT max(value) FROM iot.r"), later);
        assert!(first.is_ok(), "{first:?}");
        assert_eq!(later.unwrap(), answer(&session, "SELECT 1 AS n, 0 AS added").await.unwrap());
    }

    /// Once the process has seen a newer version, as a query has that is planned again, nobody joins a load that began
    /// before, also if the cache doesn't have the newer one any more.
    #[tokio::test]
    async fn nobody_joins_a_load_that_began_before_a_newer_version_was_seen() {
        let (writer, store) = faulty_lake();
        let table = writer.create_table("iot.r", &schema(), opts()).await.unwrap();
        crate::flush().await;
        let (lake, name) = (reopen(&store), "iot.r".parse().unwrap());
        let load = || lake.table_recent(&name, Some(Duration::from_hours(1)), Duration::ZERO);
        // The first load has listed the versions, and waits for the head.
        let mut held = store.hold(Op::Get, "timelake-head");
        let later = async {
            held.arrived().await;
            change_fields(&table, |fields| fields[2]["name"] = json!("other")).await;
            let newer = lake.load(&name).await.unwrap();
            lake.caches().tables.remove(&name);
            let (later, ()) = tokio::join!(load(), async { held.release() });
            (newer.version(), later.unwrap().version())
        };
        let (first, (newer, later)) = tokio::join!(load(), later);
        assert_eq!((first.unwrap().version(), later), (newer - 1, newer));
    }

    /// Queries waiting for a load carry on when the query that started it is dropped, and try again when it fails.
    #[tokio::test(start_paused = true)]
    async fn waiting_queries_survive_the_one_that_started_the_load() {
        let (lake, store) = faulty_lake();
        lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        crate::flush().await;
        store.set_latency(Duration::from_millis(100));
        let name = "iot.r".parse().unwrap();

        let cold = reopen(&store);
        let load = || cold.table_recent(&name, None, Duration::ZERO);
        let before = store.gets();
        load().await.unwrap();
        let one = store.gets() - before;

        let cold = reopen(&store);
        let load = || cold.table_recent(&name, None, Duration::ZERO);
        let before = store.gets();
        let dropped = tokio::time::timeout(Duration::from_millis(50), load());
        let (dropped, others) = tokio::join!(dropped, futures::future::join_all((0..5).map(|_| load())));
        assert!(dropped.is_err(), "timed out");
        assert!(others.iter().all(Result::is_ok), "{others:?}");
        assert_eq!(store.gets() - before, one);

        let cold = reopen(&store);
        let load = || cold.table_recent(&name, None, Duration::ZERO);
        store.fail(Op::Get, "timelake-head");
        let heal = async {
            tokio::time::sleep(Duration::from_millis(150)).await;
            store.heal();
        };
        let (loads, ()) = tokio::join!(futures::future::join_all((0..5).map(|_| load())), heal);
        assert!(loads[0].is_err() && loads[1..].iter().all(Result::is_ok), "{loads:?}");
    }

    /// Everyone waiting for a table that doesn't exist is told so, and it is found once it does.
    #[tokio::test(start_paused = true)]
    async fn a_missing_table_is_missing_for_every_waiting_query() {
        let (lake, store) = faulty_lake();
        store.set_latency(Duration::from_millis(100));
        let name = "iot.r".parse().unwrap();
        let load = || lake.table_recent(&name, None, Duration::ZERO);
        let loads = futures::future::join_all((0..5).map(|_| load())).await;
        assert!(loads.iter().all(|r| matches!(r, Err(Error::NotFound(_)))), "{loads:?}");
        reopen(&store).create_table("iot.r", &schema(), opts()).await.unwrap();
        assert!(load().await.is_ok());
    }
}
