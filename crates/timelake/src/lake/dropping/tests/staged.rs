//! A table that another engine creates with its first rows: it reserves the place, writes the files, and then creates
//! the table. Others drop what is there meanwhile, or create a table themselves.

use std::cell::Cell;
use std::fmt;
use std::ops::{Range, RangeInclusive};

use iceberg::spec::TableMetadata;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use timelake_format::commit::MAX_ATTEMPTS;
use tokio::time::{Instant, Sleep};

use super::*;
use crate::background::OtherProcess;
use crate::{Lake, TableName};

/// An engine with the table that it is about to create: the metadata, with a snapshot for each row, and the files that it
/// writes before.
#[derive(Clone)]
struct Engine {
    metadata: TableMetadata,
    files: BTreeMap<String, Bytes>,
}

/// What the engine does, in this order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Reserve,
    Write,
    Create,
}

const STEPS: [Step; 3] = [Step::Reserve, Step::Write, Step::Create];

impl Engine {
    /// Its table is made by Timelake at the same place in another store. The files' names are Timelake's, too, so nothing
    /// here is there because a file looked like another program's.
    async fn new(rows: Range<i32>) -> Self {
        let (lake, store) = faulty_lake();
        let table = table_with(&lake, opts(), rows).await;
        crate::flush().await;
        let mut files = contents(&store).await;
        files.retain(|name, _| metadata_version(&format!("{LOCATION}/{name}")).is_none());
        // Its versions so far are in that other store only.
        let mut metadata = serde_json::to_value(table.metadata()).unwrap();
        metadata.as_object_mut().unwrap().remove("metadata-log");
        Self { metadata: serde_json::from_value(metadata).unwrap(), files }
    }

    async fn reserve(&self, lake: &Lake) -> Result<(), Error> {
        lake.reserve_table(&name(), self.metadata.uuid()).await
    }

    async fn write(&self, lake: &Lake) {
        for (name, file) in &self.files {
            lake.storage().write(&format!("{LOCATION}/{name}"), file.clone()).await.unwrap();
        }
    }

    async fn create(&self, lake: &Lake) -> Result<Table, Error> {
        lake.create_table_from_metadata(&name(), self.metadata.clone()).await
    }

    /// Takes `steps`, until one fails. Returns the table once it has created it.
    async fn go(&self, lake: &Lake, steps: &[Step]) -> Result<Option<Table>, Error> {
        let mut table = None;
        for step in steps {
            match step {
                Step::Reserve => self.reserve(lake).await?,
                Step::Write => self.write(lake).await,
                Step::Create => table = Some(self.create(lake).await?),
            }
        }
        Ok(table)
    }

    /// What the engine does with the answer: told that there is no table, it deletes the files that it wrote. So nobody
    /// may need them at that moment: no version of any table refers to one, but for those that a drop is about to delete.
    async fn told(
        &self,
        store: &Arc<FaultyStore>,
        answer: Result<Option<Table>, Error>,
        case: &str,
    ) -> Result<Option<Table>, Error> {
        let Err(error) = &answer else { return answer };
        if matches!(error, Error::CommitUnknown(_)) {
            return answer;
        }
        // As the files are now, and without the delays of the store.
        let now = store.fork();
        let mut needed = vec![];
        for version in versions(&now).await {
            let file = reopen(&now).storage().read(&metadata_uri(LOCATION, version)).await.unwrap();
            match Dropped::read(&file) {
                Some(marker) if !marker.files_kept => needed.clear(),
                Some(_) => {}
                None => {
                    let file = std::str::from_utf8(&file).unwrap();
                    needed.extend(self.files.keys().any(|name| file.contains(name.as_str())).then_some(version));
                }
            }
        }
        assert!(needed.is_empty(), "{case}: the versions {needed:?} have its files, and it was told: {error}");
        for name in self.files.keys() {
            reopen(store).storage().delete(&format!("{LOCATION}/{name}")).await.unwrap();
        }
        answer
    }

    fn uuid(&self) -> String {
        self.metadata.uuid().to_string()
    }

    /// Whether its table is there, with its rows and with every file that it wrote.
    async fn is_there(&self, store: &Arc<FaultyStore>, rows: Range<i32>, case: &impl fmt::Display) {
        let table = reopen(store).table("iot.r").await.unwrap_or_else(|e| panic!("{case}: {e}"));
        assert_eq!(uuid(&table), self.uuid(), "{case}");
        all_there(store, &self.files, &case.to_string()).await;
        assert_eq!(devices(store).await, super::rows(rows), "{case}");
    }
}

fn name() -> TableName {
    "iot.r".parse().unwrap()
}

/// What can be at the place before: nothing, the marker of a dropped table, a table, one that was dropped without its
/// files, and one whose drop was cut short, at any step that leaves something else.
async fn places() -> Vec<(String, Arc<FaultyStore>)> {
    let (_, empty) = faulty_lake();
    let (table, requests) = table_to_drop().await;
    let (dropped, kept) = (table.fork(), table.fork());
    reopen(&dropped).drop_table("iot.r").await.unwrap();
    reopen(&kept).drop_table_keeping_files("iot.r").await.unwrap();
    let mut places = vec![
        ("nothing".into(), empty),
        ("a table".into(), table.fork()),
        ("a dropped table".into(), dropped),
        ("a table dropped without its files".into(), kept),
    ];
    let (all, mut last) = (files(&table).await, files(&table).await);
    for request in 1..=requests {
        let store = table.fork();
        // It deletes the oldest files first then. By their names, which are random, it would leave others each time.
        store.set_random_latency(Duration::ZERO, 0);
        drop_until(&store, request).await;
        store.set_latency(Duration::ZERO);
        let left = files(&store).await;
        // Its marker is there, and more than that and the hint.
        if left != last && left.len() > 2 && left.iter().any(|name| !all.contains(name)) {
            last = left;
            places.push((format!("a table whose drop was cut short at {request} of {requests}"), store));
        }
    }
    places
}

/// An engine creates its table, and a drop with the files stands at any of its requests. The engine has taken any of its
/// steps before the drop, takes some beside it, and the rest when it is over. Then the table is there with every file that
/// the engine wrote, or the engine is told that it isn't.
#[tokio::test]
async fn a_drop_with_the_files_at_any_step_beside_the_engine() {
    let engine = Engine::new(200..202).await;
    let (mut created, mut refused, mut dropped_it) = (0, 0, 0);
    for (place, before) in places().await {
        let mut old = contents(&before).await;
        old.retain(|_, file| Dropped::read(file).is_none());
        for (first, second) in (0..=3).flat_map(|first| (first..=3).map(move |second| (first, second))) {
            for request in 1.. {
                let case = format!(
                    "{place}, {:?}, then the drop up to request {request}, {:?}",
                    &STEPS[..first],
                    &STEPS[first..second]
                );
                let store = before.fork();
                let own = reopen(&store);
                let mut table = engine.go(&own, &STEPS[..first]).await;
                crate::flush().await;
                let (dropping, mut held) = (reopen(&store), store.hold_request(request));
                let mut drop = std::pin::pin!(dropping.drop_table("iot.r"));
                let ended = tokio::select! {
                    dropped = &mut drop => Some(dropped),
                    _ = held.arrived() => None,
                };
                let is_last = ended.is_some();
                if is_last {
                    store.cut(None);
                }
                if table.is_ok() && second > first {
                    table = engine.told(&store, engine.go(&own, &STEPS[first..second]).await, &case).await;
                    crate::flush().await;
                }
                let dropped = if let Some(dropped) = ended {
                    dropped
                } else {
                    held.release();
                    drop.await
                };
                if table.is_ok() && second < 3 {
                    table = engine.told(&store, engine.go(&own, &STEPS[second..]).await, &case).await;
                }
                crate::flush().await;
                match table {
                    Ok(Some(table)) => {
                        if let Some(marker) = marker(&store, table.version() + 1).await {
                            assert_eq!(marker.table_uuid, Some(engine.uuid()), "{case}");
                            assert_eq!(files(&store).await.len(), 2, "{case}");
                            dropped_it += 1;
                        } else {
                            engine.is_there(&store, 200..202, &case).await;
                            created += 1;
                        }
                    }
                    Ok(None) => unreachable!("{case}"),
                    Err(Error::NotFound(_)) => {
                        nothing_there(&store).await;
                        refused += 1;
                    }
                    // The drop hadn't come so far yet.
                    Err(Error::AlreadyExists(_)) => assert_eq!(place, "a table", "{case}"),
                    Err(e) => panic!("{case}: {e}"),
                }
                let now = contents(&store).await;
                let left: Vec<_> = old.keys().filter(|name| now.contains_key(*name)).collect();
                match dropped {
                    Ok(_) => assert!(left.is_empty(), "{case}: there are {left:?}"),
                    Err(Error::Conflict(_)) => {}
                    Err(e) => panic!("{case}: {e}"),
                }
                if is_last {
                    break;
                }
            }
        }
    }
    assert!(created > 100 && refused > 100 && dropped_it > 100, "{created}, {refused}, {dropped_it}");
}

/// The table and the marker of a drop want the same number. The one that comes second sees the other.
#[tokio::test]
async fn a_table_and_a_marker_that_want_one_number() {
    let engine = Engine::new(200..202).await;
    let (lake, store) = faulty_lake();
    engine.go(&lake, &STEPS[..2]).await.unwrap();
    let copy = store.fork();
    let mut put = store.hold(Op::Put, "/v2.metadata.json");
    let (created, dropped) = tokio::join!(engine.create(&lake), async {
        put.arrived().await;
        let dropped = reopen(&store).drop_table("iot.r").await;
        put.release();
        dropped
    });
    assert!(matches!(created, Err(Error::NotFound(_))), "{created:?}");
    assert!(dropped.unwrap());
    assert_eq!(files(&store).await, ["metadata/v2.metadata.json", "metadata/version-hint.text"]);

    let mut put = copy.hold(Op::Put, "/v2.metadata.json");
    let dropping = reopen(&copy);
    let (dropped, created) = tokio::join!(dropping.drop_table("iot.r"), async {
        put.arrived().await;
        let created = engine.create(&reopen(&copy)).await;
        crate::flush().await;
        put.release();
        created
    });
    assert_eq!(created.unwrap().version(), 2);
    assert!(matches!(&dropped, Err(Error::Conflict(e)) if e.contains("changed while it was dropped")), "{dropped:?}");
    engine.is_there(&copy, 200..202, &"the table came first").await;
}

/// A drop with the files stands at any of its requests, and the place is only reserved. Another process creates a table
/// there. The drop leaves it alone, or it took that one for the table to drop, and says that it is done or what stopped
/// it.
#[tokio::test]
async fn a_table_created_at_any_step_of_the_drop_of_a_reserved_place() {
    let engine = Engine::new(200..202).await;
    for (place, before) in places().await.into_iter().filter(|(place, _)| place != "a table") {
        let (mut dropped_it, mut above) = (0, 0);
        engine.reserve(&reopen(&before)).await.unwrap();
        crate::flush().await;
        let copy = before.fork();
        copy.cut(None);
        reopen(&copy).drop_table("iot.r").await.unwrap();
        let requests = copy.requests();
        for request in 1..=requests {
            let case = format!("{place}, request {request} of {requests}");
            let store = before.fork();
            let (dropping, mut held) = (reopen(&store), store.hold_request(request));
            let (dropped, new) = tokio::join!(dropping.drop_table("iot.r"), async {
                held.arrived().await;
                let new = table_with(&reopen(&store), opts(), 0..2).await;
                crate::flush().await;
                held.release();
                new
            });
            assert!(matches!(dropped, Ok(_) | Err(Error::Conflict(_))), "{case}: {dropped:?}");
            if marker(&store, new.version() + 1).await.is_some() {
                assert!(dropped.is_ok(), "{case}: {dropped:?}");
                assert_eq!(files(&store).await.len(), 2, "{case}");
                dropped_it += 1;
                continue;
            }
            there(&store, &new, &case).await;
            assert_eq!(devices(&store).await, rows(0..2), "{case}");
            // The first version of the new table is above the marker of the drop.
            let first = new.version() - 2;
            above += usize::from(marker(&store, first - 1).await.is_some_and(|marker| marker.reserved_for.is_none()));
        }
        assert!(dropped_it > 0 && above > 1, "{place}: {dropped_it}, {above} of {requests}");
    }
}

/// Between the first two steps of the engine and its last one, others use the name for as long as they like.
#[tokio::test]
async fn a_table_that_takes_long_to_create() {
    let engine = Engine::new(200..202).await;
    for (place, before) in places().await {
        for (keeps, expires) in [(false, false), (false, true), (true, false), (true, true)] {
            let case = format!("{place}, files kept: {keeps}, expires: {expires}");
            let store = before.fork();
            if place == "a table" {
                reopen(&store).drop_table("iot.r").await.unwrap();
            }
            engine.go(&reopen(&store), &STEPS[..2]).await.unwrap();
            let other = reopen(&store);
            let mut table = table_with(&other, expiring(1), 0..3).await;
            if expires {
                table = more(&store, 34).await;
                assert!(!versions(&store).await.contains(&(table.version() - 34)), "{case}");
            }
            let created = engine.create(&reopen(&store)).await;
            assert!(matches!(created, Err(Error::AlreadyExists(_))), "{case}: {created:?}");
            crate::flush().await;
            if keeps {
                other.drop_table_keeping_files("iot.r").await.unwrap();
            } else {
                other.drop_table("iot.r").await.unwrap();
            }
            assert!(marker(&store, table.version() + 1).await.is_some(), "{case}");
            match engine.create(&reopen(&store)).await {
                Ok(_) => {
                    assert!(keeps, "{case}");
                    crate::flush().await;
                    engine.is_there(&store, 200..202, &case).await;
                }
                // Its reservation is gone with the old versions, or so are its files.
                Err(Error::NotFound(_)) => {
                    assert!(!keeps || expires, "{case}");
                    nothing_there(&store).await;
                }
                Err(e) => panic!("{case}: {e}"),
            }
        }
    }
}

/// Two engines at one place, and `timelake create` beside them. Nothing deletes files, so whoever comes first creates its
/// table, and the others are told that there is one.
#[tokio::test]
async fn one_of_all_that_create_a_table_at_a_place() {
    let engines = [Engine::new(200..202).await, Engine::new(300..303).await];
    for (place, before) in places().await {
        for first in [Some(0), Some(1), None] {
            let case = format!("{place}, first: {first:?}");
            let store = before.fork();
            if place == "a table" {
                reopen(&store).drop_table_keeping_files("iot.r").await.unwrap();
            }
            for step in 0..2 {
                for engine in &engines {
                    engine.go(&reopen(&store), &STEPS[step..=step]).await.unwrap();
                }
            }
            if let Some(first) = first {
                engines[first].create(&reopen(&store)).await.unwrap_or_else(|e| panic!("{case}: {e}"));
            } else {
                table_with(&reopen(&store), opts(), 0..2).await;
            }
            for engine in engines.iter().enumerate().filter(|(i, _)| Some(*i) != first).map(|(_, engine)| engine) {
                let created = engine.create(&reopen(&store)).await;
                assert!(matches!(created, Err(Error::AlreadyExists(_))), "{case}: {created:?}");
            }
            crate::flush().await;
            match first {
                Some(0) => engines[0].is_there(&store, 200..202, &case).await,
                Some(_) => engines[1].is_there(&store, 300..303, &case).await,
                None => assert_eq!(devices(&store).await, rows(0..2), "{case}"),
            }
        }
    }
}

/// An engine that doesn't know what became of its table asks again, once others have dropped it, and maybe created one
/// of their own after it, which is there or dropped by then. It doesn't come back.
#[tokio::test]
async fn a_table_that_was_dropped_since_isnt_created_again() {
    let (engine, other) = (Engine::new(200..202).await, Engine::new(300..303).await);
    for keeps in [false, true] {
        for (steps, stays) in [(0, false), (1, false), (2, false), (3, false), (3, true)] {
            let case = format!("files kept: {keeps}, and then {:?}, which stays: {stays}", &STEPS[..steps]);
            let (lake, store) = faulty_lake();
            engine.go(&lake, &STEPS).await.unwrap();
            let drop = async || {
                let lake = reopen(&store);
                if keeps {
                    lake.drop_table_keeping_files("iot.r").await.unwrap();
                } else {
                    lake.drop_table("iot.r").await.unwrap();
                }
            };
            drop().await;
            if other.go(&reopen(&store), &STEPS[..steps]).await.unwrap().is_some() && !stays {
                drop().await;
            }
            crate::flush().await;
            let before = files(&store).await;
            let created = engine.create(&reopen(&store)).await;
            // Told that the commit failed, the engine deletes what it wrote.
            let is_right = if keeps {
                matches!(&created, Err(Error::CommitUnknown(e)) if e.contains("its files were kept"))
            } else if stays {
                matches!(created, Err(Error::AlreadyExists(_)))
            } else {
                matches!(created, Err(Error::NotFound(_)))
            };
            assert!(is_right, "{case}: {created:?}");
            crate::flush().await;
            assert_eq!(files(&store).await, before, "{case}");
            if stays {
                other.is_there(&store, 300..303, &case).await;
            } else {
                nothing_there(&store).await;
            }
        }
    }
}

/// While the engine's create stands at any of its requests, others drop the table, if it is there already, and create the
/// next one. If the files were kept, the engine isn't told that there is another table: it would delete them.
#[tokio::test]
async fn a_table_that_is_dropped_before_its_engine_knows_that_it_was_there() {
    let engine = Engine::new(200..202).await;
    let (lake, before) = faulty_lake();
    engine.go(&lake, &STEPS[..2]).await.unwrap();
    crate::flush().await;
    let copy = before.fork();
    copy.cut(None);
    engine.create(&reopen(&copy)).await.unwrap();
    crate::flush().await;
    let requests = copy.requests();
    for keeps in [false, true] {
        let (mut created, mut told) = (0, 0);
        for request in 1..=requests {
            let case = format!("files kept: {keeps}, request {request} of {requests}");
            let store = before.fork();
            let (lake, mut held) = (reopen(&store), store.hold_request(request));
            let has_returned = Cell::new(false);
            let (result, was_there) = tokio::join!(
                async {
                    let result = engine.create(&lake).await.map(Some);
                    has_returned.set(true);
                    let result = engine.told(&store, result, &case).await;
                    crate::flush().await;
                    result
                },
                async {
                    held.arrived().await;
                    for _ in 0..10 {
                        tokio::task::yield_now().await;
                    }
                    if has_returned.get() {
                        // The last requests are made in the background. A drop in this process waits for them.
                        held.release();
                        return None;
                    }
                    let other = reopen(&store);
                    let was_there = other.table("iot.r").await.is_ok();
                    if keeps && was_there {
                        other.drop_table_keeping_files("iot.r").await.unwrap();
                    } else if was_there {
                        other.drop_table("iot.r").await.unwrap();
                    }
                    let next = other.create_table("iot.r", &schema(), opts()).await.unwrap();
                    append(&next, 0).await.unwrap();
                    held.release();
                    Some(was_there)
                }
            );
            let Some(was_there) = was_there else { break };
            created += usize::from(was_there);
            match result {
                Ok(_) => assert!(was_there, "{case}"),
                Err(Error::CommitUnknown(e)) if was_there && keeps => {
                    assert!(e.contains("its files were kept"), "{case}: {e}");
                    told += 1;
                }
                Err(Error::AlreadyExists(_) | Error::NotFound(_)) if !(was_there && keeps) => told += 1,
                result => panic!("{case}: {result:?}"),
            }
            if was_there && keeps {
                all_there(&store, &engine.files, &case).await;
            }
            assert_eq!(devices(&store).await, rows(0..1), "{case}");
        }
        assert!(created > 0 && told > 0, "files kept: {keeps}: {created}, {told} of {requests}");
    }
}

/// Another engine reserves the place at each attempt of a create, which has to take the next number. The last one lands,
/// and the table is dropped without its files at once. There is no next attempt that would find this out.
#[tokio::test]
async fn the_last_attempt_of_a_create_says_that_the_files_were_kept() {
    let engine = Engine::new(200..202).await;
    let (lake, store) = faulty_lake();
    engine.go(&lake, &STEPS[..2]).await.unwrap();
    crate::flush().await;
    let (own, other) = (reopen(&store), reopen(&store));
    let mut put = store.hold(Op::Put, ".metadata.json");
    let (created, ()) = tokio::join!(engine.create(&own), async {
        for _ in 1..MAX_ATTEMPTS {
            put.arrived().await;
            other.reserve_table(&name(), uuid::Uuid::new_v4()).await.unwrap();
            let next = store.hold(Op::Put, ".metadata.json");
            std::mem::replace(&mut put, next).release();
        }
        put.arrived().await;
        let mut look = store.hold(Op::List, "iot/r/metadata");
        put.release();
        look.arrived().await;
        other.drop_table_keeping_files("iot.r").await.unwrap();
        look.release();
    });
    let created = engine.told(&store, created.map(Some), "the last attempt").await;
    assert!(matches!(&created, Err(Error::CommitUnknown(e)) if e.contains("its files were kept")), "{created:?}");
    all_there(&store, &engine.files, "the last attempt").await;
}

/// While the marker of a reservation is on its way, others create a table, whose expiry deletes the version of that
/// number. The marker lands below the table, and is in nobody's way.
#[tokio::test]
async fn a_reservation_that_comes_too_late() {
    let engine = Engine::new(200..202).await;
    for (place, before) in places().await {
        for dropped in [false, true] {
            let case = format!("{place}, and the next one is dropped: {dropped}");
            let store = before.fork();
            if place == "a table" {
                reopen(&store).drop_table("iot.r").await.unwrap();
            }
            let (lake, other) = (reopen(&store), reopen(&store));
            let next = lake.newest_listed(LOCATION).await.unwrap().unwrap_or(0) + 1;
            let mut put = store.hold(Op::Put, &format!("/v{next}.metadata.json"));
            let (reserved, mut table) = tokio::join!(engine.reserve(&lake), async {
                put.arrived().await;
                table_with(&other, expiring(1), 0..6).await;
                let table = more(&store, 34).await;
                assert!(!versions(&store).await.contains(&next), "{case}");
                if dropped {
                    other.drop_table("iot.r").await.unwrap();
                }
                put.release();
                table
            });
            if dropped {
                reserved.unwrap_or_else(|e| panic!("{case}: {e}"));
                engine.go(&lake, &STEPS[1..]).await.unwrap_or_else(|e| panic!("{case}: {e}"));
                crate::flush().await;
                engine.is_there(&store, 200..202, &case).await;
                continue;
            }
            assert!(matches!(reserved, Err(Error::AlreadyExists(_))), "{case}: {reserved:?}");
            there(&store, &table, &case).await;
            for i in 200..240 {
                table = append(&table, i).await.unwrap();
            }
            table = expire(&table).await;
            crate::flush().await;
            there(&store, &table, &case).await;
            assert_eq!(devices(&store).await, rows((0..6).chain(100..134).chain(200..240)), "{case}");
            assert!(other.drop_table("iot.r").await.unwrap(), "{case}");
            assert_eq!(files(&store).await.len(), 2, "{case}");
        }
    }
}

/// While the engine's create stands at any of its requests, others drop the table, if it is there already, without its
/// files. Before any later request of the create, or after the last one, they delete the files as well. If the engine
/// is told that the files were kept, they were when it looked, whatever there is by now.
#[tokio::test]
async fn a_table_whose_files_are_kept_and_deleted_before_its_engine_knows_that_it_was_there() {
    let engine = Engine::new(200..202).await;
    let (lake, before) = faulty_lake();
    engine.go(&lake, &STEPS[..2]).await.unwrap();
    crate::flush().await;
    let mut told = Seen::new();
    'all: for first in 1.. {
        for later in 1.. {
            let case = format!("dropped at request {first}, and the files deleted {later} requests later");
            let store = before.fork();
            store.remember_states();
            let (lake, other, mut held) = (reopen(&store), reopen(&store), store.hold_request(first));
            let asked = Instant::now();
            let mut create = std::pin::pin!(in_own_process(engine.create(&lake)));
            tokio::select! {
                biased;
                _ = held.arrived() => {}
                created = &mut create => panic!("{case}: {created:?}, and nothing was written after it"),
            }
            if held.is_in_background() {
                // The engine knows by then.
                held.release();
                break 'all;
            }
            if other.table("iot.r").await.is_err() {
                break;
            }
            in_own_process(other.drop_table_keeping_files("iot.r")).await.unwrap();
            let mut next = store.hold_request(later);
            held.release();
            let (created, is_last) = tokio::select! {
                created = &mut create => {
                    store.cut(None);
                    (created, true)
                }
                _ = next.arrived() => {
                    assert!(in_own_process(other.drop_table("iot.r")).await.unwrap(), "{case}");
                    next.release();
                    (create.await, false)
                }
            };
            let during = asked..=Instant::now();
            let what = match engine.told(&store, created.map(Some), &case).await {
                Err(Error::CommitUnknown(e)) if e.contains("its files were kept") => "kept",
                Err(Error::NotFound(_)) if !is_last => "dropped",
                // It had looked before the drop.
                Ok(_) => "created",
                other => panic!("{case}: {other:?}"),
            };
            crate::flush().await;
            nothing_there(&store).await;
            if is_last {
                all_there(&store, &engine.files, &case).await;
                assert!(in_own_process(other.drop_table("iot.r")).await.unwrap(), "{case}");
            }
            if what == "kept" {
                check_kept(&store, &engine.uuid(), &during, &case).await;
            }
            *told.entry(what).or_default() += 1;
            let mut left = files(&store).await;
            // The create may have written it after the drop.
            left.retain(|name| !name.ends_with("timelake-head"));
            assert_eq!(left.len(), 2, "{case}: {left:?}");
            if is_last {
                break;
            }
        }
    }
    assert!(["kept", "dropped", "created"].iter().all(|what| told.contains_key(what)), "{told:?}");
}

/// While a writer of a table that was dropped without its files looks for the marker that says so, somebody deletes the
/// files, and that marker with them. Another writer, whose version was ready before, puts it in its place. The first
/// one reads a version where it had listed a marker, and can't tell what became of its own (#678). At any other
/// request, it knows that it isn't the table's.
#[tokio::test]
async fn a_version_in_the_place_of_a_marker_that_was_deleted() {
    let engine = Engine::new(200..202).await;
    let (before, _) = table_to_drop().await;
    let mut unknown = vec![];
    for request in 1.. {
        let (case, store) = (format!("request {request}"), before.fork());
        let writer = reopen(&store).table("iot.r").await.unwrap();
        let late_writer = reopen(&store).table("iot.r").await.unwrap();
        let marker = format!("wh/iot/r/metadata/v{}.metadata.json", writer.version() + 1);
        let mut put = store.hold(Op::Put, &marker);
        let mut late = std::pin::pin!(append(&late_writer, 2000));
        tokio::select! {
            _ = put.arrived() => {}
            late = &mut late => panic!("{case}: {late:?}"),
        }
        reopen(&store).drop_table_keeping_files("iot.r").await.unwrap();
        engine.go(&reopen(&store), &STEPS).await.unwrap();

        let mut held = store.hold_request(request);
        let mut appended = std::pin::pin!(append(&writer, 1000));
        let held_at = tokio::select! {
            held_at = held.arrived() => held_at,
            appended = &mut appended => {
                assert!(matches!(appended, Err(Error::Conflict(_))), "{case}: {appended:?}");
                break;
            }
        };
        assert!(reopen(&store).drop_table("iot.r").await.unwrap(), "{case}");
        // The late version is there, and its writer hasn't found out yet that its table isn't.
        let mut looks = store.hold(Op::List, "metadata");
        put.release();
        tokio::select! {
            _ = looks.arrived() => {}
            late = &mut late => panic!("{case}: {late:?}"),
        }
        held.release();
        match appended.await {
            Err(Error::NotFound(_) | Error::Conflict(_)) => {}
            Err(Error::CommitUnknown(e)) if e.contains(REPLACED_MARKER) => unknown.push(held_at),
            other => panic!("{case}: {other:?}"),
        }
        looks.release();
        let late = late.await;
        assert!(matches!(late, Err(Error::NotFound(_))), "{case}: {late:?}");
        assert_eq!(versions(&store).await.len(), 1, "{case}");
        if let [(_, path)] = &unknown[..] {
            assert_eq!(*path, marker, "{case}");
        }
    }
    assert_eq!(unknown.len(), 1, "{unknown:?}");
    assert_eq!(unknown[0].0, Op::Get);
}

/// What a writer says if there is a version where it had listed the marker of its table (#678).
const REPLACED_MARKER: &str = "the newest version is another table's";

/// How often each thing happened in the random orders.
type Seen = BTreeMap<&'static str, usize>;

/// Runs `test` by itself, on a paused clock of its own. What happens in which order depends on the seed that it draws
/// from, and not on the time or on the tests that run beside it.
fn alone<T>(test: impl Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_time().start_paused(true).build().unwrap();
    runtime.block_on(in_own_process(test))
}

/// Runs `work` as a process of its own, and waits for its background writes. A drop first waits for those of its
/// process, and in a test they can be the ones of other tests. The paused clock doesn't stand still for these, so the
/// drop would come after everybody else, whatever the seed is.
fn in_own_process<T>(work: impl Future<Output = T>) -> impl Future<Output = T> {
    // Many of these run at once, which is too much for the stack of a test's thread.
    let work = Box::pin(work);
    OtherProcess::new().run(async {
        let done = work.await;
        crate::flush().await;
        done
    })
}

/// What somebody was told, and from when to when they waited for it.
type Told<T> = (Result<T, Error>, RangeInclusive<Instant>);

/// An engine that waits before each step. Returns what it was told last.
async fn slowly(engine: &Engine, store: &Arc<FaultyStore>, pauses: [Sleep; 3], case: &str) -> Told<Table> {
    let lake = reopen(store);
    for (step, pause) in STEPS.iter().zip(pauses) {
        pause.await;
        let asked = Instant::now();
        let answer = engine.go(&lake, std::slice::from_ref(step)).await;
        let during = asked..=Instant::now();
        if let Some(last) = engine.told(store, answer, case).await.transpose() {
            return (last, during);
        }
    }
    unreachable!("the last step creates the table, or fails");
}

/// `timelake create`, and two appends.
async fn created_by_timelake(store: &Arc<FaultyStore>, pause: Sleep) -> Result<Table, Error> {
    pause.await;
    let mut table = reopen(store).create_table("iot.r", &schema(), opts()).await?;
    for i in 0..2 {
        table = append(&table, i).await?;
    }
    Ok(table)
}

/// The rows that writers have appended, and what they were told.
type Appended = Vec<(i32, Told<()>)>;

/// A writer that has the table open, and appends rows from `first` on until it can't.
async fn append_slowly(mut table: Option<Table>, first: i32, pauses: [Sleep; 8]) -> Appended {
    let mut appended = vec![];
    for (row, pause) in (first..).zip(pauses) {
        pause.await;
        let Some(before) = &table else { break };
        let asked = Instant::now();
        let after = append(before, row).await;
        table = after.as_ref().ok().cloned();
        appended.push((row, (after.map(drop), asked..=Instant::now())));
    }
    appended
}

/// Whether somebody was told that what they committed is in a table that was dropped without its files.
fn was_kept<T>(result: &Result<T, Error>) -> bool {
    matches!(result, Err(Error::CommitUnknown(e)) if e.contains("its files were kept. This version is one of them"))
}

/// Checks that the files of the table with this `table-uuid` were kept at some time while somebody waited to be told so.
/// Others may have deleted them since.
async fn check_kept(store: &Arc<FaultyStore>, table_uuid: &str, during: &RangeInclusive<Instant>, case: &str) {
    for then in store.states(during) {
        if is_kept(&then, table_uuid).await {
            return;
        }
    }
    panic!("{case}: told that the files were kept, which they weren't");
}

/// Checks what the writers of the table `old` were told, which had three rows before. They know of each row whether that
/// was the table's, also if the table was dropped without its files and the place reserved since. `now`: the table there
/// is.
async fn check_writer(
    store: &Arc<FaultyStore>,
    old: &Table,
    appended: Appended,
    now: Option<&str>,
    (seen, case): (&mut Seen, &str),
) {
    let mut expected: Vec<i32> = (0..3).collect();
    for (row, (result, during)) in appended {
        let what = match result {
            Ok(()) => "appended",
            result if was_kept(&result) => {
                check_kept(store, &uuid(old), &during, &format!("{case}, row {row}")).await;
                "kept"
            }
            Err(Error::NotFound(_) | Error::Conflict(_)) => "not appended",
            // Another writer's version took the number of the one that this writer had built on (#564), or that of the
            // marker (#678).
            Err(Error::CommitUnknown(e))
                if ["listings of the metadata files don't agree", REPLACED_MARKER]
                    .iter()
                    .any(|why| e.contains(why)) =>
            {
                assert!(is_deleted(store, &uuid(old), *during.end(), case).await, "{case}, row {row}: {e}");
                "unknown, and the table was deleted"
            }
            Err(e) => panic!("{case}, row {row}: {e}"),
        };
        *seen.entry(what).or_default() += 1;
        expected.extend((what != "not appended").then_some(row));
    }
    expected.sort_unstable();
    if now == Some(&uuid(old)) {
        assert_eq!(devices(store).await, expected, "{case}");
    } else if is_kept(store, &uuid(old)).await {
        assert_eq!(taken_back(store, old).await, expected, "{case}");
        *seen.entry("dropped without its files, the old table").or_default() += 1;
    }
}

/// Checks what an engine was told of its table with these rows.
async fn check_engine(
    store: &Arc<FaultyStore>,
    (engine, rows): (&Engine, Range<i32>),
    (result, during): Told<Table>,
    now: Option<&str>,
    (seen, case): (&mut Seen, &str),
) {
    let is_kept = is_kept(store, &engine.uuid()).await;
    if now == Some(&engine.uuid()) {
        assert!(result.is_ok(), "{case}: {result:?}");
        engine.is_there(store, rows, &case).await;
        *seen.entry("there, an engine's table").or_default() += 1;
    } else if is_kept {
        assert!(matches!(result, Ok(_) | Err(Error::CommitUnknown(_))), "{case}: {result:?}");
        all_there(store, &engine.files, case).await;
        *seen.entry("dropped without its files, an engine's table").or_default() += 1;
    }
    let was_kept = was_kept(&result);
    if was_kept {
        check_kept(store, &engine.uuid(), &during, case).await;
    }
    let what = match result {
        Ok(_) => "created",
        Err(Error::NotFound(_)) => "deleted, or may be",
        Err(Error::AlreadyExists(_)) => "came too late",
        Err(Error::CommitUnknown(_)) if is_kept => return,
        // Another drop deleted the files after the engine was told that they were there.
        Err(Error::CommitUnknown(_)) if was_kept => "kept, and deleted since",
        Err(e) => panic!("{case}: {e}"),
    };
    *seen.entry(what).or_default() += 1;
}

/// The `table-uuid` of the table that is there now.
async fn table_now(store: &Arc<FaultyStore>, case: &str) -> Option<String> {
    match reopen(store).table("iot.r").await {
        Ok(table) => Some(uuid(&table)),
        Err(Error::NotFound(_)) => None,
        Err(e) => panic!("{case}: {e}"),
    }
}

/// Four writers of a table that is dropped without its files, an engine that reserves the place for the next one as soon
/// as it can, and maybe a drop with the files, their requests in an order that is another one for each seed. A row that
/// was written just before the drop is in the table that was kept. Its writer says so, also if the place is reserved by
/// then, and nobody deletes a file of that table.
#[test]
fn writers_beside_a_drop_that_keeps_the_files_in_any_order() {
    let (engine, (before, _)) = alone(async { (Engine::new(200..202).await, table_to_drop().await) });
    let mut seen = Seen::new();
    for seed in 0..400 {
        alone(writers_beside_a_drop(seed, &engine, &before, &mut seen));
    }
    let common = ["appended", "not appended", "kept", "kept, and the place reserved by then", "created"];
    let is_common = |what| seen.get(what).is_some_and(|&times| times > 15);
    assert!(common.into_iter().chain(["dropped without its files, the old table"]).all(is_common), "{seen:?}");
}

/// One of the orders. Returns when a version came or went, and which.
async fn writers_beside_a_drop(
    seed: u64,
    engine: &Engine,
    before: &FaultyStore,
    seen: &mut Seen,
) -> Vec<(Duration, u64)> {
    let began = Instant::now();
    let mut random = StdRng::seed_from_u64(seed);
    let (case, store) = (format!("seed {seed}"), before.fork());
    store.remember_states();
    let is_purged = random.random_bool(0.25);
    let mut pause = |most| tokio::time::sleep(Duration::from_millis(random.random_range(0..most)));
    let old = reopen(&store).table("iot.r").await.unwrap();
    let mut writers = vec![];
    for first in [1000, 2000, 3000, 4000] {
        let table = reopen(&store).table("iot.r").await.unwrap();
        writers.push(in_own_process(append_slowly(Some(table), first, [(); 8].map(|()| pause(50)))));
    }
    store.set_random_latency(Duration::from_millis(100), seed);
    let (keep_at, purge_at) = (pause(1500), pause(6000));
    // In most orders, whoever drops the table and creates the next one is faster than the writers are.
    let fast = store.elsewhere();
    fast.set_random_latency(Duration::from_millis(if random.random_bool(0.9) { 10 } else { 100 }), seed + 1000);
    let next = async {
        let lake = reopen(&fast);
        for _ in 0..1000 {
            match engine.reserve(&lake).await {
                Ok(()) => {
                    let reserved = Instant::now();
                    let created = engine.go(&lake, &STEPS[1..]).await;
                    let during = reserved..=Instant::now();
                    let created = engine.told(&fast, created, &case).await;
                    return Some((created.map(|table| table.expect("the last step")), during));
                }
                Err(Error::AlreadyExists(_)) => tokio::time::sleep(Duration::from_millis(10)).await,
                Err(e) => panic!("{case}: {e}"),
            }
        }
        None
    };
    let (appended, dropped, purged, next) = tokio::join!(
        futures::future::join_all(writers),
        in_own_process(async {
            keep_at.await;
            reopen(&fast).drop_table_keeping_files("iot.r").await
        }),
        in_own_process(async {
            purge_at.await;
            if is_purged { reopen(&store).drop_table("iot.r").await } else { Ok(false) }
        }),
        in_own_process(next),
    );
    for store in [&store, &fast] {
        store.set_latency(Duration::ZERO);
    }
    crate::flush().await;

    assert!(matches!(purged, Ok(_) | Err(Error::Conflict(_))), "{case}: {purged:?}");
    assert!(matches!(dropped, Ok(()) | Err(Error::NotFound(_) | Error::Conflict(_))), "{case}: {dropped:?}");
    let (now, appended) = (table_now(&store, &case).await, appended.into_iter().flatten().collect::<Appended>());
    if let Some((_, during)) = &next {
        let is_beside = |(result, told): &Told<()>| was_kept(result) && during.start() <= told.end();
        let beside = appended.iter().filter(|(_, told)| is_beside(told)).count();
        *seen.entry("kept, and the place reserved by then").or_default() += beside;
    }
    check_writer(&store, &old, appended, now.as_deref(), (seen, &case)).await;
    if let Some(created) = next {
        check_engine(&store, (engine, 200..202), created, now.as_deref(), (seen, &case)).await;
    }
    store.changes().into_iter().map(|(at, version)| (at - began, version)).collect()
}

/// Two engines, drops with the files and without, `timelake create`, and a writer of the table that was there before, all
/// at once, their requests in an order that is another one for each seed. The table that is there in the end has every
/// file that it needs, and so has one that was dropped without its files. Nobody is told that a table isn't there that
/// is.
#[test]
fn everybody_at_once_in_any_order() {
    let world = alone(who_and_where());
    let mut seen = Seen::new();
    for seed in 0..500 {
        alone(everybody(seed, &world, &mut seen));
    }
    // Rare with one writer: the orders above are about these.
    for rare in ["kept", "unknown, and the table was deleted", "kept, and deleted since"] {
        seen.remove(rare);
    }
    assert!(seen.len() == 8 && seen.values().all(|&times| times > 15), "{seen:?}");
}

/// One that fails can be run again.
#[test]
fn a_seed_gives_the_same_order_each_time() {
    // The names of the files are others each time.
    let (first, second) = (alone(who_and_where()), alone(who_and_where()));
    let tables = [(); 2].map(|()| alone(table_to_drop()).0);
    for seed in 0..50 {
        let order = |world| alone(everybody(seed, world, &mut Seen::new()));
        assert_eq!(order(&first), order(&second), "seed {seed}");
    }
    for seed in 0..10 {
        let [first, second] = [(&first, &tables[0]), (&second, &tables[1])]
            .map(|((engines, _), table)| alone(writers_beside_a_drop(seed, &engines[0], table, &mut Seen::new())));
        assert_eq!(first, second, "seed {seed}, writers beside a drop");
    }
}

/// Two engines, and the places for their tables ([`places`]).
type World = ([Engine; 2], Vec<(String, Arc<FaultyStore>)>);

async fn who_and_where() -> World {
    ([Engine::new(200..202).await, Engine::new(300..303).await], places().await)
}

/// One of the orders. Returns when a version came or went, and which.
async fn everybody(seed: u64, (engines, places): &World, seen: &mut Seen) -> Vec<(Duration, u64)> {
    let began = Instant::now();
    let mut random = StdRng::seed_from_u64(seed);
    // In half of the orders, there is a table before.
    let place = if random.random_bool(0.5) { 1 } else { random.random_range(0..places.len()) };
    let (place, before) = &places[place];
    let case = format!("seed {seed}, {place}");
    let store = before.fork();
    store.remember_states();
    let old = reopen(&store).table("iot.r").await.ok();
    store.set_random_latency(Duration::from_millis(100), seed);
    let purges = [random.random_bool(0.6), random.random_bool(0.6)];
    let keeps_within = if random.random_bool(0.3) { 1500 } else { 10000 };
    // Who waits longer finds more of what the others did.
    let mut pause = |most| tokio::time::sleep(Duration::from_millis(random.random_range(0..most)));
    let pauses = [(); 8].map(|()| pause(300));
    let mut steps = || [pause(1500), pause(1500), pause(1500)];
    let purge = async |is_part: bool, pause: Sleep| {
        pause.await;
        if is_part { reopen(&store).drop_table("iot.r").await } else { Ok(false) }
    };
    let keep = async |pause: Sleep| {
        pause.await;
        reopen(&store).drop_table_keeping_files("iot.r").await
    };
    let (first, second) = (steps(), steps());
    let (first, second, appended, purged, purged_again, dropped, own) = tokio::join!(
        in_own_process(slowly(&engines[0], &store, first, &case)),
        in_own_process(slowly(&engines[1], &store, second, &case)),
        in_own_process(append_slowly(old.clone(), 100, pauses)),
        in_own_process(purge(purges[0], pause(1500))),
        in_own_process(purge(purges[1], pause(1500))),
        in_own_process(keep(pause(keeps_within))),
        in_own_process(created_by_timelake(&store, pause(1500))),
    );
    store.set_latency(Duration::ZERO);
    crate::flush().await;

    for purged in [purged, purged_again] {
        assert!(matches!(purged, Ok(_) | Err(Error::Conflict(_))), "{case}: {purged:?}");
    }
    assert!(matches!(dropped, Ok(()) | Err(Error::NotFound(_) | Error::Conflict(_))), "{case}: {dropped:?}");
    let now = table_now(&store, &case).await;
    if own.is_ok_and(|table| Some(uuid(&table)) == now) {
        assert_eq!(devices(&store).await, rows(0..2), "{case}");
    }
    if let Some(old) = &old {
        check_writer(&store, old, appended, now.as_deref(), (seen, &case)).await;
    }
    check_engine(&store, (&engines[0], 200..202), first, now.as_deref(), (seen, &case)).await;
    check_engine(&store, (&engines[1], 300..303), second, now.as_deref(), (seen, &case)).await;
    store.changes().into_iter().map(|(at, version)| (at - began, version)).collect()
}

/// Whether the table with this `table-uuid` was dropped by `then`, and its files deleted, or about to be.
async fn is_deleted(store: &Arc<FaultyStore>, table_uuid: &str, then: Instant, case: &str) -> bool {
    let store = store.states(&(then..=then)).pop().expect("the store was there");
    !is_kept(&store, table_uuid).await && table_now(&store, case).await.as_deref() != Some(table_uuid)
}

/// Whether the table with this `table-uuid` was dropped without its files, and nobody has deleted them since.
async fn is_kept(store: &Arc<FaultyStore>, table_uuid: &str) -> bool {
    let mut is_kept = false;
    for version in versions(store).await {
        if let Some(marker) = marker(store, version).await {
            is_kept = marker.files_kept && (is_kept || marker.table_uuid.as_deref() == Some(table_uuid));
        }
    }
    is_kept
}
