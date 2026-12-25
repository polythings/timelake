//! Commits on an S3-compatible server: `cargo test -p timelake --test s3_compatible -- --ignored` with
//! `TIMELAKE_TEST_S3_ENDPOINT` (such as `http://localhost:9000`), a bucket in `TIMELAKE_TEST_S3_BUCKET`, and its keys
//! in `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. CI runs them against `RustFS`.

#![expect(clippy::unwrap_used, reason = "test code")]

pub mod common;

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use common::{T0, assert_usable, batch, opts, scalar_i64, schema};
use timelake::{AppendOptions, Error, Lake, Session};

/// Writers that commit at once, and each one's appends.
const WRITERS: i64 = 4;
const APPENDS: i64 = 10;
const DEVICES: i32 = 5;
/// How often one append is tried. A try fails after several lost races, so many failures in a row mean a fault.
const TRIES: usize = 20;

fn env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("set {name}"))
}

/// A new prefix in the bucket.
fn prefix(test: &str) -> String {
    let run = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    format!("s3://{}/{test}-{run}", env("TIMELAKE_TEST_S3_BUCKET"))
}

/// A lake opened anew, as another process would.
fn open(url: &str) -> Lake {
    let options = HashMap::from([
        ("aws_endpoint".to_string(), env("TIMELAKE_TEST_S3_ENDPOINT")),
        ("aws_allow_http".to_string(), "true".to_string()),
        ("aws_region".to_string(), "us-east-1".to_string()),
    ]);
    Lake::open(url, options).unwrap()
}

/// The key of an object has the characters that were given.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs an S3-compatible server"]
async fn a_prefix_can_have_any_character() {
    for name in ["a b", "a%20b", "a#b", "a?b=c&d", "a+b", "ü"] {
        let location = format!("{}/{name}", prefix("characters"));
        let lake = open(&location);
        assert_usable(&lake).await;
        assert_eq!(lake.table("iot.readings").await.unwrap().location(), format!("{location}/iot/readings"));
        // The names in a listing are those that were written.
        let table = open(&location).table("iot.readings").await.unwrap();
        assert_eq!(lake.all_tables().await.unwrap(), [table.name().clone()], "{name}");
        let files = lake.storage().list(table.location()).await.unwrap();
        assert!(files.iter().all(|file| file.uri.starts_with(&location)), "{name}");
    }
}

/// Appends each batch until it is in the table, and returns the versions its commits made.
async fn write(lake: Lake, writer: i64) -> Vec<u64> {
    let mut table = lake.table("iot.readings").await.unwrap();
    let mut versions = vec![];
    for i in 0..APPENDS {
        let rows = batch(T0 + (writer * APPENDS + i) * 60_000_000, 1, 1, DEVICES, |_, _| writer as f64);
        let options = || AppendOptions { batch_id: Some(format!("{writer}-{i}")), ..Default::default() };
        let mut tries = 0;
        loop {
            tries += 1;
            match table.append(std::slice::from_ref(&rows), options()).await {
                Ok((committed, result)) => {
                    if !result.commit.duplicate {
                        versions.push(result.commit.version);
                    }
                    table = committed;
                    break;
                }
                Err(Error::Conflict(_) | Error::CommitUnknown(_)) if tries < TRIES => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    table = lake.table("iot.readings").await.unwrap();
                }
                Err(e) => panic!("writer {writer}, append {i}, try {tries}: {e}"),
            }
        }
    }
    versions
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs an S3-compatible server"]
async fn writers_that_race_lose_no_rows() {
    let url = prefix("race");
    open(&url).create_table("iot.readings", &schema(), opts()).await.unwrap();
    let writers: Vec<_> = (0..WRITERS).map(|w| tokio::spawn(write(open(&url), w))).collect();
    let mut versions = vec![];
    for writer in writers {
        versions.extend(writer.await.unwrap());
    }
    let distinct: HashSet<_> = versions.iter().collect();
    assert_eq!(distinct.len(), versions.len(), "two commits made the same version: {versions:?}");

    timelake::flush().await;
    let session = Session::new(open(&url));
    let rows = scalar_i64(&session, "SELECT count(*) FROM iot.readings").await;
    assert_eq!(rows, WRITERS * APPENDS * i64::from(DEVICES));
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs an S3-compatible server"]
async fn a_second_conditional_write_is_refused() {
    let url = prefix("conditional");
    let (lake, uri) = (open(&url), format!("{url}/probe"));
    assert!(lake.storage().write_if_absent(&uri, "one".into()).await.unwrap());
    assert!(!lake.storage().write_if_absent(&uri, "two".into()).await.unwrap());
    assert_eq!(lake.storage().read(&uri).await.unwrap(), "one");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs an S3-compatible server"]
async fn a_warehouse_can_have_any_prefix() {
    assert_usable(&open(&prefix("a b~c/ü"))).await;
}
