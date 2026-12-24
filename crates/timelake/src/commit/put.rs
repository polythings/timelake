//! Sending the metadata file of a new version: the requests around [`timelake_format::commit::Sends`],
//! which has the rules.

use std::time::Duration;

use bytes::Bytes;
use object_store::client::{HttpError, HttpErrorKind};
use timelake_format::commit::{MAX_SENDS, Put, Sends};
use tokio::time::Instant;

use crate::error::{Error, Result};
use crate::storage::{ETag, Storage};

/// Until when a version is sent again after the store turned it away with a server error, or couldn't
/// be reached: as long as `object_store` repeats such requests.
const AFTER_ERRORS: Duration = Duration::from_mins(3);

/// Until when it is sent again after a request that got no answer, such as one that timed out. As
/// `object_store` doesn't repeat those writes, one such request, of 30 seconds by default, was all the
/// time a commit took.
const WITHOUT_ANSWER: Duration = Duration::from_secs(30);

/// How the put of a version went.
pub(crate) struct PutResult {
    pub put: Put,
    /// The `ETag` of the version's file, if it landed.
    pub e_tag: ETag,
    /// What failed, if anything did.
    pub failure: Option<Error>,
}

/// Puts version `version`, the metadata file `bytes`, at `uri` if none is there. The storage's client
/// sends each request once; one without a clear answer is sent again here, after a look at what is
/// there.
pub(crate) async fn put_version(storage: &Storage, uri: &str, version: u64, bytes: &Bytes) -> PutResult {
    let started = Instant::now();
    let mut sends = Sends::new(if storage.client_repeats() { MAX_SENDS } else { 1 });
    let mut failure = None;
    loop {
        let answer = storage.create_once(uri, bytes.clone()).await;
        let put = sends.answered(answer.as_ref().ok().map(Option::is_some));
        let until = answer.as_ref().err().map_or_default(sends_until);
        let e_tag = match answer {
            Ok(e_tag) => e_tag.unwrap_or_default(),
            Err(e) => {
                failure = Some(e);
                ETag::default()
            }
        };
        if let Some(put) = put {
            return PutResult { put, e_tag, failure };
        }
        let found = storage.read_tagged(uri).await;
        let content = found.as_ref().map(|file| file.as_ref().map(|(bytes, _)| bytes.as_ref()));
        let wait = Duration::from_millis(sends.wait_millis(rand::random()));
        // Reading it back takes time, too, up to 3 minutes if the store doesn't answer.
        let too_late = || (started.elapsed() + wait >= until).then_some(Put::Unsure(None));
        if let Some(put) = sends.read_back(&content, bytes, version).or_else(too_late) {
            return read_back(put, found, failure);
        }
        tokio::time::sleep(wait).await;
    }
}

/// The result of a put that reading its file back settled.
fn read_back(put: Put, found: Result<Option<(Bytes, ETag)>>, failure: Option<Error>) -> PutResult {
    let (found, failure) = match found {
        Ok(found) => (found, failure),
        Err(e) => (None, failure.or(Some(e))),
    };
    let e_tag = found.filter(|_| put == Put::Landed).map_or_default(|(_, e_tag)| e_tag);
    PutResult { put, e_tag, failure }
}

/// Until when to send a version again whose put failed with `e`. Not at all if the store answered that it
/// won't have the request, such as for a token that expired.
fn sends_until(e: &Error) -> Duration {
    let Error::ObjectStore(object_store::Error::Generic { source, .. }) = e else { return Duration::ZERO };
    let source: &(dyn std::error::Error + 'static) = source.as_ref();
    let until = |e: &(dyn std::error::Error + 'static)| match e.downcast_ref::<HttpError>().map(HttpError::kind) {
        Some(HttpErrorKind::Connect | HttpErrorKind::Request) => Some(AFTER_ERRORS),
        Some(_) => Some(WITHOUT_ANSWER),
        None => match status(&e.to_string())? {
            // Those that the client repeats other requests after.
            408 | 429 | 500.. => Some(AFTER_ERRORS),
            _ => Some(Duration::ZERO),
        },
    };
    std::iter::successors(Some(source), |e| e.source()).find_map(until).unwrap_or_default()
}

/// The status of the store's answer that `error` is about. `object_store` tells it for some statuses by the
/// kind of its error, and for the others only in the text: the type that has the number is private.
fn status(error: &str) -> Option<u16> {
    error.strip_prefix("Server returned non-2xx status code: ")?.get(..3)?.parse().ok()
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::{HashMap, VecDeque};
    use std::sync::{Arc, Mutex};

    use url::Url;

    use super::*;
    use crate::requests::tests::{FakeServer, respond};

    const URI: &str = "s3://lake/iot/r/metadata/v8.metadata.json";
    const OURS: &str = r#"{"table-uuid": "aaaa", "last-updated-ms": 80}"#;
    const THEIRS: &str = r#"{"table-uuid": "aaaa", "last-updated-ms": 81}"#;

    /// No answer: the request timed out.
    const TIMEOUT: (u16, &str) = (0, "");

    /// The bucket `lake` on this S3 server.
    pub(crate) fn storage_on(server: FakeServer) -> Storage {
        let options = [("aws_access_key_id", "k"), ("aws_secret_access_key", "s"), ("aws_region", "us-east-2")];
        let options: HashMap<_, _> = options.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        Storage::open_store(&Url::parse("s3://lake").unwrap(), options, server).unwrap()
    }

    /// Puts `OURS` as version 8 on an S3 server that gives these answers (status and body), the last one
    /// again and again. Returns how that went, and the methods of the requests that the server got.
    async fn put_on(answers: &[(u16, &'static str)]) -> (PutResult, String) {
        put_on_slow(answers, Duration::ZERO).await
    }

    /// [`put_on`], with a server that takes this long for each request.
    async fn put_on_slow(answers: &[(u16, &'static str)], takes: Duration) -> (PutResult, String) {
        let left = Arc::new(Mutex::new(VecDeque::from(answers.to_vec())));
        let server = FakeServer::failing(takes, move |_| {
            let mut left = left.lock().unwrap();
            match if left.len() > 1 { left.pop_front() } else { left.front().copied() }.unwrap() {
                TIMEOUT => Err(HttpError::new(HttpErrorKind::Timeout, std::io::Error::other("timed out"))),
                (status, body) => Ok(respond(status, body)),
            }
        });
        let put = put_version(&storage_on(server.clone()), URI, 8, &Bytes::from_static(OURS.as_bytes())).await;
        let methods: Vec<_> = server.seen().iter().filter_map(|r| r.split(' ').next().map(str::to_string)).collect();
        (put, methods.join(" "))
    }

    /// The second request comes from the loop here, after a look at what is there, and not from the client.
    #[tokio::test(start_paused = true)]
    async fn a_put_without_a_clear_answer_is_read_back_and_sent_again() {
        for unclear in [(500, "InternalError"), (502, ""), (503, "SlowDown"), TIMEOUT] {
            let (put, requests) = put_on(&[unclear, (404, "NoSuchKey"), (200, "")]).await;
            assert_eq!((put.put, requests.as_str()), (Put::Landed, "PUT GET PUT"), "{unclear:?}");
            assert!(put.e_tag.is_known());
            // The first one landed while the second was on its way.
            let (put, requests) = put_on(&[unclear, (404, "NoSuchKey"), (412, ""), (200, OURS)]).await;
            assert_eq!((put.put, requests.as_str()), (Put::Landed, "PUT GET PUT GET"), "{unclear:?}");
            // It had landed before.
            let (put, requests) = put_on(&[unclear, (200, OURS)]).await;
            assert_eq!((put.put, requests.as_str()), (Put::Landed, "PUT GET"), "{unclear:?}");
            assert!(put.e_tag.is_known());
            // Another writer's is there. The first request may have landed before it, and have expired.
            let (put, requests) = put_on(&[unclear, (200, THEIRS)]).await;
            assert!(matches!(put.put, Put::Unsure(Some(theirs)) if theirs.updated_ms == 81), "{unclear:?}");
            assert_eq!((put.e_tag.is_known(), requests.as_str()), (false, "PUT GET"), "{unclear:?}");
        }
    }

    /// A commit takes no longer than when the client sent the put again itself, which it did after server
    /// errors, and not after a timeout.
    #[tokio::test(start_paused = true)]
    async fn the_time_for_a_put_is_limited() {
        // Status, seconds that each request takes, whether the put is sent again, and until when.
        for (unclear, takes, again, until) in [
            ((503, ""), 20, true, 180),
            ((503, ""), 80, true, 180),
            ((503, ""), 100, false, 180),
            (TIMEOUT, 10, true, 30),
            (TIMEOUT, 30, false, 30),
        ] {
            let started = Instant::now();
            let answers = [unclear, (404, "")].repeat(MAX_SENDS);
            let (put, requests) = put_on_slow(&answers, Duration::from_secs(takes)).await;
            assert_eq!(put.put, Put::Unsure(None));
            let sent = requests.matches("PUT").count();
            assert_eq!(requests, vec!["PUT GET"; sent].join(" "));
            let last = started.elapsed().as_secs() - 2 * takes;
            assert!(
                last < until && again == (sent > 1),
                "{unclear:?}, {takes} s each: {sent}, the last after {last} s"
            );
        }
    }

    /// A refusal is another writer's version, unless something on the way sent the put twice.
    #[tokio::test(start_paused = true)]
    async fn a_refused_put_is_read_back() {
        // S3 answers 409 when another request for the same name is on its way.
        for refused in [(412, ""), (409, "")] {
            for (there, expected) in
                [((200, THEIRS), Put::Refused), ((404, ""), Put::Unsure(None)), ((403, ""), Put::Unsure(None))]
            {
                let (put, requests) = put_on(&[refused, there]).await;
                assert_eq!((put.put, requests.as_str()), (expected, "PUT GET"), "{refused:?}, {there:?}");
                assert!(!put.e_tag.is_known());
            }
            let (put, requests) = put_on(&[refused, (200, OURS)]).await;
            assert_eq!((put.put, requests.as_str()), (Put::Landed, "PUT GET"), "{refused:?}");
            assert!(put.e_tag.is_known());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_put_is_not_sent_forever() {
        let mut answers = [(503, "SlowDown"), (404, "NoSuchKey")].repeat(MAX_SENDS + 5);
        let (put, requests) = put_on(&answers).await;
        assert_eq!((put.put, requests), (Put::Unsure(None), ["PUT GET"; MAX_SENDS].join(" ")));
        assert!(put.failure.is_some_and(|e| e.to_string().contains("SlowDown")));
        // The client repeats these, too.
        for (status, again) in [(400, false), (403, false), (408, true), (411, false), (429, true)] {
            answers[0] = (status, "SomeReason");
            answers.truncate(2);
            let (put, requests) = put_on(&[&answers[..], &[(200, "")]].concat()).await;
            let expected = if again { (Put::Landed, "PUT GET PUT") } else { (Put::Unsure(None), "PUT GET") };
            assert_eq!((put.put, requests.as_str()), expected, "{status}");
            assert!(put.failure.is_some_and(|e| e.to_string().contains("SomeReason")));
        }
    }
}
