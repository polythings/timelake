//! Ends a test that hangs, and says which one it is.

use std::io::{Write, stderr};
use std::sync::mpsc::{RecvTimeoutError, Sender, channel};
use std::time::Duration;
use std::{process, thread};

const LIMIT: Duration = Duration::from_secs(60);

/// Ends the limit when it is dropped, unless the test has failed.
pub(crate) struct Limit {
    done: Option<Sender<()>>,
}

/// Ends the program with this test's name if the test isn't done in a minute. Another thread watches, since a call
/// that blocks can't be ended by a timer of the test's own runtime.
pub(crate) fn limit() -> Limit {
    let (done, ended) = channel::<()>();
    let name = thread::current().name().unwrap_or("a test").to_string();
    thread::spawn(move || {
        if ended.recv_timeout(LIMIT) == Err(RecvTimeoutError::Timeout) {
            // Not a print, which the test's output would swallow.
            drop(writeln!(stderr(), "{name} hangs: it isn't done after {LIMIT:?}"));
            process::exit(101);
        }
    });
    Limit { done: Some(done) }
}

impl Drop for Limit {
    fn drop(&mut self) {
        // The runtime of a test that has failed can still hang when it ends. What the test printed is only shown with
        // `--nocapture` then.
        if thread::panicking() {
            std::mem::forget(self.done.take());
        }
    }
}
