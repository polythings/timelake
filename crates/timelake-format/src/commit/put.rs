//! Sending the metadata file of a new version (spec 2).
//!
//! The put that creates `vN+1.metadata.json` only where there is none is the commit. "Created" and
//! "there already" are clear answers, but only to a request that was sent once: one that failed or
//! timed out may have been carried out all the same, and sent again it is refused by the writer's
//! own file. So the store's client must not repeat it. The writer does that, and [`Sends`] keeps
//! in mind that an earlier request may have landed. Something else on the way can still double a
//! request, so a refusal is read back, too: only a file with other content is another writer's.

use super::versions::VersionId;

/// How the put of a version's metadata file went, as far as the file itself tells.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Put {
    /// The writer's file is there.
    Landed,
    /// The first request found another writer's file there, as reading it back showed: that writer
    /// committed the version first, however far the table is by now.
    Refused,
    /// A request had no clear answer, and the writer's file isn't there, or can't be read. It may
    /// have landed and expired since, or may still arrive. This version is there instead, if one is
    /// and it can be read. Or the first request found a file that is gone by now: if something on the
    /// way sent the request twice, that was the writer's own.
    Unsure(Option<VersionId>),
}

/// How many requests the engine sends for one version until it leaves the outcome open: as many as
/// its object store client sends for what it does repeat.
pub const MAX_SENDS: usize = 11;

/// How many the shared writer sends. It may run where time is short, so the waits between them add up
/// to 1.5 seconds at most.
pub(super) const MAX_SENDS_SHARED: usize = 5;

/// The wait before the second request, and the longest one, in milliseconds.
const WAIT_MILLIS: (u64, u64) = (100, 15_000);

/// The requests a writer sends for one version, until the outcome is clear: it sends one, takes the
/// answer with [`Self::answered`], reads the file back unless it was created, takes that with
/// [`Self::read_back`], and sends the next one after [`Self::wait_millis`].
#[derive(Debug)]
pub struct Sends {
    /// How many more may be sent.
    left: usize,
    /// Whether one had no clear answer.
    unclear: bool,
    /// Whether the last one was refused.
    refused: bool,
    wait: u64,
}

impl Sends {
    /// At most `most` requests: 1 for a store that has no unclear answers which a second request
    /// would settle, such as a disk.
    pub fn new(most: usize) -> Self {
        Self { left: most, unclear: false, refused: false, wait: WAIT_MILLIS.0 }
    }

    /// Takes the answer to a request: whether the file was created, or `None` for an error. `None`
    /// if the file has to be read back.
    pub fn answered(&mut self, created: Option<bool>) -> Option<Put> {
        self.left = self.left.saturating_sub(1);
        self.refused = created == Some(false);
        self.unclear |= created.is_none();
        (created == Some(true)).then_some(Put::Landed)
    }

    /// Takes what reading the file of version `version` back `found` (the object, or `None` if it is
    /// absent), where the writer sent `ours`. `None` if the request has to be sent again.
    pub fn read_back<E>(&self, found: &Result<Option<&[u8]>, E>, ours: &[u8], version: u64) -> Option<Put> {
        match found {
            Ok(Some(found)) if *found == ours => Some(Put::Landed),
            Ok(Some(_)) if !self.unclear => Some(Put::Refused),
            Ok(Some(found)) => Some(Put::Unsure(VersionId::read(version, found))),
            // Refused by a file that is gone by now: the name was used, perhaps by the writer.
            Ok(None) if self.left > 0 && !self.refused => None,
            Ok(None) | Err(_) => Some(Put::Unsure(None)),
        }
    }

    /// How long to wait before the next request, given a `random` number: longer each time, and not
    /// the same for writers that a store turned away together.
    pub fn wait_millis(&mut self, random: u64) -> u64 {
        let ((first, longest), wait) = (WAIT_MILLIS, self.wait);
        self.wait = first.saturating_add(random % wait.saturating_mul(2).saturating_sub(first).max(1)).min(longest);
        wait
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OURS: &[u8] = br#"{"table-uuid": "aaaa", "last-updated-ms": 80}"#;

    fn read_back(sends: &Sends, found: Option<&[u8]>) -> Option<Put> {
        sends.read_back(&Ok::<_, ()>(found), OURS, 8)
    }

    #[test]
    fn a_version_that_was_created_has_landed() {
        assert_eq!(Sends::new(1).answered(Some(true)), Some(Put::Landed));
    }

    /// The first request was refused. The file there is the writer's if something on the way sent that
    /// request twice. If it can't be read, nobody knows.
    #[test]
    fn a_refusal_is_read_back() {
        let mut sends = Sends::new(3);
        assert_eq!(sends.answered(Some(false)), None);
        assert_eq!(read_back(&sends, Some(OURS)), Some(Put::Landed));
        for theirs in [&br#"{"table-uuid": "aaaa", "last-updated-ms": 81}"#[..], b"?"] {
            assert_eq!(read_back(&sends, Some(theirs)), Some(Put::Refused));
        }
        assert_eq!(read_back(&sends, None), Some(Put::Unsure(None)), "it may have been the writer's, and expired");
        assert_eq!(sends.read_back(&Err("timeout"), OURS, 8), Some(Put::Unsure(None)));
    }

    /// After an unclear answer, "there already" can be about the writer's own file.
    #[test]
    fn a_refusal_after_an_unclear_answer_is_not_clear() {
        let mut sends = Sends::new(3);
        assert_eq!(sends.answered(None), None);
        assert_eq!(read_back(&sends, None), None, "send it again");
        assert_eq!(sends.answered(Some(false)), None);
        assert_eq!(read_back(&sends, Some(OURS)), Some(Put::Landed));
        assert_eq!(read_back(&sends, None), Some(Put::Unsure(None)), "it may have expired since");
        assert_eq!(sends.answered(Some(true)), Some(Put::Landed));
    }

    #[test]
    fn what_is_read_back_tells_whose_file_is_there() {
        let mut sends = Sends::new(2);
        assert_eq!(sends.answered(None), None);
        for uuid in ["aaaa", "bbbb"] {
            let theirs = format!(r#"{{"table-uuid": "{uuid}"}}"#);
            let there = Put::Unsure(Some(VersionId::new(8, uuid, 0, None)));
            assert_eq!(read_back(&sends, Some(theirs.as_bytes())), Some(there));
        }
        assert_eq!(read_back(&sends, Some(OURS)), Some(Put::Landed));
        assert_eq!(read_back(&sends, Some(b"?")), Some(Put::Unsure(None)));
        assert_eq!(sends.read_back(&Err("timeout"), OURS, 8), Some(Put::Unsure(None)));
    }

    #[test]
    fn requests_and_waits_are_limited() {
        let mut sends = Sends::new(3);
        let mut sent = 0;
        let put = loop {
            sent += 1;
            assert_eq!(sends.answered(None), None);
            if let Some(put) = read_back(&sends, None) {
                break put;
            }
        };
        assert_eq!((put, sent), (Put::Unsure(None), 3));

        let mut sends = Sends::new(MAX_SENDS);
        for _ in 0..4 {
            assert_eq!(sends.wait_millis(0), 100);
        }
        let mut longest = 100;
        for _ in 0..12 {
            assert_eq!(sends.wait_millis(2 * longest - 101), longest);
            longest = (2 * longest - 1).min(15_000);
        }
        assert_eq!(longest, 15_000);
        let mut sends = Sends::new(MAX_SENDS_SHARED);
        let waits: u64 = (1..MAX_SENDS_SHARED).map(|_| sends.wait_millis(u64::MAX / 400 * 400 - 101)).sum();
        assert!(waits <= 1500, "{waits}");
    }
}
