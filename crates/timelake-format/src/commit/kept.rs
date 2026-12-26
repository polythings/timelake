//! What the attempts of one commit share.
//!
//! An attempt that lost a race starts over on a newer version. Manifests never change, so the ones it has written are
//! still right there, if those that they replace are still the table's: a file is live in one manifest only. The next
//! attempt then reads no manifest, and writes none. It writes a new manifest list, from which a manifest and the files it
//! adds get their sequence number. All attempts have one snapshot id, since the entries of the manifests name it.
//!
//! Iceberg's Java library does the same.

use std::collections::HashSet;

use crate::commit::MERGE_MANIFESTS_AT;
use crate::iceberg::ManifestFile;
use crate::metadata::Metadata;
use crate::store::Host;

/// The manifests that a commit has written `by` in place of others, by their paths.
#[derive(Clone, Debug)]
struct Rewrite {
    replaced: HashSet<String>,
    by: Vec<ManifestFile>,
}

/// What an attempt leaves to the next one.
#[derive(Clone, Debug, Default)]
pub(super) struct Kept {
    snapshot_id: Option<i64>,
    /// The manifest of the files that the commit adds.
    added: Option<ManifestFile>,
    rewrite: Option<Rewrite>,
    /// The paths of manifests without any file that the commit removes.
    others: HashSet<String>,
}

impl Kept {
    /// The snapshot's id: a random one that the table with `metadata` doesn't have.
    pub(super) fn snapshot_id<H: Host>(&mut self, host: &H, metadata: &Metadata) -> i64 {
        *self.snapshot_id.get_or_insert_with(|| {
            loop {
                let id = i64::try_from(host.random_u64() >> 1).unwrap_or(1).max(1);
                if !metadata.has_snapshot(id) {
                    break id;
                }
            }
        })
    }

    /// The snapshot's id if the table with `metadata` has it: then an attempt was committed.
    pub(super) fn committed_in(&self, metadata: &Metadata) -> Option<i64> {
        self.snapshot_id.filter(|id| metadata.has_snapshot(*id))
    }

    /// The manifest of the files added, if an attempt has written it.
    pub(super) fn added(&self) -> Option<&ManifestFile> {
        self.added.as_ref()
    }

    pub(super) fn add(&mut self, manifest: ManifestFile) {
        self.added = Some(manifest);
    }

    /// The `current` manifests with those that an attempt has written in place of some, if these are all still there.
    /// With `merge`, there also has to be room for the ones added since, and `new` more.
    pub(super) fn rewritten(&self, current: &[ManifestFile], merge: bool, new: usize) -> Option<Vec<ManifestFile>> {
        let Rewrite { replaced, by } = self.rewrite.as_ref()?;
        let (gone, rest): (Vec<_>, Vec<_>) = current.iter().partition(|m| replaced.contains(&m.path));
        let count = rest.len().saturating_add(by.len()).saturating_add(new);
        let fits = gone.len() == replaced.len() && !(merge && count > MERGE_MANIFESTS_AT);
        fits.then(|| by.iter().chain(rest).cloned().collect())
    }

    pub(super) fn rewrite(&mut self, replaced: HashSet<String>, by: Vec<ManifestFile>) {
        self.rewrite = Some(Rewrite { replaced, by });
    }

    /// Whether an attempt has read the manifest, and it has none of the files to remove.
    pub(super) fn is_other(&self, manifest: &ManifestFile) -> bool {
        self.others.contains(&manifest.path)
    }

    pub(super) fn others(&mut self, manifests: impl IntoIterator<Item = String>) {
        self.others.extend(manifests);
    }

    /// Whether the next attempt may use the file at `uri`.
    pub(super) fn has(&self, uri: &str) -> bool {
        let rewritten = self.rewrite.iter().flat_map(|rewrite| &rewrite.by);
        self.added.iter().chain(rewritten).any(|manifest| manifest.path == uri)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn manifests(paths: impl IntoIterator<Item = String>) -> Vec<ManifestFile> {
        paths.into_iter().map(|path| ManifestFile { path, ..ManifestFile::default() }).collect()
    }

    /// The paths that an attempt uses again on a table with the manifests `m0` to `m<n - 1>`, after one that wrote `new`
    /// in place of `m0` and `m1`.
    fn rewritten(from: usize, to: usize, merge: bool) -> Option<String> {
        let mut kept = Kept::default();
        kept.rewrite(["m0", "m1"].map(String::from).into(), manifests(["new".into()]));
        let found = kept.rewritten(&manifests((from..to).map(|i| format!("m{i}"))), merge, 1)?;
        Some(found.into_iter().map(|m| m.path).collect::<Vec<_>>().join(" "))
    }

    #[test]
    fn rewritten_manifests_stand_for_all_that_they_replace_or_none() {
        assert_eq!(rewritten(0, 4, false).unwrap(), "new m2 m3");
        assert_eq!(rewritten(0, 2, true).unwrap(), "new");
        assert_eq!(rewritten(1, 4, false), None, "another writer has replaced one");
        assert_eq!(rewritten(2, 4, false), None);
        assert!(Kept::default().rewritten(&manifests(["m0".into()]), false, 1).is_none(), "nothing is written yet");
    }

    /// Two are replaced by one, and the commit adds one.
    #[test]
    fn a_merge_still_leaves_few_manifests() {
        assert!(rewritten(0, MERGE_MANIFESTS_AT, true).is_some());
        assert_eq!(rewritten(0, MERGE_MANIFESTS_AT + 1, true), None);
        assert!(rewritten(0, MERGE_MANIFESTS_AT + 1, false).is_some(), "this commit doesn't merge");
    }
}
