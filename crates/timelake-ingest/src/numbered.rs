//! A value that is stored again and again, such as what the rules remember. Each time it is a new file,
//! `v<number>`, that is created only if it isn't there, like the versions of a table. So this asks
//! nothing of a store that commits don't ask, and works on a local disk.

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use object_store::path::Path;
use object_store::{Error, ObjectStore, ObjectStoreExt, PutMode, Result};

/// The files of one value, in a folder of their own.
#[derive(Debug)]
pub(crate) struct Numbered {
    objects: Arc<dyn ObjectStore>,
    folder: Path,
    extension: &'static str,
}

/// Which file was the newest one when somebody looked.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Version {
    /// 0 if there was none.
    number: u64,
    /// The files before it that were still there.
    older: Vec<u64>,
}

/// The number of a file named `name`, if it is one of these.
pub(crate) fn number(name: &str, extension: &str) -> Option<u64> {
    name.strip_prefix('v')?.strip_suffix(extension)?.strip_suffix('.')?.parse().ok()
}

/// The values in the folders of `folder`, each with the number of its newest file.
pub(crate) async fn all_in(objects: &dyn ObjectStore, folder: &Path, extension: &str) -> Result<BTreeMap<String, u64>> {
    let mut all = BTreeMap::new();
    let mut files = objects.list(Some(folder));
    while let Some(file) = files.try_next().await? {
        let path = file.location.prefix_match(folder).map(Iterator::collect::<Vec<_>>);
        let Some([value, name]) = path.as_deref() else { continue };
        let Some(number) = number(name.as_ref(), extension) else { continue };
        let newest = all.entry(value.as_ref().to_string()).or_default();
        *newest = number.max(*newest);
    }
    Ok(all)
}

impl Version {
    /// The file with this number, which is gone.
    pub(crate) fn gone(number: u64) -> Self {
        Self { number, older: vec![] }
    }

    pub(crate) fn number(&self) -> u64 {
        self.number
    }

    /// Whether both are the same file.
    pub(crate) fn is(&self, other: &Self) -> bool {
        self.number == other.number
    }
}

impl Numbered {
    pub(crate) fn new(objects: Arc<dyn ObjectStore>, folder: Path, extension: &'static str) -> Self {
        Self { objects, folder, extension }
    }

    pub(crate) fn path(&self, version: &Version) -> Path {
        self.file(version.number)
    }

    fn file(&self, number: u64) -> Path {
        self.folder.clone().join(format!("v{number}.{}", self.extension))
    }

    /// Looks for the newest file.
    pub(crate) async fn newest(&self) -> Result<Version> {
        let files = self.objects.list_with_delimiter(Some(&self.folder)).await?.objects;
        let number = |path: &Path| number(path.filename()?, self.extension);
        let mut numbers: Vec<u64> = files.iter().filter_map(|file| number(&file.location)).collect();
        numbers.sort_unstable();
        Ok(Version { number: numbers.pop().unwrap_or(0), older: numbers })
    }

    /// What is in the file. `None` if there is none, or none any more, since newer ones came.
    pub(crate) async fn read(&self, version: &Version) -> Result<Option<Bytes>> {
        if version.number == 0 {
            return Ok(None);
        }
        match self.objects.get(&self.path(version)).await {
            Ok(file) => Ok(Some(file.bytes().await?)),
            Err(Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Stores `value` after `version`, and deletes the files before that one. `None` if another process
    /// has stored one since: its value counts, and this one doesn't.
    pub(crate) async fn write(&self, version: Version, value: Bytes) -> Result<Option<Version>> {
        let Version { number, older } = version;
        let file = self.file(number + 1);
        // The last file stays until the next one is there.
        let created = self.objects.put_opts(&file, value.into(), PutMode::Create.into());
        let (created, ()) = futures::join!(created, self.delete(older));
        match created {
            Ok(_) => {}
            Err(Error::AlreadyExists { .. }) => return Ok(None),
            Err(e) => return Err(e),
        }
        // Whoever was held up for long can find its number free, since that file was deleted, too.
        let newest = self.newest().await?;
        Ok((newest.number == number + 1).then_some(newest))
    }

    /// Deletes files that nobody reads any more. What is left is tried again the next time.
    async fn delete(&self, numbers: Vec<u64>) {
        let files: Vec<_> = numbers.into_iter().map(|number| Ok(self.file(number))).collect();
        let mut deleted = self.objects.delete_stream(stream::iter(files).boxed());
        while let Some(result) = deleted.next().await {
            match result {
                Ok(_) | Err(Error::NotFound { .. }) => {}
                Err(e) => tracing::warn!("an old file in {} can't be deleted: {e}", self.folder),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use object_store::memory::InMemory;

    use super::*;

    fn value(shared: &Arc<InMemory>) -> Numbered {
        Numbered::new(shared.clone(), Path::from("a/value"), "txt")
    }

    async fn files(shared: &InMemory) -> Vec<String> {
        let found = shared.list(None).map(|file| file.unwrap().location.to_string());
        let mut found: Vec<_> = found.collect().await;
        found.sort_unstable();
        found
    }

    #[tokio::test]
    async fn the_last_value_and_the_one_before_it_are_kept() {
        let shared = Arc::new(InMemory::new());
        let value = value(&shared);
        // None of these is a version of this value.
        let others = ["a/other/v1.txt", "a/v1.txt", "a/value/v1.json", "a/value/v1/v1.txt", "a/value/vx.txt"];
        for other in others {
            shared.put(&Path::from(other), "other".into()).await.unwrap();
        }
        let mut version = value.newest().await.unwrap();
        assert_eq!((&version, value.read(&version).await.unwrap()), (&Version::default(), None));
        for n in 1..=5 {
            version = value.write(version, n.to_string().into()).await.unwrap().unwrap();
            assert_eq!(version, value.newest().await.unwrap());
            assert_eq!(value.read(&version).await.unwrap().unwrap(), n.to_string());
        }
        let mut expected: Vec<_> = others.into_iter().chain(["a/value/v4.txt", "a/value/v5.txt"]).collect();
        expected.sort_unstable();
        assert_eq!(files(&shared).await, expected);
    }

    /// Of two processes that store after the same file, one is refused, also if the other has gone on
    /// so far that the number is free again.
    #[tokio::test]
    async fn a_value_stored_after_an_old_one_does_not_count() {
        let shared = Arc::new(InMemory::new());
        let (one, two) = (value(&shared), value(&shared));
        let first = one.write(Version::default(), "1".into()).await.unwrap().unwrap();
        assert_eq!(two.write(Version::default(), "late".into()).await.unwrap(), None);
        let mut version = one.write(first.clone(), "2".into()).await.unwrap().unwrap();
        assert_eq!(two.write(first.clone(), "late".into()).await.unwrap(), None);
        for n in 3..=6 {
            version = one.write(version, n.to_string().into()).await.unwrap().unwrap();
        }
        assert_eq!(two.write(first.clone(), "late".into()).await.unwrap(), None);
        // Where the file was that somebody wants to read, there can be none.
        assert_eq!(two.read(&first).await.unwrap(), None);
        let newest = two.newest().await.unwrap();
        assert!(newest.is(&version));
        assert_eq!(two.read(&newest).await.unwrap().unwrap(), "6");
        // The late file is deleted like the others.
        two.write(newest, "7".into()).await.unwrap().unwrap();
        assert_eq!(files(&shared).await, ["a/value/v6.txt", "a/value/v7.txt"]);
    }
}
