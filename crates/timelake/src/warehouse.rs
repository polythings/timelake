//! Where a warehouse is: the path or URL that a user gives, as the location of its tables.
//!
//! A location has the path as it is, without percent-encoding: `file:///data/a b`. That's how `PyIceberg` and `DuckDB`
//! write a path into Iceberg's metadata, and how they read it.

use std::path::{Path, PathBuf};

use object_store::local::LocalFileSystem;
use percent_encoding::percent_decode_str;
use url::Url;

use crate::storage::base_of;
use crate::{Error, Result};

/// Where a warehouse is.
#[derive(Debug)]
pub(crate) struct Warehouse {
    /// The URL to open its store with.
    pub(crate) store: Url,
    /// `scheme://authority/path`, without a slash at the end. The locations of its tables start with it.
    pub(crate) location: String,
    /// Says that it isn't in the folder that was named.
    pub(crate) warning: Option<String>,
}

impl Warehouse {
    /// The warehouse that a user means by `given`: a local path, or a URL. The folder of a path is made if it isn't there.
    pub(crate) fn find(given: &str) -> Result<Self> {
        let bad = |why: &dyn std::fmt::Display| Error::config(format!("bad warehouse location {given:?}: {why}"));
        if !given.contains("://") {
            std::fs::create_dir_all(given)?;
            let url = Url::from_directory_path(Path::new(given).canonicalize()?);
            let url = url.map_err(|()| bad(&"not a path"))?;
            let folder = decoded(url.path()).map_err(|e| bad(&e))?;
            return Ok(Self::on_disk(&folder, url.path()));
        }
        let given = given.trim_end_matches('/');
        let url = Url::parse(given).map_err(|e| bad(&e))?;
        let base = base_of(&url);
        let path = match url.scheme() {
            "file" => {
                // `#` and `?` belong to a folder's name.
                let escaped = given.replace('#', "%23").replace('?', "%3F");
                let escaped = Url::parse(&escaped).map_err(|e| bad(&e))?;
                let folder = decoded(escaped.path()).map_err(|e| bad(&e))?;
                return Ok(Self::on_disk(&folder, url.as_str().strip_prefix(&base).unwrap_or_default()));
            }
            // The client encodes the path of each request.
            "http" | "https" => decoded(url.path()).map_err(|e| bad(&e))?,
            // The key of an object is what comes after the bucket, whatever characters it has.
            _ => {
                let rest = given.split_once("://").map_or("", |(_, rest)| rest);
                rest.find('/').map_or_else(String::new, |i| rest[i..].to_string())
            }
        };
        Ok(Self { location: format!("{base}{}", path.trim_end_matches('/')), store: url, warning: None })
    }

    /// The warehouse in `folder`. Timelake 0.7.0 and older wrote it to `encoded`, the folder with the percent-encoded
    /// path. If only that one has tables, it goes on to be the warehouse.
    fn on_disk(folder: &str, encoded: &str) -> Self {
        let [folder, encoded] = [folder, encoded].map(|path| path.trim_end_matches('/'));
        let is_old = folder != encoded && !has_tables(folder) && has_tables(encoded);
        let warning = is_old.then(|| {
            format!(
                "the tables are in {encoded}, not in {folder}: Timelake 0.7.0 and older encoded the folder's name. \
                 They stay there, and so do new ones"
            )
        });
        let location = format!("file://{}", if is_old { encoded } else { folder });
        Self { store: LOCAL_FILES.clone(), location, warning }
    }
}

/// The URL of the store of all local files.
static LOCAL_FILES: std::sync::LazyLock<Url> = std::sync::LazyLock::new(|| {
    #[expect(clippy::expect_used, reason = "a constant")]
    Url::parse("file:///").expect("a valid URL")
});

/// The path that a URL's `path` is the encoded form of.
fn decoded(path: &str) -> Result<String, std::str::Utf8Error> {
    Ok(percent_decode_str(path).decode_utf8()?.into_owned())
}

/// Whether the warehouse at `path` has the metadata of a table: `<namespace>/<table>/metadata`.
fn has_tables(path: &str) -> bool {
    let folder = object_store::path::Path::parse(path.trim_start_matches('/')).ok();
    let folder = folder.and_then(|path| LocalFileSystem::new().path_to_filesystem(&path).ok());
    let entries =
        |folder: &PathBuf| std::fs::read_dir(folder).into_iter().flatten().flatten().map(|entry| entry.path());
    let tables = folder.iter().flat_map(entries).flat_map(|namespace| entries(&namespace).collect::<Vec<_>>());
    tables.into_iter().any(|table| table.join("metadata").is_dir())
}

#[cfg(test)]
#[expect(clippy::unwrap_used, reason = "test code")]
mod tests {
    use super::*;

    fn location(given: &str) -> String {
        Warehouse::find(given).unwrap().location
    }

    #[test]
    fn a_location_has_the_path_that_was_given() {
        for (given, expected) in [
            // A URL of a file or of a web server is encoded.
            ("file:///data/a%20b/", "file:///data/a b"),
            ("file:///data/a b", "file:///data/a b"),
            ("file:///data/a%2520b", "file:///data/a%20b"),
            ("file:///data/100%", "file:///data/100%"),
            ("file:///data/a#b?c", "file:///data/a#b?c"),
            ("file:///data/%C3%BC", "file:///data/ü"),
            ("file://localhost/data/a", "file:///data/a"),
            ("file:///data/x/../a", "file:///data/a"),
            ("https://host/a%20b/", "https://host/a b"),
            ("https://host:443", "https://host"),
            ("http://127.0.0.1:4000/lake", "http://127.0.0.1:4000/lake"),
            // The key of an object isn't.
            ("s3://bucket/a b/", "s3://bucket/a b"),
            ("s3://bucket/a%20b", "s3://bucket/a%20b"),
            ("s3://bucket/a#b?c/ü", "s3://bucket/a#b?c/ü"),
            ("S3://bucket", "s3://bucket"),
            ("abfss://c@account.dfs.core.windows.net/a b", "abfss://c@account.dfs.core.windows.net/a b"),
            ("memory:///lake", "memory:///lake"),
        ] {
            assert_eq!(location(given), expected, "{given}");
        }
        for bad in ["s3//:://", "file:///data/%FF"] {
            assert!(Warehouse::find(bad).is_err(), "{bad}");
        }
    }

    /// Timelake 0.7.0 wrote to the folder with the encoded name.
    #[test]
    fn tables_of_older_versions_are_found() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        for (name, encoded) in [("a b", "a%20b"), ("a%20b", "a%2520b"), ("ü#", "%C3%BC%23")] {
            let [folder, old] = [name, encoded].map(|name| root.join("lakes").join(name));
            let url = |path: &Path| format!("file://{}", path.to_str().unwrap());
            let named =
                [folder.to_str().unwrap().to_string(), format!("file://{}", root.display()) + "/lakes/" + encoded];
            // Without tables in either, it's the folder that was named.
            std::fs::create_dir_all(old.join("iot/r")).unwrap();
            for given in &named {
                let found = Warehouse::find(given).unwrap();
                assert_eq!((found.location, found.warning), (url(&folder), None), "{given}");
            }
            std::fs::create_dir(old.join("iot/r/metadata")).unwrap();
            for given in &named {
                let found = Warehouse::find(given).unwrap();
                assert_eq!(found.location, url(&old), "{given}");
                let warning = found.warning.unwrap();
                assert!(warning.contains(old.to_str().unwrap()) && warning.contains(folder.to_str().unwrap()));
            }
            std::fs::create_dir_all(folder.join("iot/r/metadata")).unwrap();
            for given in &named {
                assert_eq!(location(given), url(&folder), "{given}");
            }
            std::fs::remove_dir_all(root.join("lakes")).unwrap();
        }
    }
}
