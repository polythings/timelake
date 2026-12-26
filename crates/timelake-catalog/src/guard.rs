//! What another engine's commit may do to a Timelake table. Timelake reads and writes such a table by its contract
//! (spec 4): the time column and series key, and the partitioning and sort order that follow from them. A commit that
//! would break it is refused with what is wrong, before anything is written. The engine checks the settings and the key
//! columns itself ([`Table::commit_metadata`]).
//!
//! Tables without Timelake settings are plain Iceberg tables, and only what this catalog itself relies on is checked.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use futures::future::try_join_all;
use iceberg::TableUpdate;
use iceberg::spec::{
    DataContentType, DataFile, DataFileFormat, FormatVersion, MAIN_BRANCH, Manifest, ManifestContentType,
    ManifestEntryRef, ManifestFile, ManifestList, ManifestStatus, NestedFieldRef, Operation, PrimitiveLiteral,
    PrimitiveType, Snapshot, TableMetadata, Type,
};
use timelake::{LiveEntry, Table, file_partition, property, settings};

use crate::commit::Commit;
use crate::error::{Error, Result};

/// Whether a check found nothing wrong, or what it found.
type Verdict = Result<(), String>;

/// Whether a table with these properties is a Timelake table.
pub(crate) fn is_timelake(properties: &HashMap<String, String>) -> bool {
    properties.keys().any(|key| key.trim().to_ascii_lowercase().starts_with(settings::PREFIX))
}

/// What a commit's snapshots wrote for a Timelake table.
#[derive(Debug, Default)]
pub(crate) struct NewFiles {
    /// The manifests of each snapshot that it wrote itself, in the order of the snapshots.
    pub(crate) manifests: Vec<Vec<ManifestFile>>,
    /// What they say: the files that are added, removed, and kept.
    pub(crate) entries: Vec<ManifestEntryRef>,
    /// What is wrong with what the snapshots say of the files that were there before, if something is.
    pub(crate) wrong: Option<String>,
}

/// Reads the new files of the snapshots that `commit` adds to a Timelake table. Errors if one is a file that Timelake
/// can't read (row-level deletes, another format than Parquet), or wouldn't find: outside the table's directory, or in
/// the partition of another time.
pub(crate) async fn new_files(base: &Table, commit: &Commit) -> Result<NewFiles> {
    if !is_timelake(base.metadata().properties()) {
        return Ok(NewFiles::default());
    }
    let lists = Lists::read(base, commit).await?;
    let mut files = NewFiles::default();
    for written in try_join_all(commit.snapshots().map(|snapshot| written_by(base, snapshot, &lists))).await? {
        files.manifests.push(written.manifests);
        files.entries.extend(written.entries);
        files.wrong = files.wrong.or(written.older.err());
    }
    for (entry, file) in files.entries.iter().filter(|e| e.is_alive()).map(|e| (e, e.data_file())) {
        if file.content_type() != DataContentType::Data || file.file_format() != DataFileFormat::Parquet {
            let why = "isn't a Parquet data file, the only kind that Timelake reads";
            return Err(Error::BadRequest(format!("{}: {} {why}", base.name(), file.file_path())));
        }
        check_place(base, file.file_path())?;
        if entry.status() == ManifestStatus::Added {
            let refused = |why| Error::BadRequest(format!("{}: {} {why}", base.name(), file.file_path()));
            check_rows(base, file).map_err(refused)?;
        }
    }
    Ok(files)
}

/// The manifests of the snapshots that a commit adds, and of those that it adds them on top of, by the snapshots' ids.
struct Lists(HashMap<i64, Arc<Vec<ManifestFile>>>);

impl Lists {
    async fn read(base: &Table, commit: &Commit) -> Result<Self> {
        let below = commit.snapshots().filter_map(|s| base.metadata().snapshot_by_id(s.parent_snapshot_id()?));
        let below =
            below.map(|s| async move { Ok((s.snapshot_id(), base.all_manifests_at(s).await.map_err(gone_since)?)) });
        let own = commit.snapshots().map(|s| async move {
            let uri = s.manifest_list();
            let list = ManifestList::parse_with_version(&read(base, uri).await?, base.metadata().format_version());
            let list = list.map_err(|e| unreadable(base, uri, &e))?;
            Ok::<_, Error>((s.snapshot_id(), Arc::new(list.consume_entries().into_iter().collect())))
        });
        let (below, own) = futures::try_join!(try_join_all(below), try_join_all(own))?;
        Ok(Self(below.into_iter().chain(own).collect()))
    }

    fn of(&self, snapshot: i64) -> Option<&[ManifestFile]> {
        self.0.get(&snapshot).map(|list| list.as_slice())
    }
}

fn unreadable(base: &Table, uri: &str, e: &iceberg::Error) -> Error {
    Error::BadRequest(format!("{}: {uri}: {}", base.name(), e.message()))
}

/// What one snapshot wrote.
struct Written {
    manifests: Vec<ManifestFile>,
    entries: Vec<ManifestEntryRef>,
    /// Whether it says what became of every file that was there before it.
    older: Verdict,
}

/// Reads what `snapshot` wrote.
async fn written_by(base: &Table, snapshot: &Snapshot, lists: &Lists) -> Result<Written> {
    let refused = |why: String| Error::BadRequest(format!("{}: {why}", base.name()));
    let manifests = lists.of(snapshot.snapshot_id()).unwrap_or_default();
    if manifests.iter().any(|m| m.content != ManifestContentType::Data) {
        let why = "the commit marks rows as deleted (merge-on-read), which Timelake doesn't read. Delete by rewriting \
                   the data files (copy-on-write)";
        return Err(refused(why.into()));
    }
    let (new, older): (Vec<_>, Vec<_>) =
        manifests.iter().cloned().partition(|m| m.added_snapshot_id == snapshot.snapshot_id());
    if new.iter().any(|m| m.partition_spec_id != base.metadata().default_partition_spec_id()) {
        return Err(refused("the commit has files in another partitioning".into()));
    }
    let bytes = try_join_all(new.iter().map(|m| read(base, &m.manifest_path))).await?;
    let mut entries = vec![];
    for (m, bytes) in new.iter().zip(bytes) {
        entries
            .extend(Manifest::parse_avro(&bytes).map_err(|e| unreadable(base, &m.manifest_path, &e))?.into_parts().0);
    }
    // Who follows the table by its appends, such as a rollup, would miss that rows are gone.
    if snapshot.summary().operation == Operation::Append
        && let Some(removed) = entries.iter().find(|e| !e.is_alive())
    {
        return Err(refused(format!("the commit says that it only appends, and removes {}", removed.file_path())));
    }
    let below = snapshot.parent_snapshot_id().map_or(Ok(&[][..]), |parent| {
        lists
            .of(parent)
            .ok_or_else(|| format!("the commit is on top of snapshot {parent}, which the table doesn't have"))
    });
    let older = match below.and_then(|below| left_out(&older, below)) {
        Ok(left_out) => check_older(&entries, &base.live_in(&left_out).await.map_err(gone_since)?),
        Err(why) => Err(why),
    };
    Ok(Written { manifests: new, entries, older })
}

/// A manifest or a list of the table that isn't there any more is of a snapshot that has expired since it was loaded.
fn gone_since(e: timelake::Error) -> Error {
    match e {
        timelake::Error::NotFound(what) => Error::Unavailable(format!("{what}: gone since the commit began")),
        e => e.into(),
    }
}

/// The manifests with files that are in the list `below` a snapshot, and not among the `older` ones that it keeps.
fn left_out(older: &[ManifestFile], below: &[ManifestFile]) -> Result<Vec<ManifestFile>, String> {
    let mut left: HashMap<&str, &ManifestFile> = below.iter().map(|m| (m.manifest_path.as_str(), m)).collect();
    for kept in older {
        // Its files are as old as the list says.
        let is_same = |m: &ManifestFile| {
            (m.sequence_number, m.partition_spec_id) == (kept.sequence_number, kept.partition_spec_id)
        };
        if !left.remove(kept.manifest_path.as_str()).is_some_and(is_same) {
            return Err(format!(
                "the commit lists {}, which it didn't write, and the snapshot that it is on top of doesn't have it like \
                 that",
                kept.manifest_path
            ));
        }
    }
    let has_files =
        |m: &&ManifestFile| m.content == ManifestContentType::Data && (m.has_added_files() || m.has_existing_files());
    Ok(left.into_values().filter(has_files).cloned().collect())
}

/// Whether a snapshot's own `entries` say of each file in the manifests that it `left_out` whether it is kept or removed,
/// and of no other. A file that no manifest has is out of the table without anybody being told, and one that two have is
/// there twice.
fn check_older(entries: &[ManifestEntryRef], left_out: &[LiveEntry]) -> Verdict {
    let mut files: HashMap<&str, Vec<i64>> = HashMap::new();
    for file in left_out {
        files.entry(file.data_file.file_path()).or_default().push(file.sequence_number);
    }
    for entry in entries.iter().filter(|e| e.status() != ManifestStatus::Added) {
        // With another number, its rows are older or newer than other versions of them.
        let is_it = |number: &i64| !entry.is_alive() || Some(*number) == entry.sequence_number();
        let found = files.get_mut(entry.file_path()).and_then(|numbers| {
            let at = numbers.iter().position(is_it)?;
            Some(numbers.swap_remove(at))
        });
        if found.is_none() {
            let does = if entry.is_alive() { "keeps" } else { "removes" };
            return Err(format!(
                "the commit {does} {}, which isn't in a manifest that it replaces, or not with that sequence number",
                entry.file_path()
            ));
        }
    }
    match files.iter().find(|(_, numbers)| !numbers.is_empty()) {
        Some((file, _)) => Err(format!("the commit leaves out {file}, and doesn't say that it removes it")),
        None => Ok(()),
    }
}

/// Whether a new file's rows are ones that readers find and can read, as far as its manifest entry says: every required
/// column has a value, and the times are of the partition that the file is in.
fn check_rows(base: &Table, file: &DataFile) -> Verdict {
    let (contract, schema) = (base.contract(), base.metadata().current_schema());
    let is_empty = |id| file.null_value_counts().get(&id).is_some_and(|rows| *rows > 0);
    if let Some(field) = schema.as_struct().fields().iter().find(|f| f.required && is_empty(f.id)) {
        return Err(format!("has rows without {}, which every row must have", field.name));
    }
    let Some((chunk, time)) = contract.chunk.zip(contract.time_column.as_deref()) else { return Ok(()) };
    let Some(partition) = file_partition(file) else { return Err(format!("isn't in a partition by {chunk}")) };
    let bounds = schema.field_id_by_name(time).into_iter().flat_map(|id| {
        [file.lower_bounds(), file.upper_bounds()].into_iter().filter_map(move |bounds| bounds.get(&id))
    });
    for bound in bounds {
        if let PrimitiveLiteral::Long(micros) = bound.literal()
            && chunk.value(*micros).ok() != Some(partition)
        {
            // A query for that time looks in another partition.
            return Err(format!("has rows at {bound}, and is in the partition for {}", chunk.label(partition)));
        }
    }
    Ok(())
}

/// Reads a file that a client says it wrote for the commit.
async fn read(base: &Table, uri: &str) -> Result<bytes::Bytes> {
    check_place(base, uri)?;
    let read = base.lake().storage().read_opt(uri).await?;
    read.ok_or_else(|| Error::BadRequest(format!("{}: {uri} doesn't exist", base.name())))
}

/// Errors unless a file is in the table's directory, where dropping the table finds it.
fn check_place(base: &Table, uri: &str) -> Result<()> {
    let location = base.location();
    let is_inside = |rest: &str| rest.starts_with('/') && !rest.split('/').any(|part| part == "..");
    if uri.strip_prefix(location).is_some_and(is_inside) {
        return Ok(());
    }
    Err(Error::BadRequest(format!("{}: {uri} is outside the table's directory, {location}", base.name())))
}

/// Whether another engine can ask for `commit` at all, by what the request and the table say: for this, none of the
/// commit's files are read, and no metadata is made.
pub(crate) fn check_request(base: &Table, commit: &Commit) -> Result<()> {
    let checked = check_encryption(base, commit).and_then(|()| {
        if !is_timelake(base.metadata().properties()) {
            return Ok(());
        }
        check_key(base, commit)?;
        check_expiry(base, commit)?;
        commit.snapshots().try_for_each(|snapshot| check_snapshot(base, snapshot))
    });
    checked.map_err(|why| Error::BadRequest(format!("{}: {why}", base.name())))
}

/// Format version 2 has no place for encryption keys: they would be gone, and files that need them unreadable.
fn check_encryption(base: &Table, commit: &Commit) -> Verdict {
    let version = base.metadata().format_version();
    if version < FormatVersion::V3 && commit.updates.iter().any(|u| matches!(u, TableUpdate::AddEncryptionKey { .. })) {
        return Err(format!("a table of Iceberg format version {} has no encryption keys", version as u8));
    }
    Ok(())
}

/// Errors if a schema that the commit adds lacks a column of the key.
fn check_key(base: &Table, commit: &Commit) -> Verdict {
    let now = base.metadata().current_schema();
    for column in base.contract().sort_columns() {
        let is_gone = |id| commit.schemas().any(|schema| schema.field_by_id(id).is_none());
        if now.field_id_by_name(&column).is_some_and(is_gone) {
            return Err(format!("{column} can't be dropped: it is the time column, or in the series key"));
        }
    }
    Ok(())
}

/// Whether `next`, which a commit made of `base`, keeps what Timelake and this catalog rely on, or why not. `files` are
/// the commit's.
pub(crate) async fn check(base: &Table, next: &TableMetadata, files: &NewFiles) -> timelake::Result<Verdict> {
    if let Some(why) = &files.wrong {
        return Ok(Err(why.clone()));
    }
    let checked = check_table(base, next).and_then(|()| {
        if !is_timelake(base.metadata().properties()) {
            return Ok(());
        }
        check_layout(base.metadata(), next)?;
        let (now, next) = (base.metadata().current_schema(), next.current_schema());
        check_fields(now.as_struct().fields(), next.as_struct().fields(), None)
    });
    match checked {
        Ok(()) => check_versions(base, &files.entries).await,
        refused => Ok(refused),
    }
}

/// What stays the same in any table.
fn check_table(base: &Table, next: &TableMetadata) -> Verdict {
    let now = base.metadata();
    if next.uuid() != now.uuid() {
        return Err("a table's UUID can't change".into());
    }
    if next.location().trim_end_matches('/') != base.location() {
        return Err(format!("a table here is where its name says, at {}: it can't move", base.location()));
    }
    if next.format_version() != now.format_version() {
        return Err(format!("the table stays on Iceberg format version {}", now.format_version() as u8));
    }
    if now.current_snapshot_id().is_some() && next.current_snapshot_id().is_none() {
        return Err(format!("the commit removes the current snapshot, or the {MAIN_BRANCH} branch"));
    }
    Ok(())
}

/// Partitioning and sort order.
fn check_layout(now: &TableMetadata, next: &TableMetadata) -> Verdict {
    if next.default_partition_spec().fields() != now.default_partition_spec().fields() {
        return Err("a Timelake table's partitioning follows from timelake.time-column and timelake.chunk-interval, \
                    and is fixed when it is created"
            .into());
    }
    if next.default_sort_order().fields != now.default_sort_order().fields {
        return Err("a Timelake table's sort order follows from timelake.series-key and timelake.time-column, and is \
                    fixed when it is created"
            .into());
    }
    Ok(())
}

/// Columns can be renamed, added, dropped, and widened, as Timelake follows them by their field ids. What would make
/// rows that are there unreadable, or give them wrong values, is refused. `parent` is the column that has the fields
/// inside it.
fn check_fields(now: &[NestedFieldRef], next: &[NestedFieldRef], parent: Option<&str>) -> Verdict {
    for old in now {
        let name = parent.map_or_else(|| old.name.clone(), |parent| format!("{parent}.{}", old.name));
        let Some(new) = next.iter().find(|f| f.id == old.id) else {
            match parent {
                // The engine refuses it if this is a key column.
                None => continue,
                // Timelake finds the fields inside a column by their place: another one would get the values.
                Some(parent) => return Err(format!("{name} can't be dropped without its column, {parent}")),
            }
        };
        if new.required && !old.required {
            return Err(format!("{name} can't become required: it may be empty in rows that are there"));
        }
        if !is_same_or_wider(&old.field_type, &new.field_type) {
            return Err(format!("{name} can't change from {} to {}", old.field_type, new.field_type));
        }
        check_fields(&inside(&old.field_type), &inside(&new.field_type), Some(&name))?;
    }
    let is_new = |f: &&NestedFieldRef| !now.iter().any(|old| old.id == f.id);
    match next.iter().filter(is_new).find(|f| f.required && f.initial_default.is_none()) {
        Some(new) => {
            Err(format!("{} can't be required without a default: rows that are there don't have it", new.name))
        }
        None => Ok(()),
    }
}

fn inside(of: &Type) -> Vec<NestedFieldRef> {
    match of {
        Type::Primitive(_) => vec![],
        Type::Struct(s) => s.fields().to_vec(),
        Type::List(l) => vec![l.element_field.clone()],
        Type::Map(m) => vec![m.key_field.clone(), m.value_field.clone()],
    }
}

/// Whether a column of the type `now` can become `next`: the changes that Iceberg allows in format version 2. What is
/// inside a column is for [`check_fields`].
fn is_same_or_wider(now: &Type, next: &Type) -> bool {
    use PrimitiveType as P;
    match (now, next) {
        (Type::Primitive(now), Type::Primitive(next)) => match (now, next) {
            (P::Int, P::Long) | (P::Float, P::Double) => true,
            (P::Decimal { precision: p, scale: s }, P::Decimal { precision, scale }) => precision >= p && scale == s,
            _ => now == next,
        },
        _ => std::mem::discriminant(now) == std::mem::discriminant(next),
    }
}

/// Whether the commit can expire the snapshots that it removes.
fn check_expiry(base: &Table, commit: &Commit) -> Verdict {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis();
    match base.contract().keep_snapshots_until {
        Some(until) if commit.removed().next().is_some() && u128::try_from(until).is_ok_and(|until| now < until) => {
            Err(format!(
                "its snapshots are kept until {until} (milliseconds since the epoch) so that an upgrade can be rolled \
                 back ({})",
                property::KEEP_SNAPSHOTS_UNTIL
            ))
        }
        _ => Ok(()),
    }
}

/// Whether another engine can add the snapshot to a Timelake table, by what it says about itself.
fn check_snapshot(base: &Table, snapshot: &Snapshot) -> Verdict {
    if let Some(source) = base.metadata().properties().get(property::ROLLUP_SOURCE) {
        return Err(format!("it is a materialized rollup of {source}, and only Timelake writes to it"));
    }
    let summary = snapshot.summary();
    if let Some(key) = summary.additional_properties.keys().find(|key| key.starts_with(settings::PREFIX)) {
        // A last-value index, say, would stand for rows that it doesn't have.
        return Err(format!("{key} in a snapshot's summary is set by Timelake itself"));
    }
    let rollups = &base.contract().rollups;
    if !rollups.is_empty() && matches!(summary.operation, Operation::Overwrite | Operation::Delete) {
        return Err(format!(
            "its materialized rollups ({}) would keep the rows that this deletes or replaces. Drop them first, and \
             create them again afterwards",
            rollups.join(", ")
        ));
    }
    Ok(())
}

/// Whether removing data files would bring old versions of rows back. Of the rows with one series and time, a table with
/// dedup keeps the one inserted last, and without insertion times, or if they are equal, the one committed last.
///
/// - A rewritten file must have no newer versions of its rows in other files: the rows left in it are committed again,
///   and could win over those.
/// - A removed one must have no older versions of its rows that stay in the table. In an order by commits, those are in
///   files committed before it. With insertion times they can be in any other file: of two writers at once, the one that
///   inserted first can commit second.
///
/// Files with the same sequence number don't count. Those that Timelake wrote have no row in common, though their bounds
/// can overlap: an append keeps one version of each row, and a compaction that writes several files has merged them, and
/// leaves no file of the same commit beside them. If another engine wrote two versions in one commit, they can't be told
/// apart by the manifests, in two files as little as in one.
async fn check_versions(base: &Table, entries: &[ManifestEntryRef]) -> timelake::Result<Verdict> {
    let removed: HashSet<&str> = entries.iter().filter(|e| !e.is_alive()).map(|e| e.file_path()).collect();
    if !base.contract().dedup || removed.is_empty() {
        return Ok(Ok(()));
    }
    let rewrites = entries.iter().any(|e| e.status() == ManifestStatus::Added);
    let by_insertion = base.contract().ingest_time_column.is_some();
    let schema = base.metadata().current_schema();
    let key: Vec<i32> = base.contract().sort_columns().iter().filter_map(|c| schema.field_id_by_name(c)).collect();
    let files = base.files().await?;
    let is_removed = |f: &LiveEntry| removed.contains(f.data_file.file_path());
    for old in files.iter().filter(|f| is_removed(f)) {
        let brings_back = |f: &&LiveEntry| {
            let counts = match f.sequence_number.cmp(&old.sequence_number) {
                Ordering::Less => !is_removed(f),
                Ordering::Equal => false,
                Ordering::Greater => rewrites || by_insertion && !is_removed(f),
            };
            counts && may_share_rows(&old.data_file, &f.data_file, &key)
        };
        if let Some(other) = files.iter().find(brings_back) {
            return Ok(Err(format!(
                "the commit removes or rewrites {}, and {} may have other versions of its rows, so that old values \
                 would come back. Compact the table first (timelake maintain), then try again",
                old.data_file.file_path(),
                other.data_file.file_path()
            )));
        }
    }
    Ok(Ok(()))
}

/// Whether two files may have rows with the same key: they are of one partition, and their values of every `key` column,
/// as their manifest entries bound them, overlap.
fn may_share_rows(a: &DataFile, b: &DataFile, key: &[i32]) -> bool {
    let before = |x: &DataFile, y: &DataFile, id: &i32| {
        x.upper_bounds().get(id).zip(y.lower_bounds().get(id)).is_some_and(|(upper, lower)| upper < lower)
    };
    file_partition(a) == file_partition(b) && key.iter().all(|id| !before(a, b, id) && !before(b, a, id))
}
