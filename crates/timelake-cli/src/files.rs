//! Finding the files of a load, and reading them in the order in which their rows count: of two rows with the same
//! series and time, the later one wins, and a load that is started again has to put the same rows into each commit.

use std::path::Path;

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use futures::TryStreamExt;
use timelake::arrow::datatypes::SchemaRef;
use timelake::datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use timelake::datafusion::datasource::listing::ListingTableUrl;
use timelake::datafusion::execution::SendableRecordBatchStream;
use timelake::datafusion::object_store::ObjectMeta;
use timelake::datafusion::prelude::{CsvReadOptions, DataFrame, ParquetReadOptions, SessionConfig, SessionContext};

/// How a file is written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Format {
    Parquet,
    Csv { delimiter: u8, gzip: bool },
}

impl Format {
    /// The format of a `.parquet` file or a folder of them, or of a `.csv`, `.csv.gz`, or `.tsv` file, the extension
    /// in any case.
    fn of(path: &str) -> Result<Self> {
        let p = Path::new(path);
        let gzip = has_extension(p, "gz");
        let csv = if gzip { p.file_stem().map(Path::new) } else { Some(p) }.is_some_and(|p| has_extension(p, "csv"));
        if csv {
            Ok(Self::Csv { delimiter: b',', gzip })
        } else if has_extension(p, "tsv") {
            Ok(Self::Csv { delimiter: b'\t', gzip })
        } else if is_folder(path) || has_extension(p, "parquet") {
            Ok(Self::Parquet)
        } else {
            bail!("unsupported file type: {path} (use .parquet or .csv)")
        }
    }

    /// How the names of the files at `path` end. A folder's are Parquet.
    fn suffix(self, path: &str) -> String {
        match self {
            Self::Parquet if is_folder(path) => ".parquet".to_owned(),
            Self::Csv { gzip: true, .. } => suffix(Path::new(path), 2),
            _ => suffix(Path::new(path), 1),
        }
    }
}

fn is_folder(path: &str) -> bool {
    path.ends_with('/') || Path::new(path).is_dir()
}

fn has_extension(path: &Path, extension: &str) -> bool {
    path.extension().is_some_and(|e| e.eq_ignore_ascii_case(extension))
}

/// The last `parts` extensions of `path` as written, with the dot: `.CSV.gz`. DataFusion checks a file's name against
/// the extension it is given, in its case.
fn suffix(path: &Path, parts: usize) -> String {
    let name = path.file_name().map_or_default(|n| n.to_string_lossy().into_owned());
    let pieces: Vec<&str> = name.rsplitn(parts + 1, '.').collect();
    let mut extensions: Vec<&str> = pieces.into_iter().take(parts).collect();
    extensions.reverse();
    format!(".{}", extensions.join("."))
}

/// A session that reads a file from its start to its end. With more than one partition, a file of over 10 MB is read in
/// several pieces at once, and their rows come in any order.
pub(crate) fn session() -> SessionContext {
    SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1))
}

/// One file of a load.
#[derive(Clone, Debug)]
pub(crate) struct Input {
    /// Where it is, for messages.
    pub(crate) name: String,
    pub(crate) bytes: u64,
    /// When it was written last.
    pub(crate) modified: DateTime<Utc>,
    format: Format,
    url: String,
    suffix: String,
}

/// The files that `path` names: a file, a folder of Parquet files, or a pattern. They are in the order of their names.
pub(crate) async fn find(ctx: &SessionContext, path: &str) -> Result<Vec<Input>> {
    let format = Format::of(path)?;
    let suffix = format.suffix(path);
    let url = ListingTableUrl::parse(path)?;
    let store = ctx.runtime_env().object_store(&url)?;
    let mut state = ctx.state();
    state.config_mut().options_mut().execution.listing_table_ignore_subdirectory = false;
    let found = url.list_all_files(&state, store.as_ref(), &suffix).await?;
    let found: Vec<ObjectMeta> = found.try_filter(|f| std::future::ready(f.size > 0)).try_collect().await?;
    let (mut found, below): (Vec<_>, Vec<_>) = found.into_iter().partition(|f| url.contains(&f.location, true));
    if let Some(first) = below.first() {
        eprintln!("  not loaded: {} files in subfolders, such as /{}", below.len(), first.location);
    }
    if found.is_empty() {
        bail!("no files found at {path}, or only empty ones");
    }
    found.sort_by(|a, b| a.location.cmp(&b.location));
    let input = |f: ObjectMeta| Input {
        name: format!("/{}", f.location),
        bytes: f.size,
        modified: f.last_modified,
        format,
        url: format!("{}{}", url.object_store().as_str(), encoded(f.location.as_ref())),
        suffix: suffix.clone(),
    };
    Ok(found.into_iter().map(input).collect())
}

/// `path` as it is written in a URL.
fn encoded(path: &str) -> String {
    let encoded = |byte: u8| match byte {
        b'/' | b'-' | b'_' | b'.' | b'~' | b'=' => char::from(byte).to_string(),
        _ if byte.is_ascii_alphanumeric() => char::from(byte).to_string(),
        _ => format!("%{byte:02X}"),
    };
    path.bytes().map(encoded).collect()
}

impl Input {
    /// The file's name without its folder.
    pub(crate) fn file_name(&self) -> &str {
        self.name.rsplit('/').next().unwrap_or(&self.name)
    }

    pub(crate) fn is_csv(&self) -> bool {
        matches!(self.format, Format::Csv { .. })
    }

    /// The file's rows, in its order. The columns of a CSV file are text: what they become is up to the table.
    pub(crate) async fn read(&self, ctx: &SessionContext) -> Result<SendableRecordBatchStream> {
        self.open(ctx, 0).await?.execute_stream().await.with_context(|| self.name.clone())
    }

    /// The columns, for a CSV file with the types that its first `rows` rows look like.
    pub(crate) async fn guess(&self, ctx: &SessionContext, rows: usize) -> Result<SchemaRef> {
        Ok(self.open(ctx, rows).await?.schema().inner().clone())
    }

    async fn open(&self, ctx: &SessionContext, rows_to_guess_from: usize) -> Result<DataFrame> {
        let rows = match self.format {
            Format::Parquet => {
                let options = ParquetReadOptions::default().file_extension(&self.suffix);
                ctx.read_parquet(self.url.as_str(), options).await
            }
            Format::Csv { delimiter, gzip } => {
                let compression = if gzip { FileCompressionType::GZIP } else { FileCompressionType::UNCOMPRESSED };
                let options = CsvReadOptions::new()
                    .has_header(true)
                    .delimiter(delimiter)
                    .file_extension(&self.suffix)
                    .file_compression_type(compression)
                    .schema_infer_max_records(rows_to_guess_from);
                ctx.read_csv(self.url.as_str(), options).await
            }
        };
        rows.with_context(|| self.name.clone())
    }
}

/// The columns that the Parquet `files` have together.
pub(crate) async fn parquet_schema(ctx: &SessionContext, files: &[Input]) -> Result<SchemaRef> {
    let suffix = files.first().map_or(".parquet", |f| f.suffix.as_str());
    let urls: Vec<&str> = files.iter().map(|f| f.url.as_str()).collect();
    let rows = ctx.read_parquet(urls, ParquetReadOptions::default().file_extension(suffix)).await?;
    Ok(rows.schema().inner().clone())
}

#[cfg(test)]
mod tests {
    use std::fmt;
    use std::sync::Arc;
    use std::time::Duration;

    use async_trait::async_trait;
    use futures::stream::BoxStream;
    use timelake::arrow::array::{AsArray, Int64Array, RecordBatch, StringArray};
    use timelake::arrow::compute::cast;
    use timelake::arrow::datatypes::{DataType, Int64Type};
    use timelake::datafusion::execution::object_store::ObjectStoreUrl;
    use timelake::datafusion::object_store::memory::InMemory;
    use timelake::datafusion::object_store::path::Path as Location;
    use timelake::datafusion::object_store::{
        CopyOptions, GetOptions, GetRange, GetResult, ListResult, MultipartUpload, ObjectStore, ObjectStoreExt,
        PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as StoreResult,
    };
    use timelake::datafusion::parquet::arrow::ArrowWriter;
    use timelake::datafusion::parquet::file::properties::WriterProperties;

    use super::*;

    /// A store that answers a request for the start of a file whose name begins with `held` only when nothing else is
    /// left to do. The tests stop the clock, so the wait ends when all else has: whatever is read beside that start
    /// comes before it.
    #[derive(Debug)]
    struct HoldsStart {
        held: &'static str,
        inner: InMemory,
    }

    impl fmt::Display for HoldsStart {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("HoldsStart")
        }
    }

    #[async_trait]
    impl ObjectStore for HoldsStart {
        async fn put_opts(&self, to: &Location, payload: PutPayload, options: PutOptions) -> StoreResult<PutResult> {
            self.inner.put_opts(to, payload, options).await
        }

        async fn put_multipart_opts(
            &self,
            to: &Location,
            options: PutMultipartOptions,
        ) -> StoreResult<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(to, options).await
        }

        async fn get_opts(&self, from: &Location, options: GetOptions) -> StoreResult<GetResult> {
            let start = match &options.range {
                Some(GetRange::Bounded(range)) => range.start,
                Some(GetRange::Offset(start)) => *start,
                Some(GetRange::Suffix(_)) => u64::MAX,
                None => 0,
            };
            // A Parquet file's rows start after four bytes.
            if !options.head && start <= 4 && from.filename().is_some_and(|name| name.starts_with(self.held)) {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            self.inner.get_opts(from, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, StoreResult<Location>>,
        ) -> BoxStream<'static, StoreResult<Location>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&Location>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&Location>) -> StoreResult<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(&self, from: &Location, to: &Location, options: CopyOptions) -> StoreResult<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A session with `files` at `held://files/`, which would split files of any size. The start of `a` is held back.
    async fn session_with(files: Vec<(&str, Vec<u8>)>) -> SessionContext {
        let inner = InMemory::new();
        for (name, content) in files {
            inner.put(&Location::from(name), content.into()).await.unwrap();
        }
        let ctx = session();
        let url = ObjectStoreUrl::parse("held://files").unwrap();
        ctx.register_object_store(url.as_ref(), Arc::new(HoldsStart { held: "a", inner }));
        ctx.sql("SET datafusion.optimizer.repartition_file_min_size = 0").await.unwrap();
        ctx
    }

    /// The column `i` of the files at `path`, in the order in which a load reads it.
    async fn loaded(ctx: &SessionContext, path: &str) -> Vec<i64> {
        let mut all = vec![];
        for file in find(ctx, path).await.unwrap() {
            let mut rows = file.read(ctx).await.unwrap();
            while let Some(batch) = rows.try_next().await.unwrap() {
                let i = cast(batch.column_by_name("i").unwrap(), &DataType::Int64).unwrap();
                all.extend(i.as_primitive::<Int64Type>().values());
            }
        }
        all
    }

    fn csv(rows: std::ops::Range<i64>) -> Vec<u8> {
        let lines = rows.map(|i| format!("{i},{}\n", "x".repeat(20)));
        std::iter::once("i,note\n".to_owned()).chain(lines).collect::<String>().into_bytes()
    }

    fn parquet(rows: std::ops::Range<i64>) -> Vec<u8> {
        let notes = StringArray::from_iter_values(rows.clone().map(|i| format!("{i:020}")));
        let columns = [("i", Arc::new(Int64Array::from_iter_values(rows)) as _), ("note", Arc::new(notes) as _)];
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let options = WriterProperties::builder().set_max_row_group_row_count(Some(1_000)).build();
        let mut out = vec![];
        let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(options)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        out
    }

    #[tokio::test(start_paused = true)]
    async fn a_files_start_comes_before_its_end() {
        let ctx = session_with(vec![("a.csv", csv(0..50_000)), ("a.parquet", parquet(0..50_000))]).await;
        for path in ["held://files/a.csv", "held://files/a.parquet"] {
            assert!(loaded(&ctx, path).await.into_iter().eq(0..50_000), "{path}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn files_come_in_the_order_of_their_names() {
        let files = vec![("d/b.parquet", parquet(200..300)), ("d/a.parquet", parquet(0..200)), ("d/c.csv", csv(0..9))];
        let ctx = session_with(files).await;
        assert!(loaded(&ctx, "held://files/d/").await.into_iter().eq(0..300));
    }

    #[test]
    fn suffixes_keep_their_case() {
        assert_eq!(suffix(Path::new("/d/a.b.CSV"), 1), ".CSV");
        assert_eq!(suffix(Path::new("/d/a.b.CSV.Gz"), 2), ".CSV.Gz");
    }

    #[test]
    fn names_are_encoded_for_urls() {
        assert_eq!(encoded("a b/50%25*.csv"), "a%20b/50%2525%2A.csv");
    }
}
