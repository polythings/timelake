//! `timelake info`: one table's contract, size and layout, as text or JSON.

use std::fmt;

use timelake::{TableInfo, format_duration};

/// Partitions listed in text output; JSON lists all.
const TEXT_PARTITIONS: usize = 10;
/// Snapshots shown in the text output, newest first (the JSON lists more).
const TEXT_SNAPSHOTS: usize = 5;

/// Bytes in (decimal) megabytes.
pub(crate) fn megabytes(bytes: u64) -> f64 {
    bytes as f64 / 1e6
}

/// [`TableInfo`] as `timelake info` prints it.
pub(crate) struct Text<'a>(pub(crate) &'a TableInfo);

impl fmt::Display for Text<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let info = self.0;
        writeln!(f, "table      {} (v{}, Iceberg v{})", info.name, info.version, info.format_version)?;
        writeln!(f, "location   {}", info.location)?;
        if let Some(time_column) = &info.time_column {
            writeln!(f, "time       {time_column} (chunk {})", info.chunk.map_or("-", |c| c.as_str()))?;
            let key = if info.series_key.is_empty() { "-".to_string() } else { info.series_key.join(", ") };
            writeln!(f, "series key {key}")?;
            writeln!(f, "dedup      {}", info.dedup)?;
            writeln!(f, "inserted   {}", info.ingest_time_column.as_deref().unwrap_or("-"))?;
            let retention = info.retention.map_or_else(|| "forever".to_string(), format_duration);
            writeln!(f, "retention  {retention}")?;
            if let Some(rollup) = &info.rollup {
                writeln!(f, "rollup     of {}, buckets of {}", rollup.source, rollup.bucket)?;
                if let Some(time) = rollup.kept_before_ms.and_then(chrono::DateTime::from_timestamp_millis) {
                    let (time, source) = (time.format("%Y-%m-%dT%H:%M:%SZ"), &rollup.source);
                    writeln!(
                        f,
                        "           no refresh changes buckets from before {time}: {source} dropped rows of them"
                    )?;
                }
                if let Some(problem) = &rollup.problem {
                    writeln!(f, "           not used: {problem}")?;
                }
            }
        } else {
            writeln!(f, "kind       plain table (no time column)")?;
            writeln!(f, "           without partitions by time, dedup, retention, rollups, and the last-value index")?;
        }
        let columns: Vec<String> = info.schema.iter().map(|c| format!("{} {}", c.name, c.data_type)).collect();
        writeln!(f, "schema     {}", columns.join(", "))?;
        writeln!(f, "data       {} rows in {} files, {:.1} MB", info.rows, info.files, megabytes(info.bytes))?;
        writeln!(f, "format     {} (timelake.format-version)", info.timelake_format_version)?;
        for warning in &info.warnings {
            writeln!(f, "warning    {warning}")?;
        }
        writeln!(f, "snapshots  {} (manifests in current: {})", info.snapshot_count, info.manifests)?;
        for s in info.snapshots.iter().take(TEXT_SNAPSHOTS) {
            let when = chrono::DateTime::from_timestamp_millis(s.timestamp_ms).map(|t| t.format("%Y-%m-%dT%H:%M:%SZ"));
            let current = if Some(s.id) == info.current_snapshot { "  ← current" } else { "" };
            let when = when.map_or_default(|w| w.to_string());
            let shared = if s.appends > 1 { format!("  ({} appends)", s.appends) } else { String::new() };
            writeln!(f, "  {:<20} {when} {:<8} {:>12} rows{shared}{current}", s.id, s.operation, s.total_records)?;
        }
        writeln!(f, "last-value {}", info.last_value_index.as_deref().unwrap_or("-"))?;
        if info.chunk.is_some() {
            writeln!(f, "partitions {}", info.partitions.len())?;
            for p in info.partitions.iter().take(TEXT_PARTITIONS) {
                writeln!(
                    f,
                    "  {:<14} {:>5} files {:>12} rows {:>10.1} MB",
                    p.label,
                    p.files,
                    p.rows,
                    megabytes(p.bytes)
                )?;
            }
            if info.partitions.len() > TEXT_PARTITIONS {
                writeln!(f, "  … {} older", info.partitions.len() - TEXT_PARTITIONS)?;
            }
        }
        Ok(())
    }
}
