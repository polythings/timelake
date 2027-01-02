//! Repairs a table that other engines refuse because its [times go back](crate::times).

use super::Host;
use crate::commit::{Attempts, Published, publish};
use crate::error::WriteResult;
use crate::layout::metadata_uri;
use crate::metadata::Metadata;
use crate::table::TableState;
use crate::times::put_next_in_order;

/// Writes a version of `table` that has the same rows and its times in order, if other engines refuse the newest one.
/// Returns the version that is there then, and whether this wrote it.
pub(super) async fn put_in_order<H: Host>(host: &H, mut table: TableState) -> WriteResult<(TableState, bool)> {
    let mut attempts = Attempts::new(host, &table);
    while table.others_refuse {
        let previous = metadata_uri(&table.location, table.version);
        let mut metadata = table.metadata.as_json().clone();
        put_next_in_order(&mut metadata, &previous, host.now_ms());
        let next = TableState::from_metadata(&table.location, table.version + 1, Metadata::from_json(metadata)?)?;
        if matches!(publish(host, &table, &next).await?, Published::Yes) {
            let mut next = next.with_rows_of(&table);
            next.write_pointers(host).await;
            return Ok((next, true));
        }
        table = attempts.lost(host, &table).await?;
    }
    Ok((table, false))
}
