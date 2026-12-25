//! What the rules do without new rows: write the events that the last process left, and look for
//! missing data from time to time.

use std::sync::Arc;

use timelake::Table;

use crate::commit::on_blocking_thread;
use crate::destination::AppendError;
use crate::prepare::Steps;
use crate::rules::Rules;
use crate::stats::Counters;

/// What the rules do beside the commits, for as long as the pipeline runs.
pub(crate) async fn work_without_rows(steps: Arc<Steps>, counters: Arc<Counters>) {
    publish_left(&steps, &counters).await;
    sweep_regularly(&steps, &counters).await;
}

/// Writes the events that a process left when it ended before it got to that. Failures are tried again,
/// but not a state that can't be read: the next batch stops the pipeline with the reason.
async fn publish_left(steps: &Steps, counters: &Counters) {
    let mut retry = counters.retry("write the events that were left");
    while let Some(rules) = steps.current().rules.clone() {
        match on_blocking_thread(async move { rules.publish_left().await }).await {
            Some(Err(AppendError::Retry(e))) => retry.after(e).await,
            None => retry.after("it panicked".to_string()).await,
            Some(Ok(()) | Err(AppendError::Never(_))) => return,
        }
    }
}

/// Looks for missing data as often as the rules say; returns at once if none does. A series counts
/// as heard of when this begins, so that what came in while no pipeline ran has time to arrive.
/// Failures are tried again and never stop the pipeline.
async fn sweep_regularly(steps: &Steps, counters: &Counters) {
    let opened = chrono::Utc::now().timestamp_micros();
    while let Some(every) = steps.current().rules.as_ref().and_then(|rules| rules.sweeps_every()) {
        tokio::time::sleep(every).await;
        let mut retry = counters.retry("look for missing data");
        while let Err(e) = sweep(steps, opened).await {
            // One that would come again doesn't end anything either: once it is repaired, this goes on.
            match e {
                AppendError::Retry(e) => retry.after(e).await,
                AppendError::Never(why) => retry.after(why).await,
            }
        }
    }
}

/// Looks for missing data once. A series counts as heard of at `from` (µs) at the latest.
pub(crate) async fn sweep(steps: &Steps, from: i64) -> Result<(), AppendError> {
    let Some(rules) = steps.current().rules.clone() else { return Ok(()) };
    let Some(table) = with(rules, from).await? else { return Ok(()) };
    // The pipeline follows a new schema with the next batch, and there may be none for long: that is what this looks for.
    let Some(rules) = steps.rules_on(&table).await? else { return Ok(()) };
    // If the schema changed once more, the next sweep sees to it.
    with(rules, from).await.map(drop)
}

/// The table if `rules` can't be used, since it has another schema by now.
async fn with(rules: Arc<Rules>, from: i64) -> Result<Option<Table>, AppendError> {
    let swept = on_blocking_thread(async move { rules.sweep(from).await }).await;
    swept.unwrap_or_else(|| Err(timelake::Error::Invalid("looking for missing data panicked".into()).into()))
}
