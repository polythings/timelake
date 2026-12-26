//! What the rules do without new rows: write the events that the last process left, look for missing data from
//! time to time, and end waits when their time is over.

use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use timelake::Table;

use crate::commit::on_blocking_thread;
use crate::destination::AppendError;
use crate::prepare::Steps;
use crate::rules::Rules;
use crate::stats::Counters;

/// What the rules do beside the commits, for as long as the pipeline runs.
pub(crate) async fn work_without_rows(steps: Arc<Steps>, counters: Arc<Counters>) {
    publish_left(&steps, &counters).await;
    futures::join!(sweep_regularly(&steps, &counters), keep_time(&steps, &counters));
}

/// How often it is compared with the clock whether it is time for something.
const TICK: Duration = Duration::from_secs(1);
/// How often to look at parts of the source that other processes have worked on. One that ended can have left a
/// deadline there.
const LOOK_AROUND: Duration = Duration::from_mins(1);

/// Lets the rules do what it is time for. Failures are tried again and never stop the pipeline.
async fn keep_time(steps: &Steps, counters: &Counters) {
    let mut around = Instant::now() + LOOK_AROUND;
    let mut known = steps.current().rules.clone();
    while let Some(rules) = steps.current().rules.clone().filter(|rules| rules.look_at_rows()) {
        tokio::time::sleep(TICK).await;
        // Another schema makes other rules, which haven't read any state.
        let is_new = !known.as_ref().is_some_and(|known| Arc::ptr_eq(known, &rules));
        let looks_around = around <= Instant::now();
        let mut retry = counters.retry("do what it is time for by the rules");
        loop {
            let rules = rules.clone();
            let work = async move {
                if is_new {
                    rules.publish_left().await?;
                }
                if looks_around {
                    rules.look_around(true).await?;
                }
                rules.on_time(chrono::Utc::now().timestamp_micros()).await
            };
            match on_blocking_thread(work).await {
                Some(Ok(())) => break,
                Some(Err(AppendError::Retry(e))) => retry.after(e).await,
                Some(Err(AppendError::Never(why))) => retry.after(why).await,
                None => retry.after("it panicked").await,
            }
        }
        if looks_around {
            around = Instant::now() + LOOK_AROUND;
        }
        known = Some(rules);
    }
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

/// Does everything once that the rules do without new rows, in all parts of the source.
pub(crate) async fn sweep_all(steps: &Steps) -> Result<(), AppendError> {
    let Some(rules) = steps.current().rules.clone() else { return Ok(()) };
    if rules.look_at_rows() {
        let looked = on_blocking_thread(async move { rules.look_around(false).await }).await;
        looked.unwrap_or_else(|| Err(timelake::Error::Invalid("looking at the clock panicked".into()).into()))?;
    }
    sweep(steps, i64::MIN).await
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
