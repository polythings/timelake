//! Handing the messages of a broker to the pipeline: several at a time, since a batch has a cost of
//! its own, and settled in the order they came.

use bytes::Bytes;
use chrono::Utc;
use futures::future::BoxFuture;
use futures::stream::FuturesOrdered;
use futures::{FutureExt, StreamExt, future};

use crate::config::Ack;
use crate::error::{PushError, WaitError};
use crate::memory::Budget;
use crate::payload::{Batch, Message, Payload};
use crate::pipeline::Input;

/// The most messages of a batch. A batch isn't kept back until it has that many: it is pushed when no
/// more messages are there.
const MOST_MESSAGES: usize = 1_000;
/// About how much text they have together.
const MOST_BYTES: usize = 1 << 20;
/// How much of a message that is too large goes to the dead letters.
const KEPT_OF_TOO_LARGE: usize = 64 << 10;

/// What acknowledges the messages of a batch, once that is settled.
type Settled<A> = BoxFuture<'static, (Vec<A>, Result<(), WaitError>)>;

/// The messages between a broker and a pipeline. `A` is what acknowledges one.
pub(crate) struct Relay<A> {
    pub input: Input,
    ack: Ack,
    /// What goes into the next batch.
    messages: Vec<Message>,
    bytes: usize,
    acks: Vec<A>,
    /// Batches that aren't settled yet, in the order they were pushed.
    pushed: FuturesOrdered<Settled<A>>,
    waiting: usize,
}

impl<A: Send + 'static> Relay<A> {
    pub(crate) fn new(input: Input, ack: Ack) -> Self {
        Self { input, ack, messages: vec![], bytes: 0, acks: vec![], pushed: FuturesOrdered::new(), waiting: 0 }
    }

    /// Takes a message, or `None` for one without records, which is only acknowledged in its turn. A
    /// message that is larger than a batch may be becomes a dead letter with its start, or the broker
    /// would send it for ever. Errs if the pipeline ended.
    pub(crate) async fn take(&mut self, message: Option<Message>, ack: A) -> Result<(), PushError> {
        let limit = self.input.max_batch_bytes();
        let message = message.map(|message| if message.size() > limit { too_large(message, limit) } else { message });
        let bytes = message.as_ref().map_or(0, |m| m.size() + size_of::<Message>());
        if self.acks.len() >= MOST_MESSAGES || (self.bytes > 0 && self.bytes + bytes > limit.min(MOST_BYTES)) {
            self.push().await?;
        }
        self.messages.extend(message);
        self.bytes += bytes;
        self.acks.push(ack);
        Ok(())
    }

    /// Takes a message which must be stored before it, or any later one, is acknowledged, also with `ack: received`.
    #[cfg(feature = "kafka")]
    pub(crate) async fn take_until_stored(&mut self, message: Message, ack: A) -> Result<(), PushError> {
        if self.has_more() {
            self.push().await?;
        }
        self.take(Some(message), ack).await?;
        self.push_with(Ack::Committed).await
    }

    /// Whether messages were taken that aren't pushed yet.
    pub(crate) fn has_more(&self) -> bool {
        !self.acks.is_empty()
    }

    /// Hands what was taken to the pipeline. Waits while that is full, and nothing is read from the
    /// broker meanwhile.
    pub(crate) async fn push(&mut self) -> Result<(), PushError> {
        self.push_with(self.ack).await
    }

    async fn push_with(&mut self, ack: Ack) -> Result<(), PushError> {
        let (acks, messages) = (std::mem::take(&mut self.acks), std::mem::take(&mut self.messages));
        self.bytes = 0;
        self.waiting += acks.len();
        let count = messages.len();
        let stored = if messages.is_empty() { None } else { Some(store(self.input.clone(), messages).await?) };
        self.pushed.push_back(match (stored, ack) {
            (Some(stored), Ack::Committed) => stored.map(|stored| (acks, stored)).boxed(),
            (Some(stored), Ack::Received) => {
                // The broker won't send them again, so this goes on after a connection that ends.
                let input = self.input.clone();
                tokio::spawn(async move {
                    if stored.await.is_err() {
                        input.acknowledged_for_nothing(count);
                    }
                });
                future::ready((acks, Ok(()))).boxed()
            }
            (None, _) => future::ready((acks, Ok(()))).boxed(),
        });
        Ok(())
    }

    /// What acknowledges the messages of the next batch that is settled, in the order they came. An
    /// error if the pipeline ended before. `None` if nothing waits.
    pub(crate) async fn settled(&mut self) -> Option<Result<Vec<A>, WaitError>> {
        let (acks, settled) = self.pushed.next().await?;
        self.waiting -= acks.len();
        Some(settled.map(|()| acks))
    }

    /// How many messages aren't settled.
    pub(crate) fn waiting(&self) -> usize {
        self.waiting + self.acks.len()
    }

    /// Forgets all messages: they won't be acknowledged. What the pipeline has of them is committed.
    pub(crate) fn forget(&mut self) {
        *self = Self::new(self.input.clone(), self.ack);
    }
}

/// Hands `messages` to the pipeline, and returns what ends once they are in the table. If the table was changed and they
/// don't fit it any more, they are handed over again, to be read by the new schema. They still count as inserted when
/// they were the first time, so that a later message that is in the table by then isn't replaced by an earlier one.
async fn store(
    input: Input,
    mut messages: Vec<Message>,
) -> Result<impl Future<Output = Result<(), WaitError>> + Send + use<>, PushError> {
    let now = Utc::now().timestamp_micros();
    let mut receipt = input.push_when_ready(messages.iter().cloned().collect::<Batch>()).await?;
    Ok(async move {
        loop {
            match receipt.committed().await {
                Err(WaitError::SchemaChanged) => {}
                done => return done.map(drop),
            }
            for message in &mut messages {
                message.inserted.get_or_insert(now);
            }
            let again = input.push_when_ready(messages.iter().cloned().collect::<Batch>()).await;
            receipt = again.map_err(|_| WaitError::Stopped)?;
            // Whoever waits for a commit asked for one before, and a broker may send nothing until then.
            input.commit_soon();
        }
    })
}

/// `message` with only its start, to be a dead letter in a batch of at most `limit` bytes.
fn too_large(message: Message, limit: usize) -> Message {
    let (bytes, text) = (message.size(), message.payload.whole(&mut Budget::new(limit)));
    let start = Bytes::copy_from_slice(&text[..text.len().min(KEPT_OF_TOO_LARGE).min(limit / 2)]);
    let why = format!("the message takes {bytes} bytes, and a batch has at most {limit}; this is its start");
    Message { payload: Payload::Raw(start), unusable: Some(why), ..message }
}
