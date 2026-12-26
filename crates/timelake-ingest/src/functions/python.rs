//! A Python process that runs the functions of a program. It is a process of its own, so one that hangs, ends, or takes
//! all memory is started again, and nothing else notices.

use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use serde::Deserialize;
use timelake::arrow::array::RecordBatch;
use timelake::arrow::compute::cast;
use timelake::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use timelake::arrow::error::ArrowError;
use timelake::arrow::ipc::reader::StreamReader;
use timelake::arrow::ipc::writer::StreamWriter;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

use super::shape::Told;

/// What the process runs. It is in the binary, so both sides always speak the same protocol.
const WORKER: &str = include_str!("../../python/timelake_functions.py");
const PROTOCOL: u32 = 1;

/// How long a program may take to say what it has.
const STARTS_WITHIN: Duration = Duration::from_mins(1);

/// The most that a message's head may have, and each of its batches: more is no answer of the program's.
const MOST_BYTES: usize = 4 << 30;

/// The columns of an event, as a program answers.
pub(super) static ANSWERS: LazyLock<SchemaRef> = LazyLock::new(|| {
    let columns = [
        ("group", DataType::Int32),
        ("clock", DataType::Int64),
        ("state", DataType::Utf8),
        ("time", DataType::Int64),
        ("raised_at", DataType::Int64),
        ("since", DataType::Int64),
        ("until", DataType::Int64),
        ("rows", DataType::Int64),
        ("value", DataType::Float64),
        ("severity", DataType::Utf8),
        ("message", DataType::Utf8),
        ("target", DataType::Utf8),
        ("params", DataType::Utf8),
        ("expires", DataType::Int64),
    ];
    Arc::new(Schema::new(columns.map(|(name, kind)| Field::new(name, kind, true)).to_vec()))
});

/// What a function made of a call.
#[derive(Debug)]
pub(super) struct Answer {
    pub state: RecordBatch,
    pub rows: RecordBatch,
    pub events: RecordBatch,
    /// The time that the program took.
    pub seconds: f64,
}

/// The first message of a program.
#[derive(Debug, Deserialize)]
struct Hello {
    protocol: u32,
    functions: Vec<Told>,
}

/// The head of an answer.
#[derive(Debug, Deserialize)]
struct Head {
    call: u64,
    /// The place of each group that the function failed on, and why.
    failed: Vec<(usize, String)>,
    seconds: f64,
}

#[derive(Deserialize)]
struct Sizes {
    batches: Vec<usize>,
}

/// A running program. It ends when this is dropped.
#[derive(Debug)]
pub(super) struct Program {
    /// Kept, since dropping it ends the process.
    _process: Child,
    input: ChildStdin,
    output: ChildStdout,
    calls: u64,
}

impl Program {
    /// Starts `program` with `python`. Returns its functions, too.
    pub(super) async fn start(python: &Path, program: &Path) -> Result<(Self, Vec<Told>), String> {
        if !program.is_file() {
            return Err(format!("there is no file {}", program.display()));
        }
        let mut process = Command::new(python)
            .arg("-c")
            .arg(WORKER)
            .arg(program)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| format!("{} can't be started: {e}", python.display()))?;
        let pipes = (process.stdin.take(), process.stdout.take(), process.stderr.take());
        let (Some(input), Some(output), Some(errors)) = pipes else {
            return Err("the program has no input and output".into());
        };
        let name = program.display().to_string();
        // What it prints, and what Python says when it ends.
        tokio::spawn(async move {
            let mut lines = BufReader::new(errors).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                tracing::info!(program = %name, "{line}");
            }
        });
        let mut started = Self { _process: process, input, output, calls: 0 };
        let (hello, _) = tokio::time::timeout(STARTS_WITHIN, started.receive::<Hello>())
            .await
            .map_err(|_| format!("the program hasn't said within {STARTS_WITHIN:?} what it has"))?
            .map_err(|why| format!("the program can't be loaded, and the log says why: {why}"))?;
        if hello.protocol != PROTOCOL {
            return Err(format!("the program speaks version {} of the protocol, not {PROTOCOL}", hello.protocol));
        }
        Ok((started, hello.functions))
    }

    /// Calls `function` for the `groups` with their `rows`. After an error, the process can't be used any more.
    pub(super) async fn call(
        &mut self,
        function: &str,
        [groups, rows]: [&RecordBatch; 2],
        answers: &[SchemaRef; 3],
        limit: Duration,
    ) -> Result<Answer, String> {
        self.calls += 1;
        let calls = self.calls;
        let call = async {
            self.send(function, [groups, rows]).await.map_err(|e| format!("the program has ended: {e}"))?;
            self.receive::<Head>().await.map_err(|e| format!("the program has ended: {e}"))
        };
        let (Head { call, failed, seconds }, batches) =
            tokio::time::timeout(limit, call).await.map_err(|_| format!("no answer within {limit:?}"))??;
        if call != calls {
            return Err(format!("an answer to call {call} and not to {calls}"));
        }
        if let Some((_, why)) = failed.first() {
            return Err(format!("it failed for {} of {} series or groups: {why}", failed.len(), groups.num_rows()));
        }
        let mut batches = batches.into_iter().zip(answers).map(|(batch, schema)| as_told(&batch, schema));
        let mut next = || batches.next().unwrap_or_else(|| Err("a part of the answer is missing".into()));
        Ok(Answer { state: next()?, rows: next()?, events: next()?, seconds })
    }

    async fn send(&mut self, function: &str, batches: [&RecordBatch; 2]) -> std::io::Result<()> {
        let encoded = batches.map(encode).into_iter().collect::<Result<Vec<_>, _>>().map_err(std::io::Error::other)?;
        let sizes: Vec<_> = encoded.iter().map(Vec::len).collect();
        let head = serde_json::json!({ "function": function, "call": self.calls, "batches": sizes }).to_string();
        self.input.write_all(&(head.len() as u64).to_le_bytes()).await?;
        self.input.write_all(head.as_bytes()).await?;
        for batch in &encoded {
            self.input.write_all(batch).await?;
        }
        self.input.flush().await
    }

    async fn receive<T: for<'de> Deserialize<'de>>(&mut self) -> Result<(T, Vec<RecordBatch>), String> {
        let head = self.output.read_u64_le().await.map_err(|e| e.to_string())?;
        let head = self.read(usize::try_from(head).unwrap_or(usize::MAX)).await?;
        let Sizes { batches } = serde_json::from_slice(&head).map_err(|e| e.to_string())?;
        let value = serde_json::from_slice(&head).map_err(|e| e.to_string())?;
        let mut read = vec![];
        for size in batches {
            read.push(decode(&self.read(size).await?).map_err(|e| e.to_string())?);
        }
        Ok((value, read))
    }

    async fn read(&mut self, size: usize) -> Result<Vec<u8>, String> {
        if size > MOST_BYTES {
            return Err(format!("a message of {size} bytes"));
        }
        let mut bytes = vec![0; size];
        self.output.read_exact(&mut bytes).await.map_err(|e| e.to_string())?;
        Ok(bytes)
    }
}

/// `batch` with the types of `schema`: those that Arrow gives a list of values in Python can be others.
fn as_told(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch, String> {
    let columns = schema.fields().iter().map(|field| {
        let column = batch.column_by_name(field.name()).ok_or_else(|| format!("no column {:?}", field.name()))?;
        cast(column, field.data_type()).map_err(|e| e.to_string())
    });
    RecordBatch::try_new(schema.clone(), columns.collect::<Result<_, _>>()?).map_err(|e| e.to_string())
}

fn encode(batch: &RecordBatch) -> Result<Vec<u8>, ArrowError> {
    let mut bytes = vec![];
    let mut stream = StreamWriter::try_new(&mut bytes, batch.schema_ref())?;
    stream.write(batch)?;
    stream.finish()?;
    drop(stream);
    Ok(bytes)
}

fn decode(bytes: &[u8]) -> Result<RecordBatch, ArrowError> {
    let mut stream = StreamReader::try_new(bytes, None)?;
    let schema = stream.schema();
    stream.next().unwrap_or_else(|| Ok(RecordBatch::new_empty(schema)))
}
