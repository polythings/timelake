# timelake-ingest

Ingestion for [Timelake](https://timelake.dev) as a Rust library: a pipeline takes JSON, newline-delimited JSON or
Arrow batches, fits them to a table's schema, buffers them, and commits them every few seconds or megabytes. Records
that can't be read or don't fit go to a dead-letter table with the reason.

```rust
use std::time::Duration;
use timelake_ingest::{Batch, Config, Payload, Pipeline};

let pipeline = Pipeline::open(Config::read("pipeline.yaml")?).await?;
let receipt = pipeline.push(Batch::new(Payload::Ndjson(lines)).with_id("gateway-3-000042"))?;
receipt.committed().await?; // the rows are in the table
pipeline.close(Duration::from_secs(30)).await?;
```

Other processes can commit to the same table, unless they use Timelake 0.7.0 or older
([#256](https://github.com/polythings/timelake/issues/256)).

As a service of its own, with a health check and metrics, which takes batches by HTTP, or reads an Amazon Kinesis data
stream or, with the features `mqtt` and `kafka`, the topics of an MQTT broker or a Kafka cluster:

```bash
cargo install --git https://github.com/polythings/timelake timelake-ingest
timelake-ingest pipeline.yaml
```

- Docs: [timelake.dev/docs/ingestion](https://timelake.dev/docs/ingestion)
- Design: [spec 36](https://timelake.dev/spec/0036-ingest-and-rules)
- Source: [github.com/polythings/timelake](https://github.com/polythings/timelake)

Licensed under the Apache License 2.0.
