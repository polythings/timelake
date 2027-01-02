# A row for each value and a row for each reading in Cassandra

The question and the decision are in [decision 86](../../../../../spec/decisions/0086-cassandra-layouts.md).

**Method:** one `timebench` run for each workload and layout, on 8 of the 32 cores of a shared machine where other jobs ran, so
differences of a third mean little. Cassandra 5.0.9 with a heap of 4 GB, one node and one copy.

| File | Workload | Layout |
|---|---|---|
| `tsbs-iot-default.jsonl` | TSBS IoT, scale `small`, `window_minutes=60`, `late=20:6`, `twice=2` | a row for each value |
| `tsbs-iot-tuned.jsonl` | the same | a row for each reading |
| `iiot-default.jsonl` | industrial, scale `tiny`, `late=20:6` | a row for each value |
| `iiot-tuned.jsonl` | the same | a row for each reading |

The records have the form of every `timebench` run. Every query has `loaded_while_timed`: the client loaded
`pyarrow.vendored.version` while the first time of a query was taken. It's loaded before that since then.
The commits named in the files were of a working copy and aren't in the repository.

**To repeat it,** on Linux, in `bench`: `infra/jvm.sh`, `CASSANDRA_HEAP=4G infra/servers.sh up cassandra cassandra-defaults`, and for both tunings

    uv run timebench run tsbs-iot --scale small --systems reference,cassandra --tuning default --param window_minutes=60 \
      --param late=20:6 --param twice=2 --checkpoints maintained --runs 3
    uv run timebench run iiot --scale tiny --systems reference,cassandra --tuning default --param late=20:6 \
      --checkpoints maintained --runs 3
