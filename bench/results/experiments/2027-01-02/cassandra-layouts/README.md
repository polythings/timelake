# A row for each value and a row for each reading in Cassandra

The question and the decision are in [decision 86](../../../../../spec/decisions/0086-cassandra-layouts.md).

**Method:** one `timebench` run for each workload and layout, and 200 small reads, on a c8gd.2xlarge (8 cores, 16 GB) that did
nothing else. Cassandra 5.0.9 with a heap of 4 GB, one node and one copy.

| File | Workload | Layout |
|---|---|---|
| `tsbs-iot-default.jsonl` | TSBS IoT, scale `small`, `late=20:6`, `twice=2` | a row for each value |
| `tsbs-iot-tuned.jsonl` | the same | a row for each reading |
| `iiot-default.jsonl` | industrial, scale `tiny`, `late=20:6` | a row for each value |
| `iiot-tuned.jsonl` | the same | a row for each reading |
| `reads-default.jsonl`, `reads-tuned.jsonl` | small reads of the industrial data | both |

The records have the form of every `timebench` run. The commits named in the files were of a working copy and aren't in
the repository.

**To repeat it,** on Linux, in `bench`: `infra/jvm.sh`, `CASSANDRA_HEAP=4G infra/servers.sh up cassandra cassandra-defaults`, and for both tunings

    uv run timebench run tsbs-iot --scale small --systems reference,cassandra --tuning default \
      --param late=20:6 --param twice=2 --checkpoints maintained --runs 2
    uv run timebench run iiot --scale tiny --systems reference,cassandra --tuning default --param late=20:6 \
      --checkpoints maintained --runs 2
    uv run timebench reads iiot --scale tiny --systems reference,cassandra --tuning default --param late=20:6 \
      --reads 200 --fresh 10 --mix latest=30,alarms=5,latest-all=5,hour=30,range=10,day=10,days=10
