# Experiments of 2027-01-02

- [Charts of many series over a day from a 1-minute rollup](charts/README.md) ([decision 81](../../../../spec/decisions/0081-rows-of-series-first.md))
- [What it costs to forget keys and constants that aren't true](true-keys/README.md) ([decision 83](../../../../spec/decisions/0083-only-true-keys.md))
- [IoTDB's table model and its tree model with the same rows](iotdb-models/README.md) ([decision 85](../../../../spec/decisions/0085-iotdb-table-model.md))
- [A row for each value and a row for each reading in Cassandra](cassandra-layouts/README.md) ([decision 86](../../../../spec/decisions/0086-cassandra-layouts.md))
- [A wide rollup that waited longest, in a run with a limit of time](rollup-order/README.md) (#808, [decision 89](../../../../spec/decisions/0089-narrower-rollups-first.md))
- [Whether anything has arrived lately](recent/README.md) ([decision 87](../../../../spec/decisions/0087-what-needs-no-older-rows.md))
- [Raw rows of many series over some hours](series/README.md) ([decision 88](../../../../spec/decisions/0088-large-files-merged-in-parts.md))
- [What it costs to take the filter from joins that could wait for ever](join-waits/README.md) ([decision 90](../../../../spec/decisions/0090-joins-without-a-wait.md))
- [What it costs to sort a join by both sides](join-order/README.md) ([decision 91](../../../../spec/decisions/0091-one-order-after-a-join.md))
- [Buckets from narrower buckets and rows](mixed-buckets/README.md) ([decision 93](../../../../spec/decisions/0093-no-mixed-buckets.md))
- [Apache IoTDB and Apache Cassandra beside Timelake](iot-databases/README.md)
- [When late rows go into the file of their day](late-files/README.md) (#66, [decision 97](../../../../spec/decisions/0097-late-files-wait.md))
