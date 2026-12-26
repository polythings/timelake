-- ClickHouse's tuned tables of customers (D23): a daily aggregate per device, for each {table} of the layout: an
-- AggregatingMergeTree target filled by a materialized view on every insert.
CREATE TABLE {database}.{table}_1d (
    customer LowCardinality(String), device LowCardinality(String), bucket DateTime64(6, 'UTC'),
    lo AggregateFunction(min, Nullable(Float64)), hi AggregateFunction(max, Nullable(Float64)),
    flow AggregateFunction(sum, Nullable(Float64)), samples AggregateFunction(count)
) ENGINE = AggregatingMergeTree PARTITION BY toYYYYMM(bucket) ORDER BY ({key}, bucket);

CREATE MATERIALIZED VIEW {database}.{table}_1d_mv TO {database}.{table}_1d AS
SELECT customer, device, toStartOfDay(time) AS bucket,
       minState(temperature) AS lo, maxState(temperature) AS hi, sumState(flow) AS flow, countState() AS samples
FROM {database}.{table}
GROUP BY customer, device, bucket;
