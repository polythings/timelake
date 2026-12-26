-- TimescaleDB's tuned tables of customers (D23): a daily continuous aggregate per device, for each {table} of the layout.
CREATE MATERIALIZED VIEW {table}_1d WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT {key}, time_bucket(INTERVAL '1 day', time) AS bucket,
       min(temperature) AS lo, max(temperature) AS hi, sum(flow) AS flow, count(*) AS samples
FROM {table}
GROUP BY {key}, bucket
WITH NO DATA;

SELECT add_continuous_aggregate_policy('{table}_1d', start_offset => NULL, end_offset => INTERVAL '1 hour',
                                       schedule_interval => INTERVAL '1 minute');
