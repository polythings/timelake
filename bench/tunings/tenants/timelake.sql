-- Timelake's tuned tables of customers (D23): a daily rollup per device, for each {table} of the layout. A rollup groups by
-- columns of the series key ({key}), so only the layout with the customer in the key can have it here.
CREATE MATERIALIZED ROLLUP {table}_1d AS
SELECT {key}, time_bucket(INTERVAL '1 day', time) AS bucket,
       min(temperature) AS lo, max(temperature) AS hi, sum(flow) AS flow, count(*) AS samples
FROM {table}
GROUP BY {key}, bucket;
