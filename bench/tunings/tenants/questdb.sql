-- QuestDB's tuned tables of customers (D23): a daily materialized view per device, for each {table} of the layout.
CREATE MATERIALIZED VIEW {table}_1d AS (
    SELECT time, {key}, min(temperature) AS lo, max(temperature) AS hi, sum(flow) AS flow, count() AS samples
    FROM {table}
    SAMPLE BY 1d
) PARTITION BY MONTH;
