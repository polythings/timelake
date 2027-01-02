-- Industrial IoT queries (spec 45): what an operator, an engineer or a report asks of a plant historian.
--
-- Tables: `readings` (time, tag, value, quality), one row per sample, and `tags`, the asset model (tag, machine,
-- line, area, site, signal, kind, unit, rate_s, lo_limit, hi_limit, gateway). Names exist at every scale: machines
-- M00000-M00099, lines L0000-L0009, area A000.
--
-- Rules, so every system runs the same logic:
--   * Times are relative to the data's present: @AGO(15 minutes) is 15 minutes before it. Placeholders are filled
--     per engine: @B1H(x) and @B1D(x) buckets, @EPOCH(x) epoch seconds, @TS('...') a timestamp literal.
--   * Durations between samples use lead/lag over epoch seconds. Some engines return 0 instead of NULL past a
--     partition's edge, so the edge rows are dropped by comparing times (next_t >= t, prev_t > 0), not with IS NULL.
--   * Rows that arrive twice are not removed in the SQL: deduplicating them is the system's job. Answers are checked
--     against the reference system (systems/reference.py).
--   * A reader-specific version of a query is `-- name: <query> [<reader>]`, used only where its SQL lacks a construct.
--   * `-- name: <query> [timelake tuned]` is the version a tuned Timelake run reads (D23): its own functions
--     (time_weighted_mean, integral, counter_diff, gap_count) and filters the rollup router can follow, as the docs
--     write them. Answers are checked like every other.

-- name: latest-area
-- Dashboard: the latest value and quality of every tag in an area (1,000 tags).
SELECT r.tag, r.time, r.value, r.quality
FROM readings r
JOIN (
    SELECT r2.tag AS tag, max(r2.time) AS last
    FROM readings r2 JOIN tags t ON r2.tag = t.tag
    WHERE t.area = 'A000' AND r2.time >= @AGO(2 hours)
    GROUP BY r2.tag
) m ON r.tag = m.tag AND r.time = m.last
WHERE r.time >= @AGO(2 hours);

-- name: recent-machines
-- Dashboard: the last 15 minutes of two machines' tags, raw.
SELECT tag, time, value
FROM readings
WHERE (tag LIKE 'M00001.%' OR tag LIKE 'M00002.%') AND time >= @AGO(15 minutes)
ORDER BY tag, time;

-- name: trend-30d
-- Trend chart: one 1-second tag over 30 days, as hourly min, max and mean (720 points).
SELECT @B1H(time) AS hour, min(value) AS lo, max(value) AS hi, avg(value) AS mean, count(*) AS samples
FROM readings
WHERE tag = 'M00007.pressure' AND time >= @AGO(30 days)
GROUP BY @B1H(time)
ORDER BY hour;

-- name: alarm-window
-- Investigation: every tag of five machines, raw, 10 minutes either side of an alarm two hours ago.
SELECT r.tag, r.time, r.value, r.quality
FROM readings r JOIN tags t ON r.tag = t.tag
WHERE t.machine >= 'M00010' AND t.machine <= 'M00014'
  AND r.time >= @AGO(130 minutes) AND r.time < @AGO(110 minutes);

-- name: shift-report
-- Report: per machine of a line and analog signal, the hourly mean and peak over the last 8 hours (one shift).
SELECT t.machine, t.signal, @B1H(r.time) AS hour, avg(r.value) AS mean, max(r.value) AS peak
FROM readings r JOIN tags t ON r.tag = t.tag
WHERE t.line = 'L0003' AND t.kind = 'analog' AND r.time >= @AGO(8 hours)
GROUP BY t.machine, t.signal, @B1H(r.time);

-- name: daily-stats
-- Report: per tag of a line and day, the sample count and mean over 30 days.
SELECT r.tag, @B1D(r.time) AS day, count(*) AS samples, avg(r.value) AS mean
FROM readings r JOIN tags t ON r.tag = t.tag
WHERE t.line = 'L0002' AND r.time >= @AGO(30 days)
GROUP BY r.tag, @B1D(r.time);

-- name: time-above-limit
-- Process: per pressure tag in the area, seconds above its alarm limit in the last 24 hours.
SELECT tag, sum(CASE WHEN value > hi THEN next_t - t ELSE 0 END) AS seconds_above
FROM (
    SELECT r.tag AS tag, r.value AS value, t.hi_limit AS hi, @EPOCH(r.time) AS t,
           lead(@EPOCH(r.time)) OVER (PARTITION BY r.tag ORDER BY r.time) AS next_t
    FROM readings r JOIN tags t ON r.tag = t.tag
    WHERE t.area = 'A000' AND t.signal = 'pressure' AND r.time >= @AGO(24 hours)
) AS s
WHERE next_t >= t
GROUP BY tag;

-- name: time-weighted-avg
-- Process: per temperature tag of a line, the time-weighted mean over the last 24 hours (samples weighted by how
-- long they held).
SELECT tag, sum(value * (next_t - t)) / sum(next_t - t) AS twa
FROM (
    SELECT r.tag AS tag, r.value AS value, @EPOCH(r.time) AS t,
           lead(@EPOCH(r.time)) OVER (PARTITION BY r.tag ORDER BY r.time) AS next_t
    FROM readings r JOIN tags t ON r.tag = t.tag
    WHERE t.line = 'L0004' AND t.signal = 'temperature' AND r.time >= @AGO(24 hours)
) AS s
WHERE next_t >= t
GROUP BY tag;

-- name: uptime
-- OEE: per machine of a line, the share of the last 7 days it was running (an on-change state tag).
SELECT machine, sum(CASE WHEN value = 1 THEN next_t - t ELSE 0 END) / sum(next_t - t) AS running_share
FROM (
    SELECT t.machine AS machine, r.value AS value, @EPOCH(r.time) AS t,
           lead(@EPOCH(r.time)) OVER (PARTITION BY r.tag ORDER BY r.time) AS next_t
    FROM readings r JOIN tags t ON r.tag = t.tag
    WHERE t.line = 'L0000' AND t.signal = 'state' AND r.time >= @AGO(7 days)
) AS s
WHERE next_t >= t
GROUP BY machine;

-- name: energy
-- Energy: per machine in the area, kWh used in the last 24 hours, from cumulative counters that may reset.
SELECT machine, sum(CASE WHEN value >= prev THEN value - prev ELSE value END) AS kwh
FROM (
    SELECT t.machine AS machine, r.value AS value, @EPOCH(r.time) AS t,
           lag(r.value) OVER (PARTITION BY r.tag ORDER BY r.time) AS prev,
           lag(@EPOCH(r.time)) OVER (PARTITION BY r.tag ORDER BY r.time) AS prev_t
    FROM readings r JOIN tags t ON r.tag = t.tag
    WHERE t.area = 'A000' AND t.signal = 'energy' AND r.time >= @AGO(24 hours)
) AS s
WHERE prev_t > 0
GROUP BY machine;

-- name: gaps
-- Data quality: per 1-second pressure tag, gaps over 5 minutes in the last 24 hours (sensor or gateway down).
SELECT tag, count(*) AS gaps, sum(next_t - t) AS gap_seconds
FROM (
    SELECT tag, @EPOCH(time) AS t, lead(@EPOCH(time)) OVER (PARTITION BY tag ORDER BY time) AS next_t
    FROM readings
    WHERE tag LIKE '%.pressure' AND time >= @AGO(24 hours)
) AS s
WHERE next_t - t > 300
GROUP BY tag;

-- name: latest-area [timelake tuned]
-- The last-value index answers the latest row per tag.
SELECT l.tag, l.time, l.value, l.quality
FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY tag ORDER BY time DESC) AS rn FROM readings) l
JOIN tags t ON l.tag = t.tag
WHERE l.rn = 1 AND t.area = 'A000' AND l.time >= @AGO(2 hours);

-- name: shift-report [timelake tuned]
-- Per tag, so the hourly rollup answers it, then the asset model's names.
SELECT t.machine, t.signal, h.hour, h.mean, h.peak
FROM (
    SELECT tag, @B1H(time) AS hour, avg(value) AS mean, max(value) AS peak
    FROM readings
    WHERE time >= @AGO(8 hours) AND tag IN (SELECT tag FROM tags WHERE line = 'L0003' AND kind = 'analog')
    GROUP BY tag, @B1H(time)
) h JOIN tags t ON h.tag = t.tag;

-- name: daily-stats [timelake tuned]
-- Per tag of the line, filtered by the asset model, so the hourly rollup answers it.
SELECT tag, @B1D(time) AS day, count(*) AS samples, avg(value) AS mean
FROM readings
WHERE time >= @AGO(30 days) AND tag IN (SELECT tag FROM tags WHERE line = 'L0002')
GROUP BY tag, @B1D(time);

-- name: time-above-limit [timelake tuned]
-- integral over the condition: seconds it held.
SELECT r.tag, integral(r.time, r.value > t.hi_limit) AS seconds_above
FROM readings r JOIN tags t ON r.tag = t.tag
WHERE t.area = 'A000' AND t.signal = 'pressure' AND r.time >= @AGO(24 hours)
GROUP BY r.tag;

-- name: time-weighted-avg [timelake tuned]
-- time_weighted_mean, which the rollup's stored state answers.
SELECT tag, time_weighted_mean(time, value) AS twa
FROM readings
WHERE time >= @AGO(24 hours) AND tag IN (SELECT tag FROM tags WHERE line = 'L0004' AND signal = 'temperature')
GROUP BY tag;

-- name: uptime [timelake tuned]
-- time_weighted_mean over the condition: the share of time it held.
SELECT t.machine, time_weighted_mean(r.time, r.value = 1) AS running_share
FROM readings r JOIN tags t ON r.tag = t.tag
WHERE t.line = 'L0000' AND t.signal = 'state' AND r.time >= @AGO(7 days)
GROUP BY t.machine;

-- name: energy [timelake tuned]
-- counter_diff per tag, from the rollup's stored state.
SELECT t.machine, sum(c.kwh) AS kwh
FROM (
    SELECT tag, counter_diff(time, value) AS kwh
    FROM readings
    WHERE time >= @AGO(24 hours) AND tag IN (SELECT tag FROM tags WHERE area = 'A000' AND signal = 'energy')
    GROUP BY tag
) c JOIN tags t ON c.tag = t.tag
GROUP BY t.machine;

-- name: gaps [timelake tuned]
-- gap_count and gap_seconds, from the rollup's stored gaps.
SELECT tag, gap_count(time, INTERVAL '5 minutes') AS gaps, gap_seconds(time, INTERVAL '5 minutes') AS gap_seconds
FROM readings
WHERE tag LIKE '%.pressure' AND time >= @AGO(24 hours)
GROUP BY tag
HAVING gap_count(time, INTERVAL '5 minutes') > 0;

-- name: trend-30d [postgres tuned]
-- From the hourly continuous aggregate.
SELECT bucket AS hour, lo, hi, total / valued AS mean, samples
FROM readings_1h
WHERE tag = 'M00007.pressure' AND bucket >= @AGO(30 days)
ORDER BY hour;

-- name: shift-report [postgres tuned]
-- From the hourly continuous aggregate: one tag per machine and signal.
SELECT t.machine, t.signal, r.bucket AS hour, r.total / r.valued AS mean, r.hi AS peak
FROM readings_1h r JOIN tags t ON r.tag = t.tag
WHERE t.line = 'L0003' AND t.kind = 'analog' AND r.bucket >= @AGO(8 hours);

-- name: daily-stats [postgres tuned]
-- The hourly continuous aggregate's rows, merged by day.
SELECT r.tag, time_bucket(INTERVAL '1 day', r.bucket) AS day, sum(r.samples) AS samples, sum(r.total) / sum(r.valued) AS mean
FROM readings_1h r JOIN tags t ON r.tag = t.tag
WHERE t.line = 'L0002' AND r.bucket >= @AGO(30 days)
GROUP BY r.tag, time_bucket(INTERVAL '1 day', r.bucket);

-- name: latest-area [questdb tuned]
-- LATEST ON over the indexed symbol: QuestDB's latest row per series.
SELECT r.tag, r.time, r.value, r.quality
FROM (SELECT * FROM readings WHERE time >= @AGO(2 hours) LATEST ON time PARTITION BY tag) r
JOIN tags t ON r.tag = t.tag
WHERE t.area = 'A000';

-- name: trend-30d [questdb tuned]
-- From the hourly materialized view.
SELECT time AS hour, lo, hi, total / valued AS mean, samples
FROM readings_1h
WHERE tag = 'M00007.pressure' AND time >= @AGO(30 days)
ORDER BY hour;

-- name: shift-report [questdb tuned]
-- From the hourly materialized view: one tag per machine and signal.
SELECT t.machine, t.signal, r.time AS hour, r.total / r.valued AS mean, r.hi AS peak
FROM readings_1h r JOIN tags t ON r.tag = t.tag
WHERE t.line = 'L0003' AND t.kind = 'analog' AND r.time >= @AGO(8 hours);

-- name: daily-stats [questdb tuned]
-- The hourly materialized view's rows, merged by day.
SELECT r.tag, @B1D(r.time) AS day, sum(r.samples) AS samples, sum(r.total) / sum(r.valued) AS mean
FROM readings_1h r JOIN tags t ON r.tag = t.tag
WHERE t.line = 'L0002' AND r.time >= @AGO(30 days)
GROUP BY r.tag, @B1D(r.time);

-- name: latest-area [influxdb3 tuned]
-- From the last value cache: the newest row of each tag.
SELECT r.tag, r.time, r.value, r.quality
FROM last_cache('readings', 'readings_last') r JOIN tags t ON r.tag = t.tag
WHERE t.area = 'A000' AND r.time >= @AGO(2 hours);

-- name: time-above-limit [iotdb]
-- The branches of a CASE need one type.
SELECT tag, sum(CASE WHEN value > hi THEN next_t - t ELSE 0.0 END) AS seconds_above
FROM (
    SELECT r.tag AS tag, r.value AS value, t.hi_limit AS hi, @EPOCH(r.time) AS t,
           lead(@EPOCH(r.time)) OVER (PARTITION BY r.tag ORDER BY r.time) AS next_t
    FROM readings r JOIN tags t ON r.tag = t.tag
    WHERE t.area = 'A000' AND t.signal = 'pressure' AND r.time >= @AGO(24 hours)
) AS s
WHERE next_t >= t
GROUP BY tag;

-- name: uptime [iotdb]
-- The branches of a CASE need one type.
SELECT machine, sum(CASE WHEN value = 1 THEN next_t - t ELSE 0.0 END) / sum(next_t - t) AS running_share
FROM (
    SELECT t.machine AS machine, r.value AS value, @EPOCH(r.time) AS t,
           lead(@EPOCH(r.time)) OVER (PARTITION BY r.tag ORDER BY r.time) AS next_t
    FROM readings r JOIN tags t ON r.tag = t.tag
    WHERE t.line = 'L0000' AND t.signal = 'state' AND r.time >= @AGO(7 days)
) AS s
WHERE next_t >= t
GROUP BY machine;

-- name: latest-area [iotdb tuned]
-- The asset model is in the table as attributes, and the cache of last values can answer last_by.
SELECT tag, last(time) AS time, last_by(value, time) AS value, last_by(quality, time) AS quality
FROM readings
WHERE area = 'A000'
GROUP BY tag
HAVING last(time) >= @AGO(2 hours);

-- name: recent-machines [iotdb tuned]
-- The asset model is in the table as attributes.
SELECT tag, time, value
FROM readings
WHERE machine IN ('M00001', 'M00002') AND time >= @AGO(15 minutes)
ORDER BY tag, time;

-- name: alarm-window [iotdb tuned]
-- The asset model is in the table as attributes.
SELECT tag, time, value, quality
FROM readings
WHERE machine >= 'M00010' AND machine <= 'M00014' AND time >= @AGO(130 minutes) AND time < @AGO(110 minutes);

-- name: shift-report [iotdb tuned]
-- The asset model is in the table as attributes.
SELECT machine, signal, @B1H(time) AS hour, avg(value) AS mean, max(value) AS peak
FROM readings
WHERE line = 'L0003' AND kind = 'analog' AND time >= @AGO(8 hours)
GROUP BY machine, signal, @B1H(time);

-- name: daily-stats [iotdb tuned]
-- The asset model is in the table as attributes.
SELECT tag, @B1D(time) AS day, count(*) AS samples, avg(value) AS mean
FROM readings
WHERE line = 'L0002' AND time >= @AGO(30 days)
GROUP BY tag, @B1D(time);

-- name: time-above-limit [iotdb tuned]
-- The asset model is in the table as attributes, which are strings.
SELECT tag, sum(CASE WHEN value > hi THEN next_t - t ELSE 0.0 END) AS seconds_above
FROM (
    SELECT tag, value, CAST(hi_limit AS DOUBLE) AS hi, @EPOCH(time) AS t,
           lead(@EPOCH(time)) OVER (PARTITION BY tag ORDER BY time) AS next_t
    FROM readings
    WHERE area = 'A000' AND signal = 'pressure' AND time >= @AGO(24 hours)
) AS s
WHERE next_t >= t
GROUP BY tag;

-- name: time-weighted-avg [iotdb tuned]
-- The asset model is in the table as attributes.
SELECT tag, sum(value * (next_t - t)) / sum(next_t - t) AS twa
FROM (
    SELECT tag, value, @EPOCH(time) AS t, lead(@EPOCH(time)) OVER (PARTITION BY tag ORDER BY time) AS next_t
    FROM readings
    WHERE line = 'L0004' AND signal = 'temperature' AND time >= @AGO(24 hours)
) AS s
WHERE next_t >= t
GROUP BY tag;

-- name: uptime [iotdb tuned]
-- The asset model is in the table as attributes.
SELECT machine, sum(CASE WHEN value = 1 THEN next_t - t ELSE 0.0 END) / sum(next_t - t) AS running_share
FROM (
    SELECT machine, value, @EPOCH(time) AS t, lead(@EPOCH(time)) OVER (PARTITION BY tag ORDER BY time) AS next_t
    FROM readings
    WHERE line = 'L0000' AND signal = 'state' AND time >= @AGO(7 days)
) AS s
WHERE next_t >= t
GROUP BY machine;

-- name: energy [iotdb tuned]
-- The asset model is in the table as attributes.
SELECT machine, sum(CASE WHEN value >= prev THEN value - prev ELSE value END) AS kwh
FROM (
    SELECT machine, value, lag(value) OVER (PARTITION BY tag ORDER BY time) AS prev,
           lag(@EPOCH(time)) OVER (PARTITION BY tag ORDER BY time) AS prev_t
    FROM readings
    WHERE area = 'A000' AND signal = 'energy' AND time >= @AGO(24 hours)
) AS s
WHERE prev_t > 0
GROUP BY machine;

-- name: gaps [iotdb tuned]
-- The asset model is in the table as attributes.
SELECT tag, count(*) AS gaps, sum(next_t - t) AS gap_seconds
FROM (
    SELECT tag, @EPOCH(time) AS t, lead(@EPOCH(time)) OVER (PARTITION BY tag ORDER BY time) AS next_t
    FROM readings
    WHERE signal = 'pressure' AND time >= @AGO(24 hours)
) AS s
WHERE next_t - t > 300
GROUP BY tag;

-- name: latest-area [cassandra]
-- Cassandra: the newest row of each tag of the area. The client: the tags of the area, and which rows are recent.
LATEST r = value, quality FROM readings FOR (SELECT tag FROM tags WHERE area = 'A000');
SELECT series AS tag, time, value, quality FROM r WHERE time >= @AGO(2 hours);

-- name: recent-machines [cassandra]
-- Cassandra: the rows of each tag. The client: the tags of the machines, and the order across tags.
FETCH r = value FROM readings FOR (SELECT tag FROM tags WHERE machine IN ('M00001', 'M00002')) SINCE @AGO(15 minutes);
SELECT series AS tag, time, value FROM r ORDER BY tag, time;

-- name: trend-30d [cassandra]
-- Cassandra: the hourly values. The client: the order across partitions.
FETCH r = min(value) AS lo, max(value) AS hi, avg(value) AS mean, count(value) AS samples
FROM readings FOR (SELECT 'M00007.pressure') SINCE @AGO(30 days) EVERY 1h;
SELECT time AS hour, lo, hi, mean, samples FROM r ORDER BY hour;

-- name: alarm-window [cassandra]
-- Cassandra: the rows of each tag. The client: the tags of the machines.
FETCH r = value, quality FROM readings FOR (SELECT tag FROM tags WHERE machine >= 'M00010' AND machine <= 'M00014')
SINCE @AGO(130 minutes) UNTIL @AGO(110 minutes);
SELECT series AS tag, time, value, quality FROM r;

-- name: shift-report [cassandra]
-- Cassandra: each tag's hourly values. The client: the tags of the line, and their machines and signals.
FETCH r = sum(value) AS total, count(value) AS samples, max(value) AS peak
FROM readings FOR (SELECT tag FROM tags WHERE line = 'L0003' AND kind = 'analog') SINCE @AGO(8 hours) EVERY 1h;
SELECT t.machine, t.signal, r.time AS hour, sum(r.total) / sum(r.samples) AS mean, max(r.peak) AS peak
FROM r JOIN tags t ON r.series = t.tag
GROUP BY t.machine, t.signal, r.time;

-- name: daily-stats [cassandra]
-- Cassandra: each tag's daily values. The client: the tags of the line.
FETCH r = count(value) AS samples, avg(value) AS mean
FROM readings FOR (SELECT tag FROM tags WHERE line = 'L0002') SINCE @AGO(30 days) EVERY 1d;
SELECT series AS tag, time AS day, samples, mean FROM r;

-- name: time-above-limit [cassandra]
-- Cassandra: the rows of each tag. The client: all else, as CQL can't compare a row with the next.
FETCH r = value FROM readings FOR (SELECT tag FROM tags WHERE area = 'A000' AND signal = 'pressure') SINCE @AGO(24 hours);
SELECT tag, sum(CASE WHEN value > hi THEN next_t - t ELSE 0 END) AS seconds_above
FROM (
    SELECT r.series AS tag, r.value, t.hi_limit AS hi, @EPOCH(r.time) AS t,
           lead(@EPOCH(r.time)) OVER (PARTITION BY r.series ORDER BY r.time) AS next_t
    FROM r JOIN tags t ON r.series = t.tag
) AS s
WHERE next_t >= t
GROUP BY tag;

-- name: time-weighted-avg [cassandra]
-- Cassandra: the rows of each tag. The client: all else, as CQL can't compare a row with the next.
FETCH r = value FROM readings FOR (SELECT tag FROM tags WHERE line = 'L0004' AND signal = 'temperature') SINCE @AGO(24 hours);
SELECT tag, sum(value * (next_t - t)) / sum(next_t - t) AS twa
FROM (
    SELECT series AS tag, value, @EPOCH(time) AS t,
           lead(@EPOCH(time)) OVER (PARTITION BY series ORDER BY time) AS next_t
    FROM r
) AS s
WHERE next_t >= t
GROUP BY tag;

-- name: uptime [cassandra]
-- Cassandra: the rows of each tag. The client: all else, as CQL can't compare a row with the next.
FETCH r = value FROM readings FOR (SELECT tag FROM tags WHERE line = 'L0000' AND signal = 'state') SINCE @AGO(7 days);
SELECT machine, sum(CASE WHEN value = 1 THEN next_t - t ELSE 0 END) / sum(next_t - t) AS running_share
FROM (
    SELECT t.machine, r.value, @EPOCH(r.time) AS t,
           lead(@EPOCH(r.time)) OVER (PARTITION BY r.series ORDER BY r.time) AS next_t
    FROM r JOIN tags t ON r.series = t.tag
) AS s
WHERE next_t >= t
GROUP BY machine;

-- name: energy [cassandra]
-- Cassandra: the rows of each tag. The client: all else, as CQL can't compare a row with the next.
FETCH r = value FROM readings FOR (SELECT tag FROM tags WHERE area = 'A000' AND signal = 'energy') SINCE @AGO(24 hours);
SELECT machine, sum(CASE WHEN value >= prev THEN value - prev ELSE value END) AS kwh
FROM (
    SELECT t.machine, r.value, lag(r.value) OVER (PARTITION BY r.series ORDER BY r.time) AS prev
    FROM r JOIN tags t ON r.series = t.tag
) AS s
WHERE prev IS NOT NULL
GROUP BY machine;

-- name: gaps [cassandra]
-- Cassandra: the rows of each tag. The client: all else, as CQL can't compare a row with the next.
FETCH r = value FROM readings FOR (SELECT tag FROM tags WHERE signal = 'pressure') SINCE @AGO(24 hours);
SELECT tag, count(*) AS gaps, sum(next_t - t) AS gap_seconds
FROM (
    SELECT series AS tag, @EPOCH(time) AS t, lead(@EPOCH(time)) OVER (PARTITION BY series ORDER BY time) AS next_t
    FROM r
) AS s
WHERE next_t - t > 300
GROUP BY tag;
