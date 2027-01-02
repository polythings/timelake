-- TSBS IoT queries, ported from tsbs/cmd/tsbs_generate_queries/databases/timescaledb/iot.go
-- (TimescaleDB flavour, tagset in a normalized `tags` table).
--
-- Porting rules, so every engine runs the same logic:
--   * Random parameters are fixed: fleet = 'South'; windows end near the data end (2026-01-04).
--   * `INNER JOIN LATERAL (... ORDER BY time DESC LIMIT 1)` (an index lookup in TimescaleDB) becomes
--     ROW_NUMBER() over (tags_id ORDER BY time DESC) = 1, which lake engines can execute.
--   * Engine-specific functions are placeholders filled in by run.py:
--       @B10M(x) 10-minute time bucket, @B1D(x) 1-day bucket, @EPOCH(x) seconds since epoch,
--       @TS('...') timestamptz literal.
--   * Integer divisions that Postgres truncates use float division (results are reported, not checked).
--   * Some engines (ClickHouse) return 0, false or 1970 instead of NULL from lag/lead past a series' edge, so
--     edges are told apart by comparing epoch times (prev_t > 0, stop_t > start_t), not by NULL.
--   * breakdown-frequency: TSBS's `count(STATUS = 0) / count(*)` counts non-NULL booleans, so it is
--     always 1. We use the intended fraction of rows with status = 0.
--   * `-- name: <query> [timelake tuned]` is the version a tuned Timelake run reads (D23), as its docs write it
--     for its rollups. Answers are checked like every other.

-- name: last-loc
-- Fleet map: the latest position of every truck in one fleet.
SELECT t.name, t.driver, r.longitude, r.latitude
FROM tags t
JOIN (SELECT tags_id, longitude, latitude,
             ROW_NUMBER() OVER (PARTITION BY tags_id ORDER BY time DESC) AS rn
      FROM readings) r ON r.tags_id = t.id AND r.rn = 1
WHERE t.name IS NOT NULL AND t.fleet = 'South';

-- name: low-fuel
-- Alert: trucks in one fleet whose latest fuel reading is below 10%.
SELECT t.name, t.driver, d.fuel_state
FROM tags t
JOIN (SELECT tags_id, fuel_state,
             ROW_NUMBER() OVER (PARTITION BY tags_id ORDER BY time DESC) AS rn
      FROM diagnostics) d ON d.tags_id = t.id AND d.rn = 1
WHERE t.name IS NOT NULL AND d.fuel_state < 0.1 AND t.fleet = 'South';

-- name: high-load
-- Alert: trucks in one fleet whose latest load is over 90% of their capacity.
SELECT t.name, t.driver, d.current_load
FROM tags t
JOIN (SELECT tags_id, current_load,
             ROW_NUMBER() OVER (PARTITION BY tags_id ORDER BY time DESC) AS rn
      FROM diagnostics) d ON d.tags_id = t.id AND d.rn = 1
WHERE t.name IS NOT NULL AND d.current_load / t.load_capacity > 0.9 AND t.fleet = 'South';

-- name: stationary-trucks
-- Trucks in one fleet that barely moved: an average speed under 1 over a 10-minute window.
SELECT t.name, t.driver
FROM tags t
JOIN readings r ON r.tags_id = t.id
WHERE r.time >= @TS('2026-01-03 12:00:00') AND r.time < @TS('2026-01-03 12:10:00')
  AND t.name IS NOT NULL AND t.fleet = 'South'
GROUP BY t.name, t.driver
HAVING avg(r.velocity) < 1;

-- name: long-driving-sessions
-- Trucks in one fleet that drove in more than 22 of the 24 ten-minute windows of a 4-hour span.
SELECT t.name, t.driver
FROM tags t
JOIN (SELECT @B10M(time) AS ten_minutes, tags_id
      FROM readings
      WHERE time >= @TS('2026-01-03 08:00:00') AND time < @TS('2026-01-03 12:00:00')
      GROUP BY 1, 2
      HAVING avg(velocity) > 1) r ON t.id = r.tags_id
WHERE t.name IS NOT NULL AND t.fleet = 'South'
GROUP BY t.name, t.driver
HAVING count(r.ten_minutes) > 22;

-- name: long-daily-sessions
-- Trucks in one fleet that drove in more than 60 ten-minute windows of a 24-hour span.
SELECT t.name, t.driver
FROM tags t
JOIN (SELECT @B10M(time) AS ten_minutes, tags_id
      FROM readings
      WHERE time >= @TS('2026-01-02 12:00:00') AND time < @TS('2026-01-03 12:00:00')
      GROUP BY 1, 2
      HAVING avg(velocity) > 1) r ON t.id = r.tags_id
WHERE t.name IS NOT NULL AND t.fleet = 'South'
GROUP BY t.name, t.driver
HAVING count(r.ten_minutes) > 60;

-- name: avg-vs-projected-fuel-consumption
-- Per fleet, the average fuel consumption while moving against the trucks' nominal consumption.
SELECT t.fleet, avg(r.fuel_consumption) AS avg_fuel_consumption,
       avg(t.nominal_fuel_consumption) AS projected_fuel_consumption
FROM tags t
JOIN readings r ON r.tags_id = t.id
WHERE r.velocity > 1
  AND t.fleet IS NOT NULL AND t.nominal_fuel_consumption IS NOT NULL AND t.name IS NOT NULL
GROUP BY t.fleet;

-- name: avg-daily-driving-duration
-- Per truck, the average hours driven a day, counted in ten-minute windows.
WITH ten_minute_driving_sessions AS (
    SELECT @B10M(time) AS ten_minutes, tags_id
    FROM readings
    GROUP BY 1, 2
    HAVING avg(velocity) > 1
), daily_total_session AS (
    SELECT @B1D(ten_minutes) AS day, tags_id, count(*) / 6.0 AS hours
    FROM ten_minute_driving_sessions
    GROUP BY 1, 2
)
SELECT t.fleet, t.name, t.driver, avg(d.hours) AS avg_daily_hours
FROM daily_total_session d
JOIN tags t ON t.id = d.tags_id
GROUP BY t.fleet, t.name, t.driver;

-- name: avg-daily-driving-session
-- Per truck and day, the average length of a driving session, from when it starts driving to when it stops.
WITH driver_status AS (
    SELECT tags_id, @B10M(time) AS ten_minutes, avg(velocity) > 5 AS driving
    FROM readings
    GROUP BY 1, 2
), driver_status_change AS (
    SELECT tags_id, ten_minutes AS start_ts, @EPOCH(ten_minutes) AS start_t,
           lead(@EPOCH(ten_minutes)) OVER (PARTITION BY tags_id ORDER BY ten_minutes) AS stop_t, driving
    FROM (SELECT tags_id, ten_minutes, driving,
                 lag(driving) OVER (PARTITION BY tags_id ORDER BY ten_minutes) AS prev_driving,
                 lag(@EPOCH(ten_minutes)) OVER (PARTITION BY tags_id ORDER BY ten_minutes) AS prev_t
          FROM driver_status) x
    WHERE x.prev_t > 0 AND x.driving <> x.prev_driving
)
SELECT t.name, @B1D(d.start_ts) AS day,
       avg(CASE WHEN d.stop_t > d.start_t THEN d.stop_t - d.start_t END) AS duration_s
FROM tags t
JOIN driver_status_change d ON t.id = d.tags_id
WHERE t.name IS NOT NULL AND d.driving = true
GROUP BY 1, 2
ORDER BY 1, 2;

-- name: avg-load
-- Per fleet, model and capacity, the average load as a share of capacity.
SELECT t.fleet, t.model, t.load_capacity, avg(d.avg_load / t.load_capacity) AS avg_load_percentage
FROM tags t
JOIN (SELECT tags_id, avg(current_load) AS avg_load FROM diagnostics GROUP BY tags_id) d ON t.id = d.tags_id
WHERE t.name IS NOT NULL
GROUP BY t.fleet, t.model, t.load_capacity;

-- name: daily-activity
-- Per fleet, model and day, the share of the day trucks were active.
SELECT t.fleet, t.model, y.day, sum(y.ten_mins_per_day) / 144.0 AS daily_activity
FROM tags t
JOIN (SELECT @B1D(time) AS day, @B10M(time) AS ten_minutes, tags_id, count(*) AS ten_mins_per_day
      FROM diagnostics
      GROUP BY 1, 2, 3
      HAVING avg(status) < 1) y ON y.tags_id = t.id
WHERE t.name IS NOT NULL
GROUP BY t.fleet, t.model, y.day
ORDER BY y.day;

-- name: breakdown-frequency
-- Per model, how many times trucks broke down: ten-minute windows where most diagnostics report a fault after a window where they didn't.
WITH breakdown_per_truck_per_ten_minutes AS (
    SELECT @B10M(time) AS ten_minutes, tags_id,
           sum(CASE WHEN status = 0 THEN 1 ELSE 0 END) * 1.0 / count(*) >= 0.5 AS broken_down
    FROM diagnostics
    GROUP BY 1, 2
), breakdowns_per_truck AS (
    SELECT ten_minutes, tags_id, broken_down,
           lead(broken_down) OVER (PARTITION BY tags_id ORDER BY ten_minutes) AS next_broken_down
    FROM breakdown_per_truck_per_ten_minutes
)
SELECT t.model, count(*)
FROM tags t
JOIN breakdowns_per_truck b ON t.id = b.tags_id
WHERE t.name IS NOT NULL AND b.broken_down = false AND b.next_broken_down = true
GROUP BY t.model;

-- name: daily-activity [timelake tuned]
-- Grouped by the 10-minute bucket alone, which the rollup answers; each bucket lies in one day.
SELECT t.fleet, t.model, @B1D(y.ten_minutes) AS day, sum(y.ten_mins_per_day) / 144.0 AS daily_activity
FROM tags t
JOIN (SELECT @B10M(time) AS ten_minutes, tags_id, count(*) AS ten_mins_per_day
      FROM diagnostics
      GROUP BY 1, 2
      HAVING avg(status) < 1) y ON y.tags_id = t.id
WHERE t.name IS NOT NULL
GROUP BY t.fleet, t.model, @B1D(y.ten_minutes)
ORDER BY day;

-- name: long-driving-sessions [clickhouse tuned]
-- The 10-minute materialized view's states, merged.
SELECT t.name, t.driver
FROM tags t
JOIN (SELECT bucket AS ten_minutes, tags_id
      FROM readings_10m
      WHERE bucket >= @TS('2026-01-03 08:00:00') AND bucket < @TS('2026-01-03 12:00:00')
      GROUP BY bucket, tags_id
      HAVING sumMerge(velocity_sum) / countMerge(velocity_n) > 1) r ON t.id = r.tags_id
WHERE t.name IS NOT NULL AND t.fleet = 'South'
GROUP BY t.name, t.driver
HAVING count(r.ten_minutes) > 22;

-- name: long-daily-sessions [clickhouse tuned]
-- The 10-minute materialized view's states, merged.
SELECT t.name, t.driver
FROM tags t
JOIN (SELECT bucket AS ten_minutes, tags_id
      FROM readings_10m
      WHERE bucket >= @TS('2026-01-02 12:00:00') AND bucket < @TS('2026-01-03 12:00:00')
      GROUP BY bucket, tags_id
      HAVING sumMerge(velocity_sum) / countMerge(velocity_n) > 1) r ON t.id = r.tags_id
WHERE t.name IS NOT NULL AND t.fleet = 'South'
GROUP BY t.name, t.driver
HAVING count(r.ten_minutes) > 60;

-- name: avg-daily-driving-duration [clickhouse tuned]
-- The 10-minute materialized view's states, merged.
WITH ten_minute_driving_sessions AS (
    SELECT bucket AS ten_minutes, tags_id
    FROM readings_10m
    GROUP BY bucket, tags_id
    HAVING sumMerge(velocity_sum) / countMerge(velocity_n) > 1
), daily_total_session AS (
    SELECT @B1D(ten_minutes) AS day, tags_id, count(*) / 6.0 AS hours
    FROM ten_minute_driving_sessions
    GROUP BY 1, 2
)
SELECT t.fleet, t.name, t.driver, avg(d.hours) AS avg_daily_hours
FROM daily_total_session d
JOIN tags t ON t.id = d.tags_id
GROUP BY t.fleet, t.name, t.driver;

-- name: avg-daily-driving-session [clickhouse tuned]
-- The 10-minute materialized view's states, merged.
WITH driver_status AS (
    SELECT tags_id, bucket AS ten_minutes, sumMerge(velocity_sum) / countMerge(velocity_n) > 5 AS driving
    FROM readings_10m
    GROUP BY 1, 2
), driver_status_change AS (
    SELECT tags_id, ten_minutes AS start_ts, @EPOCH(ten_minutes) AS start_t,
           lead(@EPOCH(ten_minutes)) OVER (PARTITION BY tags_id ORDER BY ten_minutes) AS stop_t, driving
    FROM (SELECT tags_id, ten_minutes, driving,
                 lag(driving) OVER (PARTITION BY tags_id ORDER BY ten_minutes) AS prev_driving,
                 lag(@EPOCH(ten_minutes)) OVER (PARTITION BY tags_id ORDER BY ten_minutes) AS prev_t
          FROM driver_status) x
    WHERE x.prev_t > 0 AND x.driving <> x.prev_driving
)
SELECT t.name, @B1D(d.start_ts) AS day,
       avg(CASE WHEN d.stop_t > d.start_t THEN d.stop_t - d.start_t END) AS duration_s
FROM tags t
JOIN driver_status_change d ON t.id = d.tags_id
WHERE t.name IS NOT NULL AND d.driving = true
GROUP BY 1, 2
ORDER BY 1, 2;

-- name: avg-load [clickhouse tuned]
-- The 10-minute materialized view's states, merged over all time.
SELECT t.fleet, t.model, t.load_capacity, avg(d.avg_load / t.load_capacity) AS avg_load_percentage
FROM tags t
JOIN (SELECT tags_id, sumMerge(load_sum) / countMerge(load_n) AS avg_load FROM diagnostics_10m GROUP BY tags_id) d
  ON t.id = d.tags_id
WHERE t.name IS NOT NULL
GROUP BY t.fleet, t.model, t.load_capacity;

-- name: daily-activity [clickhouse tuned]
-- The 10-minute materialized view's states, merged; each bucket lies in one day.
SELECT t.fleet, t.model, y.day, sum(y.ten_mins_per_day) / 144.0 AS daily_activity
FROM tags t
JOIN (SELECT @B1D(bucket) AS day, bucket AS ten_minutes, tags_id, countMerge(n) AS ten_mins_per_day
      FROM diagnostics_10m
      GROUP BY 1, 2, 3
      HAVING sumMerge(status_sum) / countMerge(status_n) < 1) y ON y.tags_id = t.id
WHERE t.name IS NOT NULL
GROUP BY t.fleet, t.model, y.day
ORDER BY y.day;

-- name: last-loc [iotdb tuned]
-- The trucks' attributes are in the table, and the cache of last values can answer last_by.
SELECT name, driver, last_by(longitude, time) AS longitude, last_by(latitude, time) AS latitude
FROM readings
WHERE name IS NOT NULL AND fleet = 'South'
GROUP BY tags_id, name, driver;

-- name: low-fuel [iotdb tuned]
-- The trucks' attributes are in the table, and the cache of last values can answer last_by.
SELECT name, driver, fuel_state
FROM (SELECT name, driver, last_by(fuel_state, time) AS fuel_state
      FROM diagnostics
      WHERE name IS NOT NULL AND fleet = 'South'
      GROUP BY tags_id, name, driver) d
WHERE fuel_state < 0.1;

-- name: high-load [iotdb tuned]
-- The trucks' attributes, which are strings, are in the table, and the cache of last values can answer last_by.
SELECT name, driver, current_load
FROM (SELECT name, driver, load_capacity, last_by(current_load, time) AS current_load
      FROM diagnostics
      WHERE name IS NOT NULL AND fleet = 'South'
      GROUP BY tags_id, name, driver, load_capacity) d
WHERE current_load / CAST(load_capacity AS DOUBLE) > 0.9;

-- name: stationary-trucks [iotdb tuned]
-- The trucks' attributes are in the table.
SELECT name, driver
FROM readings
WHERE time >= @TS('2026-01-03 12:00:00') AND time < @TS('2026-01-03 12:10:00')
  AND name IS NOT NULL AND fleet = 'South'
GROUP BY name, driver
HAVING avg(velocity) < 1;

-- name: long-driving-sessions [iotdb tuned]
-- The trucks' attributes are in the table.
SELECT name, driver
FROM (SELECT @B10M(time) AS ten_minutes, tags_id, name, driver
      FROM readings
      WHERE time >= @TS('2026-01-03 08:00:00') AND time < @TS('2026-01-03 12:00:00')
        AND name IS NOT NULL AND fleet = 'South'
      GROUP BY 1, 2, 3, 4
      HAVING avg(velocity) > 1) r
GROUP BY name, driver
HAVING count(ten_minutes) > 22;

-- name: long-daily-sessions [iotdb tuned]
-- The trucks' attributes are in the table.
SELECT name, driver
FROM (SELECT @B10M(time) AS ten_minutes, tags_id, name, driver
      FROM readings
      WHERE time >= @TS('2026-01-02 12:00:00') AND time < @TS('2026-01-03 12:00:00')
        AND name IS NOT NULL AND fleet = 'South'
      GROUP BY 1, 2, 3, 4
      HAVING avg(velocity) > 1) r
GROUP BY name, driver
HAVING count(ten_minutes) > 60;

-- name: avg-vs-projected-fuel-consumption [iotdb tuned]
-- The trucks' attributes, which are strings, are in the table.
SELECT fleet, avg(fuel_consumption) AS avg_fuel_consumption,
       avg(CAST(nominal_fuel_consumption AS DOUBLE)) AS projected_fuel_consumption
FROM readings
WHERE velocity > 1 AND fleet IS NOT NULL AND nominal_fuel_consumption IS NOT NULL AND name IS NOT NULL
GROUP BY fleet;

-- name: last-loc [cassandra]
-- Cassandra: each truck's newest row. The client: the trucks of the fleet.
LATEST r = longitude, latitude FROM readings FOR (SELECT id FROM tags WHERE name IS NOT NULL AND fleet = 'South');
SELECT t.name, t.driver, r.longitude, r.latitude FROM r JOIN tags t ON r.series = CAST(t.id AS VARCHAR);

-- name: low-fuel [cassandra]
-- Cassandra: each truck's newest row. The client: the trucks of the fleet, and which are low.
LATEST r = fuel_state FROM diagnostics FOR (SELECT id FROM tags WHERE name IS NOT NULL AND fleet = 'South');
SELECT t.name, t.driver, r.fuel_state FROM r JOIN tags t ON r.series = CAST(t.id AS VARCHAR) WHERE r.fuel_state < 0.1;

-- name: high-load [cassandra]
-- Cassandra: each truck's newest row. The client: the trucks of the fleet, and the comparison with their capacity.
LATEST r = current_load FROM diagnostics FOR (SELECT id FROM tags WHERE name IS NOT NULL AND fleet = 'South');
SELECT t.name, t.driver, r.current_load FROM r JOIN tags t ON r.series = CAST(t.id AS VARCHAR) WHERE r.current_load / t.load_capacity > 0.9;

-- name: stationary-trucks [cassandra]
-- Cassandra: each truck's sum. The client: the trucks of the fleet, and the means.
FETCH r = sum(velocity) AS total, count(velocity) AS n FROM readings FOR (SELECT id FROM tags WHERE name IS NOT NULL AND fleet = 'South')
SINCE @TS('2026-01-03 12:00:00') UNTIL @TS('2026-01-03 12:10:00');
SELECT t.name, t.driver
FROM r JOIN tags t ON r.series = CAST(t.id AS VARCHAR)
GROUP BY t.name, t.driver
HAVING sum(r.total) / nullif(sum(r.n), 0) < 1;

-- name: long-driving-sessions [cassandra]
-- Cassandra: each truck's means of 10 minutes. The client: the trucks of the fleet, and the count.
FETCH r = avg(velocity) AS v FROM readings FOR (SELECT id FROM tags WHERE name IS NOT NULL AND fleet = 'South')
SINCE @TS('2026-01-03 08:00:00') UNTIL @TS('2026-01-03 12:00:00') EVERY 10m;
SELECT t.name, t.driver
FROM r JOIN tags t ON r.series = CAST(t.id AS VARCHAR)
WHERE r.v > 1
GROUP BY t.name, t.driver
HAVING count(*) > 22;

-- name: long-daily-sessions [cassandra]
-- Cassandra: each truck's means of 10 minutes. The client: the trucks of the fleet, and the count.
FETCH r = avg(velocity) AS v FROM readings FOR (SELECT id FROM tags WHERE name IS NOT NULL AND fleet = 'South')
SINCE @TS('2026-01-02 12:00:00') UNTIL @TS('2026-01-03 12:00:00') EVERY 10m;
SELECT t.name, t.driver
FROM r JOIN tags t ON r.series = CAST(t.id AS VARCHAR)
WHERE r.v > 1
GROUP BY t.name, t.driver
HAVING count(*) > 60;

-- name: avg-vs-projected-fuel-consumption [cassandra]
-- Cassandra: every row, as the speed and the fuel are in different partitions. The client: all else.
FETCH r = velocity, fuel_consumption FROM readings;
SELECT t.fleet, avg(r.fuel_consumption) AS avg_fuel_consumption,
       avg(t.nominal_fuel_consumption) AS projected_fuel_consumption
FROM r JOIN tags t ON r.series = CAST(t.id AS VARCHAR)
WHERE r.velocity > 1
  AND t.fleet IS NOT NULL AND t.nominal_fuel_consumption IS NOT NULL AND t.name IS NOT NULL
GROUP BY t.fleet;

-- name: avg-vs-projected-fuel-consumption [cassandra tuned]
-- Cassandra: each truck's sums by day, of the rows while it moved. The client: the means of each fleet.
FETCH r = sum(fuel_consumption) AS fuel, count(fuel_consumption) AS n, count(velocity) AS moving
FROM readings WHERE velocity > 1;
SELECT t.fleet, sum(r.fuel) / nullif(sum(r.n), 0) AS avg_fuel_consumption,
       sum(t.nominal_fuel_consumption * r.moving) / nullif(sum(r.moving), 0) AS projected_fuel_consumption
FROM r JOIN tags t ON r.series = CAST(t.id AS VARCHAR)
WHERE t.fleet IS NOT NULL AND t.nominal_fuel_consumption IS NOT NULL AND t.name IS NOT NULL
GROUP BY t.fleet;

-- name: avg-daily-driving-duration [cassandra]
-- Cassandra: each truck's means of 10 minutes. The client: all else.
FETCH r = avg(velocity) AS v FROM readings EVERY 10m;
SELECT t.fleet, t.name, t.driver, avg(d.hours) AS avg_daily_hours
FROM (SELECT series, @B1D(time) AS day, count(*) / 6.0 AS hours FROM r WHERE v > 1 GROUP BY 1, 2) d
JOIN tags t ON d.series = CAST(t.id AS VARCHAR)
GROUP BY t.fleet, t.name, t.driver;

-- name: avg-daily-driving-session [cassandra]
-- Cassandra: each truck's means of 10 minutes, and which of them have other readings but no speed. The client: all else.
FETCH r = avg(velocity) AS v, count(latitude) AS latitudes, count(longitude) AS longitudes FROM readings EVERY 10m;
WITH means AS (SELECT series, time, v FROM r), changes AS (
    SELECT series, time AS start_ts, @EPOCH(time) AS start_t, driving,
           lead(@EPOCH(time)) OVER (PARTITION BY series ORDER BY time) AS stop_t
    FROM (SELECT series, time, v > 5 AS driving,
                 lag(v > 5) OVER (PARTITION BY series ORDER BY time) AS prev_driving FROM means)
    WHERE driving <> prev_driving
)
SELECT t.name, @B1D(r.start_ts) AS day, avg(r.stop_t - r.start_t) AS duration_s
FROM changes r JOIN tags t ON r.series = CAST(t.id AS VARCHAR)
WHERE t.name IS NOT NULL AND r.driving
GROUP BY 1, 2
ORDER BY 1, 2;

-- name: avg-daily-driving-session [cassandra tuned]
-- Cassandra: each truck's sums of 10 minutes, and their rows, also those without a speed. The client: all else.
FETCH r = sum(velocity) AS total, count(velocity) AS n, count(time) AS readings FROM readings EVERY 10m;
WITH means AS (SELECT series, time, total / nullif(n, 0) AS v FROM r), changes AS (
    SELECT series, time AS start_ts, @EPOCH(time) AS start_t, driving,
           lead(@EPOCH(time)) OVER (PARTITION BY series ORDER BY time) AS stop_t
    FROM (SELECT series, time, v > 5 AS driving,
                 lag(v > 5) OVER (PARTITION BY series ORDER BY time) AS prev_driving FROM means)
    WHERE driving <> prev_driving
)
SELECT t.name, @B1D(r.start_ts) AS day, avg(r.stop_t - r.start_t) AS duration_s
FROM changes r JOIN tags t ON r.series = CAST(t.id AS VARCHAR)
WHERE t.name IS NOT NULL AND r.driving
GROUP BY 1, 2
ORDER BY 1, 2;

-- name: avg-load [cassandra]
-- Cassandra: each truck's sum by partition. The client: all else.
FETCH r = sum(current_load) AS total, count(current_load) AS n FROM diagnostics;
SELECT t.fleet, t.model, t.load_capacity, avg(d.avg_load / t.load_capacity) AS avg_load_percentage
FROM (SELECT series, sum(total) / nullif(sum(n), 0) AS avg_load FROM r GROUP BY series) d
JOIN tags t ON d.series = CAST(t.id AS VARCHAR)
WHERE t.name IS NOT NULL
GROUP BY t.fleet, t.model, t.load_capacity;

-- name: daily-activity [cassandra]
-- Cassandra: every row, as a reading without a status counts, too, and is only in other partitions. The client: all else.
FETCH d = status, fuel_state, current_load FROM diagnostics;
SELECT t.fleet, t.model, @B1D(r.time) AS day, sum(r.n) / 144.0 AS daily_activity
FROM (SELECT series, @B10M(time) AS time, avg(status) AS status, count(*) AS n FROM d GROUP BY 1, 2) r JOIN tags t ON r.series = CAST(t.id AS VARCHAR)
WHERE r.status < 1 AND t.name IS NOT NULL
GROUP BY 1, 2, 3
ORDER BY 3;

-- name: daily-activity [cassandra tuned]
-- Cassandra: each truck's sums of 10 minutes, and their rows, also those without a status. The client: all else.
FETCH d = sum(status) AS total, count(status) AS known, count(time) AS n FROM diagnostics EVERY 10m;
SELECT t.fleet, t.model, @B1D(r.time) AS day, sum(r.n) / 144.0 AS daily_activity
FROM (SELECT series, time, total / nullif(known, 0) AS status, n FROM d) r JOIN tags t ON r.series = CAST(t.id AS VARCHAR)
WHERE r.status < 1 AND t.name IS NOT NULL
GROUP BY 1, 2, 3
ORDER BY 3;

-- name: breakdown-frequency [cassandra]
-- Cassandra: every row, as a reading without a status counts, too, and is only in other partitions. The client: all else.
FETCH d = status, fuel_state, current_load FROM diagnostics;
SELECT t.model, count(*)
FROM (
    SELECT series, broken_down, lead(broken_down) OVER (PARTITION BY series ORDER BY time) AS next_broken_down
    FROM (
        SELECT series, @B10M(time) AS time, count(*) FILTER (status = 0) / count(*) >= 0.5 AS broken_down
        FROM d
        GROUP BY 1, 2
    )
) r JOIN tags t ON r.series = CAST(t.id AS VARCHAR)
WHERE t.name IS NOT NULL AND NOT r.broken_down AND r.next_broken_down
GROUP BY t.model;

-- name: breakdown-frequency [cassandra tuned]
-- Cassandra: each truck's rows in 10 minutes, and those with a fault. The client: all else.
FETCH r = count(time) AS n FROM diagnostics EVERY 10m;
FETCH f = count(status) AS n FROM diagnostics WHERE status = 0 EVERY 10m;
SELECT t.model, count(*)
FROM (
    SELECT series, broken_down, lead(broken_down) OVER (PARTITION BY series ORDER BY time) AS next_broken_down
    FROM (SELECT series, time, coalesce(f.n, 0) / r.n >= 0.5 AS broken_down FROM r LEFT JOIN f USING (series, time))
) r JOIN tags t ON r.series = CAST(t.id AS VARCHAR)
WHERE t.name IS NOT NULL AND NOT r.broken_down AND r.next_broken_down
GROUP BY t.model;
