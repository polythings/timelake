-- Single-device access patterns that TSBS IoT doesn't cover but dashboards and APIs hit constantly.
-- Same tables and placeholders as tsbs_iot. tags_id 1 = truck_0 (first tag set seen).

-- name: one-truck-last-hour
-- One truck's raw readings of the last hour.
SELECT time, latitude, longitude, velocity, fuel_consumption
FROM readings
WHERE tags_id = 1 AND time >= @TS('2026-01-03 23:00:00') AND time < @TS('2026-01-04 00:00:00')
ORDER BY time;

-- name: one-truck-all-history
-- One truck's every reading, in time order.
SELECT time, latitude, longitude, velocity, fuel_consumption
FROM readings
WHERE tags_id = 1
ORDER BY time;

-- name: one-truck-latest
-- One truck's latest position.
SELECT time, latitude, longitude
FROM readings
WHERE tags_id = 1
ORDER BY time DESC
LIMIT 1;

-- name: one-truck-hourly-avg
-- One truck's average speed and highest fuel consumption per hour over all its history.
SELECT @B1H(time) AS hour, avg(velocity) AS avg_velocity, max(fuel_consumption) AS max_fuel
FROM readings
WHERE tags_id = 1
GROUP BY 1
ORDER BY 1;

-- name: fleet-last-hour-avg
-- Every truck's average speed over the last hour.
SELECT r.tags_id, avg(r.velocity) AS avg_velocity
FROM readings r
WHERE r.time >= @TS('2026-01-03 23:00:00') AND r.time < @TS('2026-01-04 00:00:00')
GROUP BY r.tags_id;

-- name: one-truck-last-hour [iotdb]
-- Tags are strings.
SELECT time, latitude, longitude, velocity, fuel_consumption
FROM readings
WHERE tags_id = '1' AND time >= @TS('2026-01-03 23:00:00') AND time < @TS('2026-01-04 00:00:00')
ORDER BY time;

-- name: one-truck-all-history [iotdb]
-- Tags are strings.
SELECT time, latitude, longitude, velocity, fuel_consumption
FROM readings
WHERE tags_id = '1'
ORDER BY time;

-- name: one-truck-latest [iotdb]
-- Tags are strings.
SELECT time, latitude, longitude
FROM readings
WHERE tags_id = '1'
ORDER BY time DESC
LIMIT 1;

-- name: one-truck-latest [iotdb tuned]
-- The cache of last values can answer last_by.
SELECT last(time) AS time, last_by(latitude, time) AS latitude, last_by(longitude, time) AS longitude
FROM readings
WHERE tags_id = '1';

-- name: one-truck-hourly-avg [iotdb]
-- Tags are strings.
SELECT @B1H(time) AS hour, avg(velocity) AS avg_velocity, max(fuel_consumption) AS max_fuel
FROM readings
WHERE tags_id = '1'
GROUP BY 1
ORDER BY 1;

-- name: fleet-last-hour-avg [iotdb]
-- Tags are strings.
SELECT CAST(r.tags_id AS INT32) AS tags_id, avg(r.velocity) AS avg_velocity
FROM readings r
WHERE r.time >= @TS('2026-01-03 23:00:00') AND r.time < @TS('2026-01-04 00:00:00')
GROUP BY r.tags_id;

-- name: one-truck-last-hour [cassandra]
-- Cassandra: the rows; in the default layout the client puts the values of a time together.
FETCH r = latitude, longitude, velocity, fuel_consumption FROM readings FOR (SELECT 1) SINCE @TS('2026-01-03 23:00:00') UNTIL @TS('2026-01-04 00:00:00');
SELECT time, latitude, longitude, velocity, fuel_consumption FROM r ORDER BY time;

-- name: one-truck-all-history [cassandra]
-- Cassandra: the rows; in the default layout the client puts the values of a time together.
FETCH r = latitude, longitude, velocity, fuel_consumption FROM readings FOR (SELECT 1);
SELECT time, latitude, longitude, velocity, fuel_consumption FROM r ORDER BY time;

-- name: one-truck-latest [cassandra]
-- Cassandra answers it.
LATEST r = latitude, longitude FROM readings FOR (SELECT 1);
SELECT time, latitude, longitude FROM r;

-- name: one-truck-hourly-avg [cassandra]
-- Cassandra: the hourly values. The client: the order across partitions.
FETCH r = avg(velocity) AS avg_velocity, max(fuel_consumption) AS max_fuel FROM readings FOR (SELECT 1) EVERY 1h;
SELECT time AS hour, avg_velocity, max_fuel FROM r ORDER BY hour;

-- name: fleet-last-hour-avg [cassandra]
-- Cassandra: each truck's sum. The client: the means, null for a truck without a speed in that hour.
FETCH r = sum(velocity) AS total, count(velocity) AS n FROM readings
SINCE @TS('2026-01-03 23:00:00') UNTIL @TS('2026-01-04 00:00:00');
SELECT CAST(series AS INTEGER) AS tags_id, sum(total) / nullif(sum(n), 0) AS avg_velocity FROM r GROUP BY series;
