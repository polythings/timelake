-- The small reads that dashboards and APIs send all day (`timebench reads`), over the tables of the tsbs_iot suite.
-- @SERIES is one truck (tags_id), a new one per read; the other placeholders are those of the tsbs_iot suite.

-- name: latest
-- One truck's latest position.
SELECT time, latitude, longitude FROM readings WHERE tags_id = @SERIES ORDER BY time DESC LIMIT 1;

-- name: alarms
-- One truck's last 10 readings with a velocity over 90.
SELECT time, velocity FROM readings WHERE tags_id = @SERIES AND velocity > 90 ORDER BY time DESC LIMIT 10;

-- name: latest-all
-- Every truck's latest position.
SELECT tags_id, time, latitude, longitude
FROM (
    SELECT tags_id, time, latitude, longitude, ROW_NUMBER() OVER (PARTITION BY tags_id ORDER BY time DESC) AS rn
    FROM readings
) AS r
WHERE rn = 1;

-- name: hour
-- One truck's raw readings of the last hour.
SELECT time, latitude, longitude, velocity, fuel_consumption
FROM readings
WHERE tags_id = @SERIES AND time >= @TS('2026-01-03 23:00:00')
ORDER BY time;

-- name: range
-- One truck's hourly mean speed over all its history.
SELECT @B1H(time) AS hour, avg(velocity) AS mean, max(fuel_consumption) AS hi
FROM readings
WHERE tags_id = @SERIES
GROUP BY @B1H(time)
ORDER BY hour;

-- name: day
-- One truck's raw readings of the last day. Not in the default mix, as the next one.
SELECT time, latitude, longitude, velocity, fuel_consumption
FROM readings
WHERE tags_id = @SERIES AND time >= @TS('2026-01-03 00:00:00')
ORDER BY time;

-- name: days
-- One truck's every reading: 3 days.
SELECT time, latitude, longitude, velocity, fuel_consumption
FROM readings
WHERE tags_id = @SERIES
ORDER BY time;

-- name: latest [iotdb]
-- Tags are strings.
SELECT time, latitude, longitude FROM readings WHERE tags_id = '@SERIES' ORDER BY time DESC LIMIT 1;

-- name: latest [iotdb tuned]
-- The cache of last values can answer last_by.
SELECT last(time) AS time, last_by(latitude, time) AS latitude, last_by(longitude, time) AS longitude
FROM readings WHERE tags_id = '@SERIES';

-- name: alarms [iotdb]
-- Tags are strings.
SELECT time, velocity FROM readings WHERE tags_id = '@SERIES' AND velocity > 90 ORDER BY time DESC LIMIT 10;

-- name: latest-all [iotdb]
-- Tags are strings.
SELECT CAST(tags_id AS INT32) AS tags_id, time, latitude, longitude
FROM (
    SELECT tags_id, time, latitude, longitude, ROW_NUMBER() OVER (PARTITION BY tags_id ORDER BY time DESC) AS rn
    FROM readings
) AS r
WHERE rn = 1;

-- name: latest-all [iotdb tuned]
-- The cache of last values can answer last_by.
SELECT CAST(tags_id AS INT32) AS tags_id, last(time) AS time, last_by(latitude, time) AS latitude,
       last_by(longitude, time) AS longitude
FROM readings GROUP BY tags_id;

-- name: hour [iotdb]
-- Tags are strings.
SELECT time, latitude, longitude, velocity, fuel_consumption
FROM readings
WHERE tags_id = '@SERIES' AND time >= @TS('2026-01-03 23:00:00')
ORDER BY time;

-- name: range [iotdb]
-- Tags are strings.
SELECT @B1H(time) AS hour, avg(velocity) AS mean, max(fuel_consumption) AS hi
FROM readings
WHERE tags_id = '@SERIES'
GROUP BY @B1H(time)
ORDER BY hour;

-- name: day [iotdb]
-- Tags are strings.
SELECT time, latitude, longitude, velocity, fuel_consumption
FROM readings
WHERE tags_id = '@SERIES' AND time >= @TS('2026-01-03 00:00:00')
ORDER BY time;

-- name: days [iotdb]
-- Tags are strings.
SELECT time, latitude, longitude, velocity, fuel_consumption
FROM readings
WHERE tags_id = '@SERIES'
ORDER BY time;

-- name: latest [cassandra]
-- Cassandra answers it.
LATEST r = latitude, longitude FROM readings FOR (SELECT @SERIES);
SELECT time, latitude, longitude FROM r;

-- name: alarms [cassandra]
-- Cassandra: the rows of a partition after the other, the newest first, until there are 10.
FETCH r = velocity FROM readings FOR (SELECT @SERIES) WHERE velocity > 90 NEWEST 10;
SELECT time, velocity FROM r ORDER BY time DESC LIMIT 10;

-- name: latest-all [cassandra]
-- Cassandra answers it.
LATEST r = latitude, longitude FROM readings;
SELECT CAST(series AS INTEGER) AS tags_id, time, latitude, longitude FROM r;

-- name: hour [cassandra]
-- Cassandra: the rows; in the default layout the client puts the values of a time together.
FETCH r = latitude, longitude, velocity, fuel_consumption FROM readings FOR (SELECT @SERIES) SINCE @TS('2026-01-03 23:00:00');
SELECT time, latitude, longitude, velocity, fuel_consumption FROM r ORDER BY time;

-- name: range [cassandra]
-- Cassandra: the hourly values. The client: the order across partitions.
FETCH r = avg(velocity) AS mean, max(fuel_consumption) AS hi FROM readings FOR (SELECT @SERIES) EVERY 1h;
SELECT time AS hour, mean, hi FROM r ORDER BY hour;

-- name: day [cassandra]
-- Cassandra: the rows; in the default layout the client puts the values of a time together.
FETCH r = latitude, longitude, velocity, fuel_consumption FROM readings FOR (SELECT @SERIES) SINCE @TS('2026-01-03 00:00:00');
SELECT time, latitude, longitude, velocity, fuel_consumption FROM r ORDER BY time;

-- name: days [cassandra]
-- Cassandra: the rows; in the default layout the client puts the values of a time together.
FETCH r = latitude, longitude, velocity, fuel_consumption FROM readings FOR (SELECT @SERIES);
SELECT time, latitude, longitude, velocity, fuel_consumption FROM r ORDER BY time;
