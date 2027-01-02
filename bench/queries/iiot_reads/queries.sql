-- The small reads that dashboards and APIs send all day (`timebench reads`), over the tables of the iiot suite.
-- @SERIES is one tag, a new one per read, and @MACHINE its machine; the other placeholders are those of the iiot suite.

-- name: latest
-- One tag's latest value.
SELECT tag, time, value, quality FROM readings WHERE tag = '@SERIES' ORDER BY time DESC LIMIT 1;

-- name: alarms
-- The last 10 times that a machine's pressure alarm was on: often days ago, while the tag itself sends every hour.
SELECT time, value FROM readings WHERE tag = '@MACHINE.alarm' AND value = 1 ORDER BY time DESC LIMIT 10;

-- name: latest-all
-- Every tag's latest value.
SELECT tag, time, value
FROM (SELECT tag, time, value, ROW_NUMBER() OVER (PARTITION BY tag ORDER BY time DESC) AS rn FROM readings) AS r
WHERE rn = 1;

-- name: hour
-- One tag's raw values of the last hour.
SELECT time, value FROM readings WHERE tag = '@SERIES' AND time >= @AGO(1 hour) ORDER BY time;

-- name: range
-- One tag's hourly mean and extremes over 30 days.
SELECT @B1H(time) AS hour, avg(value) AS mean, min(value) AS lo, max(value) AS hi
FROM readings
WHERE tag = '@SERIES' AND time >= @AGO(30 days)
GROUP BY @B1H(time)
ORDER BY hour;

-- name: day
-- One tag's raw values of the last day. Not in the default mix, as the next one.
SELECT time, value FROM readings WHERE tag = '@SERIES' AND time >= @AGO(1 day) ORDER BY time;

-- name: days
-- One tag's raw values of 30 days.
SELECT time, value FROM readings WHERE tag = '@SERIES' AND time >= @AGO(30 days) ORDER BY time;

-- name: latest [iotdb tuned]
-- The cache of last values can answer last_by.
SELECT tag, last(time) AS time, last_by(value, time) AS value, last_by(quality, time) AS quality
FROM readings WHERE tag = '@SERIES' GROUP BY tag;

-- name: latest-all [iotdb tuned]
-- The cache of last values can answer last_by.
SELECT tag, last(time) AS time, last_by(value, time) AS value FROM readings GROUP BY tag;
