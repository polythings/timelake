-- The small reads that dashboards and APIs send all day (`timebench reads`), over the tables of the iiot suite.
-- @SERIES is one tag, a new one per read; the other placeholders are those of the iiot suite.

-- name: latest
-- One tag's latest value.
SELECT tag, time, value, quality FROM readings WHERE tag = '@SERIES' ORDER BY time DESC LIMIT 1;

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
