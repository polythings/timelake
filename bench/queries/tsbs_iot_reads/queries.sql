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
