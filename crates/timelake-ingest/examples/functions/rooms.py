"""A metric, a detector, and a control loop for rooms, each with a fan.

The table has a row for each reading: `time`, `room`, `tag`, and `value`. The tags are `temperature`, `set_point` (the
temperature that somebody wants), and `power` (what the fan takes, in watts).
"""

import numpy as np
import timelake_functions as tl


@tl.metric(per=["room", "tag"], reads=["value"], rows={"mean": float, "readings": int}, lookback="5m")
def five_minutes(rows: tl.Rows, out: tl.Out) -> None:
    """The mean of the last five minutes, for each reading."""
    times, values = rows.time, rows["value"]
    since = np.searchsorted(times, times - np.timedelta64(5, "m"), side="right")
    for i in rows.new:
        some = values[since[i] : i + 1]
        out.row(times[i], mean=some.mean(), readings=len(some))


@tl.function(per=["room"], reads=["tag", "value"], state={"power": float, "high_since": "timestamptz"})
def fan_overloaded(rows: tl.Rows, state: tl.State, out: tl.Out) -> None:
    """The smoothed power is over 80 W for a minute, until it is under 70 W."""
    for tag, time, power in zip(rows["tag"], rows.time, rows["value"].tolist(), strict=True):
        if tag != "power":
            continue
        state.power = power if state.power is None else 0.8 * state.power + 0.2 * power
        if state.power > 80:
            state.high_since = time if state.high_since is None else state.high_since
            is_long = time - state.high_since >= np.timedelta64(60, "s")
            out.incident(is_long, time=time, value=state.power, severity="high")
        elif state.power < 70:
            state.high_since = None
            out.incident(False, time=time, value=state.power)


@tl.function(
    per=["room"],
    reads=["tag", "value"],
    state={"set_point": float, "asked": float},
    rows={"error": float},
    max_age="1m",
)
def hold_temperature(rows: tl.Rows, state: tl.State, out: tl.Out) -> None:
    """Asks for the fan's speed that brings the room to its set point, and to stop if nothing was heard for 30 s."""
    if not len(rows):
        out.request("stop", valid_for="10s", reason="no readings")
        return
    for tag, time, value in zip(rows["tag"], rows.time, rows["value"].tolist(), strict=True):
        if tag == "set_point":
            state.set_point = value
        elif tag == "temperature" and state.set_point is not None:
            error = value - state.set_point
            out.row(time, error=error)
            speed = round(min(max(50 + 10 * error, 0), 100), 1)
            if state.asked is None or abs(speed - state.asked) >= 5:
                state.asked = speed
                out.request("speed", valid_for="10s", percent=speed)
    out.wake(out.now + np.timedelta64(30, "s"))
