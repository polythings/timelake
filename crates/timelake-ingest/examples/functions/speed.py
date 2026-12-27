"""What `functions_speed` measures: the same work row by row, and in NumPy for each series."""

import numpy as np
import timelake_functions as tl


@tl.function(per=["device_id"], reads=["value"], state={"level": float}, rows={"level": float})
def smooth(rows: tl.Rows, state: tl.State, out: tl.Out) -> None:
    """A smoothed value for each row, with an incident while it is high."""
    level = state.level
    for time, value in zip(rows.time, rows["value"].tolist(), strict=True):
        level = value if level is None else 0.9 * level + 0.1 * value
        out.row(time, level=level)
    state.level = level
    out.incident(level > 75, value=level)


@tl.function(per=["device_id"], reads=["value"], state={"level": float})
def detect(rows: tl.Rows, state: tl.State, out: tl.Out) -> None:
    """The same without rows: most calls return nothing."""
    level = state.level
    for value in rows["value"].tolist():
        level = value if level is None else 0.9 * level + 0.1 * value
    state.level = level
    out.incident(level > 75, value=level)


@tl.metric(per=["device_id"], reads=["value"], rows={"mean": float, "readings": int}, lookback="5m")
def mean(rows: tl.Rows, out: tl.Out) -> None:
    """The mean of the last five minutes."""
    times, values = rows.time, rows["value"]
    since = np.searchsorted(times, times - np.timedelta64(5, "m"), side="right")
    for i in rows.new:
        some = values[since[i] : i + 1]
        out.row(times[i], mean=float(some.mean()), readings=len(some))
