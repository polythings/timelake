"""The functions of the tests."""

import numpy as np
import timelake_functions as tl


@tl.function(
    per=["room"],
    reads=["tag", "value"],
    state={"level": float, "seen": int, "last": "timestamptz"},
    rows={"level": float, "seen": int},
    recent="2s",
)
def smoothed(rows: tl.Rows, state: tl.State, out: tl.Out) -> None:
    """A smoothed value, the rows of the last two seconds, an incident, and a request if nothing comes."""
    if not len(rows):
        out.request("ask", valid_for="1s", seen=state.seen)
        return
    for time, value in zip(rows.time, rows["value"].tolist(), strict=True):
        state.level = value if state.level is None else 0.7 * state.level + 0.3 * value
        state.seen = (state.seen or 0) + 1
        state.last = time if state.last is None else max(state.last, time)
    recent = rows.recent
    out.row(rows.time[-1], level=float(recent["value"].sum()), seen=len(recent))
    out.incident(state.level > 0.5, value=state.level)
    if rows["value"].max() > 0.98:
        out.event(severity="high", value=float(rows["value"].max()), message="near the limit")
    out.wake(out.now + np.timedelta64(300, "ms"))


@tl.metric(per=["room", "tag"], reads=["value"], rows={"mean": float, "count": int}, lookback="3s")
def rolling(rows: tl.Rows, out: tl.Out) -> None:
    """The mean of the last three seconds, for each row."""
    times, values = rows.time, rows["value"]
    since = np.searchsorted(times, times - np.timedelta64(3, "s"), side="right")
    for i in rows.new:
        some = values[since[i] : i + 1]
        out.row(times[i], mean=round(float(some.mean()), 9), count=len(some))


@tl.function(per=["room"], reads=["value"], state={"seen": int, "sum": float}, rows={"seen": int, "sum": float})
def counts(rows: tl.Rows, state: tl.State, out: tl.Out) -> None:
    """How many rows there were, and the sum of their values."""
    state.seen = (state.seen or 0) + len(rows)
    state.sum = (state.sum or 0.0) + float(rows["value"].sum())
    out.row(out.now, seen=state.seen, sum=state.sum)


@tl.function(per=["room"], reads=["value"])
def fails(rows: tl.Rows, _state: tl.State, _out: tl.Out) -> None:
    """Fails on a value that the tests send."""
    if (rows["value"] == 13.0).any():
        raise ValueError("unlucky")


@tl.function(per=["room"], reads=["value"], rows={"value": float})
def hangs(rows: tl.Rows, _state: tl.State, out: tl.Out) -> None:
    """Never comes back from a value that the tests send."""
    while (rows["value"] == 13.0).any():
        pass
    out.row(rows.time[-1], value=float(rows["value"][-1]))
