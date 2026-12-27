"""The function of a test: it says when nothing has come for two seconds."""

import numpy as np
import timelake_functions as tl


@tl.function(per=["device"], reads=["value"], max_age=None)
def silent(rows: tl.Rows, _state: tl.State, out: tl.Out) -> None:
    """An event two seconds after the last row."""
    if len(rows):
        out.wake(out.now + np.timedelta64(2, "s"))
    else:
        out.event(severity="high", message="nothing has come for two seconds")
