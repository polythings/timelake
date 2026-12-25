"""The quick start's handler with failures added: some calls fail after their commit, as a timeout would.

Lambda then sends the same batch again, although its rows are in the table: the redelivery that batch ids are for.
With ``LAKE=kept``, each copy also keeps the lake open between its calls, as the handler's comment suggests for
Timelake after 0.7: what it knows of the table is then old whenever other copies have committed.
"""

from __future__ import annotations

import functools
import itertools
import os
from typing import Any

import handler

if os.environ.get("LAKE") == "kept":
    vars(handler)["lake"] = functools.cache(handler.lake)  # where the handler's functions look it up

CALLS = itertools.count(1)
"""Calls of this copy of the function."""


class InjectedFailureError(RuntimeError):
    """A failure this module made up."""


def ingest_kinesis(event: dict[str, Any], context: object) -> None:
    """``handler.ingest_kinesis``, failing afterwards in every ``FAIL_EVERY``-th call of each copy (0: never)."""
    handler.ingest_kinesis(event, context)
    every = int(os.environ["FAIL_EVERY"])
    if every and next(CALLS) % every == 0:
        msg = "injected after the commit"
        raise InjectedFailureError(msg)
