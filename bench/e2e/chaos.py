"""The quick start's handler with failures added: some calls fail after their commit, as a timeout would.

Lambda then sends the same batch again, although its rows are in the table: the redelivery that batch ids are for.
"""

from __future__ import annotations

import itertools
import os
from typing import Any

import handler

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
