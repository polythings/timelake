"""A worker for ``test_clock.py``: ``worker.single`` for several queries, each step of the clock watched.

``python clock_worker.py JOB QUERIES`` prints a record per query. It imports only what a worker does, so that a module
that a query loads isn't there already. Looking at the answers is left out: it could load what the next query needs.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any

from timebench import worker
from timebench.config import BenchConfig
from timebench.systems import Result

if TYPE_CHECKING:
    from collections.abc import Callable

    from timebench.systems import Answer
    from timebench.worker import Job, T


def watch() -> None:
    """Fails when an answer is looked at while the clock runs."""
    timed = worker.Clock.timed
    running: list[bool] = []

    def watched(clock: worker.Clock, work: Callable[[], T]) -> tuple[T, float]:
        running.append(True)
        done, seconds = timed(clock, work)
        running.clear()
        assert not isinstance(done, Result), "the answer was looked at while the clock ran"
        return done, seconds

    def look(answer: Answer) -> Result:
        assert not running, "the answer was looked at while the clock ran"
        return Result(getattr(answer, "num_rows", None) or max(getattr(answer, "rowcount", 0), 0))

    worker.Clock.timed = watched
    worker.look = look


def clickhouse_from_files(queries: dict[str, str]) -> None:
    """ClickHouse's own client, except that the bytes of an answer come from ``KIND.arrow`` instead of a server."""
    from clickhouse_connect.driver.httpclient import HttpClient

    from timebench.systems import clickhouse

    files = {sql: Path(f"{kind}.arrow") for kind, sql in queries.items()}

    class Client(HttpClient):
        def __init__(self) -> None:
            pass

        def __del__(self) -> None:
            pass

        def _add_integration_tag(self, name: str) -> None:
            pass

        def _update_arrow_settings(self, settings: dict[str, Any] | None, *_: object) -> dict[str, Any]:
            return settings or {}

        def raw_query(self, query: str, *_: object, **__: object) -> bytes:
            return files[query].read_bytes()

    clickhouse.connect = lambda *_: Client()


def main(job: Job, queries: dict[str, str]) -> None:
    """Runs the queries, and prints their records by kind."""
    watch()
    if job["system"] == "clickhouse":
        clickhouse_from_files(queries)
    config = BenchConfig.from_env()
    print(json.dumps({kind: worker.single(job, sql, config) for kind, sql in queries.items()}))


if __name__ == "__main__":
    main(json.loads(sys.argv[1]), json.loads(sys.argv[2]))
