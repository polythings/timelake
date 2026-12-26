"""What InfluxDB says of a query whose client got no answer (``InfluxDB3.unanswered``)."""

from __future__ import annotations

import json
import threading
from typing import TYPE_CHECKING, override

import pyarrow as pa
import pytest
from pyarrow import flight

from timebench.config import BenchConfig
from timebench.systems.influxdb3 import InfluxDB3
from timebench.targets import Place, Target

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path


class Server(flight.FlightServerBase):
    """InfluxDB's Flight service with what it knows of a query."""

    def __init__(self, known: pa.Table) -> None:
        super().__init__("grpc+tcp://127.0.0.1:0")
        self.known, self.asked = known, ""

    @override
    def do_get(self, context: flight.ServerCallContext, ticket: flight.Ticket) -> flight.RecordBatchStream:
        self.asked = json.loads(ticket.ticket)["sql_query"]
        return flight.RecordBatchStream(self.known)


def queries(phase: str, seconds: float | None) -> pa.Table:
    """A row of ``system.queries``; without seconds, the query still runs."""
    duration = pa.array([None if seconds is None else int(seconds * 1e9)], pa.duration("ns"))
    return pa.table({"phase": [phase], "running": [seconds is None], "end2end_duration": duration})


@pytest.fixture
def influx(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[tuple[InfluxDB3, Server]]:
    with Server(request.param) as server:
        threading.Thread(target=server.serve, daemon=True).start()
        config = BenchConfig(lakes=tmp_path, influxdb_url=f"http://127.0.0.1:{server.port}")
        yield InfluxDB3(Place(Target("local"), "iiot-tiny", "influxdb3", config=config), "iiot"), server


@pytest.mark.parametrize(
    ("influx", "says"),
    [
        (queries("execution_permit", None), "running"),
        (queries("success", 1.478598720), "ended after 1.5 s (success)"),
        (queries("fail", 0), "ended after 0.0 s (fail)"),
        (queries("success", 1).slice(0, 0), "it doesn't know the query"),
    ],
    indirect=["influx"],
)
def test_what_the_server_knows_of_a_query(influx: tuple[InfluxDB3, Server], says: str) -> None:
    system, server = influx
    assert system.unanswered("SELECT max(time) FROM readings WHERE device = 'a'") == says
    assert "WHERE query_text = 'SELECT max(time) FROM readings WHERE device = ''a''' ORDER" in server.asked
