"""Stand-ins for the database servers, for ``test_clock.py``: they answer its queries, and nothing else.

``python stand_ins.py`` serves PostgreSQL's protocol and InfluxDB's HTTP endpoint, and prints their ports.
"""

from __future__ import annotations

import datetime as dt
import io
import json
import socketserver
import struct
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import ClassVar, cast, override

import pyarrow as pa
import pyarrow.parquet as pq

TIMES = [dt.datetime(2026, 1, 1, minute=m, tzinfo=dt.timezone.utc) for m in range(3)]
ROWS = pa.table(
    {"time": pa.array(TIMES, pa.timestamp("us", tz="UTC")), "device": ["a", "b", "c"], "value": [1.0, 2.0, 3.0]}
)
SQL = {
    "time": "SELECT time FROM readings",
    "text": "SELECT device FROM readings",
    "number": "SELECT value FROM readings",
    "list": "SELECT array_agg(value) AS list FROM readings",
    "nothing": "SELECT time, device FROM readings WHERE value > 100",
}
"""A query per kind of answer."""
ANSWERS = {
    "time": ROWS.select(["time"]),
    "text": ROWS.select(["device"]),
    "number": ROWS.select(["value"]),
    "list": pa.table({"list": [[1.0, 2.0, 3.0]]}),
    "nothing": ROWS.select(["time", "device"]).slice(0, 0),
}


def answer_to(sql: str) -> pa.Table | None:
    """The answer to a query (None: a statement without one, such as a setting)."""
    return next((ANSWERS[kind] for kind, query in SQL.items() if query == sql), None)


class Postgres(socketserver.StreamRequestHandler):
    """As much of PostgreSQL's protocol as psycopg needs for a statement, with answers in the binary format."""

    OIDS: ClassVar[dict[pa.DataType, int]] = {pa.timestamp("us", tz="UTC"): 1184, pa.string(): 25, pa.float64(): 701}
    LIST = 1022
    """An array of float8."""

    @override
    def handle(self) -> None:
        while (size := self.number()) == 8:  # "may I use SSL?"
            self.rfile.read(size - 4)
            self.wfile.write(b"N")
        self.rfile.read(size - 4)
        self.send(b"R", struct.pack("!i", 0))
        for setting in (b"client_encoding\0UTF8\0", b"server_version\x0018.0\0", b"TimeZone\0UTC\0"):
            self.send(b"S", setting)
        self.send(b"Z", b"I")
        sql = ""
        while (kind := self.rfile.read(1)) not in {b"", b"X"}:
            body = self.rfile.read(self.number() - 4)
            if kind == b"P":
                sql = body.split(b"\0")[1].decode()
            self.reply(kind, answer_to(sql))

    def number(self) -> int:
        """Reads a message's length."""
        return struct.unpack("!i", self.rfile.read(4))[0]

    def reply(self, kind: bytes, answer: pa.Table | None) -> None:
        """Answers one message; a statement sent by itself (``Q``) is a setting."""
        match kind:
            case b"P":
                self.send(b"1")
            case b"B":
                self.send(b"2")
            case b"D" if answer is not None:
                self.describe(answer)
            case b"D":
                self.send(b"n")
            case b"E" if answer is not None:
                for row in answer.to_pylist():
                    values = [self.binary(v) for v in row.values()]
                    fields = b"".join(struct.pack("!i", len(v)) + v for v in values)
                    self.send(b"D", struct.pack("!h", len(values)) + fields)
                self.send(b"C", f"SELECT {answer.num_rows}\0".encode())
            case b"E" | b"Q":
                self.send(b"C", b"SET\0")
        if kind in {b"S", b"Q"}:
            self.send(b"Z", b"I")

    def describe(self, answer: pa.Table) -> None:
        """Names the columns and their types."""
        fields = b"".join(
            f.name.encode() + b"\0" + struct.pack("!ihihih", 0, 0, self.OIDS.get(f.type, self.LIST), -1, -1, 1)
            for f in answer.schema
        )
        self.send(b"T", struct.pack("!h", answer.num_columns) + fields)

    def binary(self, value: object) -> bytes:
        """A value in PostgreSQL's binary format."""
        match value:
            case dt.datetime():
                since = value - dt.datetime(2000, 1, 1, tzinfo=dt.timezone.utc)
                return struct.pack("!q", since // dt.timedelta(microseconds=1))
            case float():
                return struct.pack("!d", value)
            case list():
                items = b"".join(struct.pack("!i", 8) + self.binary(v) for v in value)
                return struct.pack("!iiiii", 1, 0, self.OIDS[pa.float64()], len(value), 1) + items
            case _:
                return str(value).encode()

    def send(self, kind: bytes, body: bytes = b"") -> None:
        """Sends one message."""
        self.wfile.write(kind + struct.pack("!i", len(body) + 4) + body)


class Influx(BaseHTTPRequestHandler):
    """InfluxDB's SQL endpoint, which answers in Parquet."""

    def do_POST(self) -> None:
        """Answers a query."""
        sql = json.loads(self.rfile.read(int(self.headers["Content-Length"])))["q"]
        sink = io.BytesIO()
        pq.write_table(cast("pa.Table", answer_to(sql)), sink)
        self.send_response(200)
        self.send_header("Content-Length", str(len(sink.getvalue())))
        self.end_headers()
        self.wfile.write(sink.getvalue())


def main() -> None:
    """Serves both until the process is stopped."""
    postgres = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Postgres)
    influx = ThreadingHTTPServer(("127.0.0.1", 0), Influx)
    threading.Thread(target=postgres.serve_forever, daemon=True).start()
    print(json.dumps({"postgres": postgres.server_address[1], "influx": influx.server_address[1]}), flush=True)
    influx.serve_forever()


if __name__ == "__main__":
    main()
