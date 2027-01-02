"""Stand-ins for the database servers: they answer the queries of ``SQL``, and nothing else.

``python stand_ins.py`` serves PostgreSQL's protocol, InfluxDB's Arrow Flight, and IoTDB's sessions, and prints their
ports. The files that ClickHouse and QuestDB make over HTTP are only for ``test_export.py``.
"""

from __future__ import annotations

import datetime as dt
import http.server
import io
import json
import socketserver
import struct
import threading
import urllib.parse
from typing import TYPE_CHECKING, ClassVar, override

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
from iotdb.thrift.common.ttypes import TSStatus
from iotdb.thrift.rpc import IClientRPCService
from iotdb.thrift.rpc.ttypes import TSExecuteStatementResp, TSFetchResultsResp, TSOpenSessionResp
from pyarrow import flight
from thrift.protocol import TBinaryProtocol
from thrift.server import TServer
from thrift.transport import TSocket, TTransport

if TYPE_CHECKING:
    from iotdb.thrift.rpc.ttypes import TSExecuteStatementReq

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


def file_of(answer: pa.Table, file_format: str) -> bytes:
    """An answer as a file: ``parquet``, or ``csv`` with a header."""
    out = io.BytesIO()
    if file_format == "parquet":
        pq.write_table(answer, out)
    else:
        pacsv.write_csv(answer, out)
    return out.getvalue()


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
            if kind == b"Q":
                sql = body.rstrip(b"\0").decode()
            if kind in {b"E", b"Q"} and sql.startswith("COPY ("):
                self.copy(sql)
                if kind == b"Q":
                    self.send(b"Z", b"I")
                continue
            nothing = sql.endswith(" LIMIT 0")
            answer = answer_to(sql.removesuffix(" LIMIT 0"))
            self.reply(kind, answer.slice(0, 0) if answer and nothing else answer)

    def copy(self, sql: str) -> None:
        """Sends an answer as CSV, a few bytes at a time: a piece needn't end where a row does."""
        answer = answer_to(sql.removeprefix("COPY (").removesuffix(") TO STDOUT (FORMAT csv, HEADER)"))
        assert answer is not None, sql
        rows = file_of(answer, "csv")
        self.send(b"H", struct.pack("!bh", 0, answer.num_columns) + b"\0\0" * answer.num_columns)
        for start in range(0, len(rows), 7):
            self.send(b"d", rows[start : start + 7])
        self.send(b"c")
        self.send(b"C", f"COPY {answer.num_rows}\0".encode())

    def number(self) -> int:
        """Reads a message's length."""
        return struct.unpack("!i", self.rfile.read(4))[0]

    def reply(self, kind: bytes, answer: pa.Table | None) -> None:
        """Answers one message; a statement sent by itself (``Q``) is a setting, or asks only for the columns."""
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
            case b"Q" if answer is not None:
                self.describe(answer)
                self.send(b"C", b"SELECT 0\0")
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


class Influx(flight.FlightServerBase):
    """InfluxDB's Flight service, which takes a query as a ticket."""

    @override
    def do_get(self, context: flight.ServerCallContext, ticket: flight.Ticket) -> flight.RecordBatchStream:
        return flight.RecordBatchStream(answer_to(json.loads(ticket.ticket)["sql_query"]))


class IoTDB:
    """IoTDB's sessions: rows come in blocks of two, the first with the answer and the others when asked for."""

    KINDS: ClassVar[dict[pa.DataType, tuple[int, str, int, str]]] = {
        pa.timestamp("us", tz="UTC"): (8, "TIMESTAMP", 2, ">i8"),
        pa.float64(): (4, "DOUBLE", 2, ">f8"),
    }
    """A type's number, its name, how a column of it is encoded, and its numbers."""
    TEXT = (11, "STRING", 3, "")

    def __init__(self) -> None:
        self.rest: list[bytes] = []

    def openSession(self, _: object) -> TSOpenSessionResp:  # noqa: N802 (the protocol's name)
        return TSOpenSessionResp(TSStatus(200), 3, 1)

    def requestStatementId(self, _: int) -> int:  # noqa: N802 (the protocol's name)
        return 1

    def executeQueryStatementV2(self, request: TSExecuteStatementReq) -> TSExecuteStatementResp:  # noqa: N802 (the protocol's name)
        answer = answer_to(request.statement or "")
        if answer is None:
            return TSExecuteStatementResp(TSStatus(701, message="Unknown statement"))
        kinds = [self.KINDS.get(t, self.TEXT)[1] for t in answer.schema.types]
        first, *self.rest = [self.block(answer.slice(at, 2)) for at in range(0, max(answer.num_rows, 1), 2)]
        return TSExecuteStatementResp(
            TSStatus(200),
            queryId=1,
            columns=answer.schema.names,
            dataTypeList=kinds,
            queryResult=[first],
            moreData=bool(self.rest),
        )

    def fetchResultsV2(self, _: object) -> TSFetchResultsResp:  # noqa: N802 (the protocol's name)
        block = self.rest.pop(0)
        return TSFetchResultsResp(TSStatus(200), True, True, queryResult=[block], moreData=bool(self.rest))

    def block(self, rows: pa.Table) -> bytes:
        """Rows as the server serializes them."""
        kinds = [self.KINDS.get(t, self.TEXT) for t in rows.schema.types]
        head = struct.pack(">i", len(kinds)) + bytes(k[0] for k in kinds) + struct.pack(">i", rows.num_rows)
        times = b"\0" + bytes(8 * rows.num_rows)
        return head + bytes([2, *(k[2] for k in kinds)]) + times + b"".join(map(self.column, rows.columns, kinds))

    def column(self, values: pa.ChunkedArray, kind: tuple[int, str, int, str]) -> bytes:
        """A column without nulls."""
        if kind == self.TEXT:
            texts = [str(v).encode() for v in values.to_pylist()]
            return b"\0" + b"".join(struct.pack(">i", len(t)) + t for t in texts)
        if pa.types.is_timestamp(values.type):
            values = values.cast(pa.timestamp("ms", tz="UTC")).cast(pa.int64())
        return b"\0" + values.to_numpy().astype(kind[3]).tobytes()


def serve_iotdb() -> int:
    """Serves IoTDB's sessions in a thread; the port."""
    socket = TSocket.TServerSocket("127.0.0.1", 0)
    socket.listen()
    server = TServer.TThreadedServer(
        IClientRPCService.Processor(IoTDB()),
        socket,
        TTransport.TFramedTransportFactory(),
        TBinaryProtocol.TBinaryProtocolAcceleratedFactory(),
        daemon=True,
    )
    vars(socket)["listen"] = lambda: None  # it listens already
    threading.Thread(target=server.serve, daemon=True).start()
    assert socket.handle
    return socket.handle.getsockname()[1]


class Files(http.server.BaseHTTPRequestHandler):
    """The files that ClickHouse and QuestDB make of a query, sent in chunks as they send them."""

    protocol_version = "HTTP/1.1"
    asked: ClassVar[list[dict[str, str]]] = []
    """The parameters of every request for a file."""

    @override
    def log_message(self, format: str, *args: object) -> None:
        pass

    @property
    def parameters(self) -> dict[str, str]:
        """What the address asks for."""
        return dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(self.path).query))

    def do_GET(self) -> None:
        """QuestDB's ``/exp``."""
        assert self.path.startswith("/exp?")
        self.file(self.parameters["query"], self.parameters["fmt"])

    def do_POST(self) -> None:
        """A statement to ClickHouse: what its client asks when it connects, or a query for a file."""
        sql = self.rfile.read(int(self.headers["Content-Length"])).decode()
        if "version()" in sql:
            self.chunks(b"26.8.28.14\tUTC\n")
        elif "system.settings" in sql:
            self.chunks(b"")
        elif " AS check" in sql:
            self.chunks(b"\x01\x01\x05check\x05UInt8\x01")
        else:
            query, _, file_format = sql.rpartition("\n FORMAT ")
            self.file(query, {"Parquet": "parquet", "CSVWithNames": "csv"}[file_format])

    def file(self, sql: str, file_format: str) -> None:
        """Answers with the rows of a query."""
        self.asked.append(self.parameters)
        answer = answer_to(sql)
        assert answer is not None, sql
        self.chunks(file_of(answer, file_format))

    def chunks(self, body: bytes) -> None:
        """Sends a body whose length isn't said before."""
        self.send_response(200)
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()
        for start in range(0, len(body), 100):
            piece = body[start : start + 100]
            self.wfile.write(f"{len(piece):x}\r\n".encode() + piece + b"\r\n")
        self.wfile.write(b"0\r\n\r\n")


def main() -> None:
    """Serves them until the process is stopped."""
    postgres = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Postgres)
    influx = Influx("grpc+tcp://127.0.0.1:0")
    threading.Thread(target=postgres.serve_forever, daemon=True).start()
    print(
        json.dumps({"postgres": postgres.server_address[1], "influx": influx.port, "iotdb": serve_iotdb()}), flush=True
    )
    influx.serve()


if __name__ == "__main__":
    main()
