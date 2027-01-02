"""Apache IoTDB in its table model, loaded and read over its native session protocol (the ``apache-iotdb`` client).

``infra/servers.sh up iotdb`` starts a server from the project's archive; ``BENCH_IOTDB`` names another. Its
open-source edition keeps data on local disk.

Its tables have a ``TIME`` column, ``TAG`` columns that name the device, ``ATTRIBUTE`` columns that describe it, and
``FIELD`` columns with what was measured. Rows with the same tags and time replace each other. Tags and attributes are
strings, and every table has a time, so a table of devices gets one that is always 0.

* default: the workload's tables as they are, with the series key as the tag.
* tuned: what describes a device is also in the tables of its readings, as attributes, as the docs model it, so that
  queries about a group of devices need no join. Queries for the newest rows use ``last_by``, which the cache of last
  values can answer.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, override

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from timebench.meta import version
from timebench.systems import UNKNOWN, Runner, System, database_name, server_storage, server_versions
from timebench.targets import Tuning

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

    from iotdb.thrift.rpc.IClientRPCService import Client

    from timebench.config import BenchConfig
    from timebench.targets import Place, StorageStats
    from timebench.workloads import TableSpec

TABLET_ROWS = 10_000
"""The rows of one insert request."""
FETCH_ROWS = 5_000
"""The rows a client asks for at a time: what the Python client does."""
TIMEOUT_MS = 24 * 3600 * 1000
"""The server ends a query after 60 s unless the client says otherwise; the harness has its own limit."""
TAG, FIELD, ATTRIBUTE = 0, 1, 2
"""What a column is, as the protocol numbers it."""
SQL_TYPES = {
    pa.bool_(): "BOOLEAN",
    pa.int16(): "INT32",
    pa.int32(): "INT32",
    pa.int64(): "INT64",
    pa.float32(): "FLOAT",
    pa.float64(): "DOUBLE",
    pa.string(): "STRING",
    pa.large_string(): "STRING",
}
CODES = {"BOOLEAN": 0, "INT32": 1, "INT64": 2, "FLOAT": 3, "DOUBLE": 4, "TEXT": 5, "TIMESTAMP": 8, "STRING": 11}
"""The protocol's numbers of the types."""
NUMBERS = {"BOOLEAN": "?", "INT32": ">i4", "INT64": ">i8", "FLOAT": ">f4", "DOUBLE": ">f8"}
ARROW = {
    "BOOLEAN": pa.bool_(),
    "INT32": pa.int32(),
    "INT64": pa.int64(),
    "FLOAT": pa.float32(),
    "DOUBLE": pa.float64(),
    "TIMESTAMP": pa.timestamp("ms", tz="UTC"),
    "TEXT": pa.string(),
    "STRING": pa.string(),
}


@dataclass(frozen=True)
class Column:
    """A column of an IoTDB table."""

    name: str
    type: str
    category: int = FIELD

    def ddl(self) -> str:
        """Its part of ``CREATE TABLE``."""
        return f'"{self.name}" {self.type} {("TAG", "FIELD", "ATTRIBUTE")[self.category]}'


def columns_of(schema: pa.Schema, tags: Sequence[str], *, describes: bool) -> list[Column]:
    """The columns of a table but its time, tags first. Those strings that describe a device are attributes."""
    columns = [Column(tag, "STRING", TAG) for tag in tags]
    for field in schema:
        if field.name in tags or pa.types.is_timestamp(field.type):
            continue
        if field.type not in SQL_TYPES:
            msg = f"no IoTDB type for {field.type}"
            raise TypeError(msg)
        kind = SQL_TYPES[field.type]
        columns.append(Column(field.name, kind, ATTRIBUTE if describes and kind == "STRING" else FIELD))
    return columns


@dataclass(frozen=True)
class Blocks:
    """A query's whole answer as the server sent it: serialized blocks of columns. ``arrow`` decodes them later."""

    names: list[str]
    types: list[str]
    at: list[int]
    """Where each column is in the blocks."""
    blocks: list[bytes]

    def arrow(self) -> pa.Table:
        """The answer as an Arrow table."""
        decoded = [decode(block) for block in self.blocks]
        columns = [
            pa.chunked_array([arrow_array(block[i], t) for block in decoded], ARROW[t])
            for i, t in zip(self.at, self.types, strict=True)
        ]
        return pa.Table.from_arrays(columns, names=self.names)


Decoded = tuple[np.ndarray, "np.ndarray | None"]
"""A column's values, and which of its rows are null. A null row has no value, except in a column of booleans."""


def decode(block: bytes) -> list[Decoded]:
    """The columns of a serialized block, without its time column, which queries of tables leave empty."""
    at = 0

    def take(dtype: str, count: int) -> np.ndarray:
        nonlocal at
        values = np.frombuffer(block, dtype, count, at)
        at += values.nbytes
        return values

    def bits(rows: int) -> np.ndarray:
        return np.unpackbits(take("u1", (rows + 7) // 8), count=rows).astype(bool)

    def column(encoding: int, kind: int, rows: int) -> Decoded:
        if encoding == 4:  # one value for all rows
            values, nulls = column(int(take("u1", 1)[0]), kind, 1)
            return np.repeat(values, rows), None if nulls is None else np.repeat(nulls, rows)
        nulls = bits(rows) if take("u1", 1)[0] else None
        if encoding == 0:
            return bits(rows), nulls
        present = rows if nulls is None else int(rows - nulls.sum())
        if encoding == 3:
            texts = np.empty(present, object)
            for i in range(present):
                texts[i] = take("u1", int(take(">i4", 1)[0])).tobytes().decode()
            return texts, nulls
        sizes = {1: (">f4" if kind == CODES["FLOAT"] else ">i4"), 2: (">f8" if kind == CODES["DOUBLE"] else ">i8")}
        return take(sizes[encoding], present), nulls

    count = int(take(">i4", 1)[0])
    kinds = take("u1", count).tolist()
    rows = int(take(">i4", 1)[0])
    encodings = take("u1", count + 1).tolist()
    column(encodings[0], CODES["INT64"], rows)
    return [column(e, k, rows) for e, k in zip(encodings[1:], kinds, strict=True)]


def arrow_array(column: Decoded, kind: str) -> pa.Array:
    """A decoded column as an Arrow array."""
    values, nulls = column
    if nulls is not None and kind != "BOOLEAN":
        full = np.zeros(len(nulls), values.dtype)
        full[~nulls] = values
        values = full
    if values.dtype != object:
        values = values.astype(values.dtype.newbyteorder("="))
    return pa.array(values, pa.int64() if kind == "TIMESTAMP" else ARROW[kind], mask=nulls).cast(ARROW[kind])


def strings(column: pa.Array) -> bytes:
    """Texts as the protocol has them: each after its length in 4 bytes. A null is an empty text."""
    encoded = pc.fill_null(column.cast(pa.string()), "").dictionary_encode()
    texts = encoded.dictionary.cast(pa.binary())
    sizes = pc.call_function("binary_length", [texts]).to_numpy(zero_copy_only=False).astype(">i4")
    prefixes = pa.Array.from_buffers(pa.binary(4), len(texts), [None, pa.py_buffer(sizes.tobytes())])
    joined = pc.call_function("binary_join_element_wise", [prefixes.cast(pa.binary()), texts, pa.scalar(b"")]).take(
        encoded.indices
    )
    return b"".join(joined.to_pylist())


def tablet(columns: list[Column], rows: pa.RecordBatch) -> bytes:
    """The values of an insert request: column after column, then which rows of each are null."""
    values, nulls = [], []
    for column in columns:
        array = rows.column(column.name)
        if column.type == "STRING":
            values.append(strings(array))
        else:
            filled = pc.fill_null(array, pa.scalar(0).cast(array.type)) if array.null_count else array
            values.append(filled.to_numpy(zero_copy_only=False).astype(NUMBERS[column.type]).tobytes())
        if array.null_count:
            missing = np.packbits(array.is_null().to_numpy(zero_copy_only=False), bitorder="little").tobytes()
            nulls.append(b"\1" + missing.ljust(rows.num_rows // 8 + 1, b"\0"))
        else:
            nulls.append(b"\0")
    return b"".join(values + nulls)


class Connection:
    """A session of the native protocol in the table model, on the classes that IoTDB's Python client generates."""

    def __init__(self, config: BenchConfig, database: str | None = None) -> None:
        from iotdb.thrift.rpc.IClientRPCService import Client
        from iotdb.thrift.rpc.ttypes import TSOpenSessionReq
        from thrift.protocol import TBinaryProtocol
        from thrift.transport import TSocket, TTransport

        host, _, port = config.iotdb.rpartition(":")
        self.transport = TTransport.TFramedTransport(TSocket.TSocket(host, int(port)))
        self.transport.open()
        self.client: Client = Client(TBinaryProtocol.TBinaryProtocolAccelerated(self.transport))
        about = {"version": "V_1_0", "sql_dialect": "table"} | ({"db": database} if database else {})
        opened = self.client.openSession(
            TSOpenSessionReq(client_protocol=2, username="root", password="root", zoneId="UTC", configuration=about)  # noqa: S106 (as shipped)
        )
        check(opened.status)
        self.session: int = opened.sessionId
        self.statement: int = self.client.requestStatementId(self.session)

    def close(self) -> None:
        """Ends the session."""
        self.transport.close()

    def execute(self, sql: str) -> None:
        """Runs a statement without an answer."""
        from iotdb.thrift.rpc.ttypes import TSExecuteStatementReq

        check(self.client.executeUpdateStatementV2(TSExecuteStatementReq(self.session, sql, self.statement)).status)

    def query(self, sql: str) -> Blocks:
        """Sends a query and takes its whole answer."""
        from iotdb.thrift.rpc.ttypes import TSExecuteStatementReq, TSFetchResultsReq

        request = TSExecuteStatementReq(self.session, sql, self.statement, FETCH_ROWS, TIMEOUT_MS)
        answer = self.client.executeQueryStatementV2(request)
        check(answer.status)
        blocks, more = list(answer.queryResult or []), answer.moreData
        while more:
            part = self.client.fetchResultsV2(
                TSFetchResultsReq(self.session, sql, FETCH_ROWS, answer.queryId, True, TIMEOUT_MS, self.statement)
            )
            check(part.status)
            blocks += part.queryResult or []
            more = part.moreData
        at = answer.columnIndex2TsBlockColumnIndexList
        return Blocks(answer.columns, answer.dataTypeList, at or list(range(len(answer.columns))), blocks)

    def insert(self, table: str, columns: list[Column], rows: pa.RecordBatch, times: np.ndarray) -> None:
        """Writes rows; a device's are in the order of their times (epoch milliseconds)."""
        from iotdb.thrift.rpc.ttypes import TSInsertTabletReq

        request = TSInsertTabletReq(
            self.session,
            table,
            [c.name for c in columns],
            tablet(columns, rows),
            times.astype(">i8").tobytes(),
            [CODES[c.type] for c in columns],
            rows.num_rows,
            isAligned=False,
            writeToTable=True,
            columnCategories=[c.category for c in columns],
        )
        check(self.client.insertTablet(request))


def check(status: Any) -> None:  # noqa: ANN401 (a generated class without types)
    """Raises what a request's status says, if it failed."""
    from iotdb.utils.rpc_utils import verify_success

    verify_success(status)


def by_device(data: pa.Table, tags: Sequence[str], time_column: str | None) -> tuple[pa.Table, np.ndarray]:
    """The rows with those of a device beside each other, by time, and their times in epoch milliseconds.

    The server stores them that way: it takes them faster than in the order of their times alone (decision 85).
    """
    if time_column is None:
        return data, np.zeros(data.num_rows, np.int64)
    data = data.sort_by([(column, "ascending") for column in (*tags, time_column)])
    return data, pc.cast(data[time_column].cast(pa.timestamp("ms", tz="UTC")), pa.int64()).to_numpy()


class IoTDB(System):
    """Apache IoTDB."""

    name = "iotdb"
    title = "Apache IoTDB"
    readers = ("iotdb",)
    libraries = (
        "iotdb.thrift.rpc.IClientRPCService",
        "iotdb.utils.rpc_utils",
        "thrift.protocol.TBinaryProtocol",
        "thrift.protocol.TBase",
        "thrift.protocol.fastbinary",
        "encodings.idna",  # a socket's address
        "thrift.transport.TSocket",
    )
    server = True
    tunings = (Tuning.TUNED, Tuning.DEFAULT)

    def __init__(self, place: Place, namespace: str) -> None:
        super().__init__(place, namespace)
        self.columns: dict[str, list[Column]] = {}
        self.devices: pa.Table | None = None
        """A tuned run's table of devices, as attributes: the tag first, all strings."""
        self.described: dict[str, set[str]] = {}
        """Devices whose attributes each table has."""
        self._conn: Connection | None = None

    @property
    def database(self) -> str:
        """The database of this dataset."""
        return database_name(self.place)

    @property
    def conn(self) -> Connection:
        """The writer's session."""
        if self._conn is None:
            self._conn = Connection(self.place.config)
            self._conn.execute(f"CREATE DATABASE IF NOT EXISTS {self.database}")
            self._conn.execute(f"USE {self.database}")
        return self._conn

    @override
    def reset(self) -> None:
        self.place.clear()
        self.conn.execute(f"DROP DATABASE IF EXISTS {self.database}")
        self.conn.close()
        self._conn = None

    @override
    def create(self, spec: TableSpec, schema: pa.Schema) -> None:
        super().create(spec, schema)
        tags = spec.series_key or schema.names[:1]
        columns = columns_of(schema, tags, describes=spec.time_column is None)
        if self.tuned and spec.time_column and len(tags) == 1:
            columns += [Column(name, "STRING", ATTRIBUTE) for name in self.attributes(columns)]
        self.columns[spec.name] = columns
        at = spec.time_column or "time"
        self.conn.execute(f'CREATE TABLE {spec.name} ("{at}" TIMESTAMP TIME, {", ".join(c.ddl() for c in columns)})')

    def attributes(self, columns: list[Column]) -> list[str]:
        """What the table of devices has besides the tag and what a table has itself."""
        about = next((c for name, c in self.columns.items() if self.specs[name].time_column is None), [])
        return [c.name for c in about[1:] if c.name not in {c.name for c in columns}]

    @override
    def run_statement(self, sql: str) -> None:
        self.conn.execute(sql)

    @override
    def append(self, table: str, data: pa.Table) -> None:
        spec, columns = self.specs[table], self.columns[table]
        if self.tuned and spec.time_column is None:
            texts = [data[c.name].cast(pa.string()) for c in columns]
            self.devices = pa.Table.from_arrays(texts, names=[c.name for c in columns])
        elif self.devices is not None:
            data, columns = self.describe(table, data, columns)
        data, times = by_device(data, [c.name for c in columns if c.category == TAG], spec.time_column)
        for rows, part in pieces(data, times):
            self.conn.insert(table, columns, rows, part)

    def describe(self, table: str, data: pa.Table, columns: list[Column]) -> tuple[pa.Table, list[Column]]:
        """Adds the attributes to rows if some of their devices have none in this table yet."""
        known, tag = self.described.setdefault(table, set()), columns[0].name
        new = set(data[tag].cast(pa.string()).unique().to_pylist()) - known
        own = [c for c in columns if c.category != ATTRIBUTE]
        if not new or self.devices is None:
            return data, own
        known |= new
        devices = self.devices.combine_chunks()
        at = pc.call_function("index_in", [data[tag].cast(pa.string())], pc.SetLookupOptions(devices.column(0)))
        for column in columns[len(own) :]:
            data = data.append_column(column.name, devices[column.name].take(at))
        return data, columns

    @override
    def maintain(self) -> None:
        self.conn.execute(f"FLUSH {self.database}")

    @override
    def state(self) -> dict[str, Any]:
        return {"database": self.database}

    @override
    def stats(self) -> StorageStats:
        """The size of the tables in the files on disk. ``information_schema.regions`` has an older size for a while."""
        usage = "SELECT sum(size_in_bytes) FROM information_schema.table_disk_usage"
        answer = self.conn.query(f"{usage} WHERE database = '{self.database}'").arrow()
        return server_storage(int(answer.column(0)[0].as_py() or 0))

    @override
    @classmethod
    def version(cls, place: Place) -> dict[str, str]:
        from thrift.transport.TTransport import TTransportException

        def ask() -> dict[str, str]:
            conn = Connection(place.config)
            answer = conn.query("SHOW VERSION").arrow()
            conn.close()
            return {"iotdb": str(answer.column(0)[0])}

        return {
            "apache-iotdb": version("apache-iotdb") or UNKNOWN,
            **server_versions(ask, ("iotdb",), (TTransportException,)),
        }

    @override
    @classmethod
    def open_reader(cls, reader: str, place: Place, state: dict[str, Any]) -> Runner:
        return Connection(place.config, state["database"]).query


def pieces(data: pa.Table, times: np.ndarray) -> Iterator[tuple[pa.RecordBatch, np.ndarray]]:
    """Rows in the size of insert requests, with their times."""
    at = 0
    for rows in data.combine_chunks().to_batches(TABLET_ROWS):
        yield rows, times[at : at + rows.num_rows]
        at += rows.num_rows
