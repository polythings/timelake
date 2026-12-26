"""InfluxDB 3 Core: line protocol over HTTP (``/api/v3/write_lp``), SQL over Arrow Flight, as its Python client asks.

Any InfluxDB 3 Core server works (``infra/servers.sh`` starts two: ``BENCH_INFLUXDB_URL`` for tuned runs,
``BENCH_INFLUXDB_DEFAULTS_URL`` for default ones). Each dataset gets a database ``bench_<dataset>`` that a run
deletes and recreates. A write is acknowledged once the server's WAL is flushed (every second).
"""

from __future__ import annotations

import gzip
import http
import http.client
import json
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, override

import pyarrow as pa
import pyarrow.compute as pc

from timebench.exporters import write_batches
from timebench.systems import UNKNOWN, Exporter, Runner, System, database_name, server_versions
from timebench.targets import Tuning

if TYPE_CHECKING:
    from collections.abc import Callable

    from pyarrow import flight

    from timebench.targets import Place, StorageStats
    from timebench.workloads import TableSpec

BATCH_LINES = 50_000
WRITERS = 4
"""Concurrent write requests."""


Text = pa.Array | pa.ChunkedArray | str


def join(*parts: Text, sep: str = "") -> pa.ChunkedArray:
    """Strings joined row by row (strings stand for the same value in every row); null if any part is null."""
    return pc.call_function("binary_join_element_wise", [*parts, sep])


def replace(values: Text, pattern: str, replacement: str) -> pa.ChunkedArray:
    """Every ``pattern`` replaced, row by row."""
    return pc.call_function("replace_substring", [values], pc.ReplaceSubstringOptions(pattern, replacement))


def escape_tag(values: pa.ChunkedArray) -> pa.ChunkedArray:
    """Line protocol escaping for tag values: commas, equals signs and spaces."""
    for ch in (",", "=", " "):
        values = replace(values, ch, "\\" + ch)
    return values


def field_text(column: pa.ChunkedArray) -> pa.ChunkedArray:
    """A field's values in line protocol: integers with ``i``, floats as they are, strings quoted."""
    t = column.type
    if pa.types.is_integer(t):
        return join(column.cast(pa.string()), "i")
    if pa.types.is_floating(t):
        return column.cast(pa.string())
    if pa.types.is_boolean(t):
        return pc.call_function("if_else", [column, "true", "false"])
    quoted = replace(replace(column.cast(pa.string()), "\\", "\\\\"), '"', '\\"')
    return join('"', quoted, '"')


def line_protocol(table: str, data: pa.Table, spec: TableSpec) -> pa.ChunkedArray:
    """One line per row: ``table,<tags> <fields> <microseconds>``; null fields are left out of the line.

    The series key columns are the tags; a dimension table's first column is (one series per row, at the epoch).
    A row whose fields are all null has no line: a point needs a field.
    """
    keys = spec.series_key if spec.time_column else (data.schema.names[0],)
    tags = [join(f"{c}=", escape_tag(data[c].cast(pa.string()))) for c in keys]
    fields = []
    for name in data.schema.names:
        if name not in keys and name != spec.time_column:
            column = data[name]
            null = pc.call_function("is_null", [column])
            fields.append(pc.call_function("if_else", [null, "", join(f",{name}=", field_text(column))]))
    if spec.time_column:
        micros = data[spec.time_column].cast(pa.timestamp("us")).cast(pa.int64()).cast(pa.string())
    else:
        micros = pa.chunked_array([["0"] * data.num_rows], pa.string())
    field_set = pc.call_function("utf8_slice_codeunits", [join(*fields)], pc.SliceOptions(1))  # not the first comma
    lines = join(join(table, *tags, sep=","), field_set, micros, sep=" ")
    return lines.filter(pc.call_function("not_equal", [field_set, ""]))


class RefusedError(RuntimeError):
    """The server answered a request with an error status."""

    def __init__(self, what: str, status: int, message: str) -> None:
        super().__init__(f"{what}: HTTP {status}: {message}")
        self.status = status


class InfluxDB3(System):
    """InfluxDB 3 Core.

    Tables are created on write: the series key columns are tags, the rest fields; InfluxDB keeps one row per series
    and time (the last written). Dimension tables have no time: their rows are written at the epoch, each its own
    series (the first column a tag). Writes are batched and sent by a few concurrent requests, as InfluxData's docs
    suggest for throughput; Core has no compaction, so maintenance is a no-op.

    Default: as shipped, tables created by the first write. Tuned: the query file limit raised (its server: by
    default a query may read at most 432 Parquet files, about 3 days of data in 10-minute files), and each
    time-series table created up front with a last value cache keyed by its series key, which the tuned latest-value
    queries (``[influxdb3 tuned]``) read with ``last_cache()``.
    """

    name = "influxdb3"
    title = "InfluxDB 3 Core"
    readers = ("influxdb3",)
    exporters = ("influxdb3",)
    tunings = (Tuning.TUNED, Tuning.DEFAULT)
    server = True
    libraries = ("pyarrow.flight",)

    def __init__(self, place: Place, namespace: str) -> None:
        super().__init__(place, namespace)
        self.database = database_name(place)

    @property
    def url(self) -> str:
        """The server of this tuning."""
        return server_url(self.place)

    def request(
        self, method: str, path: str, body: bytes | None = None, headers: dict[str, str] | None = None
    ) -> bytes:
        """One HTTP request to this tuning's server."""
        return request(self.url, method, path, body, headers)

    @override
    def server_name(self) -> str:
        return self.name if self.tuned else f"{self.name}-defaults"

    @override
    def reset(self) -> None:
        self.place.clear()
        try:
            self.request("DELETE", f"/api/v3/configure/database?db={self.database}")
        except RefusedError as e:
            if e.status != http.HTTPStatus.NOT_FOUND:
                raise
        body = json.dumps({"db": self.database}).encode()
        self.request("POST", "/api/v3/configure/database", body, {"Content-Type": "application/json"})

    @override
    def create(self, spec: TableSpec, schema: pa.Schema) -> None:
        super().create(spec, schema)  # the default's tables are created by the first write
        if not (self.tuned and spec.time_column):
            return
        json_headers = {"Content-Type": "application/json"}
        fields = [
            {"name": f.name, "type": influx_type(f.type)}
            for f in schema
            if f.name not in spec.series_key and f.name != spec.time_column
        ]
        table = {"db": self.database, "table": spec.name, "tags": list(spec.series_key), "fields": fields}
        self.request("POST", "/api/v3/configure/table", json.dumps(table).encode(), json_headers)
        keys = list(spec.series_key)
        cache = {"db": self.database, "table": spec.name, "name": f"{spec.name}_last", "key_columns": keys}
        self.request("POST", "/api/v3/configure/last_cache", json.dumps(cache).encode(), json_headers)

    @override
    def append(self, table: str, data: pa.Table) -> None:
        lines = line_protocol(table, data, self.specs[table])
        path = f"/api/v3/write_lp?db={self.database}&precision=microsecond"
        headers = {"Content-Encoding": "gzip", "Content-Type": "text/plain; charset=utf-8"}

        def send(start: int) -> None:
            batch = lines.slice(start, BATCH_LINES).to_pylist()
            self.request("POST", path, gzip.compress(("\n".join(batch) + "\n").encode(), 1), headers)

        with ThreadPoolExecutor(WRITERS) as pool:
            list(pool.map(send, range(0, len(lines), BATCH_LINES)))

    @override
    def maintain(self) -> None:
        pass  # Core has no compaction (InfluxData's docs point to Enterprise for it)

    @override
    def state(self) -> dict[str, Any]:
        tables = list(self.specs) or self.place.load_state()["tables"]
        return {"database": self.database, "url": self.url, "tables": tables}

    @override
    def stats(self) -> StorageStats:
        sql = "SELECT count(*) AS files, sum(size_bytes) AS bytes FROM system.parquet_files"
        files = sql_client(self.url, self.database)(sql)
        n = int(files["files"][0].as_py() or 0) if files.num_rows else 0
        size = int(files["bytes"][0].as_py() or 0) if files.num_rows else 0
        return {"objects": n, "bytes": size, "data_files": n, "data_bytes": size, "expiring_bytes": 0}

    @override
    def unanswered(self, sql: str) -> str | None:
        text = sql.replace("'", "''")
        known = sql_client(self.url, self.database, timeout=10)(
            "SELECT phase, running, end2end_duration FROM system.queries"
            f" WHERE query_text = '{text}' ORDER BY issue_time DESC LIMIT 1"
        )
        if not known.num_rows:
            return "it doesn't know the query"
        if known["running"][0].as_py():
            return "running"
        nanoseconds = known["end2end_duration"].cast(pa.duration("ns")).cast(pa.int64())[0].as_py()
        return f"ended after {nanoseconds / 1e9:.1f} s ({known['phase'][0].as_py()})"

    @override
    @classmethod
    def version(cls, place: Place) -> dict[str, str]:
        def ask() -> dict[str, str]:
            info = json.loads(request(server_url(place), "GET", "/ping"))
            return {"influxdb3": str(info.get("version", UNKNOWN))}

        return server_versions(ask, ("influxdb3",), (RefusedError,))

    @override
    @classmethod
    def open_reader(cls, reader: str, place: Place, state: dict[str, Any]) -> Runner:
        return sql_client(state["url"], state["database"])

    @override
    @classmethod
    def open_exporter(cls, reader: str, place: Place, state: dict[str, Any]) -> Exporter:
        """Arrow batches over Flight, written by this process: over HTTP, Parquet answers now and then don't come."""
        ask = sql_stream(state["url"], state["database"])

        def write(select: str, destination: str, file_format: str) -> None:
            answer = ask(select).to_reader()
            # InfluxDB's times have no zone, and its tags are dictionaries.
            fields = [pa.field(f.name, plain_type(f.type)) for f in answer.schema]
            schema = pa.schema(fields)
            write_batches(place, destination, file_format, schema, (batch.cast(schema) for batch in answer))

        return write


def influx_type(t: pa.DataType) -> str:
    """A field's type as InfluxDB's table API names it."""
    if pa.types.is_integer(t):
        return "int64"
    if pa.types.is_floating(t):
        return "float64"
    if pa.types.is_boolean(t):
        return "bool"
    return "utf8"


def server_url(place: Place) -> str:
    """The server of a place's tuning."""
    config = place.config
    return config.influxdb_url if place.tuning == Tuning.TUNED else config.influxdb_defaults_url


def request(
    base: str, method: str, path: str, body: bytes | None = None, headers: dict[str, str] | None = None
) -> bytes:
    """One HTTP request to a server; raises with the server's message on an error status."""
    url = urllib.parse.urlsplit(base)
    conn = http.client.HTTPConnection(url.hostname or "localhost", url.port or 80, timeout=600)
    try:
        conn.request(method, path, body, headers or {})
        response = conn.getresponse()
        data = response.read()
    finally:
        conn.close()
    if response.status >= 300:
        raise RefusedError(f"{method} {path.partition('?')[0]}", response.status, data.decode(errors="replace")[:300])
    return data


def plain_type(t: pa.DataType) -> pa.DataType:
    """A column's type as an export writes it."""
    if pa.types.is_timestamp(t):
        return pa.timestamp("us", tz="UTC")
    return t.value_type if pa.types.is_dictionary(t) else t


def sql_client(url: str, database: str, timeout: float | None = None) -> Callable[[str], pa.Table]:
    """Connects to the server at ``url``: a function that runs SQL there and takes the answer in Arrow batches.

    ``timeout``: the most seconds that an answer may take.
    """
    ask = sql_stream(url, database, timeout)
    return lambda sql: ask(sql).read_all()


def sql_stream(url: str, database: str, timeout: float | None = None) -> Callable[[str], flight.FlightStreamReader]:
    """The same, with an answer that is still arriving."""
    from pyarrow import flight

    address = urllib.parse.urlsplit(url)
    client = flight.FlightClient(f"grpc+tcp://{address.hostname}:{address.port}")
    client.wait_for_available()

    def query(sql: str) -> flight.FlightStreamReader:
        ticket = json.dumps({"database": database, "sql_query": sql, "query_type": "sql"})
        return client.do_get(flight.Ticket(ticket.encode()), flight.FlightCallOptions(timeout=timeout))

    return query
