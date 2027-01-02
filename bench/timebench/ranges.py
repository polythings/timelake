"""Which byte ranges a query for one customer asks the store for, and how many bytes come back.

``python -m timebench.ranges customer --set head-inline-bytes=16777216`` loads the customers' tables (workload
``tenants``) into the tests' S3 server in memory, reads all rows of the small and the middle customer with several
settings of the block cache, and prints a JSON line for each. That needs no bucket and no quiet machine, and says
nothing about time. The counts are the same each time, or within about 1% where the cache has to drop blocks: which ones
it drops depends on the order of the answers.
"""

from __future__ import annotations

import argparse
import io
import json
from typing import TYPE_CHECKING, NamedTuple, TypedDict, override

import pyarrow.parquet as pq

from timebench.config import key_values
from timebench.s3_memory import BUCKET, Bucket, Server
from timebench.workloads.tenants import LAYOUTS, Tenants

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping, Sequence

    from timebench.s3_memory import Answer, Request

ROOT = f"s3://{BUCKET}/lake"
CACHES: dict[str, dict[str, str]] = {
    "default": {},
    **{f"{kib} KiB blocks": {"timelake_cache_block_bytes": str(kib * 1024)} for kib in (256, 64, 16, 4)},
    "off": {"timelake_cache": "off"},
}
"""Storage options of the reader."""


class Read(NamedTuple):
    """One answer to a GET of an object."""

    key: str
    range: str
    """As asked for; empty: the whole object."""
    size: int


class Files(TypedDict):
    """The data files."""

    files: int
    file_bytes: int
    footer_bytes: list[int]
    """The smallest and the largest footer, page indexes included: what a first read from the end has to hold."""


class Counts(TypedDict):
    """What one query read."""

    cache: str
    customer: str
    rows: int
    requests: int
    read_bytes: int
    data_requests: int
    """Those of ``requests`` that read data files."""
    data_bytes: int
    ranges: list[str]
    """Those of the oldest data file, as an example."""


class Recorder(Bucket):
    """A bucket that notes what is read."""

    def __init__(self) -> None:
        super().__init__()
        self.reads: list[Read] = []

    @override
    def answer(self, request: Request, query: Mapping[str, str], headers: Mapping[str, str]) -> Answer:
        answer = super().answer(request, query, headers)
        if request.method == "GET" and not request.listing:
            asked = next((value for name, value in headers.items() if name.lower() == "range"), "")
            self.reads.append(Read(request.key, asked.removeprefix("bytes="), len(answer.body)))
        return answer


def load(workload: Tenants, options: dict[str, str], properties: Mapping[str, str]) -> None:
    """Writes the workload's tables, compacted."""
    import timelake

    lake = timelake.Lake(ROOT, storage_options=options)
    tables = {}
    for spec in workload.tables:
        tables[spec.name] = lake.create_table(
            f"{workload.namespace}.{spec.name}",
            workload.schema(spec.name),
            time_column=spec.time_column,
            series_key=list(spec.series_key),
            chunk=spec.chunk,
            properties=dict(properties),
        )
    for stage in workload.stages():
        for arrival in stage.arrivals:
            for name, rows in arrival:
                tables[name].append(rows)
    for table in tables.values():
        table.maintain()
    timelake.flush()


def is_data(key: str) -> bool:
    """Whether an object is a data file. Last-value indexes are Parquet files too, beside the metadata."""
    return key.endswith(".parquet") and "/metadata/" not in key


def data_files(bucket: Bucket) -> Files:
    """The files of a table that nothing has replaced a file of."""
    bodies = [body for key, body in bucket.objects.items() if is_data(key)]
    footers = [footer_bytes(body) for body in bodies]
    return {"files": len(bodies), "file_bytes": sum(map(len, bodies)), "footer_bytes": [min(footers), max(footers)]}


def footer_bytes(body: bytes) -> int:
    """The bytes after the last column of a Parquet file: bloom filters, page indexes, and the metadata."""
    metadata = pq.ParquetFile(io.BytesIO(body)).metadata
    ends = []
    for group in range(metadata.num_row_groups):
        for index in range(metadata.num_columns):
            column = metadata.row_group(group).column(index)
            start = min(filter(None, [column.dictionary_page_offset, column.data_page_offset]))
            ends.append(start + column.total_compressed_size)
    return len(body) - max(ends)


def counts(
    workload: Tenants, bucket: Recorder, reader: Mapping[str, dict[str, str]], customer: str, cache: str
) -> Counts:
    """Reads all rows of a customer with a new reader, which has nothing in its cache yet."""
    import timelake

    options = {**reader["storage_options"], **CACHES[cache]}
    lake = timelake.Lake(ROOT, storage_options=options, settings=reader["settings"])
    name = workload.chosen[customer]
    bucket.reads.clear()
    sql = f"SELECT * FROM {workload.table_of(name)} WHERE customer = '{name}'"
    rows = lake.sql(sql, namespace=workload.namespace).num_rows
    data = [read for read in bucket.reads if is_data(read.key)]
    first = min((read.key for read in data), default="")
    return {
        "cache": cache,
        "customer": customer,
        "rows": rows,
        "requests": len(bucket.reads),
        "read_bytes": sum(read.size for read in bucket.reads),
        "data_requests": len(data),
        "data_bytes": sum(read.size for read in data),
        "ranges": [read.range for read in data if read.key == first],
    }


def record(workload: Tenants, properties: Mapping[str, str], settings: dict[str, str]) -> Iterator[Files | Counts]:
    """The files, then what the exports of the small and the middle customer read with each setting of the cache."""
    bucket = Recorder()
    server = Server(bucket)
    try:
        options = server.options()
        load(workload, options, properties)
        yield data_files(bucket)
        reader = {"storage_options": options, "settings": settings}
        for cache in CACHES:
            for customer in ("small", "middle"):
                yield counts(workload, bucket, reader, customer, cache)
    finally:
        server.close()


def main(args: Sequence[str] | None = None) -> None:
    """Prints the counts as JSON lines, after one that says what was measured."""
    import timelake

    parser = argparse.ArgumentParser(prog="timebench.ranges", description=__doc__)
    parser.add_argument("layout", choices=LAYOUTS)
    parser.add_argument("--scale", default="small")
    parser.add_argument("--days", type=int, default=0, help="default: those of the scale")
    parser.add_argument("--set", default="", metavar="KEY=VALUE,...", help="table settings")
    parser.add_argument("--session", default="", metavar="KEY=VALUE,...", help="session settings of the reader")
    parsed = parser.parse_args(args)
    workload = Tenants(parsed.scale, layout=parsed.layout, days=parsed.days)
    properties, settings = key_values(parsed.set), key_values(parsed.session)
    about = {"engine": timelake.__version__, "dataset": workload.dataset, "days": workload.days}
    print(json.dumps({**about, "table_settings": properties, "reader_settings": settings}), flush=True)
    for line in record(workload, {f"timelake.{key}": value for key, value in properties.items()}, settings):
        print(json.dumps(line), flush=True)


if __name__ == "__main__":
    main()
