"""What another program does to a table's metadata, and what PyIceberg reads from the table: for ``compat.py``.

Iceberg knows a column by its field id. So a program can rename columns, swap the names of two, or give a name to a new
column, and the rows written before are the same rows under the new names. Timelake can't do any of that itself yet.
"""

from __future__ import annotations

import datetime as dt
import json
import re
import time
from copy import deepcopy
from dataclasses import dataclass, field
from itertools import count
from typing import TYPE_CHECKING, Any, override

import pyarrow as pa
from pyiceberg.catalog.noop import NoopCatalog
from pyiceberg.io.pyarrow import ArrowScan, PyArrowFileIO
from pyiceberg.table import CommitTableResponse, Table
from pyiceberg.table.metadata import TableMetadataUtil
from pyiceberg.table.update import update_table_metadata
from pyiceberg.types import DoubleType, LongType

from timebench.s3_memory import BUCKET

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator, Mapping

    from pyiceberg.table.update import TableRequirement, TableUpdate

    from timebench.s3_memory import Bucket, Server

    Json = dict[str, Any]


SEQUENCE = "sequence number"
"""The column of ``read`` that is in no table."""


@dataclass(frozen=True)
class Readings:
    """The readings of a time, of one device or of all."""

    start: int
    end: int
    device: str = ""

    def __contains__(self, row: Json) -> bool:
        return self.start <= row["time"] < self.end and self.device in ("", row["device"])

    @property
    def filter(self) -> str:
        """The same for PyIceberg."""
        start, end = (dt.datetime.fromtimestamp(t, dt.UTC).isoformat() for t in (self.start, self.end))
        device = f" and device == '{self.device}'" if self.device else ""
        return f"time >= '{start}' and time < '{end}'{device}"


WIDER = {"long": (LongType(), 2**40), "double": (DoubleType(), 0.1)}
"""Iceberg's types that a number's type can become, each with what makes a number one that only the wider type holds."""


@dataclass(frozen=True)
class Columns:
    """What PyIceberg changes of a table's columns: each is a column, or a value in one, as ``point.x``."""

    wider: tuple[str, str] = ("", "")
    """A number that gets a wider type, and that type."""
    added: str = ""
    """A new ``double``."""
    dropped: str = ""

    def edit(self, table: Table) -> None:
        """Makes the change, as a commit."""
        with table.update_schema() as update:
            path, type_ = self.wider
            if path:
                update.update_column(path, WIDER[type_][0])
            if self.added:
                update.add_column(tuple(self.added.split(".")), DoubleType())
            if self.dropped:
                update.delete_column(self.dropped)

    def left(self, columns: Iterable[str]) -> list[str]:
        """The table's columns after the change, given those before it."""
        new = [self.added] if self.added and "." not in self.added else []
        return [column for column in columns if column != self.dropped] + new

    def before(self, row: Json) -> Json:
        """A row that was written without the change, as the table has it now."""
        return self.with_added({column: value for column, value in row.items() if column != self.dropped}, None)

    def after(self, row: Json) -> Json:
        """The row that is written instead: with a value in what is new, and a number that needs its wider type."""
        path, type_ = self.wider
        wide = path.partition(".")[0]
        row = {column: larger(v, WIDER[type_][1]) if column == wide else v for column, v in self.before(row).items()}
        return self.with_added(row, 0.5)

    def with_added(self, row: Json, value: float | None) -> Json:
        """A row with a value in what is new."""
        column, _, name = self.added.partition(".")
        if not column:
            return row
        return row | {column: row[column] | {name: value} if name else value}


def larger(value: object, more: float) -> object:
    """A value with more in each of its numbers. A map is a list of its entries."""
    if isinstance(value, (list, tuple)):
        return [larger(v, more) for v in value]
    if isinstance(value, dict):
        return {k: larger(v, more) for k, v in value.items()}
    return value + more if isinstance(value, (int, float)) else value


@dataclass(frozen=True)
class Change:
    """What another program changes, and can change back."""

    names: Mapping[str, str] = field(default_factory=dict)
    """The new names of columns, by the ones they were created with."""
    replaced: tuple[str, ...] = ()
    """Columns it drops, to add others with the same names and types."""
    inside: tuple[str, str] | None = None
    """A field that it drops in every struct, also in lists and maps, and the one it adds there."""
    types: Mapping[str, str] = field(default_factory=dict)
    """The new types of columns that it changes, as ``compat_process.TYPES`` names them, by the old ones."""
    columns: Columns | None = None
    """What it changes of the columns with PyIceberg."""
    appends: bool = False
    """Whether it appends rows before that."""
    deletes: Readings | None = None
    """What it deletes with PyIceberg."""
    corrects: Readings | None = None
    """Readings that it overwrites, also with PyIceberg: with another temperature, or as those of another device."""
    device: str = ""
    """That device."""
    expires: bool = False
    """Whether it then appends a reading, and expires all snapshots but that one."""
    rolls_back: bool = False
    """Whether it sets the table back to the snapshot before the newest append."""
    rewrites_rollup: bool = False
    """Whether it writes the rows of the table's rollup into new files, as a compaction does that isn't Timelake's."""
    settings: Mapping[str, tuple[str, str]] = field(default_factory=dict)
    """Table properties, each with the value from before and the new one."""
    forgotten: tuple[str, ...] = ()
    """What the summary of the newest snapshot no longer has: Iceberg asks for none of it."""
    stops: str = ""
    """What this version says instead of using the table, until it is changed back."""

    @property
    def undone(self) -> Change:
        """The change back."""
        names = {new: old for old, new in self.names.items()}
        return Change(names, settings={k: (new, old) for k, (old, new) in self.settings.items()})

    @property
    def final(self) -> bool:
        """Whether it can't be changed back."""
        return not self.names and not self.settings

    @property
    def in_rows(self) -> bool:
        """Whether it changes what rows the table has."""
        return bool(self.appends or self.deletes or self.corrects or self.rolls_back)

    def corrected(self, row: Json) -> Json:
        """The reading that it writes in place of one."""
        return row | ({"device": self.device} if self.device else {"temp": row["temp"] + 100})

    @property
    def in_metadata(self) -> bool:
        """Whether it changes the table's metadata, and not only its rows."""
        return bool(self.names or self.replaced or self.inside or self.settings or self.forgotten)

    def before(self, row: Json) -> Json:
        """A row from before the change as the table has it now: without the values of what was dropped."""
        row = self.columns.before(row) if self.columns else row | dict.fromkeys(self.replaced)
        return {k: renamed(v, *self.inside, keep=False) for k, v in row.items()} if self.inside else row

    def after(self, row: Json) -> Json:
        """A row that is written after the change."""
        if self.columns:
            return self.columns.after(row)
        return {k: renamed(v, *self.inside, keep=True) for k, v in row.items()} if self.inside else row

    def left(self, columns: Mapping[str, str]) -> dict[str, str]:
        """The columns after the change and their types, by the names they had first, given those before it."""
        types = {column: self.types.get(type_, type_) for column, type_ in columns.items()}
        return {c: types.get(c, "double") for c in self.columns.left(types)} if self.columns else types

    def edit(self, metadata: Json) -> None:
        """Makes the change in a table's metadata."""
        if self.names or self.replaced or self.inside:
            use_fields(metadata, [*self.fields(metadata)])
        metadata["properties"].update({name: new for name, (_, new) in self.settings.items()})
        snapshot = next(s for s in metadata["snapshots"] if s["snapshot-id"] == metadata["current-snapshot-id"])
        for name in self.forgotten:
            del snapshot["summary"][name]

    def fields(self, metadata: Json) -> Iterator[Json]:
        """The fields of the new schema: a column that is added comes last, with an id that no other has had."""
        schema = next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
        fields = deepcopy(schema["fields"])
        ids = count(metadata["last-column-id"] + 1)
        for f in fields:
            if f["name"] not in self.replaced:
                type_ = with_field(f["type"], *self.inside, next(ids)) if self.inside else f["type"]
                yield f | {"name": self.names.get(f["name"], f["name"]), "type": type_}
        yield from (f | {"id": next(ids)} for f in fields if f["name"] in self.replaced)


def renamed(value: object, old: str, new: str, *, keep: bool) -> object:
    """A value with another field in its structs: with the values of the old one, or with null."""
    if isinstance(value, (list, tuple)):
        return [renamed(v, old, new, keep=keep) for v in value]
    if not isinstance(value, dict) or old not in value:
        return value
    return {k: v for k, v in value.items() if k != old} | {new: value[old] if keep else None}


def with_field(type_: str | Json, old: str, new: str, id_: int) -> str | Json:
    """A type with another field in its structs, with an id that no other has had."""
    if not isinstance(type_, dict):
        return type_
    if type_["type"] == "struct":
        fields = [f for f in type_["fields"] if f["name"] != old]
        return type_ | {"fields": [*fields, {"id": id_, "name": new, "required": False, "type": "double"}]}
    return type_ | {k: with_field(type_[k], old, new, id_) for k in ("element", "value") if k in type_}


def use_fields(metadata: Json, fields: list[Json]) -> None:
    """Makes these the table's fields, with the schema that has them if there is one, as Iceberg's Java library does."""
    schemas = metadata["schemas"]
    schema = next((s for s in schemas if s["fields"] == fields), None)
    if not schema:
        schema = {"schema-id": max(s["schema-id"] for s in schemas) + 1, "type": "struct", "fields": fields}
        schemas.append(schema)
        metadata["last-column-id"] = max(metadata["last-column-id"], last_id(fields))
    metadata["current-schema-id"] = schema["schema-id"]


def last_id(fields: list[Json]) -> int:
    """The highest id of the fields, and of those inside them."""
    return max(map(int, re.findall(r'"(?:id|key-id|value-id|element-id)": (\d+)', json.dumps(fields))))


def versions(bucket: Bucket, folder: str) -> dict[int, str]:
    """The versions in a folder, with the id of the table each is of. The marker of a dropped table has none."""
    with bucket.lock:
        found = [(re.fullmatch(rf"{folder}/metadata/v(\d+)\.metadata\.json", k), v) for k, v in bucket.objects.items()]
    return {int(match[1]): json.loads(data).get("table-uuid", "") for match, data in found if match}


def newest(bucket: Bucket, folder: str, id_: str = "") -> int:
    """The newest version of the table in a folder, or of the one with an id."""
    found = [version for version, of in versions(bucket, folder).items() if id_ in ("", of)]
    if not found:
        msg = f"no version of the table in {folder}"
        raise FileNotFoundError(msg)
    return max(found)


def tidy(bucket: Bucket, folder: str, id_: str) -> None:
    """Deletes the metadata files of tables that were dropped, as somebody does by hand."""
    others = [version for version, of in versions(bucket, folder).items() if of not in ("", id_)]
    with bucket.lock:
        for version in others:
            del bucket.objects[f"{folder}/metadata/v{version}.metadata.json"]


def commit(bucket: Bucket, folder: str, edit: Callable[[Json], None]) -> None:
    """Writes a new version of the table in a folder, as a program does that knows Iceberg and nothing of Timelake."""
    version = newest(bucket, folder)
    name = "{}/metadata/v{}.metadata.json".format
    metadata = json.loads(bucket.objects[name(folder, version)])
    log = {"metadata-file": f"s3://{BUCKET}/{name(folder, version)}", "timestamp-ms": metadata["last-updated-ms"]}
    metadata["metadata-log"] = [*metadata.get("metadata-log", ()), log]
    metadata["last-updated-ms"] = max(metadata["last-updated-ms"] + 1, int(time.time() * 1000))
    edit(metadata)
    with bucket.lock:
        bucket.objects[name(folder, version + 1)] = json.dumps(metadata).encode()
        bucket.objects[f"{folder}/metadata/version-hint.text"] = str(version + 1).encode()


class Folder(NoopCatalog):
    """The table in a folder, for PyIceberg, which commits as ``commit`` does."""

    def __init__(self, server: Server, bucket: Bucket, folder: str) -> None:
        super().__init__("folder")
        self.bucket, self.folder = bucket, folder
        options = server.options()
        self.io = PyArrowFileIO(
            {
                "s3.endpoint": options["aws_endpoint"],
                "s3.access-key-id": options["aws_access_key_id"],
                "s3.secret-access-key": options["aws_secret_access_key"],
                "s3.region": options["aws_region"],
            }
        )

    def table(self, id_: str = "") -> Table:
        """The newest version of the table."""
        name = f"{self.folder}/metadata/v{newest(self.bucket, self.folder, id_)}.metadata.json"
        metadata = TableMetadataUtil.parse_raw(self.bucket.objects[name].decode())
        return Table(("table",), metadata, f"s3://{BUCKET}/{name}", self.io, self)

    @override
    def commit_table(
        self, table: Table, requirements: tuple[TableRequirement, ...], updates: tuple[TableUpdate, ...]
    ) -> CommitTableResponse:
        new = json.loads(update_table_metadata(table.metadata, updates).model_dump_json())
        commit(
            self.bucket, self.folder, lambda metadata: metadata.update(new | {"metadata-log": metadata["metadata-log"]})
        )
        table = self.table()
        return CommitTableResponse(metadata=table.metadata, **{"metadata-location": table.metadata_location})


def append(server: Server, bucket: Bucket, folder: str, rows: list[Json], instead: Readings | None = None) -> None:
    """Appends rows with PyIceberg, in no order, and with each list as a ``large_list``, which is what it writes.

    With ``instead``, they take the place of those readings.
    """
    table = Folder(server, bucket, folder).table()
    schema = table.schema().as_arrow()
    now = dt.datetime.now(dt.UTC)
    times = [f.name for f in schema if pa.types.is_timestamp(f.type)]
    whole = [{t: dt.datetime.fromtimestamp(row[t], dt.UTC) if t in row else now for t in times} for row in rows]
    new = pa.Table.from_pylist([row | time for row, time in zip(rows, whole, strict=True)][::-1], schema)
    if instead:
        table.overwrite(new, instead.filter)
    else:
        table.append(new)


def change_columns(server: Server, bucket: Bucket, folder: str, columns: Columns) -> None:
    """Changes the columns with PyIceberg."""
    columns.edit(Folder(server, bucket, folder).table())


def delete(server: Server, bucket: Bucket, folder: str, readings: Readings) -> None:
    """Deletes readings with PyIceberg, which writes files without them, or drops a file that has no others."""
    Folder(server, bucket, folder).table().delete(readings.filter)


def rewrite(server: Server, bucket: Bucket, folder: str) -> None:
    """Writes all rows into new files with PyIceberg. The new snapshot's summary has nothing of the one before."""
    table = Folder(server, bucket, folder).table()
    table.overwrite(table.scan().to_arrow())


def expire(server: Server, bucket: Bucket, folder: str) -> None:
    """Expires all snapshots but the newest with PyIceberg, which leaves their files."""
    table = Folder(server, bucket, folder).table()
    old = [s.snapshot_id for s in table.snapshots() if s.snapshot_id != table.metadata.current_snapshot_id]
    table.maintenance.expire_snapshots().by_ids(old).commit()


def snapshot(server: Server, bucket: Bucket, folder: str) -> int:
    """The id of the newest snapshot."""
    return Folder(server, bucket, folder).table().metadata.current_snapshot_id or 0


def roll_back(server: Server, bucket: Bucket, folder: str, to: int) -> None:
    """Sets the table back to a snapshot with PyIceberg."""
    Folder(server, bucket, folder).table().manage_snapshots().rollback_to_snapshot(to).commit()


def read(server: Server, bucket: Bucket, folder: str, id_: str = "") -> list[Json]:
    """All rows in a table's files as PyIceberg reads them: by field id, and also those that others replace.

    Times are in seconds. ``SEQUENCE`` has the number of the commit that wrote the row's file. The id says which table
    it is, if the folder also has versions of one that was dropped.
    """
    table = Folder(server, bucket, folder).table(id_)
    snapshot = table.current_snapshot()
    if not snapshot:
        return []
    entries = (e for m in snapshot.manifests(table.io) for e in m.fetch_manifest_entry(table.io))
    commits = {e.data_file.file_path: e.sequence_number for e in entries}
    scan = table.scan()
    files = ArrowScan(table.metadata, table.io, scan.projection(), scan.row_filter)
    rows = [
        row | {SEQUENCE: commits[task.file.file_path]}
        for task in scan.plan_files()
        for row in files.to_table([task]).to_pylist()
    ]
    return [{k: v.timestamp() if isinstance(v, dt.datetime) else v for k, v in row.items()} for row in rows]
