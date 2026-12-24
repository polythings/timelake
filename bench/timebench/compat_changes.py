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
from typing import TYPE_CHECKING, Any

from timebench.s3_memory import BUCKET

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Mapping

    from timebench.s3_memory import Bucket, Server

    Json = dict[str, Any]


SEQUENCE = "sequence number"
"""The column of ``read`` that is in no table."""


@dataclass(frozen=True)
class Change:
    """What another program changes, and can change back."""

    names: Mapping[str, str] = field(default_factory=dict)
    """The new names of columns, by the ones they were created with."""
    replaced: tuple[str, ...] = ()
    """Columns it drops, to add others with the same names and types."""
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

    def edit(self, metadata: Json) -> None:
        """Makes the change in a table's metadata."""
        if self.names or self.replaced:
            use_fields(metadata, [*self.fields(metadata)])
        metadata["properties"].update({name: new for name, (_, new) in self.settings.items()})
        snapshot = next(s for s in metadata["snapshots"] if s["snapshot-id"] == metadata["current-snapshot-id"])
        for name in self.forgotten:
            del snapshot["summary"][name]

    def fields(self, metadata: Json) -> Iterator[Json]:
        """The fields of the new schema: a column that is added comes last, with an id that no other has had."""
        schema = next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
        fields = deepcopy(schema["fields"])
        yield from (
            f | {"name": self.names.get(f["name"], f["name"])} for f in fields if f["name"] not in self.replaced
        )
        for id_, f in enumerate((f for f in fields if f["name"] in self.replaced), metadata["last-column-id"] + 1):
            yield f | {"id": id_}


def use_fields(metadata: Json, fields: list[Json]) -> None:
    """Makes these the table's fields, with the schema that has them if there is one, as Iceberg's Java library does."""
    schemas = metadata["schemas"]
    schema = next((s for s in schemas if s["fields"] == fields), None)
    if not schema:
        schema = {"schema-id": max(s["schema-id"] for s in schemas) + 1, "type": "struct", "fields": fields}
        schemas.append(schema)
        metadata["last-column-id"] = max(metadata["last-column-id"], *(f["id"] for f in fields))
    metadata["current-schema-id"] = schema["schema-id"]


def newest(bucket: Bucket, folder: str) -> int:
    """The newest version of the table in a folder."""
    with bucket.lock:
        found = [re.fullmatch(rf"{folder}/metadata/v(\d+)\.metadata\.json", key) for key in bucket.objects]
    return max(int(match[1]) for match in found if match)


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


def read(server: Server, bucket: Bucket, folder: str) -> list[Json]:
    """All rows in a table's files as PyIceberg reads them: by field id, and also those that others replace.

    Times are in seconds. ``SEQUENCE`` has the number of the commit that wrote the row's file.
    """
    from pyiceberg.io.pyarrow import ArrowScan
    from pyiceberg.table import StaticTable

    options = server.options()
    properties = {
        "s3.endpoint": options["aws_endpoint"],
        "s3.access-key-id": options["aws_access_key_id"],
        "s3.secret-access-key": options["aws_secret_access_key"],
        "s3.region": options["aws_region"],
    }
    uri = f"s3://{BUCKET}/{folder}/metadata/v{newest(bucket, folder)}.metadata.json"
    table = StaticTable.from_metadata(uri, properties)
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
