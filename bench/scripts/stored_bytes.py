"""Where the bytes of a run's tables are: files by table and use, and the columns of the data files.

Reads the tables that a run on local disk left. Timelake's files are read by their Iceberg metadata: what the current
snapshot has, what only older snapshots have, and what no snapshot has: files on the lists of an expiry, which a later
one deletes, and others. The columns of any other folder's Parquet files come after them, to compare.

    uv run timebench run tsbs-iot --scale small --systems timelake,ducklake-sqlite
    uv run python scripts/stored_bytes.py data/lakes/local/tsbs-iot-small/timelake data/lakes/.../ducklake-sqlite
"""

from __future__ import annotations

import argparse
import json
import re
from collections import Counter, defaultdict
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow.parquet as pq
from pyiceberg.table import StaticTable

if TYPE_CHECKING:
    from collections.abc import Iterable

MB = 1e6
SUMMARY_FILES = {"timelake.last-value-index": "last-value index", "timelake.batch-ids": "batch ids"}
"""Files that a snapshot has by its summary."""


def local(uri: str) -> str:
    """A file's path."""
    return re.sub(r"^file:(//)?", "", uri)


def uses(metadata: Path) -> tuple[dict[str, str], list[str]]:
    """What each file of the table is for, and the data files of its current snapshot."""
    newest = max(metadata.glob("v*.metadata.json*"), key=lambda p: int(p.name[1:].split(".", 1)[0]))
    table = StaticTable.from_metadata(str(newest))
    current = table.current_snapshot()
    found = {str(newest): "metadata.json, newest"}
    live: list[str] = []
    snapshots = sorted(table.metadata.snapshots, key=lambda s: s != current)  # the current one first
    print(f"{metadata.parent.name}: {len(snapshots)} snapshots")
    for snapshot in snapshots:
        which = "current snapshot" if snapshot == current else "older snapshots only"
        found.setdefault(local(snapshot.manifest_list), f"manifest list, {which}")
        for key, what in SUMMARY_FILES.items():
            if snapshot.summary and (uri := snapshot.summary.additional_properties.get(key)):
                found.setdefault(local(uri), f"{what}, {which}")
        for manifest in snapshot.manifests(table.io):
            found.setdefault(local(manifest.manifest_path), f"manifest, {which}")
            for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=True):
                path = local(entry.data_file.file_path)
                found.setdefault(path, f"data, {which}")
                if snapshot == current:
                    live.append(path)
    for expired in metadata.glob("timelake-expired-*"):
        for uri in json.loads(expired.read_text())["files"]:
            found.setdefault(local(uri), "waits for deletion")
    return found, live


def files(root: Path) -> dict[str, list[str]]:
    """Prints the files of a lake by table and use; the data files of each table's current snapshot."""
    use: dict[str, tuple[str, str]] = {}
    live: dict[str, list[str]] = {}
    for metadata in sorted({p.parent for p in root.rglob("*.metadata.json*")}):
        table = str(metadata.parent.relative_to(root))
        found, live[table] = uses(metadata)
        use |= {path: (table, what) for path, what in found.items()}
    size: Counter[tuple[str, str]] = Counter()
    count: Counter[tuple[str, str]] = Counter()
    for file in (p for p in root.rglob("*") if p.is_file()):
        if (key := use.get(str(file))) is None:
            table = next((t for t in sorted(live, key=len, reverse=True) if file.is_relative_to(root / t)), "")
            name = re.sub(r"[0-9a-f-]{8,}|[0-9]+", "#", "/".join(file.relative_to(root / table).parts[-2:]))
            key = (table, "metadata.json, older" if ".metadata.json" in file.name else f"in no snapshot: {name}")
        size[key] += file.stat().st_size
        count[key] += 1
    print(f"{size.total() / MB:.1f} MB in {count.total()} files")
    for key, total in size.most_common():
        if total > MB / 100:
            print(f"{total / MB:9.2f} MB {count[key]:6d}  {key[0]:24s} {key[1]}")
    return live


def columns(title: str, paths: Iterable[str | Path]) -> None:
    """Prints the size and the encodings of each column of the files."""
    size: Counter[str] = Counter()
    encodings: dict[str, set[str]] = defaultdict(set)
    rows = groups = 0
    for path in paths:
        metadata = pq.read_metadata(path)
        rows, groups = rows + metadata.num_rows, groups + metadata.num_row_groups
        for g in range(metadata.num_row_groups):
            for c in range(metadata.num_columns):
                chunk = metadata.row_group(g).column(c)
                size[chunk.path_in_schema] += chunk.total_compressed_size
                encodings[chunk.path_in_schema] |= {chunk.compression, *chunk.encodings}
    print(f"\n{title}: {rows} rows in {groups} row groups")
    for column, total in size.most_common():
        print(f"{total / MB:9.2f} MB  {column:32s} {' '.join(sorted(encodings[column]))}")


def main() -> None:
    """Reads the arguments and prints everything."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("lake", type=Path, help="the folder of Timelake's tables")
    parser.add_argument("other", type=Path, nargs="*", help="other folders with Parquet files")
    args = parser.parse_args()
    for table, live in files(args.lake.resolve()).items():
        columns(table, live)
    for folder in args.other:
        by_folder: dict[Path, list[Path]] = defaultdict(list)
        for path in sorted(folder.resolve().rglob("*.parquet")):
            table = next((p for p in path.parents if "=" not in p.name), path.parent)
            by_folder[table].append(path)
        for table, paths in by_folder.items():
            columns(f"{folder.name}: {table.name}", paths)


if __name__ == "__main__":
    main()
