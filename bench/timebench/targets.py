"""Storage targets: where the systems of a run keep their tables, and the state a system leaves for its readers."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Any, NotRequired, TypedDict

from timebench.s3 import BUCKET

if TYPE_CHECKING:
    from pathlib import Path

    import pyarrow.fs as pafs

    from timebench.config import BenchConfig
    from timebench.s3 import S3Endpoint

LOG = re.compile(r"/(metadata|_delta_log)/")
"""Where a table format keeps its own files, some of them Parquet too."""


class Tuning(StrEnum):
    """How a system is configured (D23)."""

    TUNED = "tuned"
    """As its docs recommend for the workload, precomputation included."""
    DEFAULT = "default"
    """As installed."""


class StorageStats(TypedDict):
    """Objects and bytes a system's tables take."""

    objects: int | None
    """None where storage can't be listed (S3 Tables, a database server)."""
    bytes: int
    data_files: int
    data_bytes: int
    expiring_bytes: int
    """How many of ``bytes``, at least, the system deletes by itself, with the run's settings and no further command."""
    catalog_bytes: NotRequired[int]
    """How many of ``bytes`` are in the database of the system's catalog, on that database's own disk."""


class TableStats(TypedDict):
    """A table's current version."""

    files: int
    """Live data files: not those of older versions that nothing has deleted yet."""
    rows: int
    """Rows in them; a row sent twice counts twice until maintenance drops one."""
    bytes: int
    """Their size, without metadata."""


@dataclass(frozen=True)
class Target:
    """Where tables live: the local disk, or S3 through ``tools/s3proxy`` (a local RustFS or a real bucket).

    The name tells S3 targets apart in results (``s3`` = RustFS on this machine, ``aws-s3``, ``aws-s3x``, ...);
    every name but ``local`` is S3. Clients always see ``s3://bench/...``; the proxy maps it to the real bucket.
    """

    name: str

    @property
    def storage(self) -> str:
        """``local`` or ``s3``."""
        return "local" if self.name == "local" else "s3"

    @property
    def s3(self) -> bool:
        """Whether the tables are on S3."""
        return self.storage == "s3"


@dataclass(frozen=True)
class Place:
    """One system's tables for one dataset on one target, and the settings to reach them with."""

    target: Target
    dataset: str
    """The workload and scale, e.g. ``tsbs-iot-small``."""
    system: str
    tuning: Tuning = Tuning.TUNED
    """A default system's tables live apart from the tuned one's."""
    config: BenchConfig = field(kw_only=True)

    @property
    def folder(self) -> str:
        """The system's folder: its name, with ``-default`` for its default tuning."""
        return self.system if self.tuning == Tuning.TUNED else f"{self.system}-{self.tuning}"

    @property
    def local_dir(self) -> Path:
        """Local files of the system: its state, catalogs, and its tables when the target is the local disk."""
        return self.config.lakes / self.target.name / self.dataset / self.folder

    @property
    def prefix(self) -> str:
        """The key prefix of the system's tables in the bucket (S3 targets)."""
        return f"{self.config.s3_folder}/{self.dataset}/{self.folder}"

    @property
    def root(self) -> str:
        """Where the system's tables live."""
        return f"s3://{BUCKET}/{self.prefix}" if self.target.s3 else str(self.local_dir / "lake")

    @property
    def s3(self) -> S3Endpoint | None:
        """The counting proxy the system reaches its tables through on S3; None on the local disk."""
        return self.config.proxy if self.target.s3 else None

    def load_state(self) -> dict[str, Any]:
        """What ingest left for the readers: table locations, the phase, when ingest finished."""
        return json.loads((self.local_dir / "state.json").read_text())

    def save_state(self, state: dict[str, Any]) -> None:
        """Writes the system's state for the readers."""
        self.local_dir.mkdir(parents=True, exist_ok=True)
        (self.local_dir / "state.json").write_text(json.dumps(state, indent=2))

    def filesystem(self) -> tuple[pafs.FileSystem, str]:
        """Where the system's files are, past the counting proxy, and its root there."""
        import pyarrow.fs as pafs

        if self.target.s3:
            return self.config.setup.pyarrow_fs(), f"{BUCKET}/{self.prefix}"
        return pafs.LocalFileSystem(), self.root

    def files(self) -> dict[str, int]:
        """The size of each file under the system's root, by its path from there."""
        import pyarrow.fs as pafs

        fs, base = self.filesystem()
        infos = fs.get_file_info(pafs.FileSelector(base, recursive=True, allow_not_found=True))
        return {i.path.removeprefix(f"{base}/"): i.size for i in infos if i.type == pafs.FileType.File}

    def read(self, path: str) -> bytes:
        """One of the ``files``."""
        fs, base = self.filesystem()
        with fs.open_input_stream(f"{base}/{path}") as file:
            return file.read()

    def storage_stats(self) -> StorageStats:
        """Objects and bytes under the system's root: all files, and the data files among them.

        Files the tables no longer use count as well. They stay until a command deletes them, unless the system's own
        ``stats`` say otherwise.
        """
        files = self.files()
        data = [size for path, size in files.items() if path.endswith((".parquet", ".lance")) and not LOG.search(path)]
        return {
            "objects": len(files),
            "bytes": sum(files.values()),
            "data_files": len(data),
            "data_bytes": sum(data),
            "expiring_bytes": 0,
        }

    def clear(self) -> None:
        """Removes what an earlier run left: local files and, on S3, the system's objects."""
        import shutil

        shutil.rmtree(self.local_dir, ignore_errors=True)
        (self.local_dir / "lake").mkdir(parents=True)
        if self.target.s3:
            self.config.setup.pyarrow_fs().delete_dir_contents(f"{BUCKET}/{self.prefix}", missing_dir_ok=True)
