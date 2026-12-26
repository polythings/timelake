"""What the systems have in common whose writers need a JVM (``timebench/jvm.py``): Paimon and Hudi."""

from __future__ import annotations

from abc import abstractmethod
from typing import TYPE_CHECKING, override

from timebench.jvm import JvmWriter
from timebench.systems import System

if TYPE_CHECKING:
    import pyarrow as pa

    from timebench.results import IngestRecord
    from timebench.targets import Place
    from timebench.workloads import TableSpec


class JvmSystem(System):
    """Tables written by one process, which starts before the clock and ends after the maintenance."""

    on_request = True  # it needs infra/jvm.sh

    def __init__(self, place: Place, namespace: str) -> None:
        super().__init__(place, namespace)
        self._writer: JvmWriter | None = None
        self.start_seconds = 0.0

    @abstractmethod
    def options(self) -> dict[str, str]:
        """How the format's library reaches the storage."""

    def writer(self) -> JvmWriter:
        """The JVM, started if it isn't running."""
        if self._writer is None:
            self._writer = JvmWriter(
                self.place.local_dir / "jvm",
                self.name,
                root=self.place.root,
                tuned=self.tuned,
                options=self.options(),
            )
            self.start_seconds = self._writer.start_seconds
        return self._writer

    def release(self) -> None:
        """Ends the JVM."""
        if self._writer is not None:
            self._writer.close()
            self._writer = None

    @override
    def reset(self) -> None:
        self.release()
        super().reset()
        self.writer()

    @override
    def create(self, spec: TableSpec, schema: pa.Schema) -> None:
        super().create(spec, schema)
        self.writer().create(spec, schema)

    @override
    def append(self, table: str, data: pa.Table) -> None:
        self.writer().append(table, data)

    @override
    def maintain(self) -> None:
        self.writer().send("maintain")

    @override
    def maintain_extras(self) -> IngestRecord:
        current = self.writer().send("current_bytes")["bytes"]
        self.release()
        return {"current_data_bytes": current}

    @override
    def ingest_extras(self) -> IngestRecord:
        return {"jvm_start_s": round(self.start_seconds, 2)}
