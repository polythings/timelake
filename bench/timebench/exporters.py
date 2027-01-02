"""Writing a query's rows to a file on the target, for systems without a command that does it by themselves (#612).

The server sends the rows to this process, which writes them on as they come: in the file's format if the server makes
it, or as Arrow batches that pyarrow writes. Nothing holds the whole answer.
"""

from __future__ import annotations

import io
from typing import TYPE_CHECKING, override

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.fs as pafs
import pyarrow.parquet as pq

if TYPE_CHECKING:
    from collections.abc import Buffer, Iterable, Iterator

    from _typeshed import WriteableBuffer

    from timebench.targets import Place

PIECE = 1 << 20


def open_file(place: Place, destination: str) -> pa.NativeFile:
    """The file to write: ``destination`` as an export names it."""
    fs = place.s3.pyarrow_fs() if place.s3 else pafs.LocalFileSystem()
    return fs.open_output_stream(destination.removeprefix("s3://"))


def write_bytes(place: Place, destination: str, pieces: Iterable[bytes]) -> None:
    """Writes a file that the server makes."""
    with open_file(place, destination) as out:
        for piece in pieces:
            out.write(piece)


def write_batches(
    place: Place, destination: str, file_format: str, schema: pa.Schema, batches: Iterable[pa.RecordBatch]
) -> None:
    """Writes Arrow batches as Parquet (zstd, as the others do) or CSV."""
    with open_file(place, destination) as out:
        writer = (
            pq.ParquetWriter(out, schema, compression="zstd", compression_level=3)
            if file_format == "parquet"
            else pacsv.CSVWriter(out, schema)
        )
        with writer:
            for batch in batches:
                writer.write_batch(batch)


def csv_batches(rows: io.RawIOBase, schema: pa.Schema) -> Iterable[pa.RecordBatch]:
    """Rows that arrive as CSV with a header; nothing is a null, and "" an empty string, as PostgreSQL writes them."""
    convert = pacsv.ConvertOptions(column_types=schema, strings_can_be_null=True, quoted_strings_can_be_null=False)
    return pacsv.open_csv(io.BufferedReader(rows, PIECE), convert_options=convert)


def pieces_of(answer: io.IOBase) -> Iterator[bytes]:
    """The body of an answer as it arrives."""
    while piece := answer.read(PIECE):
        yield piece


class Pieces(io.RawIOBase):
    """A file made of pieces that arrive one after another, for readers that want one."""

    def __init__(self, pieces: Iterable[Buffer]) -> None:
        self.pieces = iter(pieces)
        self.rest = memoryview(b"")

    @override
    def readable(self) -> bool:
        return True

    @override
    def readinto(self, buffer: WriteableBuffer, /) -> int:
        while not self.rest:
            piece = next(self.pieces, None)
            if piece is None:
                return 0
            self.rest = memoryview(piece)
        into = memoryview(buffer).cast("B")
        n = min(len(into), len(self.rest))
        into[:n], self.rest = self.rest[:n], self.rest[n:]
        return n
