"""Lakes written by every release (``fixtures/upgrade``) read through the Python package."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

import timelake

FIXTURES = Path(__file__).parents[3] / "fixtures" / "upgrade"
RELEASES = sorted(p.name for p in FIXTURES.iterdir() if p.name[0].isdigit())


def open_lake(name: str) -> timelake.Lake:
    return timelake.Lake("http://127.0.0.1/lake", {"timelake_local_root": str(FIXTURES / name)})


@pytest.mark.parametrize("release", RELEASES)
def test_reads_what_every_release_wrote(release: str) -> None:
    expect = json.loads((FIXTURES / release / "expect.json").read_text())
    lake = open_lake(release)
    assert set(expect["tables"]) <= set(lake.tables())
    for q in expect["queries"]:
        assert lake.sql(q["sql"]).to_pylist() == q["rows"], q["sql"]
    for table, rows in expect["latest"].items():
        latest = sorted(lake.latest(table).to_pylist(), key=lambda r: r["device_id"])
        assert [{**r, "time": int(r["time"].timestamp())} for r in latest] == [
            {k: r[k] for k in ("time", "device_id", "temp")} | extra(latest[i]) for i, r in enumerate(rows)
        ]


def extra(row: dict[str, object]) -> dict[str, object]:
    """The insertion time, which tables of newer releases have and ``expect.json`` can't know."""
    return {k: v for k, v in row.items() if k == "_ingest_ts"}


def test_refuses_a_table_of_a_newer_format() -> None:
    newer = r"table format 9\.0\.0 is newer than this Timelake reads"
    with pytest.raises(ValueError, match=newer):
        open_lake("future").table("iot.compacted")
    with pytest.raises(RuntimeError, match=newer):  # wrapped by the query engine
        open_lake("future").sql("SELECT count(*) FROM iot.compacted")
