"""``timebench gate``: which changes in request and byte counts fail."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import pytest

from timebench import gate

if TYPE_CHECKING:
    from pathlib import Path

RUN = {"kind": "run", "id": "20261224T000000Z-iiot-tiny-s3", "commit": "0123abc"}
HEADER = RUN | {"workload": "iiot", "scale": "tiny", "tuning": "tuned", "params": {"days": 8}}


def run_file(
    path: Path, *, ingest: int = 1000, ingested: int = 20, maintained: int = 5, scanned: int = 100_000
) -> Path:
    """A run with one query before maintenance and one after."""
    phase = {"status": "ok", "objects": 10, "bytes": 1_000_000}
    asked = {"kind": "query", "status": "ok", "query": "q"}
    records: list[dict[str, Any]] = [
        HEADER,
        {"kind": "ingest", **phase, "requests": ingest, "kinds": {"PUT": ingest}},
        {**asked, "checkpoint": "ingested", "requests": [ingested, 0], "bytes": [scanned, 0]},
        {"kind": "maintain", **phase, "requests": 30, "kinds": {"PUT": 30}},
        {**asked, "checkpoint": "maintained", "requests": [maintained, 0], "bytes": [scanned, 0]},
        {"kind": "end"},
    ]
    path.write_text("".join(json.dumps(r) + "\n" for r in records))
    return path


@pytest.fixture
def baseline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The baseline of ``run_file``'s default run."""
    monkeypatch.setattr(gate, "BASELINES", tmp_path / "baselines")
    gate.gate(run_file(tmp_path / "first.jsonl"), update=True)
    return tmp_path / "baselines" / "iiot-tiny-tuned.json"


@pytest.mark.usefixtures("baseline")
def test_small_differences_pass(tmp_path: Path) -> None:
    gate.gate(run_file(tmp_path / "r.jsonl", ingest=1050, ingested=23, scanned=104_000), update=False)


@pytest.mark.usefixtures("baseline")
@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"ingest": 1051}, r"ingest: requests 1,000 → 1,051 \(\+5\.1%\)"),
        ({"ingested": 24}, "ingested/q: requests 20 → 24"),
        ({"maintained": 6}, "maintained/q: requests 5 → 6"),  # exact after maintenance
        ({"maintained": 4}, "maintained/q: requests 5 → 4"),  # fewer: the baseline moves with it
        ({"scanned": 200_000}, "maintained/q: bytes 100,000 → 200,000"),
    ],
)
def test_a_real_difference_fails(tmp_path: Path, change: dict[str, int], message: str) -> None:
    with pytest.raises(SystemExit, match=message):
        gate.gate(run_file(tmp_path / "r.jsonl", **change), update=False)


def test_a_missing_or_new_step_fails(baseline: Path, tmp_path: Path) -> None:
    about = json.loads(baseline.read_text())
    about["counts"]["maintained/gone"] = about["counts"].pop("maintained/q")
    baseline.write_text(json.dumps(about))
    with pytest.raises(SystemExit, match=r"maintained/gone: no requests, 5 in(.|\n)*maintained/q: requests 5, not in"):
        gate.gate(run_file(tmp_path / "r.jsonl"), update=False)


def test_a_run_that_failed_or_counted_nothing_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "r.jsonl"
    for record, message in (
        ({"kind": "ingest", "status": "error", "error": "no"}, "ingest failed: no"),
        ({"kind": "ingest", "status": "ok", "objects": 1, "bytes": 1}, "counted no requests"),
    ):
        path.write_text(json.dumps(HEADER) + "\n" + json.dumps(record) + "\n")
        with pytest.raises(SystemExit, match=message):
            gate.gate(path, update=False)
