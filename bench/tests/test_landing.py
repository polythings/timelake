"""The experiment with landing tables: its stream, that every option stores the same rows, and the kill tests."""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING, Literal

import pyarrow as pa
import pytest

from timebench import landing
from timebench.landing import BY_NAME, HOUR, START, Place, Readings, Trial, simulate, stream
from timebench.s3_memory import BUCKET, Bucket, Server

if TYPE_CHECKING:
    from pathlib import Path


def test_the_stream_is_the_same_from_any_time_on() -> None:
    of = stream("many-late", 100)
    whole, later = Readings(of, START), Readings(of, START + 8 * HOUR)
    whole.take(START + 8 * HOUR)
    rows = whole.take(START + 8 * HOUR + 60)
    assert rows.num_rows > 0
    assert rows.equals(later.take(START + 8 * HOUR + 60))


@pytest.mark.parametrize(("name", "low", "high"), [("few-late", 0.02, 0.05), ("many-late", 0.18, 0.30)])
def test_so_many_rows_are_more_than_half_an_hour_late(name: str, low: float, high: float) -> None:
    now = START + 8 * HOUR
    rows = Readings(stream(name, 100), now).take(now + 600)
    times = rows["time"].cast(pa.int64()).to_numpy()
    assert low < (times < (now - HOUR / 2) * 1e6).mean() < high


@pytest.mark.usefixtures("short_history")
def test_every_option_stores_the_same_rows() -> None:
    answers = set()
    for name in ("direct-60s", "landing-15m", "objects-15m", "rolling-15m-cold8h"):
        server = Server(Bucket())
        option = replace(BY_NAME[name], batch=300)
        result = simulate(option, stream("many-late", 20), Place(f"s3://{BUCKET}/{name}", server.options()), 1, None)
        assert result["complete"]
        answers.add(tuple(result["answer"]))
        server.close()
    assert len(answers) == 1


@pytest.fixture
def short_history(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(landing, "HISTORY", HOUR)


@pytest.mark.parametrize("way", ["series", "objects", "rolling"])
def test_a_move_that_is_cut_off_loses_nothing(way: Literal["series", "objects", "rolling"], tmp_path: Path) -> None:
    trial = Trial(way, tmp_path, 2 * landing.KILL_BATCHES)
    outcome = landing.kill_at_each_request(trial, requests=range(5, 60, 18))
    assert outcome["orders"] >= 2
    assert not outcome["wrong"]


def test_a_batch_that_is_sent_again_after_its_move_is_left_out() -> None:
    server = Server(Bucket())
    place = Place(f"s3://{BUCKET}/lake", server.options())
    lake = place.lake()
    lake.create_table(landing.LONG, landing.SCHEMA, time_column="time", series_key=["device"])
    for batch in range(4):
        landing.land_object(place, batch, landing.Roller(place, 3))
    landing.move_objects(place, lake, 3)
    assert landing.last_moved(lake) == 2
    for batch in (1, 2, 3):  # the first two are in the table, with the objects before them gone
        landing.land_object(place, batch, landing.Roller(place, 3))
    landing.move_objects(place, lake, 3)
    assert landing.read_seam(place, "rolling") == list(range(4 * landing.KILL_ROWS))
    server.close()
