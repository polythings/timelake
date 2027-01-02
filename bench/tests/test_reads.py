"""``timebench reads``: the stream it draws, and one short stream against two systems on the local disk."""

from __future__ import annotations

import datetime as dt
from collections import Counter
from dataclasses import replace
from typing import TYPE_CHECKING, ClassVar, override

import pyarrow as pa
import pytest

from timebench import harness, reads
from timebench.config import BenchConfig
from timebench.results import read_jsonl
from timebench.targets import Place, Target, Tuning
from timebench.workloads import Batch, TableSpec, Workload, workloads

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

START = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
SCHEMA = pa.schema(
    [("time", pa.timestamp("us", tz="UTC")), ("tags_id", pa.int32())]
    + [(name, pa.float64()) for name in ("latitude", "longitude", "velocity", "fuel_consumption")]
)


class Trucks(Workload):
    """Three trucks, one reading a minute for a day: the columns that the small reads of TSBS IoT need."""

    name = "trucks"
    title = "Trucks"
    scales: ClassVar[dict[str, str]] = {"one": "3 trucks, 1 day"}
    default_scale = "one"
    namespace = "trucks"
    tables = (TableSpec("readings", "time", ("tags_id",)),)
    suites = ()
    dashboard_suite = ""
    reads_suite = "tsbs_iot_reads"
    live_table = "readings"
    span_days = 1

    @override
    def prepare(self) -> None:
        pass

    @override
    def schema(self, table: str) -> pa.Schema:
        return SCHEMA

    @override
    def initial(self) -> Iterator[Batch]:
        yield from ()

    @override
    def stream(self) -> Iterator[list[Batch]]:
        for truck in (1, 2, 3):
            times = [START + dt.timedelta(days=2, minutes=m) for m in range(24 * 60)]
            values = [float(truck * m) for m in range(24 * 60)]
            yield [("readings", pa.table([times, [truck] * len(times), *[values] * 4], schema=SCHEMA))]

    @override
    def series(self) -> list[str]:
        return ["1", "2", "3"]


def test_the_stream_follows_its_seed_mix_and_skew() -> None:
    series = [f"s{i}" for i in range(100)]
    stream = reads.Stream(reads=20_000)
    drawn = stream.draw(series)
    assert drawn == stream.draw(series)
    assert drawn != reads.Stream(reads=20_000, seed=2).draw(series)

    kinds = Counter(kind for kind, _ in drawn)
    for kind, percent in reads.MIX.items():
        assert kinds[kind] / len(drawn) == pytest.approx(percent / 100, rel=0.15)

    popular = [n for _, n in Counter(s for _, s in drawn).most_common()]
    assert popular[0] / popular[9] == pytest.approx(10**reads.ZIPF, rel=0.3)  # 1 / r**zipf: the first against the tenth
    even = Counter(s for _, s in reads.Stream(reads=20_000, zipf=0).draw(series))
    assert max(even.values()) < 2 * min(even.values())


def test_the_alarms_leave_the_other_reads_as_they_were() -> None:
    series = [f"s{i}" for i in range(500)]
    before = reads.Stream(mix={"latest": 85, "latest-all": 5, "hour": 9, "range": 1}).draw(series)
    now = reads.Stream().draw(series)
    changed = [(old, new) for old, new in zip(before, now, strict=True) if old != new]
    assert changed
    assert all(old == ("latest", new[1]) and new[0] == "alarms" for old, new in changed)


@pytest.mark.parametrize("name", [n for n, w in workloads().items() if w.reads_suite])
def test_every_workload_with_a_reads_suite_has_each_kind_of_read(name: str) -> None:
    workload = workloads()[name]()
    kinds = {*reads.MIX, "day", "days"}
    assert set(reads.suite(workload)) == kinds
    drawn = reads.statements(workload, reads.Stream(reads=50, mix=dict.fromkeys(kinds, 1)), "duckdb", Tuning.TUNED)
    assert not [r["sql"] for r in drawn if "@" in r["sql"]]


def test_a_stream_reports_each_kind_of_read(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(reads, "RESULTS", tmp_path / "reads")
    monkeypatch.setattr(harness, "RUNS", tmp_path / "runs")
    config, workload, names = BenchConfig(lakes=tmp_path / "lakes"), Trucks(), ["timelake", "iceberg"]
    spec = harness.RunSpec(config=config, workload=workload, target=Target("local"), systems=names)
    made_by = harness.run(spec).stem

    mix = {"latest": 5, "latest-all": 2, "hour": 2, "range": 1}
    asked = replace(
        config, timelake_settings={"version_check_interval": "0s"}, timelake_options={"timelake_cache": "off"}
    )
    places = [Place(Target("local"), workload.dataset, name, config=asked) for name in names]
    path = reads.run(workload, places, reads.Stream(reads=40, fresh=2, mix=mix))

    header, *records, end = read_jsonl(path)
    assert header["reader_settings"] == {"version_check_interval": "0s"}
    assert header["reader_options"] == {"timelake_cache": "off"}
    assert header["mix"] == mix
    assert header["state"] == "maintained"
    sizes = {name: header["tables"][name]["tables"]["readings"].pop("bytes") for name in names}
    assert all(size > 0 for size in sizes.values())
    assert header["tables"] == {
        name: {"run": made_by, "state": "maintained", "tables": {"readings": {"files": 1, "rows": 3 * 24 * 60}}}
        for name in names
    }
    assert end == {"kind": "end", "differing": []}
    for system in names:
        kept = {r["read"]: r for r in records if (r["system"], r["process"]) == (system, "kept")}
        assert set(kept) == {"all", *mix}
        assert kept["all"]["reads"] == 40 == sum(kept[k]["reads"] for k in mix)
        assert 0 < kept["all"]["p50_ms"] <= kept["all"]["p90_ms"] <= kept["all"]["p99_ms"] <= kept["all"]["max_ms"]
        assert (
            next(r["reads"] for r in records if (r["system"], r["process"], r["read"]) == (system, "fresh", "all")) == 2
        )
    text = reads.table(path)
    assert text.startswith(f"timelake, maintained: readings 1 files, 4,320 rows (run {made_by})\n")
    assert "\nTimelake's readers: version_check_interval=0s, timelake_cache=off\n" in text
    assert "| timelake | kept | latest |" in text


def test_a_stream_with_default_settings_says_so() -> None:
    assert reads.settings_line({"kind": "run"}) == "Timelake's readers: default settings"


def test_only_tables_in_the_same_state_are_compared(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(reads, "RESULTS", tmp_path / "reads")
    monkeypatch.setattr(harness, "RUNS", tmp_path / "runs")
    config, workload, target = BenchConfig(lakes=tmp_path / "lakes"), Trucks(), Target("local")
    places = [Place(target, workload.dataset, name, config=config) for name in ("timelake", "iceberg")]
    stream = reads.Stream(reads=1, fresh=0)
    with pytest.raises(SystemExit, match="timelake has no tables of trucks-one on local"):
        reads.run(workload, places, stream)

    harness.run(harness.RunSpec(config=config, workload=workload, target=target, systems=["iceberg"], checkpoints=()))
    harness.run(harness.RunSpec(config=config, workload=workload, target=target, systems=["timelake"]))
    with pytest.raises(SystemExit, match="iceberg's tables are ingested, not maintained"):
        reads.run(workload, places, stream)
    with pytest.raises(SystemExit, match="timelake's tables are maintained, not ingested"):
        reads.run(workload, places, stream, "ingested")

    path = reads.run(workload, places[1:], stream, "ingested")
    assert path.stem.endswith("-ingested")
    header, *_ = read_jsonl(path)
    assert header["tables"]["iceberg"]["state"] == "ingested"
    assert header["tables"]["iceberg"]["tables"]["readings"]["files"] == 3  # one per commit


def test_different_answers_are_named() -> None:
    right: reads.ReadResult = {"name": "hour", "seconds": 0.1, "rows": 2, "sums": [1.0, None]}
    wrong: reads.ReadResult = {"name": "hour", "seconds": 0.1, "rows": 2, "sums": [1.1, None]}
    assert reads.differing({"timelake": [right, right], "iceberg": [right, right]}) == []
    assert reads.differing({"timelake": [right, right, right], "iceberg": [wrong, right, wrong]}) == [
        "timelake and iceberg: 2 of 3 reads (2 hour): 0, 2"
    ]
