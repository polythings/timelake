"""The check of two versions on the same tables (``timebench.compat``), here with the installed package as both."""

from __future__ import annotations

import json
import math
from itertools import combinations
from typing import TYPE_CHECKING

import pytest

from timebench import compat

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator


@pytest.fixture(scope="module")
def cases() -> Iterator[compat.Cases]:
    cases = compat.Cases(engine=None, release=None)
    yield cases
    cases.close()


@pytest.mark.parametrize("kind", ["day", "duplicates", "nested", "retention", "automatic", "rollup-states"])
def test_a_version_uses_its_own_tables(cases: compat.Cases, kind: str) -> None:
    for result in cases.kind(kind, ["part"], ["cached", "held"]):
        assert result.checks > 10
        assert result.wrong == [], (result.head, result.order)


def test_expired_files_wait_and_are_there(cases: compat.Cases) -> None:
    result = cases.kind("expiring", ["arrow"], ["compacted"])[0]
    assert result.wrong == []
    assert result.waiting > 0


def test_a_file_that_is_deleted_early_is_noticed(cases: compat.Cases) -> None:
    case = compat.Case(cases, "expiring", "arrow", "compacted")
    cases.bucket.restore({})
    for step in ("create", "append", "append", "append", "append", "append", "maintain"):
        assert case.step("main", step)
    assert case.result.problems == []
    lists = [data for key, data in cases.bucket.objects.items() if "/metadata/timelake-expired-" in key]
    file = json.loads(lists[0])["files"][0]
    del cases.bucket.objects[file.removeprefix("s3://" + compat.BUCKET + "/")]
    assert case.step("release", "open")
    assert case.step("release", "append")
    assert [(p.who, p.what[:15]) for p in case.result.wrong] == [("release", "deleted 1 files")], "it is told once"


def test_maintenance_that_fails_after_an_append_is_noticed(cases: compat.Cases) -> None:
    case = compat.Case(cases, "automatic", "arrow", "cached")
    cases.bucket.restore({})
    for step in ("create", "append"):
        assert case.step("main", step)
    for key in case.objects():
        if "/data/" in key:
            del cases.bucket.objects[key]
    case.step("release", "open")
    assert case.step("release", "append"), "the rows are in the table"
    assert len(case.rows) > len(case.kind.rows(0))
    assert "maintenance after an append" in {p.step for p in case.result.wrong}


def test_a_wrong_answer_is_noticed(cases: compat.Cases) -> None:
    case = compat.Case(cases, "day", "arrow", "cached")
    cases.bucket.restore({})
    for step in ("create", "append", "append"):
        assert case.step("main", step)
    case.rows.pop()
    case.check("release", cases.process("release"))
    steps = {p.step for p in case.result.wrong}
    assert {"check rows", "check count", "check days"} <= steps
    assert not case.step("main", "create"), "it exists"


def test_answers_are_compared_as_sets_of_rows() -> None:
    a, b = {"x": 1, "y": None}, {"x": 2, "y": [math.nan]}
    assert not compat.difference([a, b], [b, a])
    assert compat.difference([a, b], [b, a], ordered=True)
    assert compat.difference([a], [a, a]) == "1 rows, not 2"
    assert compat.difference([a], [{"x": 1, "y": 0}])
    assert not compat.difference([{"x": True}], [{"x": True}])


def test_a_value_is_equal_to_no_other() -> None:
    values = (True, False, 1.0, 0, None, math.nan, "True", "None", "NaN", "nan", "1.0", "", [], [None], ["None"])
    for a, b in combinations(values, 2):
        assert compat.canonical(a) != compat.canonical(b), (a, b)
    assert compat.canonical({"x": 1, "y": None}) == compat.canonical({"y": None, "x": 1.0})


@pytest.mark.parametrize(
    ("change", "issue"),
    [
        (lambda rows: [{k: v for k, v in r.items() if k not in {"point", "samples"}} for r in rows], 303),
        (lambda rows: [r | {"samples": [7.0]} for r in rows], 0),
        (lambda rows: [r | {"temp": 1.5} for r in rows], 0),
        (lambda rows: rows[1:], 0),
        (lambda _: [], 0),
    ],
)
def test_nested_columns_are_known_to_be_missing_and_nothing_else(
    cases: compat.Cases, change: Callable[[list[compat.Row]], list[compat.Row]], issue: int
) -> None:
    case = compat.Case(cases, "nested", "arrow", "cached")
    rows = compat.nested(0)
    case.compare_nested("main's client", "check rows", {"ok": rows}, rows)
    assert not case.result.problems
    case.compare_nested("main's client", "check rows", {"ok": change(rows)}, rows)
    assert {p.issue for p in case.result.problems} == {issue}


def test_an_error_of_the_client_is_not_known(cases: compat.Cases) -> None:
    case = compat.Case(cases, "nested", "arrow", "cached")
    case.compare_nested("main's client", "check latest", {"error": "no", "ok": []}, compat.nested(0))
    assert [(p.what, p.issue) for p in case.result.problems] == [("no", 0)]


def test_a_known_issue_explains_only_its_own_cases() -> None:
    known = compat.Known(7, "about", "release", "nan", "check high")
    result = compat.Result("nan", "arrow", "cached")
    assert known.explains(result, compat.Problem("release", "check high values", "0 rows, not 7"))
    assert not known.explains(result, compat.Problem("main", "check high values", "0 rows, not 7"))
    assert not known.explains(result, compat.Problem("release", "check rows", "0 rows, not 7"))
    result = compat.Result("day", "arrow", "cached")
    assert not known.explains(result, compat.Problem("release", "check high values", "0 rows, not 7"))


def test_the_last_release_is_one_that_pypi_has(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(compat, "on_pypi", lambda _: True)
    newest = compat.last_release()
    assert (compat.FIXTURES / newest).is_dir()
    monkeypatch.setattr(compat, "on_pypi", lambda version: version != newest)
    assert compat.last_release() != newest, "the commit of a release is checked against the one before"
