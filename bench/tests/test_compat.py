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
    for result in cases.kind(kind, ["part"], ["cached", "held", "dropped"]):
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


def without(*names: str) -> Callable[[compat.Row], compat.Row]:
    return lambda row: {k: v for k, v in row.items() if k not in names}


def has_nan(row: compat.Row) -> bool:
    return compat.without_nan(row) != row


@pytest.mark.parametrize(
    ("where", "change", "issue"),
    [
        ("main's client: nested, arrow: check rows", without("point", "samples"), 303),
        ("main's client: nested, arrow: check rows", without("point"), 0),
        ("main's client: nested, arrow: check rows", without("point", "samples", "temp"), 0),
        ("main's client: nested, arrow: check rows", lambda r: r | {"samples": [7.0]}, 0),
        ("main's client: nested, arrow: check rows", lambda _: None, 0),
        ("main: nested, arrow: check rows", without("point", "samples"), 0),
        ("release: nan, json: check latest", compat.without_nan, 306),
        ("release: nan, arrow: check latest", compat.without_nan, 0),
        ("release: nan, json: check latest", lambda r: r | {"temp": None}, 0),
        ("release: nan, json: check rows", compat.without_nan, 0),
        ("main: nan, json: check latest", compat.without_nan, 0),
        ("release: nan, arrow: check high values", lambda r: None if has_nan(r) else r, 284),
        ("release: nan, arrow: check high values", lambda r: r if has_nan(r) else None, 0),
        ("release: nan, arrow: check high values", lambda _: None, 0),
        ("release: nan, arrow: check high values", lambda r: r | {"device": "d9"}, 0),
        ("main: nan, arrow: check high values", lambda r: None if has_nan(r) else r, 0),
    ],
)
def test_a_known_issue_explains_only_what_follows_from_it(
    cases: compat.Cases, where: str, change: Callable[[compat.Row], compat.Row | None], issue: int
) -> None:
    who, table, step = where.split(": ")
    case = compat.Case(cases, *table.split(", "), "cached")
    rows = case.kind.rows(0)
    case.compare(who, step, {"ok": rows}, rows)
    assert not case.result.problems
    case.compare(who, step, {"ok": [r for row in rows if (r := change(row))]}, rows)
    assert [p.issue for p in case.result.problems] == [issue]


NAN, POINT = {"temp": math.nan}, {"device": "d1", "point": {"x": 1.0}}
SHOWN = {
    303: ("nested", "arrow", "release's client", "check rows", ([{"device": "d1"}], [POINT])),
    306: ("nan", "json", "release", "check latest", ([{"temp": None}], [NAN])),
    284: ("nan", "arrow", "release", "check high values", ([], [NAN])),
}
"""How each known issue shows: the table and its head, who gives the answer to what, and the wrong and the right one."""


@pytest.mark.parametrize("known", compat.KNOWN, ids=lambda known: known.issue)
def test_a_fixed_issue_explains_nothing_in_later_versions(known: compat.Known) -> None:
    kind, head, who, step, answers = SHOWN[known.issue]
    result = compat.Result(kind, head, "cached")
    release = known.release or (0, 7, 0)
    after = (*release[:-1], release[-1] + 1)
    shown = compat.Problem(who, step, "", answers=answers)
    assert known.explains(result, shown, release)
    assert known.explains(result, shown, after) == (not known.release)
    in_main = compat.Problem(who.replace("release", "main"), step, "", answers=answers)
    assert known.explains(result, in_main, release) == (not known.release)


def test_an_error_is_never_known(cases: compat.Cases) -> None:
    for known in compat.KNOWN:
        case = compat.Case(cases, "nested", "json", "cached")
        for who in ("main", "release", "main's client", "release's client"):
            for step in ("check rows", "check latest", "check high values"):
                case.compare(who, step, {"error": "no", "ok": []}, case.kind.rows(0))
        assert not [p for p in case.result.problems if p.issue], known.about


def test_the_summary_shows_a_problem_of_each_group() -> None:
    result = compat.Result("nan", "json", "cached")
    result.problems = [compat.Problem("main", "check latest", what, issue) for what, issue in (("a", 306), ("b", 0))]
    assert [line.split(": ")[-1] for line in compat.summary([result]).splitlines()[::2]] == ["a", "b"]


def test_the_last_release_is_one_that_pypi_has(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(compat, "on_pypi", lambda _: True)
    newest = compat.last_release()
    assert (compat.FIXTURES / newest).is_dir()
    monkeypatch.setattr(compat, "on_pypi", lambda version: version != newest)
    assert compat.last_release() != newest, "the commit of a release is checked against the one before"
