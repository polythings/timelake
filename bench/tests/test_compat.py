"""The check of two versions on the same tables (``timebench.compat``), here with the installed package as both."""

from __future__ import annotations

import math
from typing import TYPE_CHECKING

import pytest

from timebench import compat

if TYPE_CHECKING:
    from collections.abc import Iterator


@pytest.fixture(scope="module")
def cases() -> Iterator[compat.Cases]:
    cases = compat.Cases(engine=None, release=None)
    yield cases
    cases.close()


@pytest.mark.parametrize("kind", ["day", "duplicates", "nested", "retention", "rollup-states"])
def test_a_version_uses_its_own_tables(cases: compat.Cases, kind: str) -> None:
    for result in cases.kind(kind, ["part"], ["cached", "held"]):
        assert result.checks > 10
        assert result.wrong == [], (result.head, result.order)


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
