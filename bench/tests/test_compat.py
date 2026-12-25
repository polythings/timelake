"""The check of two versions on the same tables (``timebench.compat``), here with the installed package as both."""

from __future__ import annotations

import json
import math
from dataclasses import replace
from itertools import combinations
from typing import TYPE_CHECKING, Any

import pytest

from timebench import compat, compat_changes, compat_retention
from timebench.process import CheckError

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

CANT = """ValueError: column "a": Struct("x": Int32) can't be written to the table's Struct("x": Int64)"""
ONE_DAY: compat.Row = {"day": 1.0, "device": "d1", "n": 2, "total": 3.0}
OTHER_DAY = ONE_DAY | {"day": 2.0}
TYPES = "Error: Arrow: Invalid argument error: It is not possible to concatenate arrays of different data types"
NO_KEYS = "Error: Arrow: Json error: Only UTF8 keys supported by JSON MapArray Writer: got Int32"


@pytest.fixture(scope="module")
def cases() -> Iterator[compat.Cases]:
    cases = compat.Cases(engine=None, release=None)
    yield cases
    cases.close()


@pytest.mark.parametrize(
    ("kind", "orders"),
    [
        *(
            (kind, ["cached", "held", "dropped"])
            for kind in ("day", "duplicates", "nested", "retention", "automatic", "rollup-states")
        ),
        *((kind, ["changed"]) for kind in ("swapped-in-key", "fields", "appended")),
        *((kind, ["changed-maintained"]) for kind in ("corrected", "deleted-expired", "rolled-back")),
        ("deleted-all", ["changed-again"]),
        *((kind, ["kept-changed"]) for kind in ("deleted-history-week", "rewritten-history-half")),
        ("deleted-history-day", ["kept-changed-dropped"]),
        ("renamed", ["changed-held"]),
        ("wider", ["changed-both"]),
        ("wider-value", ["changed-both"]),
        ("added-field", ["changed-upgraded"]),
        ("removed", ["changed-upgraded-first"]),
        ("history-week", ["kept"]),
        ("expiring", ["dropped-held", "dropped-behind", "dropped-unmarked", "dropped-expired"]),
        ("rollup", ["dropped-behind"]),
    ],
)
def test_a_version_uses_its_own_tables(cases: compat.Cases, kind: str, orders: list[str]) -> None:
    results = cases.kind(kind, ["part"], orders)
    assert [r.order for r in results] == orders
    for result in results:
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


def test_a_file_that_a_refused_maintenance_deletes_is_noticed(
    cases: compat.Cases, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = compat.Case(cases, "swapped-rollup", "arrow", "changed")
    cases.bucket.restore({})
    for step in ("create", "append"):
        assert case.step("main", step)
    expired = f"{compat.FOLDER}/data/expired.parquet"
    cases.bucket.objects[expired] = b""

    def maintain(command: str, *_: object) -> compat.Row:
        assert command == "maintain"
        del cases.bucket.objects[expired]
        return {"error": f"ValueError: {compat.OUT_OF_USE}"}

    monkeypatch.setattr(cases.process("main"), "call", maintain)
    assert case.step("main", "maintain"), "it has to be refused, so the case goes on"
    assert [(p.step, p.what) for p in case.result.wrong] == [
        ("maintain", f"deleted 1 files that queries may read: {expired}")
    ]


def test_a_rollup_may_go_out_of_use_after_a_drop_without_a_record_if_its_buckets_stay(
    cases: compat.Cases, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = compat.Case(cases, "rewritten-history-half", "arrow", "kept-changed")
    cases.bucket.restore({})
    for step in ("create", "append", "maintain", "cut:medium", "append", "maintain"):
        assert case.step("main", step)
    assert case.step("other", "change")
    error = {"error": f"ValueError: {compat.OUT_OF_USE}"}
    monkeypatch.setattr(cases.process("main"), "call", lambda *_: error)
    assert not case.unrecorded
    assert case.step("main", "maintain")
    assert [p.what[:43] for p in case.result.wrong] == ["out of use, although every drop is recorded"]
    case.unrecorded, case.result.problems = True, []
    assert case.step("main", "maintain")
    assert case.result.problems == []
    assert case.history
    del case.history.buckets[min(case.history.buckets)]
    assert case.step("main", "maintain")
    assert [p.step for p in case.result.problems] == ["changed, rollup files after maintain"]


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
    assert {"maintenance after an append", "files after append"} <= {p.step for p in case.result.wrong}


def test_the_queries_of_a_head_use_few_partitions(cases: compat.Cases) -> None:
    asked = "SHOW datafusion.execution.target_partitions"
    seen = []
    for head in ("arrow", "json", "arrow"):
        cases.kind("day", [head], ["cached"])
        seen.append(
            [int(cases.process(who).do(ask, asked)[0]["value"]) for who in cases.engines for ask in ("sql", "unrouted")]
        )
    assert seen[1] == [4] * 4
    assert seen[0] == seen[2]
    assert min(seen[0]) >= 32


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


def test_a_row_that_is_missing_in_the_files_is_noticed(cases: compat.Cases) -> None:
    case = compat.Case(cases, "history-day", "arrow", "kept")
    cases.bucket.restore({})
    for step in ("create", "append", "maintain"):
        assert case.step("main", step)
    assert case.result.problems == []
    assert case.history
    lost = case.rows[-1]
    case.rows.append(lost | {"time": lost["time"] + 1})
    case.history.buckets[0.0, "d9"] = {"day": 0, "device": "d9", "n": 1}
    case.check_files("main", "append")
    assert [p.step for p in case.result.wrong] == ["files after append", "rollup files after append"]
    case.check_files("main", "append")
    assert len(case.result.wrong) == 2, "it goes on with what the files have"


def test_a_late_writer_of_a_dropped_table_is_noticed(cases: compat.Cases) -> None:
    case = compat.Case(cases, "expiring", "none", "dropped-unmarked")
    cases.bucket.restore({})
    for step in ("create", "append", "drop", "create", "append"):
        assert case.step("main", step)
    assert case.phase == ""
    own = f"{compat.FOLDER}/metadata/v{{}}.metadata.json".format
    versions = compat_changes.versions(cases.bucket, compat.FOLDER)
    cases.bucket.objects[own(max(versions) + 5)] = b'{"table-uuid": "of the old table"}'
    assert case.beside_dropped("append") == "lost, "
    assert case.hinted()
    assert case.beside_dropped("open") == "hidden, "
    case.check_files("main", "append")
    assert case.result.problems == [], "the version of the old table isn't one of this table"
    for version, table in versions.items():
        if table == case.id:
            del cases.bucket.objects[own(version)]
    assert case.beside_dropped("maintain") == "gone, "
    case.check_files("main", "append")
    assert [p.what for p in case.result.wrong] == [f"FileNotFoundError: no version of the table in {compat.FOLDER}"]
    assert case.step("other", "tidy")
    assert compat_changes.versions(cases.bucket, compat.FOLDER) == {min(versions): ""}, "the marker stays"


def metadata(*columns: dict[str, Any]) -> dict[str, Any]:
    """A table's metadata with these columns."""
    fields = [{"id": i, "required": False, "type": "double"} | column for i, column in enumerate(columns, 1)]
    last = compat_changes.last_id(fields)
    schema = {"schema-id": 0, "type": "struct", "fields": fields}
    snapshot = {"snapshot-id": 7, "summary": {"total-records": "3", "operation": "append"}}
    about = {"last-column-id": last, "current-schema-id": 0, "current-snapshot-id": 7}
    return about | {"schemas": [schema], "snapshots": [snapshot], "properties": {"key": "a"}}


def test_a_change_and_the_one_back_lead_to_the_same_table() -> None:
    change = compat_changes.Change({"a": "b", "b": "a"}, settings={"key": ("a", "b")})
    table = metadata({"name": "a"}, {"name": "b"})
    change.edit(table)
    assert [(f["id"], f["name"]) for f in table["schemas"][1]["fields"]] == [(1, "b"), (2, "a")]
    assert (table["current-schema-id"], table["properties"]) == (1, {"key": "b"})
    change.undone.edit(table)
    assert (table["current-schema-id"], table["properties"]) == (0, {"key": "a"})
    assert len(table["schemas"]) == 2, "the first schema is used again"


def test_what_takes_the_place_of_a_field_has_an_id_that_none_had() -> None:
    point = {"type": "struct", "fields": [{"id": 5, "name": "x"}, {"id": 6, "name": "y"}]}
    points = {"type": "map", "key-id": 3, "key": "string", "value-id": 4, "value": point}
    table = metadata({"name": "a"}, {"name": "points", "type": points})
    change = compat_changes.Change(replaced=("a",), inside=("y", "z"), forgotten=("total-records",))
    change.edit(table)
    now, a = table["schemas"][1]["fields"]
    assert [(f["id"], f["name"]) for f in now["type"]["value"]["fields"]] == [(5, "x"), (7, "z")]
    assert (a["id"], a["name"], table["last-column-id"]) == (8, "a", 8)
    assert table["snapshots"][0]["summary"] == {"operation": "append"}
    row = {"a": 1.0, "points": [("p", {"x": 1.0, "y": 2.0})]}
    assert change.before(row) == {"a": None, "points": [["p", {"x": 1.0, "z": None}]]}
    assert change.after(row) == {"a": 1.0, "points": [["p", {"x": 1.0, "z": 2.0}]]}


def test_rows_from_before_and_after_a_change_of_columns() -> None:
    row = {"n": 1, "point": {"x": 2.0}, "by_name": [("a", 3)]}
    columns = compat_changes.Columns(wider=("by_name.value", "long"))
    assert columns.before(row) == row
    assert columns.after(row) == row | {"by_name": [["a", 3 + 2**40]]}
    assert compat_changes.Columns(wider=("n", "double")).after(row) == row | {"n": 1.1}
    columns = compat_changes.Columns(added="point.z")
    assert columns.before(row) == row | {"point": {"x": 2.0, "z": None}}
    assert columns.after(row) == row | {"point": {"x": 2.0, "z": 0.5}}
    assert columns.left(row) == [*row], "a field is no column"
    change = compat_changes.Change(types={"int": "long"}, columns=compat_changes.Columns(added="z", dropped="n"))
    assert change.before(row) == {"point": row["point"], "by_name": row["by_name"], "z": None}
    assert change.left({"n": "int", "m": "int"}) == {"m": "long", "z": "double"}
    assert change.final


def test_a_rollup_keeps_the_bucket_that_a_cut_halves() -> None:
    history = compat_retention.History(compat_retention.WEEK)
    rows = compat_retention.readings(0)
    kept = history.maintain(rows, "medium")
    whole = dict(history.buckets)
    assert whole == compat_retention.buckets(rows, compat_retention.WEEK)
    assert history.maintain(kept, "medium") == kept
    assert history.buckets == whole
    half = {key: row for key, row in compat_retention.buckets(kept, compat_retention.WEEK).items() if row != whole[key]}
    assert half, "one has rows on both sides of the cut"
    history.go_on(whole | half, kept, damaged=True)
    history.maintain(kept, "medium")
    assert history.replaced == half


@pytest.mark.parametrize("width", [compat_retention.DAY, compat_retention.ACROSS, compat_retention.WEEK])
def test_a_rollup_loses_what_another_program_deletes_and_keeps_what_was_dropped(width: int) -> None:
    history = compat_retention.History(width)
    rows = history.maintain(compat_retention.readings(0), "medium")
    before, gone = dict(history.buckets), compat_retention.deleted(width)
    rows = [row for row in rows if row not in gone]
    assert history.maintain(rows, "medium") == rows
    lost = before.keys() - history.buckets.keys()
    assert lost == {
        (day, d) for day, d in before if d == "d1" and day >= max(gone.start, history.dropped) and day < gone.end
    }
    assert lost
    assert history.buckets == {key: row for key, row in before.items() if key not in lost}


def test_a_bucket_goes_on_if_a_release_replaced_it_or_no_row_of_it_was_dropped() -> None:
    history, week = compat_retention.History(compat_retention.WEEK), compat_retention.deleted(compat_retention.WEEK)
    rows = [row for row in compat_retention.readings(0) if row not in week]
    kept = history.maintain([*rows, compat_retention.reading(-15, 4, "d1", 52.0)], "short")
    left = compat_retention.buckets(kept, compat_retention.WEEK)
    first, second, third = ((week.start, device) for device in ("d0", "d1", "d2"))
    assert [left[key] == history.buckets[key] for key in (first, second, third)] == [False, True, False]
    history.go_on(history.buckets | {first: left[first]}, kept, damaged=True)
    assert history.replaced.keys() == {first, second}


def test_a_late_reading_makes_no_bucket_of_a_day_that_was_dropped_before_a_refresh() -> None:
    history = compat_retention.History(compat_retention.DAY)
    kept = history.maintain(compat_retention.readings(0), "medium")
    seen = {key: row for key, row in history.buckets.items() if key[0] >= history.dropped}
    assert len(seen) < len(history.buckets)
    history.go_on(seen, kept, damaged=True)
    history.maintain([*kept, *compat_retention.late(1)], "none")
    assert history.buckets == seen


def test_late_readings_are_behind_the_bucket_of_36_hours_that_a_cut_drops() -> None:
    history = compat_retention.History(compat_retention.ACROSS)
    history.maintain(compat_retention.readings(0), "medium")
    start = compat_retention.day(-33)
    had = sum(row["n"] for (bucket, _), row in history.buckets.items() if bucket == start)
    late = compat_retention.late_across(1)
    inside = [row for row in late if row["time"] < start + compat_retention.ACROSS]
    next_day = [row for row in late if row["time"] >= start + compat_retention.DAY]
    assert len(inside) < had <= len(next_day), "they would make up for the dropped ones"
    assert {row["time"] // compat_retention.DAY for row in late} == {start // compat_retention.DAY + i for i in (0, 1)}


def test_a_table_goes_with_the_orders_made_for_it() -> None:
    kinds = {
        "day": ("cached",),
        "renamed": ("changed", "changed-back"),
        "replaced": ("changed",),
        "fields": ("changed",),
        "wider": ("changed", "changed-both"),
        "removed": ("changed",),
        "rekeyed": ("changed", "changed-back", "changed-altered"),
        "corrected": ("changed",),
        "deleted": ("changed", "changed-again"),
        "history-day": ("kept",),
        "deleted-history-day": ("kept-changed",),
        "rewritten-history-day": ("kept-changed",),
    }
    some = (
        "cached",
        "changed",
        "changed-both",
        "changed-back",
        "changed-altered",
        "changed-again",
        "kept",
        "kept-changed",
    )
    for name, orders in kinds.items():
        assert tuple(o for o in some if compat.possible(compat.KINDS[name], o)) == orders


@pytest.mark.parametrize("name", compat.KINDS)
def test_a_question_with_a_limit_has_one_answer(name: str) -> None:
    """Also after a process that has the old names of a table's columns has written rows, one column's in the other."""
    kind = compat.KINDS[name]
    change = kind.change.names if kind.change else {}
    names = {column: change.get(column, column) for column in kind.columns}
    first = {now: column for column, now in names.items()}
    written = [row for part in range(4) for row in kind.rows(part)]
    written += [{first.get(c, c): v for c, v in row.items()} for part in range(4, 6) for row in kind.rows(part)]
    rows = [*{kind.key(row): row for row in written}.values()] if kind.dedup else written
    for question in compat.questions(kind, names):
        answer = question.right(rows)
        assert answer is not None
        assert not question.limit or 0 < len(answer) <= question.limit


def test_a_question_whose_rows_tie_is_an_error_of_the_check() -> None:
    names = dict(zip(compat.READING, compat.READING, strict=True))
    question = compat.newest_with(names, "device", "d1", 4)
    rows = [row for row in compat.readings(0) if row["device"] == "d1"]
    assert question.right(rows) == rows[:-5:-1]
    with pytest.raises(CheckError, match="more than one answer"):
        question.right([*rows, rows[0] | {"temp": 0.0}])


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
    assert compat.canonical({"x": 1}) == compat.canonical([("x", 1.0)]), "a map as an object, and as its entries"


def without(*names: str) -> Callable[[compat.Row], compat.Row]:
    return lambda row: {k: v for k, v in row.items() if k not in names}


def has_nan(row: compat.Row) -> bool:
    return compat.without_nan(row) != row


@pytest.mark.parametrize(
    ("where", "change", "issue"),
    [
        ("release's client: nested, arrow: check rows", without("point", "samples"), 303),
        ("release's client: nested, arrow: check rows", without("point"), 0),
        ("release's client: nested, arrow: check rows", without("point", "samples", "temp"), 0),
        ("release's client: nested, arrow: check rows", lambda r: r | {"samples": [7.0]}, 0),
        ("release's client: nested, arrow: check rows", lambda _: None, 0),
        ("main's client: nested, arrow: check rows", without("point", "samples"), 0),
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


@pytest.mark.parametrize(
    ("where", "got", "want", "issue"),
    [
        ("release: deleted-day, arrow: changed, check days", [ONE_DAY, OTHER_DAY], [ONE_DAY], 374),
        ("release: deleted-day, arrow: changed, check days", [ONE_DAY], [ONE_DAY, OTHER_DAY], 0),
        ("release: deleted-day, arrow: changed, check days", [OTHER_DAY], [ONE_DAY], 0),
        ("main: rekeyed, arrow, changed-back-merged: changed back, check count", [{"n": 3}], [{"n": 2}], 407),
        ("main: rekeyed, arrow, changed-back-merged: changed back, check count", [{"n": 1}], [{"n": 2}], 0),
        ("main: rekeyed, arrow, changed-back: changed back, check count", [{"n": 3}], [{"n": 2}], 0),
        ("main: rekeyed, arrow, changed-back-merged: changed back, check days", [ONE_DAY | {"n": 3}], [ONE_DAY], 407),
        ("main: rekeyed, arrow, changed-back-merged: changed back, check days", [ONE_DAY | {"n": 1}], [ONE_DAY], 0),
        ("main: rekeyed, arrow, changed-back-merged: changed back, check days", [OTHER_DAY | {"n": 3}], [ONE_DAY], 0),
        ("release: wider, arrow: changed, check latest", [{"temp": 0.0}], [{"temp": 1.0}], 400),
    ],
)
def test_a_known_issue_goes_one_way(
    cases: compat.Cases, where: str, got: list[compat.Row], want: list[compat.Row], issue: int
) -> None:
    who, table, step = where.split(": ")
    kind, head, *order = table.split(", ")
    case = compat.Case(cases, kind, head, *(order or ["changed"]))
    case.compare(who, step, {"ok": got}, want)
    assert [p.issue for p in case.result.problems] == [issue]


@pytest.mark.parametrize(
    ("got", "issue"),
    [([], 416), ([ONE_DAY], 416), ([OTHER_DAY], 416), ([ONE_DAY, OTHER_DAY], 0), ([ONE_DAY, ONE_DAY], 0)],
)
def test_the_newest_rows_in_a_wrong_order_are_no_known_issue(
    cases: compat.Cases, got: list[compat.Row], issue: int
) -> None:
    case = compat.Case(cases, "silent", "arrow", "cached")
    case.compare("release", "check newest of state alarm", {"ok": got}, [OTHER_DAY, ONE_DAY], ordered=True)
    assert [p.issue for p in case.result.problems] == [issue]


def test_buckets_of_a_dropped_day_are_a_known_issue_only_before_the_first_maintenance(cases: compat.Cases) -> None:
    case = compat.Case(cases, "history-day", "arrow", "kept-late")
    for _ in range(2):
        for got, want in (([ONE_DAY, OTHER_DAY], [ONE_DAY]), ([ONE_DAY], [ONE_DAY, OTHER_DAY])):
            case.compare("main", "check days", {"ok": got}, want)
            case.compare("main", "rollup files after maintain", {"ok": got}, want)
        case.done("main", "maintain", [])
    assert [p.issue for p in case.result.problems] == [370, 0, 0, 0, 0, 0, 0, 0]


def test_a_drop_after_the_record_only_explains_the_buckets_of_late_readings(cases: compat.Cases) -> None:
    case = compat.Case(cases, "history-36-hours", "arrow", "kept-shorter")
    case.done("main", "maintain", [])
    kept = [*compat_retention.buckets(compat_retention.readings(0), compat_retention.ACROSS).values()]
    late = compat_retention.unnoticed()
    assert [(row["device"], row["n"]) for row in late] == [("d0", 5), ("d1", 5), ("d2", 5)]
    for got in (
        kept + late,
        kept + late + kept[:1],  # a bucket that is there twice
        kept + late + late[:1],
        kept + late + [late[0] | {"day": late[0]["day"] - compat_retention.ACROSS}],  # before that time
        kept + late + [late[0] | {"day": compat_retention.day(-15)}],  # after it
        kept + late[1:] + [late[0] | {"total": late[0]["total"] + 1}],
        kept + late[1:],
        kept[1:] + late,
    ):
        case.compare("main", "rollup files after maintain", {"ok": got}, kept)
    assert [p.issue for p in case.result.problems] == [370, 0, 0, 0, 0, 0, 0, 0]


@pytest.mark.parametrize("kind", ["wider", "added", "removed"])
@pytest.mark.parametrize("who", ["release", "release's client"])
def test_rows_that_the_release_loses_after_a_change_of_columns_are_no_known_issue(
    cases: compat.Cases, kind: str, who: str
) -> None:
    case = compat.Case(cases, kind, "arrow", "changed")
    case.compare(who, "changed, check latest", {"ok": []}, [ONE])
    assert [p.issue for p in case.result.problems] == [0]


def test_a_late_writer_explains_missing_files_until_they_are_deleted_by_hand(cases: compat.Cases) -> None:
    case = compat.Case(cases, "day", "arrow", "dropped-unmarked")
    gone, other = ({"error": f"RuntimeError: {e}"} for e in ("Object at location x.parquet not found", "Schema error"))
    for phase, answer in (("lost, ", gone), ("lost, ", other), ("tidied, ", gone), ("tidied, ", {"ok": [OTHER]})):
        case.compare("release", f"{phase}check count", answer, [ONE])
    assert [p.issue for p in case.result.problems] == [51, 0, 0, 0]


def shown(who: str, step: str, got: compat.Row | None, want: compat.Row | None) -> compat.Problem:
    """A problem with an answer: one row or none, in place of one or none."""
    return compat.Problem(who, step, "", answers=([got] if got else [], [want] if want else []))


NAN, POINT = {"temp": math.nan}, {"device": "d1", "point": {"x": 1.0}}
ONE, OTHER = {"n": 1}, {"n": 2}
SHOWN = {
    303: ("nested", "arrow", "cached", shown("release's client", "check rows", {"device": "d1"}, POINT)),
    306: ("nan", "json", "cached", shown("release", "check latest", {"temp": None}, NAN)),
    284: ("nan", "arrow", "cached", shown("release", "check high values", None, NAN)),
    416: ("silent", "arrow", "cached", shown("release", "check newest of state alarm", None, ONE)),
    291: ("swapped", "arrow", "changed", shown("release", "changed, check rows", ONE, OTHER)),
    "a type goes by its name": (
        "appended",
        "arrow",
        "changed",
        compat.Problem("release's client", "changed, check rows", TYPES),
    ),
    "new columns and types are left out or an error": (
        "added",
        "arrow",
        "changed",
        shown("release's client", "changed, check rows", ONE, ONE | {"level": 0.5}),
    ),
    282: ("history-day", "arrow", "kept", shown("release", "rollup files after maintain", ONE, OTHER)),
    51: ("day", "arrow", "dropped-behind", shown("release", "lost, files after append", None, ONE)),
    277: ("day", "arrow", "dropped-unmarked", shown("main", "hidden, check latest", OTHER, ONE)),
    400: ("wider", "arrow", "changed", shown("release", "changed, check latest", OTHER, ONE)),
    288: ("added-field", "arrow", "changed", compat.Problem("main", "changed, append", CANT)),
    342: ("rekeyed", "arrow", "changed-back", shown("release", "changed back, check count", OTHER, ONE)),
    406: ("rekeyed", "arrow", "changed-back", shown("main", "changed back, check latest", OTHER, ONE)),
    407: ("rekeyed", "arrow", "changed-back-merged", shown("main", "changed back, check count", OTHER, ONE)),
    290: ("no-total", "arrow", "changed-refreshed", shown("main", "changed, check latest", None, ONE)),
    366: ("no-total", "arrow", "changed", shown("release", "changed, check latest", None, ONE)),
    374: ("deleted-day", "arrow", "changed-maintained", shown("release", "changed, check days", OTHER, None)),
    "days without a reading count as dropped": (
        "deleted-all",
        "arrow",
        "changed-maintained",
        shown("main", "changed, check rollup table", OTHER, None),
    ),
    372: ("numbers", "arrow", "cached", compat.Problem("release's client", "check rows", NO_KEYS)),
    370: ("history-day", "arrow", "kept-late", shown("main", "unrecorded, check days", OTHER, ONE)),
    "a drop by the last release after the record": (
        "history-36-hours",
        "arrow",
        "kept-shorter",
        compat.Problem("main", "rollup files after maintain", "", answers=(compat_retention.unnoticed(), [])),
    ),
}
"""How each known issue shows: the table, its head, and the order, and who does what wrong.

If an issue has two entries, the second is under what it is about."""


@pytest.mark.parametrize("known", compat.KNOWN, ids=lambda known: known.issue)
def test_a_fixed_issue_explains_nothing_in_later_versions(known: compat.Known) -> None:
    kind, head, order, problem = SHOWN.get(known.about, SHOWN[known.issue])
    result = compat.Result(kind, head, order)
    release = known.release or (0, 7, 0)
    after = (*release[:-1], release[-1] + 1)
    assert next(k for k in compat.KNOWN if k.explains(result, problem, release)) is known
    assert known.explains(result, problem, after) == (not known.release)
    in_main = replace(problem, who=problem.who.replace("release", "main"))
    assert known.explains(result, in_main, release) == (known.lasting or not known.release)


def test_an_error_is_only_known_by_what_it_says(cases: compat.Cases) -> None:
    whole = compat.Case(cases, "nested", "json", "cached")
    numbers = compat.Case(cases, "numbers", "arrow", "cached")
    for case in (whole, numbers):
        for who in ("main", "main's client"):
            for step in ("check rows", "check latest", "check high values"):
                case.compare(who, step, {"error": "no", "ok": []}, case.kind.rows(0))
        assert not [p for p in case.result.problems if p.issue]
    numbers.compare("release's client", "check rows", {"error": NO_KEYS}, [])
    assert numbers.result.problems[-1].issue == 372


def test_the_client_has_the_keys_of_a_map_as_text() -> None:
    kind = compat.KINDS["numbers"]
    row = kind.rows(0)[0] | {"by_number": [(0, 1.5), (12, math.nan)]}
    want = [compat.for_client(kind, row)]
    assert compat.difference([row | {"by_number": {"12": None, "0": 1.5}}], want) == ""
    assert compat.difference([row | {"by_number": {"12.0": None, "0": 1.5}}], want)
    assert compat.difference([row], want)


def test_the_summary_shows_a_problem_of_each_group() -> None:
    result = compat.Result("nan", "json", "cached")
    result.problems = [compat.Problem("main", "check", what, n) for what, n in (("a", 306), ("b", 277), ("c", 0))]
    lines = [line.split(" nan, main check: ") for line in compat.summary([result]).splitlines()[::2]]
    assert lines == [["#277 (lasting)", "b"], ["#306", "a"], ["WRONG", "c"]]


def test_the_last_release_is_one_that_pypi_has(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(compat, "on_pypi", lambda _: True)
    newest = compat.last_release()
    assert (compat.FIXTURES / newest).is_dir()
    monkeypatch.setattr(compat, "on_pypi", lambda version: version != newest)
    assert compat.last_release() != newest, "the commit of a release is checked against the one before"
