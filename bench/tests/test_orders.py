"""Orders of events around a commit (``timebench.orders``), and the S3 server in memory they run on."""

from __future__ import annotations

import os
import shutil
import threading
import time
import urllib.error
import urllib.request
from itertools import permutations
from typing import TYPE_CHECKING, override

import pytest
from pyarrow import fs

from timebench import orders
from timebench.compat_changes import Folder
from timebench.s3_memory import BUCKET, CLIENT_LIMIT, Answer, Bucket, Fate, Gate, Request, Server

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping


@pytest.fixture
def gate() -> Gate:
    return Gate()


@pytest.fixture
def server(gate: Gate) -> Iterator[Server]:
    server = Server(Bucket(), gate)
    yield server
    gate.reset()
    server.close()


def ask(server: Server, method: str, path: str, body: bytes = b"", **headers: str) -> tuple[int, bytes, dict[str, str]]:
    """Sends a request; header names are written with underscores."""
    url = f"{server.options()['aws_endpoint']}/{BUCKET}/{path}"
    fields = {name.replace("_", "-"): value for name, value in headers.items()}
    request = urllib.request.Request(url, data=body or None, method=method, headers=fields)  # noqa: S310 (http, to itself)
    try:
        with urllib.request.urlopen(request, timeout=10) as answer:  # noqa: S310 (the same)
            return answer.status, answer.read(), {k.lower(): v for k, v in answer.headers.items()}
    except urllib.error.HTTPError as e:
        return e.code, e.read(), {k.lower(): v for k, v in e.headers.items()}


def test_an_object_is_written_once_if_the_client_asks_for_that(server: Server) -> None:
    status, _, headers = ask(server, "PUT", "a", b"one", if_none_match="*")
    assert status == 200
    assert ask(server, "PUT", "a", b"two", if_none_match="*")[0] == 412
    assert ask(server, "PUT", "a", b"two", if_match='"other"')[0] == 412
    assert ask(server, "GET", "a")[1] == b"one"
    assert ask(server, "PUT", "a", b"two", if_match=headers["etag"])[0] == 200
    assert ask(server, "GET", "a", if_none_match=headers["etag"])[:2] == (200, b"two")
    assert ask(server, "PUT", "b", b"new", if_match='"other"')[0] == 404


def test_ranges(server: Server) -> None:
    ask(server, "PUT", "a", b"0123456789")
    for wanted, got in (("bytes=2-4", b"234"), ("bytes=7-", b"789"), ("bytes=-3", b"789"), ("bytes=8-99", b"89")):
        status, body, headers = ask(server, "GET", "a", range=wanted)
        assert (status, body) == (206, got)
    assert headers["content-range"] == "bytes 8-9/10"
    assert ask(server, "GET", "a", range="bytes=10-")[0] == 416
    status, body, headers = ask(server, "HEAD", "a")
    assert (status, body, headers["content-length"]) == (200, b"", "10")


def test_a_listing_goes_on_where_the_last_page_ended(server: Server) -> None:
    for key in ("t/a", "t/b/1", "t/b/2", "t/c", "u"):
        ask(server, "PUT", key, b"x")
    page = ask(server, "GET", "?list-type=2&prefix=t/&delimiter=/&max-keys=2")[1].decode()
    assert "<Key>t/a</Key>" in page
    assert "<Prefix>t/b/</Prefix>" in page
    assert "t/c" not in page
    token = page.split("<NextContinuationToken>")[1].split("<")[0]
    page = ask(server, "GET", f"?list-type=2&prefix=t/&delimiter=/&max-keys=2&continuation-token={token}")[1].decode()
    assert "<Key>t/c</Key>" in page
    assert "t/b" not in page
    assert "<IsTruncated>false</IsTruncated>" in page


def test_many_objects_are_deleted_at_once(server: Server) -> None:
    for key in ("a", "b", "c"):
        ask(server, "PUT", key, b"x")
    body = b"<Delete><Object><Key>a</Key></Object><Object><Key>b</Key></Object></Delete>"
    assert ask(server, "POST", "?delete", body)[0] == 200
    assert [ask(server, "HEAD", key)[0] for key in ("a", "b", "c")] == [404, 404, 200]


def test_an_object_comes_in_parts_and_in_chunks(server: Server) -> None:
    options = server.options()
    files = fs.S3FileSystem(
        endpoint_override=options["aws_endpoint"],
        access_key=options["aws_access_key_id"],
        secret_key=options["aws_secret_access_key"],
        region=options["aws_region"],
        connect_timeout=CLIENT_LIMIT,
        request_timeout=CLIENT_LIMIT,
    )
    data = bytes(range(256)) * 50_000  # more than the first part, which is at least 5 MiB, holds
    with files.open_output_stream(f"{BUCKET}/a/day=1/file") as out:
        out.write(data)
    assert ask(server, "GET", "a/day=1/file")[1] == data


def test_pyiceberg_waits_for_a_slow_server() -> None:
    """On a busy machine an answer can take longer than the 3 seconds that PyArrow waits by itself."""

    class Slow(Bucket):
        @override
        def answer(self, request: Request, query: Mapping[str, str], headers: Mapping[str, str]) -> Answer:
            if request.method == "HEAD":
                time.sleep(5)
            return super().answer(request, query, headers)

    bucket = Slow()
    bucket.restore({"a": b"four"})
    server = Server(bucket)
    try:
        assert len(server.file_io.new_input(f"s3://{BUCKET}/a")) == 4
    finally:
        server.close()


def test_pyiceberg_reads_a_server_with_the_same_connections() -> None:
    """With an S3 client for every read, thousands of connections stayed open, each with a thread of the server."""
    bucket = Bucket()
    server = Server(bucket)
    try:
        assert Folder(server, bucket, "a").io is Folder(server, bucket, "b").io
    finally:
        server.close()


def test_the_gate_decides_what_happens_to_a_request(server: Server, gate: Gate) -> None:
    fates = {1: Fate.REFUSE, 2: Fate.BUSY, 3: Fate.LOSE}
    gate.reset(lambda r: fates.get(r.number, Fate.SERVE))
    assert ask(server, "PUT", "a", b"x")[0] == 403
    assert ask(server, "PUT", "a", b"x")[0] == 503
    with pytest.raises(OSError, match="closed connection"):
        ask(server, "PUT", "b", b"x")
    assert gate.met
    assert gate.met.number == 1
    assert ask(server, "GET", "a")[0] == 404
    assert ask(server, "GET", "b")[1] == b"x"


def test_the_gate_can_hide_an_answer_or_repeat_a_request(server: Server, gate: Gate) -> None:
    fates = {1: Fate.STORED, 2: Fate.TWICE}
    gate.reset(lambda r: fates.get(r.number, Fate.SERVE))
    assert ask(server, "PUT", "a", b"x", if_none_match="*")[0] == 503
    assert ask(server, "PUT", "b", b"y", if_none_match="*")[0] == 412
    assert [ask(server, "GET", key)[1] for key in ("a", "b")] == [b"x", b"y"]


def test_a_held_request_reaches_the_store_when_the_gate_opens(server: Server, gate: Gate) -> None:
    gate.reset(orders.held_from(orders.Step(("PUT a",))))
    writer = threading.Thread(target=ask, args=(server, "PUT", "a", b"x"))
    writer.start()
    assert gate.reached.wait(5)
    assert not gate.served
    gate.open()
    writer.join(5)
    assert [(str(r), status) for r, status in gate.served] == [("PUT a", 200)]


def test_an_open_gate_can_hold_what_comes_next(server: Server, gate: Gate) -> None:
    gate.reset(orders.held_from(orders.Step(("PUT a",))))
    gate.open(orders.held_from(orders.Step(("PUT b",))))
    assert ask(server, "PUT", "a", b"x")[0] == 200
    writer = threading.Thread(target=ask, args=(server, "PUT", "b", b"x"))
    writer.start()
    assert gate.reached.wait(5)
    assert [str(r) for r, _ in gate.served] == ["PUT a"]
    gate.open()
    writer.join(5)
    assert [str(r) for r, _ in gate.served] == ["PUT a", "PUT b"]


def test_names_of_requests() -> None:
    names = {
        "lake/iot/r/data/x.parquet": "data",
        "lake/iot/r/metadata/abc-m0.avro": "manifest",
        "lake/iot/r/metadata/snap-1-abc.avro": "manifest list",
        "lake/iot/r/metadata/v12.metadata.json": "v12",
        "lake/iot/r/metadata/timelake-head": "head",
    }
    assert [str(Request(1, "PUT", key)) for key in names] == [f"PUT {name}" for name in names.values()]


def test_what_a_request_does() -> None:
    both = b"<Key>lake/iot/r/data/x.parquet</Key><Key>lake/iot/r/metadata/v3.metadata.json</Key>"
    for request, name, kind in (
        (Request(1, "PUT", f"{METADATA}/v12.metadata.json"), "PUT v12", "PUT v"),
        (Request(1, "GET", f"{METADATA}/v", listing=True), "LIST v", "LIST v"),
        (Request(1, "PUT", f"{METADATA}/timelake-expired-17-ab.json"), "PUT expired files", "PUT expired files"),
        (Request(1, "DELETE", f"{METADATA}/v3.metadata.json"), "DELETE v3", "DELETE v"),
        (Request(1, "POST", "", body=both), "DELETE data, v", "DELETE data, v"),
    ):
        assert (str(request), request.kind) == (name, kind)


def requests(*sent: str) -> list[Request]:
    """Requests, each given as method and file."""
    return [Request(n, what.split(" ")[0], what.split(" ")[1]) for n, what in enumerate(sent, 1)]


METADATA = "lake/iot/r/metadata"
VERSION, HINT = f"PUT {METADATA}/v2.metadata.json", f"PUT {METADATA}/version-hint.text"
READ, WRITE = f"GET {METADATA}/timelake-head", f"PUT {METADATA}/timelake-head"
AT_ONCE = orders.Step(("PUT hint", "GET head", "PUT head"))


def test_the_last_request_holds_the_hint_and_the_head() -> None:
    for background in permutations((HINT, READ, WRITE)):
        steps = orders.Steps.of([requests(VERSION, *background)])
        assert steps
        assert set(steps.last.kinds) == set(AT_ONCE.kinds)
        assert (steps.last.nth, steps.commit, steps.pruned) == (1, orders.Step(("PUT v",)), None)
    steps = orders.Steps.of([requests(READ, VERSION, HINT, READ, f"DELETE {METADATA}/v1.metadata.json")])
    assert steps
    assert steps.last == steps.pruned == orders.Step(("DELETE v",))
    steps = orders.Steps.of([requests(READ, VERSION, HINT, READ)])
    assert steps
    assert steps.last.nth == 2, "the first one of the head is before the commit"
    assert orders.Steps.of([requests(READ, HINT)]) is None
    # Each of the appends has to do it, not only the one with the fewest requests.
    assert orders.Steps.of([requests(VERSION), requests(READ, HINT)]) is None
    pruning = requests(VERSION, f"DELETE {METADATA}/v1.metadata.json")
    steps = orders.Steps.of([pruning, requests(READ, READ, VERSION)])
    assert steps
    assert steps.pruned is None


def test_a_writer_is_held_only_where_every_append_comes() -> None:
    data = "PUT lake/iot/r/data/x.parquet"
    steps = orders.Steps.of([requests(READ, data, data, VERSION), requests(data, READ, READ, data, VERSION)])
    assert steps
    assert [str(step) for step in steps.tried] == ["GET head", "PUT data", "PUT data 2", "PUT v"]
    steps = orders.Steps.of([requests(READ, data, data, VERSION), requests(data, READ, READ, READ, VERSION)])
    assert steps
    assert [str(step) for step in steps.tried] == ["GET head", "PUT data", "PUT v"]


def test_a_writer_is_held_at_what_a_request_does_and_not_at_its_number() -> None:
    data = "PUT lake/iot/r/data/x.parquet"
    for sent in ((data, VERSION, HINT), (data, READ, data, VERSION, READ, HINT)):
        rule = orders.held_from(orders.Step(("PUT v",)))
        fates = [rule(r) for r in requests(*sent)]
        at = sent.index(VERSION)
        assert fates == [Fate.SERVE] * at + [Fate.HOLD] * (len(sent) - at)
        rule = orders.only(orders.Step(("PUT v",)), Fate.LOSE)
        assert [rule(r) for r in requests(*sent)] == [Fate.LOSE if r == VERSION else Fate.SERVE for r in sent]
    rule = orders.held_from(orders.Step(("PUT data",), 2))
    assert [rule(r) for r in requests(data, READ, data, READ)] == [Fate.SERVE, Fate.SERVE, Fate.HOLD, Fate.HOLD]


def test_every_group_of_the_quick_set_exists() -> None:
    assert set(orders.QUICK) <= set(orders.groups())
    with pytest.raises(ValueError, match="nothing/one"):
        orders.Options(("nothing/one",)).chosen()
    assert orders.Options(("behind",), quick=True).chosen() == [g for g in orders.QUICK if g.startswith("behind/")]


@pytest.mark.parametrize(("ran", "enough"), [(0, False), (2, False), (3, True)])
def test_a_group_with_too_few_orders_fails(monkeypatch: pytest.MonkeyPatch, *, ran: int, enough: bool) -> None:
    monkeypatch.setattr(orders.Orders, "gap", lambda _: iter([orders.Result("gap", str(n)) for n in range(ran)]))
    check = orders.Orders.__new__(orders.Orders)  # without the server and the processes
    check.bugs = []
    wrong = [r for r in check.group("gap") if r.wrong]
    assert ([(r.wrong, r.notes) for r in wrong] == []) == enough, wrong


BUG = orders.Bug("a bug for the tests", 2, "expiring/drop-.*|gap", ".*", frozenset({orders.DELETED}))


def test_the_groups_of_an_open_bug(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(orders, "BUGS", (BUG,))
    assert orders.Options(issue=2).chosen() == ["expiring/drop-0", "expiring/drop-5", "expiring/drop-20", "gap"]
    assert orders.Options(("expiring/drop-5",), issue=2).chosen() == ["expiring/drop-5"]
    with pytest.raises(ValueError, match="no group for #1 "):
        orders.Options(issue=1).chosen()
    for nothing in (orders.Options(("unread",), js=True), orders.Options(("fresh", "dropper"), js=True)):
        with pytest.raises(ValueError, match=r"no orders with these options: (unread|dropper) "):
            nothing.chosen()
    dropping = orders.Bug(
        "a bug that the JavaScript writer can't meet", 3, "dropper", ".*", frozenset({orders.DELETED})
    )
    monkeypatch.setattr(orders, "BUGS", (dropping,))
    with pytest.raises(ValueError, match="leave no orders for #3"):
        orders.Options(issue=3, js=True).chosen()


def test_an_open_bug_explains_only_what_follows_from_it() -> None:
    result = orders.Result("expiring/drop-5", "299", "POST (many)", wrong=[orders.DELETED, orders.UNREADABLE])
    assert BUG.explains(result)
    result.add(orders.MISSING, "a row that the bug doesn't take")
    assert not BUG.explains(result)


def test_answers_that_differ_only_in_numbers_are_one() -> None:
    results = [orders.Result("purger", f"order {n}") for n in range(3)]
    for n, result in enumerate(results[:2]):
        result.told("drop", {"error": f"v{n + 9} of 0b5c1f7a-19d4-4f0e-9d3e-5a1b2c3d4e{n}f is there"})
    results[2].told("drop", {"ok": None})
    assert orders.told(results).splitlines() == [
        "purger               drop: 2 x vN of N is there (first: order 0)",
        "purger               drop: 1 x ok (first: order 2)",
    ]


@pytest.mark.parametrize(
    "js", [False, pytest.param(True, marks=pytest.mark.skipif(shutil.which("bun") is None, reason="needs Bun"))]
)
def test_no_order_of_events_loses_or_doubles_a_row(*, js: bool) -> None:
    options = orders.Options(quick=True, js=js)
    assert options.catalog or not os.environ.get("CI"), "build it first: cargo build -p timelake-catalog"
    results = [result for _, group in orders.run(options) for result in group]
    assert {r.group for r in results} == set(options.possible())
    assert not [r for r in results if r.wrong], orders.table(results)
    known = {name for r in results for name in r.known}
    shown = {str(bug) for bug in orders.bugs(js=js) if set(bug.shown_by()) & set(options.possible())}
    assert known >= shown, "fixed? then take it out of BUGS"
