"""An S3 server in memory that lets a test decide what happens to each request of a process.

To hold a request back, to refuse it, or to lose its answer tries an order of events that chance would rarely bring. The
server answers what Timelake asks for: reads with ranges and conditions, conditional writes, listings, and deletes. It
also takes uploads in parts, which is how PyArrow writes.
"""

from __future__ import annotations

import hashlib
import io
import re
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import Enum, auto
from functools import cached_property
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING, override
from urllib.parse import parse_qs, unquote, urlsplit
from xml.sax.saxutils import escape, unescape

from pyiceberg.io.pyarrow import PyArrowFileIO

if TYPE_CHECKING:
    from collections.abc import Mapping
    from io import BufferedIOBase

BUCKET = "bucket"
MODIFIED = "Thu, 01 Jan 2026 00:00:00 GMT"
PAGE = 1000
"""Keys per page of a listing, as on S3."""


class Fate(Enum):
    """What happens to a request."""

    SERVE = auto()
    HOLD = auto()
    """Waits until the gate opens, then it is served."""
    REFUSE = auto()
    """Answered with 403; the store doesn't change."""
    BUSY = auto()
    """Answered with 503, which clients try again; the store doesn't change."""
    LOSE = auto()
    """Served, but the connection closes before the answer."""
    STORED = auto()
    """Served, but answered with 503."""
    TWICE = auto()
    """Served twice, as behind a load balancer that repeats requests. The answer is that to the second one."""


@dataclass(frozen=True)
class Request:
    """One request, counted from 1."""

    number: int
    method: str
    key: str
    """The object, or the prefix of a listing."""
    listing: bool = False
    body: bytes = field(default=b"", repr=False)

    @property
    def version(self) -> int | None:
        """The table version whose metadata file this is."""
        found = re.search(r"/metadata/v(\d+)\.metadata\.json$", self.key)
        return int(found[1]) if found else None

    @property
    def deleted(self) -> list[str]:
        """The objects it deletes: one, or as many as a POST lists."""
        if self.method == "POST":
            return [unescape(key) for key in re.findall(r"<Key>(.*?)</Key>", self.body.decode())]
        return [self.key] if self.method == "DELETE" else []

    def deletes(self, name: str) -> bool:
        """Whether it deletes the object of this name, alone or with others."""
        return any(key.endswith(name) for key in self.deleted)

    @property
    def kind(self) -> str:
        """What it does, and with which files of a table: the same in every run, unlike its number and the names."""
        if self.deleted:
            return f"DELETE {', '.join(sorted({file_kind(key) for key in self.deleted}))}"
        if self.listing:
            return f"LIST {self.key.rstrip('/').rsplit('/', 1)[-1]}"
        return f"{self.method} {file_kind(self.key)}"

    @override
    def __str__(self) -> str:
        return f"{self.method} v{self.version}" if self.version else self.kind


def file_kind(key: str) -> str:
    """What a file is, by its name."""
    name = key.rsplit("/", 1)[-1]
    return next((kind for found, kind in KINDS.items() if re.search(found, name)), name)


KINDS = {
    r"^v\d+\.metadata\.json$": "v",
    r"^lvi.*\.parquet$": "index",
    r"\.parquet$": "data",
    r"^snap-": "manifest list",
    r"-m\d*\.avro$": "manifest",
    r"^version-hint": "hint",
    r"^timelake-head$": "head",
    r"^timelake-expired-": "expired files",
    r"\.probe$": "probe",
}
"""What a table's files are, by name."""


@dataclass(frozen=True)
class Answer:
    """What the server sends back."""

    status: int
    body: bytes = b""
    headers: Mapping[str, str] = field(default_factory=dict)


def error(status: int, code: str) -> Answer:
    """An error as S3 words it."""
    return Answer(status, f"<Error><Code>{code}</Code><Message>{code}</Message></Error>".encode())


def etag(data: bytes) -> str:
    """The ETag S3 gives an object uploaded in one request."""
    return f'"{hashlib.md5(data, usedforsecurity=False).hexdigest()}"'


class Bucket:
    """The objects, by key. Copies of ``objects`` are states to go back to."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.uploads: list[dict[int, bytes]] = []
        """The parts of each upload."""
        self.lock = threading.Lock()

    def restore(self, objects: Mapping[str, bytes]) -> None:
        """Goes back to a state."""
        with self.lock:
            self.objects = dict(objects)

    def answer(self, request: Request, query: Mapping[str, str], headers: Mapping[str, str]) -> Answer:
        """Serves one request, all of it at once."""
        with self.lock:
            if request.listing:
                return self.list(query)
            if "uploads" in query or "uploadId" in query:
                return self.upload(request, query)
            if request.method == "POST":
                for key in request.deleted:
                    self.objects.pop(key, None)
                gone = "".join(f"<Deleted><Key>{escape(k)}</Key></Deleted>" for k in request.deleted)
                return Answer(200, f"<DeleteResult>{gone}</DeleteResult>".encode())
            if request.method == "DELETE":
                self.objects.pop(request.key, None)
                return Answer(204)
            if request.method == "PUT":
                return self.put(request, headers)
            return self.get(request.key, headers)

    def put(self, request: Request, headers: Mapping[str, str]) -> Answer:
        """Writes an object if its conditions hold."""
        old = self.objects.get(request.key)
        if headers.get("if-none-match") == "*" and old is not None:
            return error(412, "PreconditionFailed")
        if (expected := headers.get("if-match")) and (old is None or etag(old) != expected):
            return error(404 if old is None else 412, "NoSuchKey" if old is None else "PreconditionFailed")
        self.objects[request.key] = request.body
        return Answer(200, headers={"etag": etag(request.body)})

    def upload(self, request: Request, query: Mapping[str, str]) -> Answer:
        """Starts an upload in parts, takes a part, or makes the parts an object. One that is given up stays."""
        if "uploads" in query:
            self.uploads.append({})
            return Answer(
                200, f"<R><Key>{escape(request.key)}</Key><UploadId>{len(self.uploads)}</UploadId></R>".encode()
            )
        parts = self.uploads[int(query["uploadId"]) - 1]
        if request.method == "PUT":
            parts[int(query["partNumber"])] = request.body
            return Answer(200, headers={"etag": etag(request.body)})
        if request.method == "POST":
            self.objects[request.key] = b"".join(data for _, data in sorted(parts.items()))
        return Answer(200, b"<CompleteMultipartUploadResult><ETag/></CompleteMultipartUploadResult>")

    def get(self, key: str, headers: Mapping[str, str]) -> Answer:
        """An object, or a range of it."""
        data = self.objects.get(key)
        if data is None:
            return error(404, "NoSuchKey")
        about = {"etag": etag(data), "last-modified": MODIFIED, "accept-ranges": "bytes"}
        if headers.get("if-none-match") == about["etag"]:
            return Answer(304, headers=about)
        if headers.get("if-match", about["etag"]) != about["etag"]:
            return error(412, "PreconditionFailed")
        wanted = re.fullmatch(r"bytes=(\d*)-(\d*)", headers.get("range", ""))
        if not wanted:
            return Answer(200, data, about)
        first, last = wanted[1], wanted[2]
        start = int(first) if first else max(len(data) - int(last), 0)
        end = min(int(last) + 1, len(data)) if first and last else len(data)
        if start >= len(data):
            return error(416, "InvalidRange")
        return Answer(206, data[start:end], about | {"content-range": f"bytes {start}-{end - 1}/{len(data)}"})

    def list(self, query: Mapping[str, str]) -> Answer:
        """A page of keys, in order."""
        prefix, delimiter = query.get("prefix", ""), query.get("delimiter", "")
        after = max(query.get("start-after", ""), query.get("continuation-token", ""))
        size = min(int(query.get("max-keys", PAGE)), PAGE)
        entries: dict[str, str] = {}
        last = ""
        for key in sorted(k for k in self.objects if k.startswith(prefix) and k > after):
            folder, cut, _ = key[len(prefix) :].partition(delimiter) if delimiter else ("", "", "")
            name = prefix + folder + cut if cut else key
            if name not in entries and len(entries) == size:
                break
            last = key
            entries[name] = (
                f"<CommonPrefixes><Prefix>{escape(name)}</Prefix></CommonPrefixes>"
                if cut
                else f"<Contents><Key>{escape(key)}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified>"
                f"<ETag>{escape(etag(self.objects[key]))}</ETag><Size>{len(self.objects[key])}</Size></Contents>"
            )
        else:
            last = ""
        more = f"<NextContinuationToken>{escape(last)}</NextContinuationToken>" if last else ""
        page = f"<KeyCount>{len(entries)}</KeyCount><IsTruncated>{str(bool(last)).lower()}</IsTruncated>{more}"
        return Answer(200, f"<ListBucketResult>{page}{''.join(entries.values())}</ListBucketResult>".encode())


LIMIT = 5
"""Seconds to wait for a process at most."""
CLIENT_LIMIT = 60
"""Seconds that PyArrow waits for the server. Its own 3 are too few where more processes run than there are cores."""

Rule = Callable[[Request], Fate]


def serve(_: Request) -> Fate:
    """The rule that changes nothing."""
    return Fate.SERVE


class Gate:
    """Counts the requests of one process, and lets a rule decide what happens to each."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.opened = threading.Event()
        self.active = 0
        """Requests that have come and aren't answered yet."""
        self.reset()

    def reset(self, rule: Rule = serve) -> None:
        """Counts from 1 again, by a new rule. Requests still held go on."""
        self.opened.set()
        with self.lock:
            self.rule = rule
            self.count = 0
            self.served: list[tuple[Request, int]] = []
            self.met: Request | None = None
            """The first request that the rule didn't let through."""
            self.reached, self.opened = threading.Event(), threading.Event()
            self.changed = time.monotonic()

    def open(self, rule: Rule = serve) -> None:
        """Lets the held requests go on, and those that follow by this rule, which can hold them again."""
        with self.lock:
            self.rule = rule
            opened, self.opened = self.opened, threading.Event()
        opened.set()

    @property
    def committed(self) -> bool:
        """Whether the process wrote a version of a table."""
        return any(r.method == "PUT" and r.version and status == 200 for r, status in list(self.served))

    def settle(self, quiet: float = 0.1, until: Callable[[], bool] = lambda: False) -> None:
        """Waits until something is so, or the process has been quiet for a moment: its background writes are done."""
        end = time.monotonic() + LIMIT
        while not until() and time.monotonic() < end and (self.active or time.monotonic() - self.changed < quiet):
            time.sleep(0.01)

    def admit(self, method: str, key: str, body: bytes, *, listing: bool) -> tuple[Request, Fate]:
        """Counts a request, holds it if the rule says so, and returns what happens to it then."""
        with self.lock:
            self.count += 1
            self.active += 1
            self.changed = time.monotonic()
            opened, reached = self.opened, self.reached
            request = Request(self.count, method, key, listing, body)
            fate = self.rule(request)
            if fate is not Fate.SERVE and self.met is None:
                self.met = request
        if fate is Fate.HOLD:
            reached.set()
            opened.wait()
            fate = Fate.SERVE
        return request, fate

    def done(self, request: Request, status: int) -> None:
        """Notes the answer to a request."""
        with self.lock:
            self.served.append((request, status))
            self.active -= 1
            self.changed = time.monotonic()
        if self.met is request:
            self.reached.set()


def carry_out(fate: Fate, serve: Callable[[], Answer]) -> Answer:
    """The answer to a request with this fate, which is served or not."""
    if fate is Fate.REFUSE:
        return error(403, "AccessDenied")
    if fate is Fate.BUSY:
        return error(503, "SlowDown")
    answer = serve()
    if fate is Fate.TWICE:
        answer = serve()
    return error(503, "SlowDown") if fate is Fate.STORED else answer


def unchunked(stream: BufferedIOBase) -> bytes:
    """A body that comes in chunks, each after its size, with checksums at the end. S3 has this too, inside HTTP's."""
    data = b""
    while size := int(stream.readline().split(b";")[0], 16):
        data += stream.read(size)
        stream.readline()
    while stream.readline().strip():
        pass
    return data


class Server:
    """Serves a bucket on a port of its own, through a gate if it has one."""

    def __init__(self, bucket: Bucket, gate: Gate | None = None) -> None:
        gate = self.gate = gate or Gate()

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            wbufsize = 1 << 16  # head and body leave together: apart, the body waits for a delayed acknowledgment
            disable_nagle_algorithm = True

            @override
            def log_message(self, format: str, *args: object) -> None:
                """Prints nothing."""

            @override
            def handle_expect_100(self) -> bool:
                """Asks for the body at once."""
                self.wfile.write(b"HTTP/1.1 100 Continue\r\n\r\n")
                self.wfile.flush()
                return True

            def body(self) -> bytes:
                chunked = self.headers.get("transfer-encoding") == "chunked"
                body = unchunked(self.rfile) if chunked else self.rfile.read(int(self.headers["content-length"] or 0))
                return unchunked(io.BytesIO(body)) if self.headers.get("content-encoding") == "aws-chunked" else body

            def handle_request(self) -> None:
                body = self.body()
                parts = urlsplit(self.path)
                key = unquote(parts.path).removeprefix(f"/{BUCKET}").removeprefix("/")
                query = {k: v[0] for k, v in parse_qs(parts.query, keep_blank_values=True).items()}
                listing = "list-type" in query
                name = query.get("prefix", "") if listing else key
                request, fate = gate.admit(self.command, name, body, listing=listing)
                headers = {k.lower(): v for k, v in self.headers.items()}
                answer = carry_out(fate, lambda: bucket.answer(request, query, headers))
                gate.done(request, answer.status)
                if fate is Fate.LOSE:
                    self.close_connection = True
                else:
                    self.send(answer)

            def send(self, answer: Answer) -> None:
                try:
                    self.send_response_only(answer.status)
                    for name, value in answer.headers.items():
                        self.send_header(name, value)
                    if answer.status not in {204, 304}:
                        self.send_header("content-length", str(len(answer.body)))
                    self.end_headers()
                    if self.command != "HEAD":
                        self.wfile.write(answer.body)
                except OSError:  # the process has ended
                    self.close_connection = True

            do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = handle_request  # noqa: N815 (names of the base class)

        class Threads(ThreadingHTTPServer):
            daemon_threads = True
            request_queue_size = 128

            @override
            def handle_error(self, request: object, client_address: object) -> None:
                """Prints nothing: a process that is killed leaves its connections open."""

        self.http = Threads(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.http.serve_forever, daemon=True).start()

    def options(self) -> dict[str, str]:
        """The storage options of a lake on this server."""
        return {
            "aws_endpoint": f"http://127.0.0.1:{self.http.server_port}",
            "aws_access_key_id": "test",
            "aws_secret_access_key": "test",
            "aws_region": "us-east-1",
            "aws_allow_http": "true",
        }

    def pyiceberg_properties(self) -> dict[str, str]:
        """The same for PyIceberg, which reads and writes through PyArrow."""
        options = self.options()
        return {
            "s3.endpoint": options["aws_endpoint"],
            "s3.access-key-id": options["aws_access_key_id"],
            "s3.secret-access-key": options["aws_secret_access_key"],
            "s3.region": options["aws_region"],
            "s3.connect-timeout": str(CLIENT_LIMIT),
            "s3.request-timeout": str(CLIENT_LIMIT),
        }

    @cached_property
    def file_io(self) -> PyArrowFileIO:
        """PyIceberg's way to the files, one for the whole server.

        Each has an S3 client with connections of its own, which stay open until it's collected, and each connection has
        a thread here. With one for every read, a process had up to 4,500 threads.
        """
        return PyArrowFileIO(self.pyiceberg_properties())

    def close(self) -> None:
        """Stops listening."""
        self.http.shutdown()
        self.http.server_close()
