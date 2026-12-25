"""``infra/ports.sh``: the benchmark's ports, and starting an S3 proxy on them, with a stand-in for the proxy."""

from __future__ import annotations

import http.server
import os
import re
import subprocess
import sys
import threading
from typing import TYPE_CHECKING

import pytest

from timebench import BENCH
from timebench.config import BenchConfig
from timebench.s3 import PROBE_PROXY, PROXY, SETUP_PROXY

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

INFRA = BENCH / "infra"
SERVES = """
import http.server, os, sys, threading

class Stats(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()

threading.Timer(60, os._exit, [0]).start()  # should the test end without stopping it
http.server.HTTPServer(("", int(sys.argv[-1].lstrip(":"))), Stats).serve_forever()
"""
ENDS = 'raise SystemExit("listen tcp :59100: bind: address already in use")'
HANGS = "import time; time.sleep(60)"


@pytest.fixture
def admin() -> int:
    """A port nothing listens on."""
    with http.server.HTTPServer(("127.0.0.1", 0), http.server.BaseHTTPRequestHandler) as server:
        return server.server_port


def start(tmp_path: Path, admin: int, proxy: str, tries: int = 150) -> subprocess.CompletedProcess[str]:
    """Runs ``start_proxy`` for a stand-in, and stops the stand-in if it started."""
    program = tmp_path / "proxy.py"
    program.write_text(proxy)
    script = f"""
        source "{INFRA}/ports.sh"
        start_proxy "{tmp_path}/log" {admin} "{sys.executable}" "{program}" -listen :59100 || exit 1
        kill $!
    """
    env = {**os.environ, "PROXY_TRIES": str(tries)}
    return subprocess.run(["bash", "-c", script], env=env, capture_output=True, text=True, timeout=60, check=False)


def test_a_proxy_that_serves_has_started(tmp_path: Path, admin: int) -> None:
    done = start(tmp_path, admin, SERVES)
    assert (done.returncode, done.stderr) == (0, "")


def test_a_proxy_without_its_port_says_why(tmp_path: Path, admin: int) -> None:
    done = start(tmp_path, admin, ENDS, tries=100_000)  # it isn't waited for
    assert done.returncode == 1
    assert "address already in use" in done.stderr


def test_a_proxy_that_never_serves_is_given_up(tmp_path: Path, admin: int) -> None:
    done = start(tmp_path, admin, HANGS, tries=2)
    assert done.returncode == 1
    assert f"admin port {admin} didn't start" in done.stderr


@pytest.fixture
def older() -> Iterator[int]:
    """The admin port of a proxy that still runs."""

    class Stats(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(200)
            self.end_headers()

    with http.server.HTTPServer(("127.0.0.1", 0), Stats) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        yield server.server_port
        server.shutdown()


def test_an_older_proxy_is_not_taken_for_the_new_one(tmp_path: Path, older: int) -> None:
    done = start(tmp_path, older, ENDS)
    assert done.returncode == 1
    assert "runs already" in done.stderr


def test_every_port_is_reserved() -> None:
    listed = subprocess.run(
        ["bash", "-c", f'source "{INFRA}/ports.sh"; echo $BENCH_PORTS'], capture_output=True, text=True, check=True
    ).stdout
    reserved = {
        port
        for first, _, last in (part.partition("-") for part in listed.strip().split(","))
        for port in range(int(first), int(last or first) + 1)
    }
    servers = subprocess.run(["bash", INFRA / "servers.sh", "env"], capture_output=True, text=True, check=True).stdout
    used = f"{servers} {BenchConfig()} {PROXY} {PROBE_PROXY} {SETUP_PROXY}"
    ports = {int(port) for port in re.findall(r"localhost:(\d+)", used)}
    assert len(ports) >= 10
    assert ports <= reserved
