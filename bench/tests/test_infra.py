"""``infra/``: starting an S3 proxy and a database server, with stand-ins for the proxy and Docker, and their ports."""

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
ENDS = 'raise SystemExit("listen tcp :29100: bind: address already in use")'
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
        source "{INFRA}/proxy.sh"
        start_proxy "{tmp_path}/log" {admin} "{sys.executable}" "{program}" -listen :29100 || exit 1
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


DOCKER = """#!/bin/sh
# One container: `options` has its label.
echo "$1" >> calls
case $1 in
  inspect) [ -e options ] && echo "$(cat options) true" ;;
  rm) rm -f options ;;
  run)
    while [ "$1" != --label ]; do shift; done
    echo "${2#options=}" > options
    ;;
esac
"""


def test_a_server_is_started_again_only_if_its_options_changed(tmp_path: Path) -> None:
    for name, program in {"docker": DOCKER, "curl": "#!/bin/sh\n"}.items():
        (tmp_path / name).write_text(program)
        (tmp_path / name).chmod(0o755)
    env = {**os.environ, "PATH": f"{tmp_path}:{os.environ['PATH']}", "BENCH_SERVERS_DIR": str(tmp_path / "data")}

    def runs() -> int:
        subprocess.run(["bash", INFRA / "servers.sh", "up", "questdb"], cwd=tmp_path, env=env, check=True)
        return (tmp_path / "calls").read_text().split().count("run")

    assert (runs(), runs()) == (1, 1)
    options = tmp_path / "options"
    assert "-p 29900:9000" in options.read_text()
    options.write_text(options.read_text().replace("29900", "59900"))
    assert (runs(), runs()) == (2, 2)


def test_no_port_can_be_an_outgoing_connections() -> None:
    """Linux gives those the ports from 32768 to 60999."""
    servers = subprocess.run(["bash", INFRA / "servers.sh", "env"], capture_output=True, text=True, check=True).stdout
    used = f"{servers} {BenchConfig()} {PROXY} {PROBE_PROXY} {SETUP_PROXY}"
    ports = {int(port) for port in re.findall(r"localhost:(\d+)", used)}
    assert len(ports) >= 10
    assert max(ports) < 32768
