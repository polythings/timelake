"""Writes the lake that tests use to prove that today's code reads what a release wrote.

    uv run python scripts/upgrade_fixture.py 0.8.0                       # with the CLI of the GitHub release
    uv run python scripts/upgrade_fixture.py 0.8.0 --cli path/timelake   # with a CLI built from its tag
    uv run python scripts/upgrade_fixture.py --future                    # a table of a format no release has yet

``fixtures/upgrade/<version>/lake`` is what that version's own CLI wrote: tables with every kind of state it keeps
(head object, last-value index, compacted files, expired snapshots, retention, batch ids, rollups).
``expect.json`` holds the answers, worked out here from the rows, not asked of the release. A fixture is never written
again: it stands for the tables people have. ``scripts/release.py`` adds one per release.
"""

from __future__ import annotations

import argparse
import csv
import datetime
import json
import platform
import re
import shutil
import subprocess
import tarfile
import tempfile
import urllib.request
from pathlib import Path
from typing import Any

FIXTURES = Path(__file__).resolve().parent.parent / "fixtures" / "upgrade"
URL = "http://127.0.0.1/lake"
"""Where the tables say they are, whatever directory the files are in (storage option ``timelake_local_root``)."""
START = 1_767_225_600
"""2026-01-01 00:00 UTC."""
STEP = 1800
DEVICES = ("d0", "d1", "d2")
SCHEMA = "time:timestamptz,device_id:string,temp:double"
BATCH = "load-2"
ROLLUP = """CREATE MATERIALIZED ROLLUP iot.readings_1h AS
SELECT time_bucket(INTERVAL '1 hour', time) AS time, device_id, sum(temp) AS sum_temp, count(temp) AS count_temp
FROM iot.readings GROUP BY 1, 2"""
ASSET = "https://github.com/polythings/timelake/releases/download/v{version}/timelake-cli-{target}.tar.xz"

Row = tuple[int, str, float]
"""Time (seconds since the epoch), device, and temperature (in quarters, so that sums are exact)."""


def readings(first: int, steps: int, offset: float = 0.0) -> list[Row]:
    """A reading of every device every half hour, from step ``first``."""
    return [
        (START + s * STEP, d, 20 + (s % 16) / 4 + i + offset)
        for s in range(first, first + steps)
        for i, d in enumerate(DEVICES)
    ]


def write_csv(path: Path, rows: list[Row]) -> str:
    """Writes rows as a CSV file and returns its path."""
    with path.open("w", newline="") as f:
        out = csv.writer(f)
        out.writerow(["time", "device_id", "temp"])
        out.writerows((f"{t}", d, v) for t, d, v in map(iso, rows))
    return str(path)


def iso(row: Row) -> tuple[str, str, float]:
    """A row with its time as text."""
    return datetime.datetime.fromtimestamp(row[0], datetime.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"), row[1], row[2]


class Cli:
    """A release's command-line tool, writing into one directory."""

    def __init__(self, binary: Path, root: Path) -> None:
        self.command = [str(binary), "-w", URL, "-o", f"timelake_local_root={root}"]

    def __call__(self, *args: str) -> str:
        """Runs a command; fails loudly."""
        done = subprocess.run([*self.command, *args], capture_output=True, text=True, check=False)  # noqa: S603
        if done.returncode:
            raise SystemExit(f"timelake {' '.join(args)}: {done.stderr}")
        return done.stdout


def download(version: str, into: Path) -> Path:
    """The CLI of a GitHub release for this machine."""
    arch = {"arm64": "aarch64", "aarch64": "aarch64", "x86_64": "x86_64"}[platform.machine()]
    system = {"Darwin": "apple-darwin", "Linux": "unknown-linux-gnu"}[platform.system()]
    archive = into / "timelake.tar.xz"
    urllib.request.urlretrieve(ASSET.format(version=version, target=f"{arch}-{system}"), archive)  # noqa: S310
    with tarfile.open(archive) as tar:
        tar.extractall(into, filter="data")
    return next(into.glob("*/timelake"))


def write_lake(cli: Cli, version: tuple[int, ...], tmp: Path) -> dict[str, list[Row]]:
    """Writes the tables; returns the rows each must have."""
    # Two loads that overlap by a day, the second with corrected values, and nothing compacted.
    first, second = readings(0, 96), readings(48, 96, offset=0.25)
    series = ["--time-column", "time", "--series-key", "device_id"]
    cli("create", "iot.readings", "--schema", SCHEMA, *series)
    cli("append", "iot.readings", write_csv(tmp / "a.csv", first), "--no-maintain")
    cli("append", "iot.readings", write_csv(tmp / "b.csv", second), "--no-maintain", "--batch-id", BATCH)
    newest = {(t, d): v for t, d, v in [*first, *second]}
    if version >= (0, 5):  # rollups came with 0.5
        cli("sql", ROLLUP)

    # Many small loads, one with a reading past the retention, then maintenance: compacted files, expired snapshots.
    parts = [readings(s, 10) for s in range(0, 40, 10)]
    parts[0].append((START - 9000 * 86400, "d0", 1.0))
    props = [
        "--retention",
        "7300d",
        "--prop",
        "timelake.max-snapshots=2",
        "--prop",
        "timelake.min-snapshots=1",
        "--prop",
        "timelake.compact-min-files=2",
    ]
    cli("create", "iot.compacted", "--schema", SCHEMA, *series, *props)
    for part in parts:
        cli("append", "iot.compacted", write_csv(tmp / "part.csv", part), "--no-maintain")
    cli("maintain", "iot.compacted")

    # A plain table: no time column, no series.
    cli("create", "iot.places", "--schema", SCHEMA)
    cli("append", "iot.places", write_csv(tmp / "places.csv", first[:3]))
    return {
        "iot.readings": [(t, d, v) for (t, d), v in newest.items()],
        "iot.compacted": [r for part in parts for r in part if r[0] >= START],
        "iot.places": first[:3],
    }


def answers(rows: dict[str, list[Row]]) -> dict[str, Any]:
    """The queries every version must answer, and their results."""
    queries = []
    for table, all_rows in rows.items():
        groups = [
            {"device_id": d, "n": len(mine), "total": sum(mine), "low": min(mine), "high": max(mine)}
            for d in DEVICES
            if (mine := [v for _, device, v in all_rows if device == d])
        ]
        sql = "SELECT device_id, count(*) AS n, sum(temp) AS total, min(temp) AS low, max(temp) AS high"
        queries.append({"sql": f"{sql} FROM {table} GROUP BY device_id ORDER BY device_id", "rows": groups})
    day = [v for t, d, v in rows["iot.readings"] if START + 86400 <= t < START + 90000 and d == "d1"]
    queries.append(  # the hour the rollup holds, where there is one
        {
            "sql": "SELECT count(temp) AS n, sum(temp) AS total FROM iot.readings WHERE device_id = 'd1' "
            "AND time >= '2026-01-02T00:00:00Z' AND time < '2026-01-02T01:00:00Z' "
            "GROUP BY time_bucket(INTERVAL '1 hour', time)",
            "rows": [{"n": len(day), "total": sum(day)}],
        }
    )
    latest = {
        table: [
            {"device_id": d, "time": t, "temp": v}
            for t, d, v in sorted((max(r for r in rows[table] if r[1] == d) for d in DEVICES), key=lambda r: r[1])
        ]
        for table in ("iot.readings", "iot.compacted")
    }
    return {"queries": queries, "latest": latest}


def newest_metadata(table: Path) -> Path:
    """The table's current metadata file."""
    return max((table / "metadata").glob("v*.metadata.json"), key=lambda p: int(p.name[1:].split(".")[0]))


def write(version: str, binary: Path | None) -> None:
    """Writes the fixture of a release."""
    target = FIXTURES / version
    if target.exists():
        raise SystemExit(f"{target} exists: a fixture is never written again")
    with tempfile.TemporaryDirectory() as name:
        tmp = Path(name)
        cli = Cli(binary or download(version, tmp), tmp / "out")
        if cli("--version").split()[-1] != version:  # as at the tag v0.1.0, whose code said 0.0.1
            print(f"note: this CLI calls itself {cli('--version').strip()}, not {version}")
        rows = write_lake(cli, tuple(map(int, version.split("."))), tmp)
        expect: dict[str, Any] = {"release": version, "url": URL, "tables": {}, **answers(rows)}
        for table in rows:
            metadata = json.loads(newest_metadata(tmp / "out/lake" / table.replace(".", "/")).read_text())
            expect["tables"][table] = {
                "rows": len(rows[table]),
                "format_version": metadata["properties"].get("timelake.format-version"),
                "snapshots": len(metadata["snapshots"]),
            }
        expect["batch"] = {"table": "iot.readings", "id": f"{BATCH}-0"}  # the CLI numbers a load's commits
        for q in expect["queries"]:  # what the release itself answers: for information, some had no dedup on read
            if (own := [*map(json.loads, cli("sql", q["sql"], "--format", "json").splitlines())]) != q["rows"]:
                print(f"{version} itself answers {own} to {q['sql']}")
        shutil.copytree(tmp / "out/lake", target / "lake")
    (target / "expect.json").write_text(json.dumps(expect, indent=2) + "\n")
    size = sum(p.stat().st_size for p in target.rglob("*") if p.is_file())
    print(f"{target}: {size // 1024} KiB in {sum(p.is_file() for p in target.rglob('*'))} files")


def write_future() -> None:
    """Writes ``fixtures/upgrade/future``: the newest fixture's table, marked as a format no release knows."""
    newest = max(
        (p for p in FIXTURES.iterdir() if re.match(r"\d", p.name)), key=lambda p: [*map(int, p.name.split("."))]
    )
    target = FIXTURES / "future"
    if target.exists():
        shutil.rmtree(target)
    table = target / "lake/iot/compacted"
    shutil.copytree(newest / "lake/iot/compacted", table)
    (table / "metadata/timelake-head").unlink(missing_ok=True)  # it holds a copy of the metadata
    path = newest_metadata(table)
    metadata = json.loads(path.read_text())
    metadata["properties"]["timelake.format-version"] = "9.0.0"
    path.write_text(json.dumps(metadata))


def main() -> None:
    """Parses the command line and writes a fixture."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("version", nargs="?", help="the release, X.Y.Z")
    parser.add_argument("--cli", type=Path, help="that release's CLI, instead of the one on GitHub")
    parser.add_argument("--future", action="store_true", help="write the table that every reader must refuse")
    args = parser.parse_args()
    if args.version:
        write(args.version, args.cli)
    if args.future:
        write_future()


if __name__ == "__main__":
    main()
