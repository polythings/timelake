"""New rows in a PostgreSQL database until a job moves them into the table: a trial beside ``timebench.landing``.

The same stream, table, move, and queries as there, but a batch is a transaction instead of an object. The database says
which rows it has, and the table's batch number which of them have been moved, so each row is counted once. Nothing of
it is in the engine.
"""

import argparse
import io
import json
import subprocess
import time
from collections.abc import Sequence
from dataclasses import dataclass
from multiprocessing import get_context
from pathlib import Path
from typing import Any, LiteralString

import numpy as np
import psycopg
import psycopg.sql
import pyarrow as pa
from pyarrow import csv

import timelake
from timebench import landing

TABLES: tuple[LiteralString, ...] = (
    "DROP TABLE IF EXISTS landed, batches",
    "CREATE TABLE landed (batch bigint NOT NULL, device text NOT NULL, time timestamptz NOT NULL, "
    "temperature float8, vibration float8, battery float8)",
    "CREATE INDEX ON landed (device, time DESC)",
    "CREATE INDEX ON landed (batch)",
    "CREATE TABLE batches (number bigint PRIMARY KEY, rows bigint NOT NULL)",
)
KEPT, NEW = "kept", "new"


def land(database: psycopg.Connection, rows: pa.Table, batch: int) -> None:
    """Stores a batch in one transaction. One that is there already changes nothing."""
    data = io.BytesIO()
    numbered = rows.add_column(0, "batch", pa.repeat(pa.scalar(batch), rows.num_rows))
    csv.write_csv(numbered, data, csv.WriteOptions(include_header=False))
    with database.transaction(), database.cursor() as cursor:
        cursor.execute("INSERT INTO batches VALUES (%s, %s) ON CONFLICT DO NOTHING", (batch, rows.num_rows))
        if cursor.rowcount:
            with cursor.copy("COPY landed FROM STDIN (FORMAT csv)") as copy:
                copy.write(data.getvalue())


def move(database: psycopg.Connection, place: landing.Place) -> dict[str, float]:
    """Moves all batches that are there with one append, and then deletes them. Safe to repeat."""
    began = time.perf_counter()
    lake = place.lake()
    known = landing.last_moved(lake)
    found = database.execute("SELECT max(number) FROM batches WHERE number > %s", (known,)).fetchone()
    last = found[0] if found and found[0] is not None else known
    data = io.BytesIO()
    if last > known:
        # COPY takes no parameters from the client
        query = psycopg.sql.SQL(
            "COPY (SELECT device, (extract(epoch FROM time) * 1000000)::bigint, temperature, vibration, battery "
            "FROM landed WHERE batch > {} AND batch <= {}) TO STDOUT (FORMAT csv)"
        ).format(known, last)
        with database.cursor() as cursor, cursor.copy(query) as copy:
            for part in copy:
                data.write(part)
        data.seek(0)
        types = {**{f.name: f.type for f in landing.SCHEMA}, "time": pa.int64()}
        names = csv.ReadOptions(column_names=landing.SCHEMA.names)
        rows = csv.read_csv(data, names, convert_options=csv.ConvertOptions(column_types=types)).cast(landing.SCHEMA)
        number = (landing.INPUT, last)
        lake.table(landing.LONG).append(rows, batch_id=f"{landing.INPUT}-{last}", batch_number=number)
    with database.transaction():
        database.execute("DELETE FROM landed WHERE batch <= %s", (last,))
        database.execute("DELETE FROM batches WHERE number <= %s", (last,))
    return {"wall": time.perf_counter() - began, "batches": last - known, **landing.counts(lake)}


def write(dsn: str, batches: Sequence[pa.Table], first: int, every: int, results: Any) -> None:  # noqa: ANN401 (multiprocessing's own type)
    """Lands a batch every so many seconds, in a process of its own."""
    walls = []
    with psycopg.connect(dsn, autocommit=True) as database:
        began = time.time()
        for i, rows in enumerate(batches):
            time.sleep(max(0.0, began + (i + 1) * every - time.time()))
            start = time.perf_counter()
            land(database, rows, first + i)
            walls.append(time.perf_counter() - start)
    results.put(walls)


@dataclass
class Reader:
    """Asks the table and the database. Without a lake and a connection, it opens both for each query."""

    place: landing.Place
    dsn: str
    lake: timelake.Lake | None = None
    database: psycopg.Connection | None = None

    def ask(self, query: str, now: float, device: str) -> dict[str, Any]:
        """One query, timed until both answers are in memory. To join them takes no time."""
        start = time.perf_counter()
        lake = self.lake or self.place.lake()
        before = landing.counts(lake)
        database = self.database or psycopg.connect(self.dsn, autocommit=True)
        known = landing.last_moved(lake)
        lake.sql(landing.query_sql(query, [landing.LONG], now, device, split=False))
        landed = f"(SELECT * FROM landed WHERE batch > {known}) AS v"
        sql = landing.query_sql(query, [landed], now, device, split=False)
        if query == "latest-all":
            sql = f"SELECT DISTINCT ON (device) {landing.COLUMNS} FROM {landed} ORDER BY device, time DESC"
        sql = sql.replace("to_timestamp_micros(", "to_timestamp(0.000001 * ")
        sql = sql.replace("time_bucket(INTERVAL '1 hour', time)", "date_trunc('hour', time)")
        database.execute(sql.encode()).fetchall()
        wall = time.perf_counter() - start
        if self.database is None:
            database.close()
        after = landing.counts(lake)
        requests = sum(after[k] - before[k] for k in ("get", "head", "list"))
        return {"query": query, "cache": KEPT if self.lake else NEW, "wall": wall, "requests": requests}


def counted_once(place: landing.Place, database: psycopg.Connection, before: int) -> bool:
    """Whether the table and the rows after its seam are all rows that were sent. Asks again if a move comes between.

    ``before`` is how many rows the table had when the trial began.
    """
    while True:
        lake = place.lake()
        known = landing.last_moved(lake)
        stored = lake.sql(f"SELECT count(*) FROM {landing.LONG}")[0][0].as_py()
        found = database.execute(
            "SELECT (SELECT count(*) FROM landed WHERE batch > %(known)s), "
            "(SELECT coalesce(sum(rows), 0) FROM batches WHERE number > %(known)s), "
            "(SELECT coalesce(sum(rows), 0) FROM sent WHERE number <= %(known)s)",
            {"known": known},
        ).fetchone()
        if found and landing.last_moved(place.lake()) == known:
            landed, expected, moved = found
            return landed == expected and stored == before + moved


def processor_seconds(container: str) -> float:
    """What a container has used so far."""
    command = ["docker", "exec", container, "cat", "/sys/fs/cgroup/cpu.stat"]
    text = subprocess.run(command, check=True, capture_output=True, text=True).stdout
    return int(text.split()[1]) / 1e6


def run(args: argparse.Namespace) -> dict[str, Any]:
    """Fills the database with some minutes of rows, then writes, reads, and moves at the same time."""
    place = landing.Place(f"s3://{args.bucket}/{args.prefix}", landing.PROXIED)
    lake = place.lake()
    first = landing.last_moved(lake) + 1
    before = lake.sql(f"SELECT count(*) FROM {landing.LONG}")[0][0].as_py()
    begin = landing.START + landing.HISTORY + first * 5  # the table was filled with a batch every 5 s
    database = psycopg.connect(args.dsn, autocommit=True)
    for statement in TABLES:
        database.execute(statement)
    # what was sent, for the check: a batch's own record goes when it is moved
    database.execute("DROP TABLE IF EXISTS sent")
    database.execute("CREATE TABLE sent (number bigint, rows bigint)")
    database.execute(
        "CREATE OR REPLACE FUNCTION note() RETURNS trigger LANGUAGE plpgsql AS "
        "$$ BEGIN INSERT INTO sent VALUES (NEW.number, NEW.rows); RETURN NEW; END $$"
    )
    database.execute("CREATE TRIGGER note AFTER INSERT ON batches FOR EACH ROW EXECUTE FUNCTION note()")
    readings = landing.Readings(landing.stream("few-late", args.rate), begin)
    filled = int(args.filled / args.batch)
    for i in range(filled):
        land(database, readings.take(begin + (i + 1) * args.batch), first + i)
    database.execute("VACUUM ANALYZE landed")
    present, first = begin + args.filled, first + filled
    batches = [readings.take(present + (i + 1) * args.batch) for i in range(int(args.seconds / args.batch))]
    size = database.execute("SELECT pg_total_relation_size('landed'), pg_current_wal_lsn()::text").fetchone()
    context = get_context("spawn")
    results = context.Queue()
    writer = context.Process(target=write, args=(args.dsn, batches, first, args.batch, results))
    used = processor_seconds(args.container)
    writer.start()
    readers = [
        Reader(place, args.dsn),
        Reader(place, args.dsn, place.lake(), psycopg.connect(args.dsn, autocommit=True)),
    ]
    records: list[dict[str, Any]] = []
    moves, checks, rounds = [], [], 0
    began = time.time()
    while time.time() - began < args.seconds:
        for query in landing.QUERIES:
            for reader in readers:
                device = f"device-{(rounds * 7919) % landing.DEVICES:05d}"
                records.append(reader.ask(query, present + time.time() - began, device))
        checks.append(counted_once(place, database, before))
        rounds += 1
        if not moves and time.time() - began > args.seconds / 2:
            moves.append(move(database, place))
            checks.append(counted_once(place, database, before))
    walls = results.get(timeout=300)
    writer.join()
    used = processor_seconds(args.container) - used
    wal = database.execute("SELECT pg_current_wal_lsn() - %s::pg_lsn", (size and size[1],)).fetchone()
    moves.append(move(database, place))
    checks.append(counted_once(place, database, before))
    left = database.execute("SELECT count(*) FROM landed").fetchone()
    return {
        "kind": "postgres",
        "rate": args.rate,
        "batch": args.batch,
        "seconds": args.seconds,
        "filled_seconds": args.filled,
        "version": database.info.server_version,
        "landed_bytes": size and size[0],
        "wal_bytes": wal and int(wal[0]),
        "processor_seconds": used,
        "appends": walls,
        "moves": moves,
        "queries": records,
        "rounds": rounds,
        "checks": checks,
        "left": left and left[0],
    }


def main() -> None:
    """Runs the trial and prints the medians."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dsn", required=True, help="of an empty PostgreSQL database")
    parser.add_argument("--container", required=True, help="the server's Docker container, for its CPU time")
    parser.add_argument("--s3-bucket", required=True, help="where the lake is")
    parser.add_argument("--bucket", default="timelake-test", help="its name in the tables' metadata")
    parser.add_argument("--proxy", default="bench/.bin/s3proxy")
    parser.add_argument("--prefix", required=True, help="of a lake that `landing sim --copy-to` left, all rows moved")
    parser.add_argument("--rate", type=int, default=1000)
    parser.add_argument("--batch", type=int, default=5, help="seconds per batch")
    parser.add_argument("--filled", type=int, default=480, help="seconds of rows that are there at the start")
    parser.add_argument("--seconds", type=int, default=240)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    with landing.proxies(args.proxy, args.s3_bucket, args.bucket):
        result = run(args)
    with args.out.open("a") as out:
        out.write(json.dumps(result) + "\n")
    print({k: v for k, v in result.items() if k not in {"appends", "queries"}})
    quantiles = np.quantile(result["appends"], [0.5, 0.95, 1.0]).tolist()
    print("append p50, p95, longest, ms:", [round(q * 1000, 1) for q in quantiles])
    for query in landing.QUERIES:
        for cache in (NEW, KEPT):
            found = [r for r in result["queries"] if (r["query"], r["cache"]) == (query, cache)]
            wall = float(np.median([r["wall"] for r in found]))
            print(f"  {query:11}{cache:5}{wall * 1000:8.0f} ms", sorted({r["requests"] for r in found}))


if __name__ == "__main__":
    main()
