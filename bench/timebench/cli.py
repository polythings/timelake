"""``timebench``: run benchmarks and read their history (bench/README.md).

uv run timebench list
uv run timebench run tsbs-iot --scale small --systems timelake,iceberg
uv run timebench run tsbs-iot --target s3 --ttfb-ms 20        # local RustFS behind tools/s3proxy
uv run timebench run tsbs-iot --pace 1 --live-interval 15 --concurrency 1,4,16   # probes during ingest; dashboards
uv run timebench profile weekly                                # bench/profiles/weekly.toml
uv run timebench reads iiot --systems timelake,iceberg          # a stream of small reads, on the tables of a run
uv run timebench export --systems timelake                      # all rows of one customer, to Parquet and CSV
uv run timebench writers --target s3 --writers 1,4,16 --pace 0,5   # many writers on one table
uv run timebench backfill --way deferred                        # a machine's history, loaded into a live table
uv run timebench report latest
uv run timebench gate latest                                   # request and byte counts against the baseline
uv run timebench history --workload tsbs-iot
uv run timebench orders                                        # what a commit can meet, in every order
uv run timebench compat                                        # beside the last release, on the same tables
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import json
import os
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import tomllib

from timebench import BENCH, RUNS, compat, orders
from timebench.config import BenchConfig, ConfigError
from timebench.harness import REFERENCE, RunSpec, run, set_proxy
from timebench.queries import SITE_SUITES, described_queries, site_sql
from timebench.report import Run, history, markdown, runs
from timebench.results import INGESTED, MAINTAINED, read_jsonl
from timebench.systems import systems
from timebench.targets import Place, Target, Tuning
from timebench.workloads import Workload, workloads

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

PROFILES = BENCH / "profiles"
PROFILE_SETTINGS = (
    "runs",
    "timeout",
    "reference_timeout",
    "skip_after_timeout",
    "live_interval",
    "concurrency",
    "concurrency_seconds",
    "pace",
)
"""``RunSpec`` fields a profile sets for all its entries, and an entry for itself; unset, they keep ``RunSpec``'s."""


def default(setting: str) -> Any:  # noqa: ANN401 (whatever type the RunSpec field has)
    """A run setting's default, as ``RunSpec`` declares it."""
    return next(f.default for f in dataclasses.fields(RunSpec) if f.name == setting)


def make_workload(name: str, scale: str | None, params: dict[str, object]) -> Workload:
    """A workload by name, with its scale and parameters."""
    if name not in workloads():
        msg = f"unknown workload {name!r} (workloads: {', '.join(workloads())})"
        raise SystemExit(msg)
    return workloads()[name](scale, **params)


def parse_params(pairs: list[str]) -> dict[str, object]:
    """``key=value`` pairs; integer values become ints."""
    out: dict[str, object] = {}
    for pair in pairs:
        key, _, value = pair.partition("=")
        out[key] = int(value) if value.isdigit() else value
    return out


def split(value: str | None) -> list[str] | None:
    """A comma-separated list, None if not given."""
    return value.split(",") if value else None


def cmd_list(_args: argparse.Namespace, _config: BenchConfig) -> None:
    """Prints the workloads with their scales, and the systems with their readers."""
    print("Workloads:")
    for w in workloads().values():
        print(f"  {w.name}: {w.title}; suites {', '.join(w.suites)}")
        for scale, about in w.scales.items():
            print(f"    {scale:9} {about}{' (default)' if scale == w.default_scale else ''}")
    print("Systems (readers):")
    for s in systems().values():
        server = "; a database server" if s.server else "; needs a server for its catalog" if s.catalog_server else ""
        print(f"  {s.name:23} {s.title} ({', '.join(s.readers)}){server}")


def cmd_run(args: argparse.Namespace, config: BenchConfig) -> None:
    """Runs one workload on some systems."""
    workload = make_workload(args.workload, args.scale, parse_params(args.param))
    lakes = [n for n, s in systems().items() if not (s.server or s.local or s.aws_only or s.on_request)]
    names = split(args.systems) or lakes
    unknown = set(names) - set(systems())
    if unknown:
        msg = f"unknown systems {sorted(unknown)} (systems: {', '.join(systems())})"
        raise SystemExit(msg)
    if untuned := [s for s in names if args.tuning not in systems()[s].tunings]:
        msg = f"no {args.tuning} configuration yet for {', '.join(untuned)}"
        raise SystemExit(msg)
    spec = RunSpec(
        workload=workload,
        target=Target(args.target),
        systems=names,
        config=config,
        readers=split(args.readers),
        checkpoints=None if args.checkpoints is None else tuple(c for c in args.checkpoints.split(",") if c),
        queries=set(split(args.queries) or []) or None,
        runs=args.runs,
        timeout=args.timeout,
        reference_timeout=args.reference_timeout,
        skip_after_timeout=args.skip_after_timeout,
        ttfb_ms=args.ttfb_ms,
        mibps=args.mibps,
        label=args.label,
        reuse=args.reuse,
        live_interval=args.live_interval,
        concurrency=tuple(int(n) for n in split(args.concurrency) or []),
        concurrency_seconds=args.concurrency_seconds,
        pace=args.pace,
        variant=args.variant,
        tuning=args.tuning,
    )
    print(markdown(Run(run(spec))))


def cmd_profile(args: argparse.Namespace, config: BenchConfig) -> None:
    """Runs every entry of a profile (``profiles/<name>.toml``), once per tuning it lists (``tunings``)."""
    profile = tomllib.loads((PROFILES / f"{args.name}.toml").read_text())
    entries = [
        (entry, Tuning(tuning))
        for entry in profile["run"]
        for tuning in entry.get("tunings", profile.get("tunings", [Tuning.TUNED]))
        if args.target in {None, entry["target"]}
        and args.workload in {None, entry["workload"]}
        and args.tuning in {None, tuning}
    ]
    for entry, tuning in entries:
        names = [s for s in entry["systems"] if tuning in systems()[s].tunings]
        if not [s for s in names if s != REFERENCE]:
            continue  # no system has this tuning yet
        settings = {k: entry.get(k, profile.get(k)) for k in PROFILE_SETTINGS if k in entry or k in profile}
        if "concurrency" in settings:
            settings["concurrency"] = tuple(settings["concurrency"])
        spec = RunSpec(
            workload=make_workload(entry["workload"], entry.get("scale"), entry.get("params", {})),
            target=Target(entry["target"]),
            systems=names,
            config=config,
            tuning=tuning,
            label=profile.get("label", args.name),
            variant=entry.get("variant", ""),
            checkpoints=tuple(entry["checkpoints"]) if "checkpoints" in entry else None,
            **settings,
        )
        try:
            print(markdown(Run(run(spec))))
        except Exception as e:  # noqa: BLE001 (one failed entry is reported; the others still run)
            failed = f"{entry['workload']} {entry['target']} {tuning}"
            print(f"PROFILE ENTRY FAILED {failed}: {type(e).__name__}: {e}", flush=True)


def cmd_reads(args: argparse.Namespace, config: BenchConfig) -> None:
    """A stream of small reads on the tables an earlier run left (``timebench.reads``)."""
    from timebench import reads

    target = Target(args.target)
    if target.s3:
        set_proxy(config.proxy, "ttfb", f"ms={args.ttfb_ms}")
        set_proxy(config.proxy, "mibps", f"v={args.mibps}")
    mix = {k: float(v) for k, _, v in (kind.partition("=") for kind in split(args.mix) or [])}
    stream = reads.Stream(args.reads, args.fresh, mix or reads.MIX, args.zipf, args.seed)
    workload = make_workload(args.workload, args.scale, parse_params(args.param))
    places = [Place(target, workload.dataset, s, args.tuning, config=config) for s in args.systems.split(",")]
    path = reads.run(workload, places, stream, args.state)
    print(f"{path}\n\n{reads.table(path)}")


def cmd_export(args: argparse.Namespace, config: BenchConfig) -> None:
    """All rows of one customer to files, out of the tables that an earlier run left (``timebench.export``)."""
    from timebench import export
    from timebench.workloads.tenants import Tenants

    target = Target(args.target)
    if target.s3:
        set_proxy(config.proxy, "ttfb", f"ms={args.ttfb_ms}")
        set_proxy(config.proxy, "mibps", f"v={args.mibps}")
    workload = Tenants(args.scale, **cast("dict[str, Any]", parse_params(args.param)))
    places = [Place(target, workload.dataset, s, args.tuning, config=config) for s in args.systems.split(",")]
    options = export.Options(tuple(args.formats.split(",")), args.runs, args.pace, args.before, args.appends, args.drop)
    path = export.run(workload, places, options, args.label)
    print(f"{path}\n\n{export.table(path)}")
    if failed := [r for r in read_jsonl(path) if r["kind"] == "beside" or r.get("status", "ok") != "ok"]:
        sys.exit(f"{len(failed)} exports failed or were wrong, or what went on beside them did")


def cmd_writers(args: argparse.Namespace, config: BenchConfig) -> None:
    """Many writers on one table: every writer count at every pace (``timebench.writers``)."""
    from timebench import writers

    target = Target(args.target)
    if target.s3:
        set_proxy(config.proxy, "ttfb", f"ms={args.ttfb_ms}")
        set_proxy(config.proxy, "mibps", "v=0")
    cases = [
        writers.Case(int(n), float(pace), args.seconds, args.rows, args.series, args.redeliver)
        for pace in args.pace.split(",")
        for n in args.writers.split(",")
    ]
    if args.idle:
        cases.append(writers.Case(2, 0, args.seconds, args.rows, args.series, args.redeliver, args.idle))
    path = writers.run(target, cases, config, args.ttfb_ms, args.label)
    print(path)
    if failed := [r for r in read_jsonl(path) if r["kind"] == "writers" and not r["ok"]]:
        sys.exit(f"{len(failed)} cases lost, doubled, or changed rows, or failed")


def run_file(name: str) -> Path:
    """The file of a run by its id, or of the ``latest`` one."""
    if name != "latest":
        return RUNS / f"{name.removesuffix('.jsonl')}.jsonl"
    found = sorted(RUNS.glob("*.jsonl"))
    if not found:
        msg = "no runs yet"
        raise SystemExit(msg)
    return found[-1]


def cmd_report(args: argparse.Namespace, _: BenchConfig) -> None:
    """Prints one run as Markdown."""
    print(markdown(Run(run_file(args.run))))


def cmd_gate(args: argparse.Namespace, _: BenchConfig) -> None:
    """Compares a run's request and byte counts with the baseline (``timebench.gate``)."""
    from timebench.gate import gate

    gate(run_file(args.run), update=args.update)


def cmd_history(args: argparse.Namespace, _: BenchConfig) -> None:
    """Prints the history of runs."""
    print(history(runs(args.workload, args.label), args.checkpoint))


def site_queries(suite: str) -> list[dict[str, str]]:
    """A suite's queries as the website lists them, each with Timelake's tuned version where it has one (D23)."""
    described = list(described_queries(suite))
    tuned = {n.removesuffix(" [timelake tuned]"): sql for n, _, sql in described if n.endswith(" [timelake tuned]")}
    out = []
    for name, description, sql in described:
        if " [" in name:
            continue  # another reader's or tuning's version, kept with its query
        entry = {"name": name, "description": description, "sql": site_sql(sql)}
        if name in tuned:
            entry["tuned"] = site_sql(tuned[name])
        out.append(entry)
    return out


def cmd_queries(args: argparse.Namespace, _: BenchConfig) -> None:
    """Writes the website's query descriptions and SQL (or with ``--check`` fails if the file is out of date)."""
    site = {suite: site_queries(suite) for suite in SITE_SUITES}
    missing = [f"{s}/{q['name']}" for s, qs in site.items() for q in qs if not q["description"]]
    if missing:
        sys.exit(f"queries without a description (a comment line after -- name:): {', '.join(missing)}")
    text = json.dumps(site, indent=2, ensure_ascii=False) + "\n"
    path = Path(args.site)
    if args.check:
        if not path.exists() or path.read_text() != text:
            sys.exit(f"{path} is out of date: uv run timebench queries --site {path}")
        return
    path.write_text(text)


def add_reads(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """The ``reads`` command's options."""
    r = commands.add_parser("reads", help="a stream of small reads on the tables a run left")
    r.add_argument("workload")
    r.add_argument("--scale", help="default: the workload's default scale")
    r.add_argument("--param", action="append", default=[], help="workload parameter key=value, as the run had them")
    r.add_argument("--systems", default="timelake,iceberg", help="comma-separated; each with its own reader")
    r.add_argument("--target", default="local", help="local, s3 (RustFS via the proxy), or an AWS target name")
    r.add_argument("--tuning", type=Tuning, default=Tuning.TUNED, choices=list(Tuning), help="which tables")
    r.add_argument(
        "--state",
        default=MAINTAINED,
        choices=[MAINTAINED, INGESTED],
        help="the state every system's tables must be in: after their maintenance, or as ingest left them",
    )
    r.add_argument("--reads", type=int, default=1000, help="reads in one process that keeps its reader open")
    r.add_argument("--fresh", type=int, default=100, help="reads that get a new process each; 0 = none")
    r.add_argument(
        "--mix", help="share of each kind, e.g. latest=84,alarms=1,latest-all=5,hour=9,range=1 (the default)"
    )
    r.add_argument("--zipf", type=float, default=1.1, help="how skewed the choice of series is; 0 = all alike")
    r.add_argument("--seed", type=int, default=1, help="of the stream; the same seed gives the same reads")
    r.add_argument("--ttfb-ms", type=int, default=0, help="latency the proxy adds per request (local object stores)")
    r.add_argument("--mibps", type=int, default=0, help="throughput cap per response the proxy applies, 0 for none")
    r.set_defaults(func=cmd_reads)


def add_export(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """The ``export`` command's options."""
    e = commands.add_parser("export", help="all rows of one customer to files, on the tables of a `tenants` run")
    e.add_argument("--scale", help="default: the workload's default scale")
    e.add_argument("--param", action="append", default=[], help="as the run had them, e.g. layout=device")
    e.add_argument("--systems", default="timelake", help="comma-separated; each with all readers that can export")
    e.add_argument("--target", default="local", help="local, s3 (RustFS via the proxy), or an AWS target name")
    e.add_argument("--tuning", type=Tuning, default=Tuning.TUNED, choices=list(Tuning), help="which tables")
    e.add_argument("--formats", default="parquet,csv", help="comma-separated")
    e.add_argument("--runs", type=int, default=3, help="exports of each customer and format, each in a new process")
    e.add_argument("--pace", type=float, default=5, help="seconds between two appends beside them; 0 = nothing beside")
    e.add_argument("--before", type=float, default=60, help="seconds of appends and queries alone before the first")
    e.add_argument("--appends", type=int, default=0, help="readings appended before that, to count their requests")
    e.add_argument(
        "--drop", action="store_true", help="at the end, drop the exported customers' tables (layout=tables)"
    )
    e.add_argument("--ttfb-ms", type=int, default=0, help="latency the proxy adds per request (local object stores)")
    e.add_argument("--mibps", type=int, default=0, help="throughput cap per response the proxy applies, 0 for none")
    e.add_argument("--label", default="", help="free text recorded with the run")
    e.set_defaults(func=cmd_export)


def add_writers(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """The ``writers`` command's options."""
    w = commands.add_parser("writers", help="many Timelake writers on one table")
    w.add_argument("--target", default="local", help="local, s3 (RustFS via the proxy), or an AWS target name")
    w.add_argument("--writers", default="1,4,8,16", help="writer counts")
    w.add_argument("--pace", default="0,5", help="seconds between a writer's appends; 0 = as fast as they commit")
    w.add_argument("--seconds", type=float, default=20, help="how long each case runs")
    w.add_argument("--rows", type=int, default=5000, help="rows per batch")
    w.add_argument("--series", type=int, default=50, help="series per writer")
    w.add_argument("--redeliver", type=float, default=0.2, help="share of batches appended a second time")
    w.add_argument(
        "--idle", type=int, default=150, help="commits one of two writers waits for in one more case; 0 = no such case"
    )
    w.add_argument("--ttfb-ms", type=int, default=0, help="latency the proxy adds per request (local object stores)")
    w.add_argument("--label", default="", help="free text recorded with the run")
    w.set_defaults(func=cmd_writers)


def cmd_backfill(args: argparse.Namespace, config: BenchConfig) -> None:
    """Loads history into a live table and brings its rollups up to date (``timebench.backfill``)."""
    from timebench import backfill

    shape = backfill.Shape(args.machines, args.days, args.step)
    known = backfill.cases(shape, args.batches)
    chosen = args.cases.split(",") if args.cases else [*known]
    if unknown := set(chosen) - set(known):
        sys.exit(f"no such case: {', '.join(sorted(unknown))}; there are {', '.join(known)}")
    name = f"backfill-{dt.datetime.now(dt.UTC):%Y%m%dT%H%M%SZ}"
    root = f"{args.root.rstrip('/')}/{name}" if args.root else str(config.lakes / "local" / name)
    settings = dict(pair.split("=", 1) for pair in args.set)
    live = not args.live_no_maintain
    setup = backfill.Setup(root, shape, args.way, args.pace, settings, args.rollup_refresh, live, args.on_conflict)
    path = backfill.run(setup, {name: known[name] for name in chosen}, config)
    print(f"{path}\nThe tables are still at {root}")
    if failed := [r.get("case", "values") for r in read_jsonl(path) if not r.get("ok", "error" not in r)]:
        sys.exit(f"failed, or a rollup differs from the table: {', '.join(failed)}")


def add_backfill(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """The ``backfill`` command's options."""
    b = commands.add_parser("backfill", help="load history into a live table with rollups")
    b.add_argument("--root", default="", help="where the lake goes, e.g. s3://bucket/prefix (default: the local disk)")
    b.add_argument(
        "--way", default="inline", choices=["inline", "deferred", "once", "staged"], help="how the rows are loaded"
    )
    b.add_argument(
        "--on-conflict", default="existing", choices=["existing", "loaded"], help="which row counts, with --way staged"
    )
    b.add_argument("--cases", default="", help="comma-separated (default: all)")
    b.add_argument("--machines", type=int, default=40, help="machines that the table has, of 50 sensors each")
    b.add_argument("--days", type=int, default=365, help="days that the table has, and a new machine's history")
    b.add_argument("--step", type=int, default=600, help="seconds between a sensor's readings")
    b.add_argument("--batches", type=int, default=1000, help="appends of the case with many")
    b.add_argument("--pace", type=float, default=1, help="seconds between live appends")
    b.add_argument("--set", action="append", default=[], metavar="NAME=VALUE", help="a setting of the table")
    b.add_argument("--rollup-refresh", default="1m", help="the rollups' refresh interval, or off")
    b.add_argument("--live-no-maintain", action="store_true", help="live appends without maintenance")
    b.set_defaults(func=cmd_backfill)


def cmd_orders(args: argparse.Namespace, _: BenchConfig) -> None:
    """Tries every order of events around a commit; fails if a row is missing or there twice."""
    if args.list:
        for title, names in (("Positions", orders.POSITIONS), ("Events", orders.EVENTS), ("Orders", orders.SCENARIOS)):
            print(f"{title}:", *(f"  {name:11} {about}" for name, about in names.items()), sep="\n")
        print("Open bugs:", *(f"  {bug}: {', '.join(bug.shown_by())}" for bug in orders.BUGS), sep="\n")
        return
    js = args.writer == "js"
    catalog = args.catalog or orders.built_catalog()
    options = orders.Options(
        tuple(args.groups), args.quick, args.jobs, args.engine, args.others, js, args.issue, catalog
    )
    try:
        options.chosen()
    except ValueError as e:
        sys.exit(f"timebench: {e}")
    if not orders.main(options, args.out):
        sys.exit(1)


def at_least_one(value: str) -> int:
    """An argument type: a whole number from 1 on."""
    if (number := int(value)) < 1:
        msg = f"{value} is less than 1"
        raise argparse.ArgumentTypeError(msg)
    return number


def add_orders(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Adds the ``orders`` command."""
    o = commands.add_parser("orders", help="every order of events around a commit, on an S3 server in memory")
    o.add_argument("groups", nargs="*", help="position/event, a position for all its events, or one of --list's orders")
    o.add_argument("--list", action="store_true", help="what the positions, events and orders are")
    o.add_argument("--quick", action="store_true", help="the set the tests run: a commit's first, middle and last step")
    o.add_argument("--issue", type=int, default=0, help="only the orders that show this open bug, which then fail")
    o.add_argument(
        "--jobs", type=at_least_one, default=os.cpu_count() or 1, help="groups at once (default: one per core)"
    )
    o.add_argument("--engine", type=Path, help="a folder with the timelake package to check (default: the installed)")
    o.add_argument("--writer", choices=("python", "js"), default="python", help="js: the JavaScript writer, with Bun")
    o.add_argument("--others", type=Path, help="the same for the processes beside the writer, e.g. an older release")
    o.add_argument("--catalog", type=Path, help="the program timelake-catalog (default: the one that was built last)")
    o.add_argument("--out", type=Path, help="a JSON Lines file for the outcome of each order")
    o.set_defaults(func=cmd_orders)


def some_of(names: Iterable[str]) -> Callable[[str], list[str]]:
    """An argument type: some of these names, comma-separated."""
    known = [*names]

    def parse(value: str) -> list[str]:
        chosen = split(value) or known
        if unknown := [name for name in chosen if name not in known]:
            msg = f"unknown: {', '.join(unknown)} (one of {', '.join(known)})"
            raise argparse.ArgumentTypeError(msg)
        return chosen

    return parse


def cmd_compat(args: argparse.Namespace, _: BenchConfig) -> None:
    """This Timelake and the last release on the same tables; fails if one can't use what the other wrote."""
    if args.list:
        kinds = {name: kind.about for name, kind in compat.KINDS.items()}
        orders = {name: "; ".join(steps) for name, steps in compat.ORDERS.items()}
        for title, names in (("Tables", kinds), ("Heads", compat.HEADS), ("Orders", orders)):
            print(f"{title}:", *(f"  {name:22} {about}" for name, about in names.items()), sep="\n")
        return
    version = args.release or compat.last_release()
    options = compat.Options(
        tuple(args.tables),
        tuple(args.heads),
        tuple(args.orders),
        args.quick,
        args.jobs,
        args.engine,
        compat.install(version),
        version,
        args.partitions,
    )
    if not compat.main(options, args.out):
        sys.exit(1)


def add_compat(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Adds the ``compat`` command."""
    c = commands.add_parser("compat", help="this Timelake and the last release on the same tables")
    c.add_argument("--tables", type=some_of(compat.KINDS), default=[*compat.KINDS], help="which, comma-separated")
    c.add_argument("--list", action="store_true", help="what the tables, heads and orders are")
    c.add_argument("--quick", action="store_true", help="only the cases that CI runs")
    c.add_argument(
        "--heads", type=some_of(compat.HEADS), default=[*compat.HEADS], help="what the head holds, comma-separated"
    )
    c.add_argument(
        "--orders", type=some_of(compat.ORDERS), default=[*compat.ORDERS], help="who does what when, comma-separated"
    )
    c.add_argument("--release", help="another version than the last release")
    c.add_argument(
        "--jobs", type=at_least_one, default=os.cpu_count() or 1, help="kinds at once (default: one per core)"
    )
    c.add_argument("--engine", type=Path, help="a folder with the timelake package to check (default: the installed)")
    c.add_argument(
        "--partitions",
        type=at_least_one,
        help="of each query (default: 4 with the head json, else the engine's, which depends on the cores)",
    )
    c.add_argument("--out", type=Path, help="a JSON Lines file for the outcome of each case")
    c.set_defaults(func=cmd_compat)


def add_results(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """The commands that read runs: ``report``, ``gate``, and ``history``."""
    rep = commands.add_parser("report", help="one run as Markdown")
    rep.add_argument("run", help="a run id, or latest")
    rep.set_defaults(func=cmd_report)

    g = commands.add_parser("gate", help="a run's request and byte counts against the baseline")
    g.add_argument("run", help="a run id, or latest")
    g.add_argument("--update", action="store_true", help="make the run the baseline")
    g.set_defaults(func=cmd_gate)

    h = commands.add_parser("history", help="first-run geometric means of every run")
    h.add_argument("--workload")
    h.add_argument("--label")
    h.add_argument("--checkpoint", default=MAINTAINED)
    h.set_defaults(func=cmd_history)


def main() -> None:
    """Parses the command line and runs the command."""
    p = argparse.ArgumentParser(
        prog="timebench", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    commands = p.add_subparsers(dest="command", required=True)

    commands.add_parser("list", help="workloads, scales, systems and readers").set_defaults(func=cmd_list)

    r = commands.add_parser("run", help="run one workload")
    r.add_argument("workload")
    r.add_argument("--scale", help="default: the workload's default scale")
    r.add_argument("--systems", help="comma-separated (default: every lake system, in one form)")
    r.add_argument("--readers", help="comma-separated (default: every reader of each system)")
    r.add_argument("--target", default="local", help="local, s3 (RustFS via the proxy), or an AWS target name")
    r.add_argument(
        "--checkpoints",
        help="comma-separated: the workload's (ingested, or e.g. 1d, 7d, ingested) and maintained "
        "(default: all; empty: ingest only)",
    )
    r.add_argument("--queries", help="comma-separated query names (default: all)")
    r.add_argument("--runs", type=int, default=default("runs"), help="repeat runs per query after the first run")
    r.add_argument("--timeout", type=int, default=default("timeout"), help="seconds per query, all runs")
    r.add_argument(
        "--reference-timeout",
        type=int,
        default=default("reference_timeout"),
        help="--timeout for the reference system",
    )
    r.add_argument(
        "--skip-after-timeout",
        action=argparse.BooleanOptionalAction,
        default=default("skip_after_timeout"),
        help="skip a query at a system's later checkpoints once it timed out there",
    )
    r.add_argument(
        "--ttfb-ms",
        type=int,
        default=default("ttfb_ms"),
        help="latency the proxy adds per request (local object stores)",
    )
    r.add_argument(
        "--mibps",
        type=int,
        default=default("mibps"),
        help="throughput cap per response in MiB/s the proxy applies, 0 for none",
    )
    r.add_argument("--param", action="append", default=[], help="workload parameter key=value (repeatable)")
    r.add_argument("--label", default="", help="free text recorded with the run")
    r.add_argument("--variant", default="", help="names a kind of run kept apart from the others, e.g. bulk")
    r.add_argument(
        "--tuning",
        type=Tuning,
        default=default("tuning"),
        choices=list(Tuning),
        help="every system's configuration (D23)",
    )
    r.add_argument("--reuse", action="store_true", help="query the tables an earlier run left (no ingest)")
    r.add_argument(
        "--live-interval",
        type=float,
        default=default("live_interval"),
        help="seconds between probe rounds during ingest (0 = no probes)",
    )
    r.add_argument("--concurrency", help="client counts for concurrent dashboards, e.g. 1,4,16 (default: none)")
    r.add_argument(
        "--concurrency-seconds",
        type=float,
        default=default("concurrency_seconds"),
        help="how long each client count runs",
    )
    r.add_argument(
        "--pace",
        type=float,
        default=default("pace"),
        help="at least this many seconds between arrivals (0 = no pacing)",
    )
    r.set_defaults(func=cmd_run)

    pr = commands.add_parser("profile", help="run a set of runs (profiles/<name>.toml)")
    pr.add_argument("name")
    pr.add_argument("--target", help="only the entries with this target")
    pr.add_argument("--workload", help="only the entries with this workload")
    pr.add_argument("--tuning", type=Tuning, choices=list(Tuning), help="only the runs with this tuning")
    pr.set_defaults(func=cmd_profile)

    add_reads(commands)
    add_export(commands)
    add_writers(commands)
    add_backfill(commands)

    add_results(commands)
    add_orders(commands)
    add_compat(commands)

    q = commands.add_parser("queries", help="the website's query descriptions and SQL, as JSON")
    q.add_argument("--site", required=True, help="the JSON file to write, e.g. dashboard/lib/bench-queries.json")
    q.add_argument("--check", action="store_true", help="fail if the file is out of date instead of writing it")
    q.set_defaults(func=cmd_queries)

    args = p.parse_args()
    try:
        args.func(args, BenchConfig.from_env())
    except ConfigError as e:
        sys.exit(f"timebench: {e}")
