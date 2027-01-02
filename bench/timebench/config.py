"""What timebench reads from the environment, read once by each entry point (``cli.main``, ``worker.main``).

A run's worker processes get the same settings through their environment (``BenchConfig.environ``).
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

from timebench import BENCH, DATA
from timebench.s3 import PROXY, SETUP_PROXY, S3Endpoint

if TYPE_CHECKING:
    from collections.abc import Mapping


class ConfigError(RuntimeError):
    """A setting a system needs is missing or wrong; a run records it as that system's failure and goes on."""


LAKES_ENV = "BENCH_LAKES"
MACHINE_ENV = "BENCH_MACHINE"
SERVERS_ENV = "BENCH_SERVERS"
PROXY_ENV = "TIMEBENCH_PROXY"
PROXY_ADMIN_ENV = "TIMEBENCH_PROXY_ADMIN"
SETUP_ENV = "TIMEBENCH_S3_SETUP"
TIMESCALEDB_ENV = "BENCH_TIMESCALEDB_DSN"
CLICKHOUSE_ENV = "BENCH_CLICKHOUSE_URL"
QUESTDB_HTTP_ENV = "BENCH_QUESTDB_HTTP"
QUESTDB_PG_ENV = "BENCH_QUESTDB_PG"
S3_FOLDER_ENV = "BENCH_S3_FOLDER"
DUCKLAKE_POSTGRES_ENV = "BENCH_DUCKLAKE_POSTGRES_DSN"
DUCKLAKE_CHECKPOINT_ENV = "BENCH_DUCKLAKE_CHECKPOINT_COMMITS"
INFLUXDB_ENV = "BENCH_INFLUXDB_URL"
INFLUXDB_DEFAULTS_ENV = "BENCH_INFLUXDB_DEFAULTS_URL"
IOTDB_ENV = "BENCH_IOTDB"
CASSANDRA_ENV = "BENCH_CASSANDRA"
CASSANDRA_DEFAULTS_ENV = "BENCH_CASSANDRA_DEFAULTS"
AWS_REGION_ENV = "AWS_REGION"
TABLE_BUCKET_ENV = "BENCH_TABLE_BUCKET_ARN"
S3TABLES_WAIT_ENV = "BENCH_S3TABLES_WAIT_S"
TIMELAKE_CLI_ENV = "BENCH_TIMELAKE_CLI"
TIMELAKE_OPTIONS_ENV = "TIMEBENCH_TIMELAKE_OPTIONS"
TIMELAKE_SETTINGS_ENV = "TIMEBENCH_TIMELAKE_SETTINGS"
TIMELAKE_TABLE_SETTINGS_ENV = "TIMEBENCH_TIMELAKE_TABLE_SETTINGS"


@dataclass(frozen=True)
class BenchConfig:
    """Where a run keeps its tables, the servers it talks to, and the settings an A/B comparison changes.

    The defaults are what ``infra/servers.sh`` and ``tools/s3proxy`` use on this machine.
    """

    lakes: Path = DATA / "lakes"
    """The tables and state of each system in a run (local targets), by target, dataset and system."""
    s3_folder: str = "lakes"
    """The folder of the bucket that holds the tables (S3 targets), so that runs can share a bucket."""
    machine: str = ""
    """How run records describe the machine (e.g. ``c8gd.2xlarge``); empty: its CPU and core count."""
    servers: Path | None = None
    """``infra/servers.sh``: when set, each database server runs only while its system does."""
    proxy: S3Endpoint = PROXY
    """The counting proxy S3 readers and writers go through (probes use its uncounted listener)."""
    setup: S3Endpoint = SETUP_PROXY
    """Where emptying and listing the tables' folder goes, uncounted."""
    timescaledb_dsn: str = ""
    """A TimescaleDB server used only for benchmarks; empty: none."""
    ducklake_postgres_dsn: str = ""
    """A PostgreSQL server for DuckLake's catalog, used only for benchmarks; empty: none."""
    ducklake_checkpoint_commits: int = 100
    """A tuned DuckLake runs ``CHECKPOINT`` after this many commits while it ingests. 0: only the maintenance does."""
    clickhouse_url: str = "http://default:bench@localhost:28123"
    questdb_http: str = "localhost:29900"
    """QuestDB's HTTP and QWP address."""
    questdb_pg: str = "localhost:28812"
    """QuestDB's PGWire address."""
    influxdb_url: str = "http://localhost:28181"
    """The InfluxDB 3 Core server of tuned runs (``--query-file-limit`` raised)."""
    influxdb_defaults_url: str = "http://localhost:28182"
    """The InfluxDB 3 Core server of default runs, as shipped."""
    iotdb: str = "localhost:26667"
    """Apache IoTDB's client address."""
    cassandra: str = "localhost:29042"
    """The Apache Cassandra server of tuned runs, with ``cassandra_latest.yaml``."""
    cassandra_defaults: str = "localhost:29043"
    """The Apache Cassandra server of default runs, as shipped."""
    aws_region: str = ""
    table_bucket_arn: str = ""
    """The S3 Tables table bucket (AWS targets)."""
    s3tables_wait_s: int = 6 * 3600
    """How long S3 Tables maintenance waits for its managed compaction."""
    timelake_cli: Path = BENCH.parent / "target" / "release" / "timelake"
    """The CLI the ``timelake`` reader runs (``cargo build --release -p timelake-cli``)."""
    timelake_options: Mapping[str, str] = field(default_factory=dict)
    """Extra storage options for Timelake's readers, for comparing settings such as ``timelake_cache=off``."""
    timelake_settings: Mapping[str, str] = field(default_factory=dict)
    """Session settings for Timelake's readers, for comparing settings such as ``timelake.filter_pushdown=true``."""
    timelake_table_settings: Mapping[str, str] = field(default_factory=dict)
    """Settings of Timelake's time-series tables, for comparing them, such as ``max-snapshots=1``."""

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> BenchConfig:
        """The settings in ``env`` (this process's environment by default); defaults for the ones not set."""
        env = os.environ if env is None else env
        default = cls()
        return cls(
            lakes=Path(env.get(LAKES_ENV) or default.lakes),
            s3_folder=env.get(S3_FOLDER_ENV) or default.s3_folder,
            machine=env.get(MACHINE_ENV, ""),
            servers=Path(env[SERVERS_ENV]) if env.get(SERVERS_ENV) else None,
            proxy=S3Endpoint(
                env.get(PROXY_ENV) or default.proxy.address, admin=env.get(PROXY_ADMIN_ENV) or default.proxy.admin
            ),
            setup=S3Endpoint(env.get(SETUP_ENV) or default.setup.address),
            timescaledb_dsn=env.get(TIMESCALEDB_ENV, ""),
            ducklake_postgres_dsn=env.get(DUCKLAKE_POSTGRES_ENV, ""),
            ducklake_checkpoint_commits=int(env.get(DUCKLAKE_CHECKPOINT_ENV) or default.ducklake_checkpoint_commits),
            clickhouse_url=env.get(CLICKHOUSE_ENV) or default.clickhouse_url,
            questdb_http=env.get(QUESTDB_HTTP_ENV) or default.questdb_http,
            questdb_pg=env.get(QUESTDB_PG_ENV) or default.questdb_pg,
            influxdb_url=(env.get(INFLUXDB_ENV) or default.influxdb_url).rstrip("/"),
            influxdb_defaults_url=(env.get(INFLUXDB_DEFAULTS_ENV) or default.influxdb_defaults_url).rstrip("/"),
            iotdb=env.get(IOTDB_ENV) or default.iotdb,
            cassandra=env.get(CASSANDRA_ENV) or default.cassandra,
            cassandra_defaults=env.get(CASSANDRA_DEFAULTS_ENV) or default.cassandra_defaults,
            aws_region=env.get(AWS_REGION_ENV, ""),
            table_bucket_arn=env.get(TABLE_BUCKET_ENV, ""),
            s3tables_wait_s=int(env.get(S3TABLES_WAIT_ENV) or default.s3tables_wait_s),
            timelake_cli=Path(env.get(TIMELAKE_CLI_ENV) or default.timelake_cli),
            timelake_options=key_values(env.get(TIMELAKE_OPTIONS_ENV, "")),
            timelake_settings=key_values(env.get(TIMELAKE_SETTINGS_ENV, "")),
            timelake_table_settings=key_values(env.get(TIMELAKE_TABLE_SETTINGS_ENV, "")),
        )

    def to_env(self) -> dict[str, str]:
        """The variables ``from_env`` reads these settings back from (the ones that aren't empty)."""
        env = {
            LAKES_ENV: str(self.lakes),
            S3_FOLDER_ENV: self.s3_folder,
            MACHINE_ENV: self.machine,
            SERVERS_ENV: str(self.servers or ""),
            PROXY_ENV: self.proxy.address,
            PROXY_ADMIN_ENV: self.proxy.admin or "",
            SETUP_ENV: self.setup.address,
            TIMESCALEDB_ENV: self.timescaledb_dsn,
            DUCKLAKE_POSTGRES_ENV: self.ducklake_postgres_dsn,
            DUCKLAKE_CHECKPOINT_ENV: str(self.ducklake_checkpoint_commits),
            CLICKHOUSE_ENV: self.clickhouse_url,
            QUESTDB_HTTP_ENV: self.questdb_http,
            QUESTDB_PG_ENV: self.questdb_pg,
            INFLUXDB_ENV: self.influxdb_url,
            INFLUXDB_DEFAULTS_ENV: self.influxdb_defaults_url,
            IOTDB_ENV: self.iotdb,
            CASSANDRA_ENV: self.cassandra,
            CASSANDRA_DEFAULTS_ENV: self.cassandra_defaults,
            AWS_REGION_ENV: self.aws_region,
            TABLE_BUCKET_ENV: self.table_bucket_arn,
            S3TABLES_WAIT_ENV: str(self.s3tables_wait_s),
            TIMELAKE_CLI_ENV: str(self.timelake_cli),
            TIMELAKE_OPTIONS_ENV: ",".join(f"{k}={v}" for k, v in self.timelake_options.items()),
            TIMELAKE_SETTINGS_ENV: ",".join(f"{k}={v}" for k, v in self.timelake_settings.items()),
            TIMELAKE_TABLE_SETTINGS_ENV: ",".join(f"{k}={v}" for k, v in self.timelake_table_settings.items()),
        }
        return {k: v for k, v in env.items() if v}

    def environ(self) -> dict[str, str]:
        """The environment of a worker process: this process's, with these settings."""
        return {**os.environ, **self.to_env()}


def key_values(raw: str) -> dict[str, str]:
    """``key=value,...`` as a dict; items without ``=`` are left out."""
    return dict(kv.split("=", 1) for kv in raw.split(",") if "=" in kv)
