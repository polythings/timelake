"""The Kinesis quick start on real AWS, end to end: deploy, send, check every row, measure, and delete.

    uv run python bench/e2e/kinesis.py estimate                    what the run costs, without touching AWS
    uv run python bench/e2e/kinesis.py run --minutes 10            the whole run, which deletes everything it created
    uv run python bench/e2e/kinesis.py run --wheel dist/….whl      a Timelake built from this checkout (Linux, arm64)
    uv run python bench/e2e/kinesis.py down                        delete the stack a broken run left

To build the image on another machine than the one that sends the readings:

    uv run python bench/e2e/kinesis.py deploy                      the stack without the function; prints its repository
    uv run python bench/e2e/kinesis.py context --to DIR            what to build the image from, with --wheel as above
    uv run python bench/e2e/kinesis.py run --image URI             the run, with the image that was pushed there

Devices behind gateways send readings through Kinesis Data Streams to ``examples/aws-lambda``. Some records are sent
twice, some can't be read, and some calls fail after their commit (``chaos.py``). The run passes if the table holds
every reading exactly once with its value and every unreadable record was kept. Results: ``bench/results/e2e/``.
"""

from __future__ import annotations

import argparse
import base64
import datetime as dt
import gzip
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import TYPE_CHECKING, Any

import boto3
import numpy as np
import pyarrow as pa
from plant import GATEWAY_DEVICES, Plan, Record

import timelake
from timebench import meta

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

HERE = Path(__file__).resolve().parent
EXAMPLE = HERE.parent.parent / "examples" / "aws-lambda"
RESULTS = HERE.parent / "results" / "e2e"
STACK = "timelake-e2e"
TAG = {"Key": "purpose", "Value": STACK}
INSTALL = "RUN pip install --no-cache-dir timelake boto3"
"""The line of the example's Dockerfile that installs Timelake."""
SCHEMA = pa.schema(
    [
        ("time", pa.timestamp("us", tz="UTC")),
        ("device_id", pa.string()),
        ("temp", pa.float64()),
        ("humidity", pa.int32()),
    ]
)
PRICES = {
    "lambda_gb_s": 0.0000133334,
    "lambda_call": 0.20 / 1e6,
    "shard_hour": 0.015,
    "put_unit": 0.014 / 1e6,
    "s3_write": 0.005 / 1e3,
    "s3_read": 0.0004 / 1e3,
}
"""AWS list prices in us-east-2, in dollars (Lambda on arm64, provisioned Kinesis shards, S3 Standard)."""
PUT_UNIT = 25 * 1024
MAX_PUT = 500
"""Records in one PutRecords call."""


def estimate(args: argparse.Namespace) -> dict[str, float]:
    """Dollars the run costs at most: every function busy all the time, twenty S3 writes and reads per commit."""
    hours = (args.minutes + 15) / 60  # deploying, draining, and checking
    commits = args.shards * hours * 3600 / max(args.window, 1)
    records = args.devices / GATEWAY_DEVICES * args.minutes * 60 * 1.03
    parts = {
        "kinesis": args.shards * hours * PRICES["shard_hour"] + records * PRICES["put_unit"],
        "lambda": args.shards * hours * 3600 * args.memory / 1024 * PRICES["lambda_gb_s"]
        + commits * PRICES["lambda_call"],
        "s3": commits * 20 * (PRICES["s3_write"] + PRICES["s3_read"]),
        "logs, metrics, and image": 0.10,
    }
    return {**{k: round(v, 3) for k, v in parts.items()}, "total": round(sum(parts.values()), 2)}


def write_context(folder: Path, wheel: Path | None) -> None:
    """Writes what the image is built from to ``folder``: the example with ``chaos.py`` added, and ``wheel``."""
    folder.mkdir(parents=True, exist_ok=True)
    shutil.copy(EXAMPLE / "handler.py", folder)
    shutil.copy(HERE / "chaos.py", folder)
    dockerfile = (EXAMPLE / "Dockerfile").read_text() + "COPY chaos.py ${LAMBDA_TASK_ROOT}/\n"
    if wheel:
        if INSTALL not in dockerfile:
            msg = f"the example's Dockerfile has no line {INSTALL!r} to install {wheel.name} instead"
            raise ValueError(msg)
        shutil.copy(wheel, folder)
        dockerfile = dockerfile.replace(
            INSTALL, f"COPY {wheel.name} /tmp/\nRUN pip install --no-cache-dir /tmp/{wheel.name} boto3"
        )
    (folder / "Dockerfile").write_text(dockerfile)


class Cloud:
    """The run's stack and the AWS clients that use it."""

    def __init__(self, table: str = "iot.readings") -> None:
        self.table = table
        self.session = boto3.Session(region_name=os.environ.get("AWS_REGION"))  # as the aws CLI, which deploys
        self.cfn = self.session.client("cloudformation")
        self.outputs: dict[str, str] = {}

    def client(self, name: str) -> Any:  # noqa: ANN401 (boto3 clients have no static type)
        """A client for a service."""
        return self.session.client(name)

    def stack(self) -> dict[str, Any] | None:
        """The stack, if it exists."""
        try:
            return self.cfn.describe_stacks(StackName=STACK)["Stacks"][0]
        except self.cfn.exceptions.ClientError as e:
            if "does not exist" in str(e):
                return None
            raise

    def deploy(self, **parameters: object) -> None:
        """Creates or updates the stack."""
        overrides = [f"{k}={v}" for k, v in parameters.items()]
        command = [
            "aws",
            "cloudformation",
            "deploy",
            "--stack-name",
            STACK,
            "--template-file",
            str(HERE / "stack.yaml"),
        ]
        command += ["--capabilities", "CAPABILITY_IAM", "--no-fail-on-empty-changeset"]
        command += ["--tags", f"{TAG['Key']}={TAG['Value']}", "--parameter-overrides", *overrides]
        subprocess.run(command, check=True)
        self.read_outputs()

    def read_outputs(self) -> None:
        """Takes the names of the stack's resources from it."""
        stack = self.stack()
        if stack is None:
            msg = f"there is no stack {STACK} (kinesis.py deploy makes it)"
            raise SystemExit(msg)
        self.outputs = {o["OutputKey"]: o["OutputValue"] for o in stack["Outputs"]}

    def push_image(self, wheel: Path | None) -> str:
        """Builds the example's image with ``chaos.py`` added, and pushes it; returns its URI."""
        uri = f"{self.outputs['RepositoryUri']}:run"
        auth = self.client("ecr").get_authorization_token()["authorizationData"][0]
        with tempfile.TemporaryDirectory() as tmp:
            context = Path(tmp)
            write_context(context, wheel)
            # Credentials for the push go in a throwaway file, not in the user's Docker configuration.
            login = context / "docker-config"
            login.mkdir()
            registry = auth["proxyEndpoint"].removeprefix("https://")
            (login / "config.json").write_text(json.dumps({"auths": {registry: {"auth": auth["authorizationToken"]}}}))
            build = ["docker", "build", "--platform", "linux/arm64", "--provenance=false", "-t", uri, str(context)]
            subprocess.run(build, check=True)
            subprocess.run(["docker", "--config", str(login), "push", "--quiet", uri], check=True)
        subprocess.run(["docker", "rmi", uri], check=False, capture_output=True)
        return uri

    def lake(self, **settings: str) -> timelake.Lake:
        """The lake, read from this machine with the credentials of now (a login's are short-lived)."""
        credentials = self.session.get_credentials()
        if credentials is None:
            msg = "no AWS credentials"
            raise RuntimeError(msg)
        keys = credentials.get_frozen_credentials()
        options = {
            "aws_access_key_id": keys.access_key,
            "aws_secret_access_key": keys.secret_key,
            "aws_region": self.session.region_name,
        }
        if keys.token:
            options["aws_session_token"] = keys.token
        return timelake.Lake(f"s3://{self.outputs['Bucket']}/warehouse", options, settings)

    def objects(self, prefix: str) -> Iterator[bytes]:
        """The bodies of the bucket's objects under ``prefix``."""
        s3 = self.client("s3")
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=self.outputs["Bucket"], Prefix=prefix):
            for item in page.get("Contents", []):
                yield s3.get_object(Bucket=self.outputs["Bucket"], Key=item["Key"])["Body"].read()

    def down(self) -> None:
        """Deletes the stack and all it holds, then checks that nothing is left."""
        stack = self.stack()
        if stack is None:
            print(f"{STACK}: nothing to delete")
            return
        if TAG not in stack["Tags"]:
            msg = f"{STACK} isn't tagged {TAG['Key']}={TAG['Value']}: not this script's, so left alone"
            raise SystemExit(msg)
        resources = self.cfn.describe_stack_resources(StackName=STACK)["StackResources"]
        s3 = self.session.resource("s3")
        for r in resources:
            if r["ResourceType"] == "AWS::S3::Bucket" and r["ResourceStatus"] != "DELETE_COMPLETE":
                self.stop_ingest(resources)
                s3.Bucket(r["PhysicalResourceId"]).objects.all().delete()
        self.cfn.delete_stack(StackName=STACK)
        self.cfn.get_waiter("stack_delete_complete").wait(StackName=stack["StackId"])
        left = self.client("resourcegroupstaggingapi").get_resources(
            TagFilters=[{"Key": TAG["Key"], "Values": [TAG["Value"]]}]
        )["ResourceTagMappingList"]
        print(f"{STACK} deleted; resources still listed under its tag: {[r['ResourceARN'] for r in left] or 'none'}")

    def stop_ingest(self, resources: list[dict[str, Any]]) -> None:
        """Deletes the event source mapping, so that no function writes to the bucket while it is emptied."""
        for r in resources:
            if r["ResourceType"] == "AWS::Lambda::EventSourceMapping" and r["ResourceStatus"] != "DELETE_COMPLETE":
                mapping = self.client("lambda")
                mapping.update_event_source_mapping(UUID=r["PhysicalResourceId"], Enabled=False)
                while mapping.get_event_source_mapping(UUID=r["PhysicalResourceId"])["State"] != "Disabled":
                    time.sleep(3)


def send(cloud: Cloud, plan: Plan) -> tuple[dict[str, float], dict[str, str]]:
    """Sends the plan at one batch a second; returns what it sent and how far it fell behind, and each key's shard."""
    kinesis = cloud.client("kinesis")
    stream = cloud.outputs["Stream"]
    sent = {"records": 0, "readings": 0, "bytes": 0, "put_units": 0, "producer_retries": 0, "behind_s": 0.0}
    shards: dict[str, str] = {}

    def put(records: list[Record]) -> int:
        """Puts records, again for the ones the stream refused; returns how many it refused."""
        entries, refused = [{"Data": r.data, "PartitionKey": r.key} for r in records], 0
        while entries:
            answer = kinesis.put_records(StreamName=stream, Records=entries)["Records"]
            for entry, a in zip(entries, answer, strict=True):
                if "ShardId" in a:
                    shards[str(entry["PartitionKey"])] = a["ShardId"]
            entries = [e for e, a in zip(entries, answer, strict=True) if "ErrorCode" in a]
            refused += len(entries)
            if entries:
                time.sleep(0.2)
        return refused

    with ThreadPoolExecutor(8) as pool:
        for second, batch in enumerate(plan.batches()):
            time.sleep(max(0.0, plan.start + second - time.time()))
            sent["producer_retries"] += sum(
                pool.map(put, [batch[i : i + MAX_PUT] for i in range(0, len(batch), MAX_PUT)])
            )
            sent["records"] += len(batch)
            sent["readings"] += sum(r.readings for r in batch)
            sent["bytes"] += sum(len(r.data) for r in batch)
            sent["put_units"] += sum(-(-len(r.data) // PUT_UNIT) for r in batch)
            sent["behind_s"] = max(sent["behind_s"], round(time.time() - plan.start - second, 2))
    return sent, shards


def drain(cloud: Cloud, plan: Plan, timeout: float = 600) -> bool:
    """Waits until the table holds as many readings as were sent and all junk is kept."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        count = cloud.lake().sql(f"SELECT count(*) AS n FROM {cloud.table}").to_pylist()[0]["n"]
        kept = len(rejected(cloud, plan)["ids"])
        print(f"{count:,} of {plan.rows:,} rows, {kept} of {len(plan.bad)} unreadable records", flush=True)
        if count >= plan.rows and kept >= len(plan.bad):
            return True
        time.sleep(10)
    return False


def rejected(cloud: Cloud, plan: Plan) -> dict[str, Any]:
    """The junk found among the kept rejects, and how many rejects there are."""
    lines = [json.loads(line) for body in cloud.objects(f"rejected/{cloud.table}/") for line in body.splitlines()]
    text = "\n".join(
        r["body"] if "body" in r else gzip.decompress(base64.b64decode(r["body_base64"])).decode() for r in lines
    )
    return {"ids": set(re.findall(r"junk-\d+-\d+", text)) & set(plan.bad), "lines": len(lines)}


def calls(cloud: Cloud, since: float) -> dict[str, Any]:
    """What the function's log says about its calls and appends."""
    pages = cloud.client("logs").get_paginator("filter_log_events")
    appends, reports, inits, injected, errors = [], [], [], 0, []
    for page in pages.paginate(logGroupName=cloud.outputs["LogGroup"], startTime=int(since * 1000)):
        for event in page["events"]:
            line = event["message"].strip()
            if line.startswith('{"batch"'):
                appends.append({**json.loads(line), "copy": event["logStreamName"][-6:]})
            elif line.startswith("INIT_REPORT"):  # only an init that failed, or ran into Lambda's limit of 10 s
                inits.append(line)
            elif line.startswith("REPORT"):
                reports.append({k: float(v) for k, v in re.findall(r"(\w[\w ]+): ([\d.]+) (?:ms|MB)", line)})
            elif line.startswith("[ERROR]"):
                if "InjectedFailureError" in line:
                    injected += 1
                else:
                    errors.append(line[:300])
            elif "timed out" in line or "Runtime exited" in line:
                errors.append(line[:300])
    committed = [a for a in appends if not a["duplicate"]]
    return {
        "calls": len(reports),
        "cold_starts": sum("Init Duration" in r for r in reports) + len(inits),
        "init_timeouts": sum("Status: timeout" in line for line in inits),
        "billed_s": round(sum(r["Billed Duration"] for r in reports) / 1000, 1),
        "call_ms": percentiles([r["Duration"] for r in reports]),
        "init_ms": percentiles([r["Init Duration"] for r in reports if "Init Duration" in r]),
        "max_memory_mb": max((r["Max Memory Used"] for r in reports), default=0),
        "commits": len(committed),
        "rows_per_commit": round(sum(a["rows"] for a in committed) / max(len(committed), 1)),
        "commit_ms": percentiles([a["commit_ms"] for a in committed]),
        "attempts": {
            str(n): sum(a["attempts"] == n for a in committed) for n in sorted({a["attempts"] for a in committed})
        },
        "duplicate_batches_skipped": len(appends) - len(committed),
        "copies": by_copy(committed),
        "versions_twice": len(committed) - len({a["version"] for a in committed}),
        "maintenance_errors": [a["maintenance_error"] for a in appends if "maintenance_error" in a][:5],
        "injected_failures": injected,
        "other_errors": len(errors),
        "first_errors": errors[:5],
    }


def by_copy(commits: list[dict[str, Any]]) -> dict[str, dict[str, int]]:
    """What each copy of the function says it committed, and between which table versions."""
    copies: dict[str, dict[str, int]] = {}
    for c in commits:
        copy = copies.setdefault(c["copy"], {"commits": 0, "rows": 0, "first_version": c["version"]})
        copy["commits"] += 1
        copy["rows"] += c["rows"]
        copy["last_version"] = c["version"]
    return copies


def percentiles(values: Sequence[float] | np.ndarray) -> dict[str, float]:
    """p50, p95, and the maximum."""
    if len(values) == 0:
        return {}
    p50, p95, highest = np.percentile(values, [50, 95, 100])
    return {"p50": round(float(p50), 1), "p95": round(float(p95), 1), "max": round(float(highest), 1)}


def s3_requests(cloud: Cloud, since: float) -> dict[str, float]:
    """The bucket's requests by kind, as CloudWatch counts them (minutes late)."""
    metrics = cloud.client("cloudwatch")
    kinds = [
        "AllRequests",
        "GetRequests",
        "PutRequests",
        "HeadRequests",
        "ListRequests",
        "DeleteRequests",
        "PostRequests",
    ]
    out = {}
    for kind in kinds:
        points = metrics.get_metric_statistics(
            Namespace="AWS/S3",
            MetricName=kind,
            Dimensions=[{"Name": "BucketName", "Value": cloud.outputs["Bucket"]}, {"Name": "FilterId", "Value": "all"}],
            StartTime=dt.datetime.fromtimestamp(since - 60, dt.UTC),
            EndTime=dt.datetime.now(dt.UTC),
            Period=60,
            Statistics=["Sum"],
        )["Datapoints"]
        out[kind] = sum(p["Sum"] for p in points)
    return out


def settled_s3_requests(cloud: Cloud, since: float, timeout: float = 900) -> dict[str, float]:
    """``s3_requests`` once two readings, two minutes apart, agree."""
    deadline = time.time() + timeout
    last = s3_requests(cloud, since)
    while time.time() < deadline:
        time.sleep(120)
        now = s3_requests(cloud, since)
        if now == last and now["AllRequests"]:
            break
        last = now
    return last


def verify(cloud: Cloud, plan: Plan, shards: dict[str, str]) -> dict[str, Any]:
    """Compares the table with the plan, shard by shard, and measures how long readings took to be appended."""
    columns = "device_id, time, temp, humidity"
    checked = plan.check(cloud.lake().sql(f"SELECT {columns} FROM {cloud.table}"))
    missing: Counter[str] = Counter()
    for key, rows in checked.pop("missing_by_key").items():
        missing[shards[key]] += rows
    lag = "CAST(to_unixtime(_ingest_ts) - to_unixtime(time) AS DOUBLE)"
    lags = cloud.lake().sql(f"SELECT {lag} AS s, to_unixtime(time) AS sent FROM {cloud.table}")
    seconds = lags["s"].to_numpy()
    steady = seconds[lags["sent"].to_numpy() >= plan.start + plan.seconds // 2]
    stored = cloud.lake(read_dedup="false").sql(f"SELECT count(*) AS n FROM {cloud.table}").to_pylist()[0]["n"]
    junk = rejected(cloud, plan)
    info = cloud.lake().table(cloud.table).info()
    return {
        **checked,
        "missing_by_shard": dict(sorted(missing.items())),
        "stored_before_dedup": stored,
        "unreadable_sent": len(plan.bad),
        "unreadable_kept": len(junk["ids"]),
        "rejected_lines": junk["lines"],
        "batches_given_up": sum(1 for _ in cloud.objects("aws/lambda/")),
        "append_lag_s": percentiles(seconds),
        "append_lag_second_half_s": percentiles(steady),  # without the start of the functions
        "table": {k: info[k] for k in ("version", "files", "bytes", "manifests")},
    }


def cost(
    args: argparse.Namespace, sent: dict[str, float], log: dict[str, Any], s3: dict[str, float], hours: float
) -> dict[str, float]:
    """Dollars from the first record to the last commit at list prices, and per million readings.

    Deploying and checking cost a cent or two more, for the stream's shards.
    """
    writes = s3["PutRequests"] + s3["PostRequests"] + s3["ListRequests"]
    parts = {
        "kinesis": args.shards * hours * PRICES["shard_hour"] + sent["put_units"] * PRICES["put_unit"],
        "lambda": log["billed_s"] * args.memory / 1024 * PRICES["lambda_gb_s"] + log["calls"] * PRICES["lambda_call"],
        "s3_requests": writes * PRICES["s3_write"] + (s3["GetRequests"] + s3["HeadRequests"]) * PRICES["s3_read"],
    }
    total = sum(parts.values())
    return {
        **{k: round(v, 5) for k, v in parts.items()},
        "total": round(total, 5),
        "per_million_readings": round(total / sent["readings"] * 1e6, 4),
    }


def build_of(args: argparse.Namespace) -> str:
    """The Timelake that the function runs."""
    if args.image:  # without the repository, whose name has the account's number
        return f"image {args.image.rpartition(':')[2]}"
    return args.wheel.name if args.wheel else f"PyPI {newest_release()}"


def newest_release() -> str:
    """The Timelake version ``pip install timelake`` gets."""
    with urllib.request.urlopen("https://pypi.org/pypi/timelake/json") as response:
        return json.load(response)["info"]["version"]


def passed(check: dict[str, Any], log: dict[str, Any], *, failures: bool) -> bool:
    """Whether every reading is in the table exactly once, unchanged, and all else was kept.

    No two copies of the function may say they made the same version of the table: the rows of one of them are lost,
    even if a batch that came again hides it. With ``failures``, batches must also have come again after their commit
    and been skipped: a run in which none did says nothing about redelivery.
    """
    wrong = ("missing", "more_than_once", "not_sent", "wrong_values", "batches_given_up")
    return (
        not any(check[k] for k in wrong)
        and check["unreadable_kept"] == check["unreadable_sent"]
        and not log["other_errors"]
        and not log["versions_twice"]
        and (not failures or (log["injected_failures"] > 0 and log["duplicate_batches_skipped"] > 0))
    )


def stack_settings(args: argparse.Namespace) -> dict[str, int]:
    """The stack's parameters that don't depend on the image."""
    return {"Shards": args.shards, "WindowSeconds": args.window, "MemorySize": args.memory}


def run(args: argparse.Namespace) -> bool:
    """Deploys, sends, checks, and measures, then deletes the stack."""
    cloud = Cloud(args.table)
    if args.image:
        cloud.read_outputs()
    elif cloud.stack():
        msg = f"{STACK} exists already: delete it first (kinesis.py down)"
        raise SystemExit(msg)
    try:
        settings = stack_settings(args)
        image = args.image
        if not image:
            cloud.deploy(**settings)
            image = cloud.push_image(args.wheel)
        cloud.lake().create_table(cloud.table, SCHEMA, time_column="time", series_key=["device_id"])
        lake = "kept" if args.keep_lake else "opened"
        cloud.deploy(**settings, ImageUri=image, FailEvery=args.fail_every, Table=cloud.table, Lake=lake)
        plan = Plan(int(time.time()) + 5, args.devices, args.minutes * 60)
        started = time.time()
        sent, shards = send(cloud, plan)
        print("sent", json.dumps(sent), flush=True)
        drained = drain(cloud, plan)
        hours = (time.time() - started) / 3600
        check = verify(cloud, plan, shards)
        time.sleep(30)  # the last calls' log lines
        log = calls(cloud, started)
        s3 = settled_s3_requests(cloud, started)
        ok = drained and passed(check, log, failures=args.fail_every > 0)
        result = {
            "started": dt.datetime.fromtimestamp(started, dt.UTC).isoformat(timespec="seconds"),
            "timelake": build_of(args),
            "commit": meta.commit(),
            "settings": {
                **settings,
                "devices": args.devices,
                "minutes": args.minutes,
                "fail_every": args.fail_every,
                "lake": lake,
            },
            "passed": ok,
            "sent": sent,
            "check": check,
            "function": log,
            "commits_per_s": round(log["commits"] / (hours * 3600), 2),
            "s3_requests": s3,
            "usd": cost(args, sent, log, s3, hours),
        }
        RESULTS.mkdir(parents=True, exist_ok=True)
        path = RESULTS / f"{dt.datetime.fromtimestamp(started, dt.UTC):%Y%m%dT%H%M%SZ}-kinesis-lambda.json"
        path.write_text(json.dumps(result, indent=2) + "\n")
        print(path.read_text(), path)
        return ok
    finally:
        if args.keep:
            print(f"{STACK} is still there (--keep): delete it with kinesis.py down")
        else:
            cloud.down()


def main() -> None:
    """Parses the command line and runs the command."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["estimate", "deploy", "context", "run", "down"])
    parser.add_argument("--minutes", type=int, default=10, help="how long devices send (default 10)")
    parser.add_argument("--devices", type=int, default=2000, help="each sends a reading a second (default 2000)")
    parser.add_argument("--shards", type=int, default=4, help="functions that commit at once (default 4)")
    parser.add_argument("--window", type=int, default=5, help="seconds Lambda collects a batch (default 5)")
    parser.add_argument("--memory", type=int, default=1024, help="the function's memory in MB (default 1024)")
    parser.add_argument("--fail-every", type=int, default=8, help="each copy's Nth calls fail after their commit (8)")
    parser.add_argument("--wheel", type=Path, help="a manylinux arm64 wheel to test instead of the release on PyPI")
    parser.add_argument("--image", help="an image pushed to the stack's repository already, tagged with its commit")
    parser.add_argument("--to", type=Path, help="the folder for what the image is built from (context)")
    parser.add_argument("--table", default="iot.readings", help="a new name for a second run on one stack (--keep)")
    parser.add_argument("--keep-lake", action="store_true", help="keep the lake open while a copy is warm")
    parser.add_argument("--max-usd", type=float, default=5, help="refuse a run whose estimate is higher (default 5)")
    parser.add_argument("--keep", action="store_true", help="leave the stack up after the run")
    args = parser.parse_args()
    if args.command == "down":
        Cloud().down()
        return
    if args.command == "context":
        if not args.to:
            parser.error("context needs --to")
        write_context(args.to, args.wheel)
        return
    guess = estimate(args)
    print("estimated cost at most, in dollars:", json.dumps(guess), flush=True)
    if guess["total"] > args.max_usd:
        sys.exit(f"more than --max-usd {args.max_usd}")
    if args.command == "deploy":
        cloud = Cloud()
        cloud.deploy(**stack_settings(args))
        print(cloud.outputs["RepositoryUri"])
    if args.command == "run" and not run(args):
        sys.exit("FAILED")


if __name__ == "__main__":
    main()
