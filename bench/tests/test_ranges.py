"""The recorder of byte ranges, on a small table."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

from timebench import ranges
from timebench.workloads.tenants import Tenants

if TYPE_CHECKING:
    import pytest

HINT = "datafusion.execution.parquet.metadata_size_hint"


def test_smaller_blocks_read_less_of_a_customer(capsys: pytest.CaptureFixture[str]) -> None:
    more = ["--set", "head-inline-bytes=0,data-page-rows=2000", "--session", f"{HINT}=32768"]
    ranges.main(["customer", "--scale", "tiny", "--days", "3", *more])
    about, files, *lines = map(json.loads, capsys.readouterr().out.splitlines())
    assert about["table_settings"] == {"head-inline-bytes": "0", "data-page-rows": "2000"}
    assert about["reader_settings"] == {HINT: "32768"}
    assert files["files"] == 3
    assert 0 < files["footer_bytes"][0] <= files["footer_bytes"][1] < 32768
    assert {line["cache"] for line in lines} == set(ranges.CACHES)
    workload = Tenants("tiny", days=3)
    devices = dict(zip(workload.customers, workload.sizes, strict=True))
    for line in lines:
        assert line["rows"] == devices[workload.chosen[line["customer"]]] * 3 * 24 * 6
        assert line["data_requests"] >= 3
        assert line["data_bytes"] <= line["read_bytes"]
        assert line["ranges"]
    read = {line["cache"]: line["data_bytes"] for line in lines if line["customer"] == "small"}
    assert read["4 KiB blocks"] < read["16 KiB blocks"] < read["default"]
