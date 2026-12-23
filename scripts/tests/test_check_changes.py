"""``scripts/check_changes.py``: which changes need a changelog entry or a statement about compatibility."""

from __future__ import annotations

import pytest
from check_changes import Change, branch, format_version, problems

HEAD = "crates/timelake-format/src/head.rs"
LOG = "CHANGELOG.md"


def change(files: list[str], message: str = "Change", after: tuple[int, ...] = (0, 3, 0)) -> Change:
    return Change(files, message, format_before=(0, 3, 0), format_after=after)


@pytest.mark.parametrize(
    "ok",
    [
        change(["crates/timelake/src/query/m4.rs", LOG]),
        change(["crates/timelake/src/query/m4.rs"], "Rename\n\nChangelog: none"),
        change(["crates/timelake/tests/lifecycle.rs", "packages/timelake-client/test/util.test.ts"]),
        change(["crates/timelake-wasm/Cargo.toml", "crates/timelake-wasm/Cargo.lock"]),
        change(["bench/run.py", "dashboard/app/page.tsx", "spec/README.md"]),
        change([HEAD, LOG], "Head\n\nCompat: none"),
        change([HEAD, LOG], "Head\n\nCompat: additive", after=(0, 3, 1)),
        change([HEAD, LOG], "Head\n\nCompat: breaking\nDowngrade: refuses the table", after=(0, 4, 0)),
        # A later commit of the branch corrects an earlier one.
        change([HEAD, LOG], "One\n\nCompat: breaking\n\nTwo\n\nCompat: additive"),
    ],
)
def test_passes(ok: Change) -> None:
    assert problems(ok) == []


@pytest.mark.parametrize(
    ("wrong", "says"),
    [
        (change(["crates/timelake/src/query/m4.rs"]), "m4.rs changed but not CHANGELOG.md"),
        (change(["packages/timelake-client/src/index.ts"], "x\n\nChangelog: later"), "not CHANGELOG.md"),
        (change([HEAD, LOG]), "add the line 'Compat: none'"),
        (change([HEAD, LOG], "x\n\nCompat: maybe"), "one of none, additive, breaking"),
        (change([HEAD, LOG], "x\n\nCompat: breaking\nDowngrade: refuses"), "needs a new minor or major FORMAT_VERSION"),
        (change([HEAD, LOG], "x\n\nCompat: breaking", after=(0, 4, 0)), "needs a line 'Downgrade: '"),
        (change([HEAD, LOG], "x\n\nCompat: additive", after=(0, 4, 0)), "that is 'Compat: breaking'"),
        (change([HEAD, LOG], "x\n\nCompat: none", after=(0, 3, 1)), "that is 'Compat: additive'"),
        (change([HEAD, LOG], "x\n\nCompat: additive", after=(0, 2, 9)), "back to 0.2.9"),
    ],
)
def test_finds(wrong: Change, says: str) -> None:
    assert says in "\n".join(problems(wrong))


def test_reads_the_repository() -> None:
    """The constant is where the script looks, and a branch without commits has nothing to say."""
    here = branch("HEAD")
    assert here.files == []
    assert here.format_after >= (0, 3, 0)


def test_needs_the_format_version() -> None:
    with pytest.raises(SystemExit, match="doesn't define FORMAT_VERSION"):
        format_version("pub const FORMAT_VERSION: u32 = 4;")
