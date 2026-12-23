"""Checks what a branch says about its changes: a changelog entry, and compatibility of persisted formats.

    uv run python scripts/check_changes.py                      # the commits since origin/main (the pre-push hook)
    uv run python scripts/check_changes.py --base <commit>      # the commits since another one (CI)

The branch is checked as one change, since it is merged as one commit: the files all its commits changed, and the
trailers of all their messages. CONTRIBUTING.md ("Changelog", "Versions and releases") has the rules.
"""

from __future__ import annotations

import argparse
import re
import shutil
import subprocess
import sys
from dataclasses import dataclass

SHIPPED = re.compile(r"(crates|packages)/")
"""What users install."""
NOT_BEHAVIOUR = re.compile(
    r"(^|/)(tests?|benches|examples)/|\.test\.ts$|\.md$|/src/wasm/"
    r"|(^|/)(Cargo\.toml|Cargo\.lock|pyproject\.toml|package\.json)$"
)
"""Files under it whose changes users don't see: tests, READMEs, the WASM built from the crates, and manifests."""
FORMATS = re.compile(r"crates/timelake-format/src/|crates/timelake/src/(head/|(footer|lvi|write)\.rs$)")
"""Where the files that a table is made of are defined and written."""
FORMAT_VERSION_FILE = "crates/timelake-format/src/lib.rs"
FORMAT_VERSION = re.compile(r"pub const FORMAT_VERSION: FormatVersion = FormatVersion::new\((\d+), (\d+), (\d+)\);")
COMPAT = ("none", "additive", "breaking")

Version = tuple[int, ...]


@dataclass(frozen=True)
class Change:
    """A branch's commits as one change."""

    files: list[str]
    message: str
    """The messages of all its commits."""
    format_before: Version
    format_after: Version

    def trailer(self, name: str) -> str | None:
        """The last value given for a trailer, such as ``Compat: none``."""
        found = re.findall(rf"^{name}: *(\S.*)$", self.message, re.MULTILINE)
        return found[-1].strip() if found else None


def problems(change: Change) -> list[str]:
    """What is missing or contradicts itself."""
    return changelog_problems(change) + compat_problems(change)


def changelog_problems(change: Change) -> list[str]:
    """A change to what users install has a changelog entry, or says that it needs none."""
    shipped = [f for f in change.files if SHIPPED.match(f) and not NOT_BEHAVIOUR.search(f)]
    if not shipped or "CHANGELOG.md" in change.files or change.trailer("Changelog") == "none":
        return []
    return [
        f"{listed(shipped)} changed but not CHANGELOG.md. Add an entry under Unreleased or, if users can't notice the "
        "change, the line 'Changelog: none' to a commit message."
    ]


def compat_problems(change: Change) -> list[str]:
    """A change to the files a table is made of says whether older versions still read and write them."""
    compat = change.trailer("Compat")
    formats = [f for f in change.files if FORMATS.match(f)]
    if compat is not None and compat not in COMPAT:
        return [f"'Compat: {compat}': it is one of {', '.join(COMPAT)}."]
    if compat is None:
        return [
            f"{listed(formats)} changed: add the line 'Compat: none', 'Compat: additive', or 'Compat: breaking' to a "
            "commit message."
        ] * bool(formats)
    found = []
    before, after = change.format_before, change.format_after
    breaking_bump = before[:2] != after[:2]
    if after < before:
        found.append(f"FORMAT_VERSION went from {dotted(before)} back to {dotted(after)}.")
    if compat == "breaking" and not breaking_bump:
        found.append("'Compat: breaking' needs a new minor or major FORMAT_VERSION, so that older versions refuse it.")
    if compat == "breaking" and not change.trailer("Downgrade"):
        found.append("'Compat: breaking' needs a line 'Downgrade: ' saying what an older version does with the table.")
    if compat != "breaking" and breaking_bump:
        found.append(f"FORMAT_VERSION {dotted(after)} makes older versions refuse tables: that is 'Compat: breaking'.")
    if compat == "none" and before != after and not breaking_bump:
        found.append(f"FORMAT_VERSION {dotted(after)} says that something was added: that is 'Compat: additive'.")
    return found


def listed(files: list[str]) -> str:
    """The first files, and how many more."""
    more = f" and {len(files) - 3} more" if len(files) > 3 else ""
    return ", ".join(files[:3]) + more


def dotted(version: Version) -> str:
    """A version as people write it."""
    return ".".join(map(str, version))


def git(*args: str) -> str:
    """A git command's output."""
    cmd = [shutil.which("git") or "git", *args]
    return subprocess.run(cmd, check=True, capture_output=True, text=True).stdout  # noqa: S603 (our own arguments)


def format_version(source: str) -> Version:
    """The table format version in ``timelake-format``'s source."""
    found = FORMAT_VERSION.search(source)
    if not found:
        msg = f"{FORMAT_VERSION_FILE} doesn't define FORMAT_VERSION the way this script reads it"
        raise SystemExit(msg)
    return tuple(int(part) for part in found.groups())


def branch(base: str) -> Change:
    """The commits since the branch left ``base``."""
    start = git("merge-base", base, "HEAD").strip()
    return Change(
        files=git("diff", "--name-only", "--no-renames", start, "HEAD").splitlines(),
        message=git("log", "--reverse", "--format=%B", f"{start}..HEAD"),
        format_before=format_version(git("show", f"{start}:{FORMAT_VERSION_FILE}")),
        format_after=format_version(git("show", f"HEAD:{FORMAT_VERSION_FILE}")),
    )


def main() -> None:
    """Parses the command line and checks the branch."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base", default="origin/main", help="what the branch is merged into (default origin/main)")
    if found := problems(branch(parser.parse_args().base)):
        sys.exit("\n".join(found))


if __name__ == "__main__":
    main()
