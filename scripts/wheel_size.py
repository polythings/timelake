"""How large a Linux wheel is once installed, and which crates its code is for.

    uv run python scripts/wheel_size.py dist/timelake-*.whl

Build the wheel as publish.yml does, but without `--strip`: the crates come from the symbol names. The size is the
published one, without them. Prints Markdown. Above WARN it adds a warning for GitHub Actions, above LIMIT an error, and
fails. Needs nm and strip on the PATH.
"""

import re
import subprocess
import sys
import tempfile
import zipfile
from collections import Counter
from collections.abc import Iterable
from pathlib import Path

LIMIT = 160
"""MB. publish.yml refuses a larger package, which leaves room in an AWS Lambda function deployed as a zip file."""
WARN = 150
"""MB. Time to look at what has grown, before a release is stopped."""
SHOWN = 25
"""Crates listed by name."""

SYMBOL = re.compile(r"(?P<address>[0-9a-f]+) (?P<size>[0-9a-f]+) [tTwW] (?P<name>.+)")
CRATE = re.compile(r"(?<![\w:])([a-z_][a-z0-9_]*)(?:\[[0-9a-f]+\])?::")
LIBRARIES = {"core", "alloc", "std"}


def crate(function: str) -> str:
    """The crate a function is for: a generic one of the standard library counts for the types it was made for."""
    names = CRATE.findall(function)
    return next((n for n in names if n not in LIBRARIES), names[0] if names else "C and others")


def by_crate(symbols: Iterable[str]) -> Counter[str]:
    """Bytes of code by crate, from what nm prints. Functions with the same code share an address, and count once."""
    found = {m["address"]: m for m in map(SYMBOL.fullmatch, symbols) if m}
    out: Counter[str] = Counter()
    for m in found.values():
        out[crate(m["name"])] += int(m["size"], 16)
    return out


def measure(wheel: Path) -> tuple[float, Counter[str]]:
    """The size of a wheel's files in MB, its library stripped, and the library's code by crate."""
    with tempfile.TemporaryDirectory() as folder, zipfile.ZipFile(wheel) as files:
        library = Path(files.extract(next(n for n in files.namelist() if n.endswith(".so")), folder))
        listing = ["nm", "-S", "--defined-only", "--demangle", str(library)]
        symbols = subprocess.run(listing, check=True, capture_output=True, text=True).stdout.splitlines()  # noqa: S603
        others = sum(f.file_size for f in files.infolist() if not f.filename.endswith(".so"))
        subprocess.run(["strip", "--strip-all", str(library)], check=True)  # noqa: S603, S607
        return (others + library.stat().st_size) / 1e6, by_crate(symbols)


def report(name: str, size: float, crates: Counter[str]) -> str:
    """The sizes as Markdown."""
    listed = crates.most_common(SHOWN)
    rest = crates.total() - sum(n for _, n in listed)
    rows = [*listed, (f"{max(len(crates) - SHOWN, 0)} others", rest), ("all code", crates.total())]
    lines = [f"**{name}: {size:.1f} MB installed** (limit: {LIMIT} MB)", "", "| Code for | MB |", "|---|--:|"]
    return "\n".join([*lines, *(f"| `{crate}` | {n / 1e6:.2f} |" for crate, n in rows)])


def main(wheels: list[str]) -> int:
    """Reports on each wheel; 1 if one is over the limit."""
    failed = False
    for wheel in map(Path, wheels):
        size, crates = measure(wheel)
        print(report(wheel.name, size, crates), end="\n\n")
        if size > WARN:
            kind = "error" if size > LIMIT else "warning"
            print(f"::{kind}::{wheel.name}: {size:.1f} MB installed, publish.yml allows {LIMIT}", file=sys.stderr)
        failed |= size > LIMIT
    return int(failed)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
