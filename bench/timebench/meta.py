"""What a run records about where it ran: the commit, the machine, package versions, and the build of Timelake."""

from __future__ import annotations

import hashlib
import importlib.metadata
import importlib.util
import os
import platform
import subprocess
from pathlib import Path

from timebench import BENCH


def git(*args: str) -> str:
    """Output of a git command in the repository, empty if git fails."""
    # Fixed git commands; nothing comes from outside.
    proc = subprocess.run(["git", *args], cwd=BENCH, capture_output=True, text=True, check=False)
    return proc.stdout.strip() if proc.returncode == 0 else ""


def commit() -> str:
    """The checked-out commit."""
    return git("rev-parse", "HEAD")


def dirty() -> bool:
    """Whether tracked files outside ``bench/results`` have uncommitted changes (the run isn't that commit)."""
    return bool(git("status", "--porcelain", "--untracked-files=no", "--", "..", ":!results", ":!../dashboard"))


def machine(described: str = "") -> str:
    """The machine as ``described`` (``BenchConfig.machine``, e.g. ``c8gd.2xlarge``), else its CPU and core count."""
    return described or f"{platform.machine()} {os.cpu_count()} cores"


def version(package: str) -> str | None:
    """An installed Python package's version, None if it isn't installed."""
    try:
        return importlib.metadata.version(package)
    except importlib.metadata.PackageNotFoundError:
        return None


def library(folder: Path | None = None) -> Path | None:
    """The compiled library of the ``timelake`` package in ``folder``, or of the installed one."""
    if folder is None:
        spec = importlib.util.find_spec("timelake")
        if spec is None or spec.origin is None:
            return None
        folder = Path(spec.origin).parent.parent
    return next((f for f in folder.glob("timelake/_timelake*") if f.suffix in {".so", ".pyd"}), None)


def build(binary: Path | None) -> dict[str, str]:
    """Which build a binary of Timelake is: all of them have one version until the next release.

    ``sha256`` has the first 12 digits. ``commit`` is what a file ``COMMIT`` says that the build's script left beside
    the binary, or beside the package it is in. Without one it is left out, and also if the binary was built after it.
    Empty if there is no binary.
    """
    if binary is None or not binary.is_file():
        return {}
    with binary.open("rb") as f:
        found = {"sha256": hashlib.file_digest(f, "sha256").hexdigest()[:12]}
    notes = (folder / "COMMIT" for folder in (binary.parent, binary.parent.parent))
    built = binary.stat().st_mtime
    note = next((n for n in notes if n.is_file() and n.stat().st_mtime >= built), None)
    return {**found, "commit": note.read_text().strip()} if note else found


def builds(cli: Path) -> dict[str, dict[str, str]]:
    """The builds of Timelake that a run uses: the Python package, and the command line at ``cli`` for queries."""
    return {"package": build(library()), "cli": build(cli)}
