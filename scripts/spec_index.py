"""Write what is derived from the front matter of the specs, milestones, and decision records.

That is each file's header (title and status line), the index in spec/README.md, the roadmap in
spec/milestones/README.md, the list in spec/decisions/README.md, and the website's lists and pages of them.

uv run python scripts/spec_index.py           # rewrite them
uv run python scripts/spec_index.py --check   # fail if one is out of date (a pre-commit hook)
"""

import json
import re
import sys
import textwrap
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, NoReturn, TypedDict

ROOT = Path(__file__).resolve().parent.parent
SPEC = ROOT / "spec"
MILESTONES = SPEC / "milestones"
DECISIONS = SPEC / "decisions"
LIB = ROOT / "dashboard" / "lib"
STATUS = {"done": "Done", "in-progress": "In progress", "planned": "Planned", "dropped": "Dropped"}
MILESTONE_STATUS = {"in-progress": "In progress", "planned": "Planned", "exploring": "Exploring", "done": "Done"}
DECISION_STATUS = {"accepted": "Accepted", "rejected": "Rejected", "put-off": "Put off"}
CONFIDENCE = ("high", "medium", "low")
RAW_DATA = {"all": "In the repository", "some": "Partly", "none": "None"}
"""Whether the raw results behind a record's numbers are in the repository."""
DECISION_SECTIONS = (
    "Question",
    "Options",
    "Measurements",
    "Decision",
    "How sure we are",
    "What the measurements can't show",
    "What would change our mind",
)
AREAS = [
    "Tables and storage",
    "Writing",
    "Maintenance",
    "Reading",
    "SQL functions",
    "Integrations",
    "Services",
    "Benchmarks",
]
VERSION = re.compile(r"\d+\.\d+\.\d+|unreleased")
NOT_PAGES = {"README.md", "TEMPLATE.md"}

Fields = dict[str, Any]
"""A file's front matter, as parsed: strings and lists of strings."""


class Spec(TypedDict):
    """A spec, as the indexes and the website list it."""

    number: int
    slug: str
    title: str
    area: str
    status: str
    updated: str
    versions: list[str]
    summary: str
    related: list[int]
    issues: list[int]
    milestones: list[str]
    """Slugs of the milestones it is part of."""


class Milestone(TypedDict):
    """A milestone of the roadmap."""

    number: int
    slug: str
    title: str
    status: str
    versions: str | list[str]
    """Its releases: a list, or an open range such as ``0.5.0–``."""
    updated: str
    description: str
    summary: str
    specs: list[int]
    issues: list[int]


class Background(TypedDict):
    """A background page: spec/*.md that isn't a spec."""

    slug: str
    title: str
    updated: str
    summary: str


class Decision(TypedDict):
    """A decision record: why an idea was accepted, rejected, or put off."""

    number: int
    slug: str
    title: str
    status: str
    supersededBy: int | None
    """The record that replaces this one, if one does."""
    decided: str
    confidence: str
    rawData: str
    summary: str
    specs: list[int]
    issues: list[int]


def fail(message: str) -> NoReturn:
    """Stop with `message`."""
    sys.exit(message)


def split(path: Path) -> tuple[Fields, str]:
    """A file's front matter (`key: value` lines; `[a, b]` lists, `"…"` strings) and the text after it."""
    match = re.match(r"---\n(.*?)\n---\n", path.read_text(), re.DOTALL)
    if not match:
        fail(f"{path.relative_to(ROOT)}: no front matter")
    fields: Fields = {}
    for line in match.group(1).splitlines():
        key, value = line.split(": ", 1)
        if value.startswith("["):
            fields[key] = [v.strip() for v in value.strip("[]").split(",") if v.strip()]
        else:
            fields[key] = json.loads(value) if value.startswith('"') else value
    return fields, path.read_text()[match.end() :]


def need(path: Path, fields: Fields, keys: tuple[str, ...]) -> None:
    """Fail unless the front matter has every key."""
    for key in keys:
        if key not in fields:
            fail(f"{path.relative_to(ROOT)}: no `{key}` in the front matter")


def section(path: Path, body: str, name: str) -> str:
    """A `## name` section's first paragraph as one line."""
    match = re.search(rf"^## {name}\n\n(.*?)\n\n", body, re.DOTALL | re.MULTILINE)
    if not match:
        fail(f"{path.relative_to(ROOT)}: no {name} section")
    return " ".join(match.group(1).split())


def specs() -> list[Spec]:
    """Every spec, by number."""
    found: list[Spec] = []
    for path in SPEC.glob("[0-9][0-9][0-9][0-9]-*.md"):
        fields, body = split(path)
        need(path, fields, ("number", "title", "area", "status", "updated"))
        fields.setdefault("versions", [])
        if fields["status"] not in STATUS:
            fail(f"{path.name}: status must be one of {', '.join(STATUS)}, not {fields['status']!r}")
        if fields["area"] not in AREAS:
            fail(f"{path.name}: area must be one of {', '.join(AREAS)}, not {fields['area']!r}")
        if bad := [v for v in fields["versions"] if not VERSION.fullmatch(v)]:
            fail(f"{path.name}: versions are releases (0.5.0) or `unreleased`, not {', '.join(bad)}")
        found.append(
            {
                "number": int(fields["number"]),
                "slug": path.stem,
                "title": fields["title"],
                "area": fields["area"],
                "status": fields["status"],
                "updated": fields["updated"],
                "versions": fields["versions"],
                "summary": section(path, body, "Summary"),
                "related": [int(n) for n in fields.get("related", [])],
                "issues": [int(n) for n in fields.get("issues", [])],
                "milestones": [],
            }
        )
    return sorted(found, key=lambda s: s["number"])


def milestones(specs_: list[Spec]) -> list[Milestone]:
    """Every milestone, by number, each spec also listing the milestones it is part of."""
    numbers = {s["number"]: s for s in specs_}
    found: list[Milestone] = []
    for path in MILESTONES.glob("*.md"):
        if path.name in NOT_PAGES:
            continue
        fields, body = split(path)
        need(path, fields, ("number", "title", "status", "updated", "description", "specs"))
        if fields["status"] not in MILESTONE_STATUS:
            fail(f"{path.name}: status must be one of {', '.join(MILESTONE_STATUS)}, not {fields['status']!r}")
        listed = [int(n) for n in fields["specs"]]
        if missing := [n for n in listed if n not in numbers]:
            fail(f"{path.name}: no spec {', '.join(map(str, missing))}")
        found.append(
            {
                "number": int(fields["number"]),
                "slug": path.stem,
                "title": fields["title"],
                "status": fields["status"],
                "versions": fields.get("versions", ""),
                "updated": fields["updated"],
                "description": fields["description"],
                "summary": section(path, body, "Summary"),
                "specs": listed,
                "issues": [int(n) for n in fields.get("issues", [])],
            }
        )
    found.sort(key=lambda m: m["number"])
    for m in found:
        for n in m["specs"]:
            numbers[n]["milestones"].append(m["slug"])
    if orphans := [s["number"] for s in specs_ if not s["milestones"] and s["status"] != "dropped"]:
        fail(f"specs {', '.join(map(str, orphans))} are in no milestone: add them to one in spec/milestones/")
    return found


def decisions(specs_: list[Spec]) -> list[Decision]:
    """Every decision record, by number."""
    numbers = {s["number"] for s in specs_}
    found: list[Decision] = []
    for path in DECISIONS.glob("[0-9][0-9][0-9][0-9]-*.md"):
        fields, body = split(path)
        need(path, fields, ("number", "title", "status", "decided", "confidence", "raw-data", "specs"))
        for key, allowed in (("status", DECISION_STATUS), ("confidence", CONFIDENCE), ("raw-data", RAW_DATA)):
            if fields[key] not in allowed:
                fail(f"{path.name}: {key} must be one of {', '.join(allowed)}, not {fields[key]!r}")
        if tuple(re.findall(r"^## (.+)$", body, re.MULTILINE)) != DECISION_SECTIONS:
            fail(f"{path.name}: the sections must be {', '.join(DECISION_SECTIONS)}, in this order")
        if int(fields["number"]) != int(path.name[:4]):
            fail(f"{path.name}: number is {fields['number']}")
        listed = [int(n) for n in fields["specs"]]
        if missing := [n for n in listed if n not in numbers]:
            fail(f"{path.name}: no spec {', '.join(map(str, missing))}")
        found.append(
            {
                "number": int(fields["number"]),
                "slug": path.stem,
                "title": fields["title"],
                "status": fields["status"],
                "supersededBy": int(fields["superseded-by"]) if "superseded-by" in fields else None,
                "decided": fields["decided"],
                "confidence": fields["confidence"],
                "rawData": fields["raw-data"],
                "summary": section(path, body, "Decision"),
                "specs": listed,
                "issues": [int(n) for n in fields.get("issues", [])],
            }
        )
    found.sort(key=lambda d: d["number"])
    slugs: dict[int, str] = {}
    for d in found:
        if d["number"] in slugs:
            fail(
                f"spec/decisions: {slugs[d['number']]}.md and {d['slug']}.md have the same number; "
                "the one that isn't on main yet takes the next free one"
            )
        slugs[d["number"]] = d["slug"]
    for d in found:
        by = d["supersededBy"]
        if by is not None and (by not in slugs or by <= d["number"]):
            fail(f"{d['slug']}.md: superseded-by must be the number of a later record, not {by}")
    return found


def background() -> list[Background]:
    """The background pages: spec/*.md that aren't specs."""
    found: list[Background] = []
    for path in sorted(SPEC.glob("[a-z]*.md")):
        if path.name in NOT_PAGES:
            continue
        fields, body = split(path)
        need(path, fields, ("title", "updated"))
        summary = section(path, body, "Summary") if "## Summary" in body else ""
        found.append({"slug": path.stem, "title": fields["title"], "updated": fields["updated"], "summary": summary})
    return found


def versions_text(versions: list[str] | str) -> str:
    """Releases in words: `0.5.0, 0.7.0`, or `since 0.5.0` for a milestone's open range `0.5.0–`."""
    if isinstance(versions, str):
        return f"since {versions[:-1]}" if versions.endswith("–") else versions
    return ", ".join(versions)


def spec_header(
    spec: Spec, by_slug: dict[str, Milestone], by_number: dict[int, Spec], records: dict[int, Decision]
) -> str:
    """A spec's title and status line, as the file shows them on GitHub."""
    parts = [f"**{STATUS[spec['status']]}**", f"updated {spec['updated']}"]
    if spec["versions"]:
        parts.append(f"versions {versions_text(spec['versions'])}")
    links = ", ".join(f"[{by_slug[m]['title']}](milestones/{m}.md)" for m in spec["milestones"])
    parts.append(f"milestone{'s' if len(spec['milestones']) > 1 else ''}: {links}")
    related = [f"[spec {n}]({by_number[n]['slug']}.md)" for n in spec["related"] if n in by_number]
    line = " · ".join(parts) + ("\n· related: " + ", ".join(related) if related else "")
    why = [f"[{d['title']}](decisions/{d['slug']}.md)" for d in records.values() if spec["number"] in d["specs"]]
    if why:
        line += "\n· decision records: " + ", ".join(why)
    return f"# {spec['number']}. {spec['title']}\n\n{line}\n\n"


def milestone_header(m: Milestone) -> str:
    """A milestone's title and status line."""
    parts = [f"**{MILESTONE_STATUS[m['status']]}**"]
    if m["versions"]:
        parts.append(f"versions {versions_text(m['versions'])}")
    parts.append(f"updated {m['updated']}")
    return f"# {m['title']}\n\n{' · '.join(parts)}\n\n"


def decision_status(d: Decision, by_number: dict[int, Decision]) -> str:
    """A record's status in words, with a link to the record that replaced it."""
    by = d["supersededBy"]
    label = DECISION_STATUS[d["status"]]
    return label if by is None else f"Superseded by [{by}]({by_number[by]['slug']}.md), was {label.lower()}"


def decision_header(d: Decision, by_number: dict[int, Decision], specs_: dict[int, Spec]) -> str:
    """A record's title and status line."""
    parts = [
        f"**{decision_status(d, by_number)}**",
        f"decided {d['decided']}",
        f"confidence: {d['confidence']}",
        f"raw data: {RAW_DATA[d['rawData']].lower()}",
    ]
    if d["specs"]:
        parts.append("specs: " + ", ".join(f"[{n}](../{specs_[n]['slug']}.md)" for n in d["specs"]))
    return f"# {d['number']}. {d['title']}\n\n{' · '.join(parts)}\n\n"


def decision_table(listed: list[Decision]) -> str:
    """spec/decisions/README.md's list of the records."""
    by_number = {d["number"]: d for d in listed}
    out = ["", "| # | Decision | Status | Decided | Confidence | Raw data |", "|---:|---|---|---|---|---|"]
    out += [
        f"| {d['number']} | [{d['title']}]({d['slug']}.md) | {decision_status(d, by_number)} | {d['decided']} "
        f"| {d['confidence'].capitalize()} | {RAW_DATA[d['rawData']]} |"
        for d in listed
    ]
    return "\n".join(out) + "\n\n"


def spec_table(listed: list[Spec], prefix: str, columns: tuple[str, ...]) -> list[str]:
    """A Markdown table of specs, linked through `prefix`, with the given columns."""
    head = {"number": "#", "title": "Spec", "status": "Status", "versions": "Versions", "updated": "Updated"}
    rule = "|".join("---:" if c == "number" else "---" for c in columns)
    out = ["| " + " | ".join(head[c] for c in columns) + " |", f"|{rule}|"]
    for s in listed:
        cell = {
            "number": str(s["number"]),
            "title": f"[{s['title']}]({prefix}{s['slug']}.md)",
            "status": STATUS[s["status"]],
            "versions": versions_text(s["versions"]) or "–",
            "updated": s["updated"],
        }
        out.append("| " + " | ".join(cell[c] for c in columns) + " |")
    return out


def with_header(path: Path, header: str, first: str = "## Summary") -> str:
    """The file with everything between its front matter and its `first` section replaced by `header`."""
    text = path.read_text()
    end = text.index("\n---\n", 4) + 5
    return text[:end] + "\n" + header + text[text.index(f"\n{first}\n") + 1 :]


def between(text: str, start: str, end: str, content: str, name: str) -> str:
    """`text` with what is between the `start` and `end` markers replaced by `content`."""
    if start not in text or end not in text:
        fail(f"{name}: no {start} … {end} markers")
    before, rest = text.split(start, 1)
    _, after = rest.split(end, 1)
    return f"{before}{start}\n{content}{end}{after}"


def index(specs_: list[Spec], background_: list[Background]) -> str:
    """spec/README.md's index: counts by status, a table per area, and the background pages."""
    out = []
    counts = ", ".join(f"{n} {STATUS[s].lower()}" for s in STATUS if (n := sum(x["status"] == s for x in specs_)))
    out += [f"{len(specs_)} specs: {counts}. Milestones group them on the [roadmap](milestones/README.md).", ""]
    for area in AREAS:
        out += [f"### {area}", ""]
        listed = [s for s in specs_ if s["area"] == area]
        out += spec_table(listed, "", ("number", "title", "status", "versions", "updated"))
        out.append("")
    out += ["### Background", ""]
    out += [f"- [{b['title']}]({b['slug']}.md)" + (f": {b['summary']}" if b["summary"] else "") for b in background_]
    return "\n" + "\n".join(out) + "\n\n"


def roadmap(specs_: list[Spec], milestones_: list[Milestone]) -> str:
    """spec/milestones/README.md: the milestones by status, each with its specs."""
    by_number = {s["number"]: s for s in specs_}
    out = []
    for status, label in MILESTONE_STATUS.items():
        listed = [m for m in milestones_ if m["status"] == status]
        if not listed:
            continue
        out += [f"## {label}", ""]
        for m in listed:
            versions = f" · versions {versions_text(m['versions'])}" if m["versions"] else ""
            out += [f"### [{m['title']}]({m['slug']}.md)", "", f"**{label}**{versions}. {m['description']}", ""]
            specs_line = ", ".join(
                f"[{by_number[n]['title']}](../{by_number[n]['slug']}.md) ({STATUS[by_number[n]['status']].lower()})"
                for n in m["specs"]
            )
            out += [f"Specs: {specs_line}.", ""]
    return "\n" + "\n".join(out)


def json_list(entries: Sequence[Mapping[str, object]]) -> str:
    """A list of flat objects, formatted as oxfmt would format it."""
    blocks = []
    for entry in entries:
        lines = [json_line(k, v, ends="" if i == len(entry) else ",") for i, (k, v) in enumerate(entry.items(), 1)]
        blocks.append("  {\n" + "\n".join(lines) + "\n  }")
    return "[\n" + ",\n".join(blocks) + "\n]\n"


def json_line(key: str, value: object, ends: str) -> str:
    """One entry of an object. Numbers that don't fit into 120 columns get lines of their own."""
    line = f"    {json.dumps(key)}: {json.dumps(value, ensure_ascii=False)}{ends}"
    if len(line) <= 120 or not (isinstance(value, list) and all(isinstance(v, int) for v in value)):
        return line
    numbers = textwrap.fill(", ".join(map(str, value)), 120, initial_indent=" " * 6, subsequent_indent=" " * 6)
    return f"    {json.dumps(key)}: [\n{numbers}\n    ]{ends}"


def ts_key(name: str) -> str:
    """An object key as oxfmt writes it: quoted only where it must be."""
    return name if name.isidentifier() else f'"{name}"'


def pages_ts(
    specs_: list[Spec], milestones_: list[Milestone], background_: list[Background], decisions_: list[Decision]
) -> str:
    """The website's imports of each page's Markdown, rendered at build time."""

    def line(slug: str, path: str) -> str:
        """A page's import as oxfmt writes it: on two lines if it is too long for one."""
        key, page = f"  {ts_key(slug)}: () =>", f'import("@spec/{path}"),'
        return f"{key} {page}" if len(key) + 1 + len(page) <= 120 else f"{key}\n    {page}"

    def record(name: str, paths: list[tuple[str, str]]) -> str:
        imports = "\n".join(line(slug, path) for slug, path in paths)
        return f"export const {name}: Record<string, () => Promise<{{ default: MDXContent }}>> = {{\n{imports}\n}}\n"

    pages = [(s["slug"], f"{s['slug']}.md") for s in specs_] + [(b["slug"], f"{b['slug']}.md") for b in background_]
    return (
        "// Generated by scripts/spec_index.py: each page's Markdown (`@spec/*` is ../spec), rendered at build time.\n"
        'import type { MDXContent } from "mdx/types"\n\n'
        "/** Specs and background pages, at /spec/<slug>. */\n"
        + record("SPEC_PAGES", pages)
        + "\n/** Milestones, at /roadmap/<slug>. */\n"
        + record("MILESTONE_PAGES", [(m["slug"], f"milestones/{m['slug']}.md") for m in milestones_])
        + "\n/** Decision records, at /spec/decisions/<slug>. */\n"
        + record("DECISION_PAGES", [(d["slug"], f"decisions/{d['slug']}.md") for d in decisions_])
    )


def outputs() -> dict[Path, str]:
    """Every derived file and what it should hold."""
    specs_ = specs()
    milestones_ = milestones(specs_)
    background_ = background()
    decisions_ = decisions(specs_)
    records = {d["number"]: d for d in decisions_}
    by_slug = {m["slug"]: m for m in milestones_}
    by_number = {s["number"]: s for s in specs_}
    out: dict[Path, str] = {}
    for s in specs_:
        path = SPEC / f"{s['slug']}.md"
        out[path] = with_header(path, spec_header(s, by_slug, by_number, records))
    for m in milestones_:
        path = MILESTONES / f"{m['slug']}.md"
        rows = spec_table([by_number[n] for n in m["specs"]], "../", ("number", "title", "status", "versions"))
        table = "\n## Specs\n\n" + "\n".join(rows) + "\n\n"
        text = with_header(path, milestone_header(m))
        out[path] = between(text, "<!-- specs:start -->", "<!-- specs:end -->", table, path.name)
    for d in decisions_:
        path = DECISIONS / f"{d['slug']}.md"
        out[path] = with_header(path, decision_header(d, records, by_number), "## Question")
    listed = DECISIONS / "README.md"
    out[listed] = between(
        listed.read_text(),
        "<!-- decisions:start -->",
        "<!-- decisions:end -->",
        decision_table(decisions_),
        "decisions/README.md",
    )
    readme = SPEC / "README.md"
    listing = index(specs_, background_)
    out[readme] = between(readme.read_text(), "<!-- index:start -->", "<!-- index:end -->", listing, "README.md")
    road = MILESTONES / "README.md"
    plan = roadmap(specs_, milestones_)
    out[road] = between(
        road.read_text(), "<!-- roadmap:start -->", "<!-- roadmap:end -->", plan, "milestones/README.md"
    )
    out[LIB / "specs.json"] = json_list(specs_)
    out[LIB / "milestones.json"] = json_list(milestones_)
    out[LIB / "background.json"] = json_list(background_)
    out[LIB / "decisions.json"] = json_list(decisions_)
    out[LIB / "spec-pages.ts"] = pages_ts(specs_, milestones_, background_, decisions_)
    return out


def main() -> None:
    """Rewrite the derived files, or with `--check` fail if one is out of date."""
    written = outputs()
    if "--check" in sys.argv:
        stale = [str(p.relative_to(ROOT)) for p, t in written.items() if not p.exists() or p.read_text() != t]
        if stale:
            fail(f"{', '.join(stale)} out of date: uv run python scripts/spec_index.py")
        return
    for path, content in written.items():
        if not path.exists() or path.read_text() != content:
            path.write_text(content)


if __name__ == "__main__":
    main()
