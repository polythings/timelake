# Agent instructions

Timelake: an open time-series lakehouse. A Rust engine (`crates/timelake`) writes and queries Apache Iceberg + Parquet
tables on object storage. Around it: a CLI, Python bindings, a WebAssembly reader with a TypeScript client, a
Next.js website (`dashboard/`) and benchmarks (`bench/`).

## Before changing code

- Follow [CONTRIBUTING.md](CONTRIBUTING.md). It is the code guide, and it applies to you.
- For anything beyond a small fix, check the specs ([spec/README.md](spec/README.md): one numbered spec per feature,
  with its status and the releases that changed it; milestones in `spec/milestones/` group them into the roadmap) and
  the docs (`dashboard/app/(site)/docs/*/page.mdx`).
  Agree on the design with the user before building something new.
- Read the [decision records](spec/decisions/README.md) about the part you change before you try an idea: it may have been
  measured already. **A record explains, it doesn't bind.** If you have a reason to doubt it (a mistake in the measurement,
  changed code, other data), measure again and write a new record that supersedes the old one. Old records are only marked.

## Rules

- **Done means checked.** Before you report work as finished, run
  `prek run --all-files --hook-stage pre-push` and the tests for what you touched (commands in CONTRIBUTING.md,
  "Checks"). Report failures as failures.
- **Fix the code, not the checks.** Don't loosen lint, type or format configs. Don't add `#[allow]`, `noqa`,
  `type: ignore` or `oxlint-disable` to get a check passing. Use `#[expect(..., reason = "...")]` or a targeted ignore
  with a reason only when the tool is genuinely wrong.
- **Decisions are written down.** An idea that was measured or seriously considered and then accepted, rejected, or put off gets a
  record in `spec/decisions/`, in the same pull request, or in one of its own if nothing else changes. It has the reason, the
  numbers, and how to repeat them. Commit the raw results (`bench/results/experiments/`), or mark the record `raw-data: none`.
  Never write a number that you can't point to.
- **Keep things in sync:** a change in behaviour updates the docs, the tests and `CHANGELOG.md` (under `Unreleased`) in
  the same commit. A change to the Python bindings updates `_timelake.pyi`. A change to `timelake-wasm` or
  `timelake-format` gets a rebuilt WASM bundle (`bun run build:wasm` in `packages/timelake-client`).
  The Iceberg files under `timelake-format` and `timelake-wasm` (manifests, manifest lists, metadata) are read and
  written by lakekit (`github.com/polythings/lakekit`): change that there, then here. The commit protocol (retries,
  read-back) is Timelake's own, in `timelake_format::commit` (D30).
  A change to a spec changes its status, versions (`unreleased` until a release) and history in the same commit,
  and its milestone's status when that changes; a change to the plan changes the milestones. Then
  `uv run python scripts/spec_index.py` updates the indexes, the roadmap and the website's lists.
  Open questions and tasks are GitHub issues, linked from the spec, not paragraphs in it.
- **Conventional Commits.** Commit messages and pull request titles are `type(scope): description`, with the types and
  scopes in CONTRIBUTING.md, "Commits". The title becomes the commit on `main`, so a breaking change needs its `!` there.
- **Ideas, not code.** Never copy or translate another project's code. Credit ideas from open-source projects
  where they're used and in `PRIOR_ART.md`; never name open-core, dual-licensed or commercial products as a source
  (CONTRIBUTING.md, "Credit").
- **Don't run Prettier or ESLint.** Formatting is oxfmt, linting oxlint, Python ruff, Rust rustfmt and clippy.
- **Everything public stays generic.** Code, docs, specs, decision records, commits, issues, and pull requests don't name a
  company, product, or customer of anyone who tries Timelake, and have no data, rates, record shapes, timings, or designs from a
  private deployment. Numbers come from this repository's benchmarks and from made-up streams.
- **Never commit secrets** or `.env*` files. Don't touch AWS, Vercel settings, Docker containers or other services
  unless asked.
- **Tests run offline.** No network, AWS or benchmark data in tests.
- **Disk space is limited.** Use debug builds unless you need release.

## Commands

```bash
uv sync && bun install                    # environments: ./.venv (builds the Python package), node_modules
cargo build --release -p timelake-cli     # → target/release/timelake
cargo test --workspace                    # Rust tests
uv run pytest crates/timelake-py/tests    # Python package tests (and: uv run pytest bench/tests)
bun run check                             # oxlint, oxfmt --check, tsc for all TypeScript
cd dashboard && bun run dev               # website on http://127.0.0.1:3000
```
