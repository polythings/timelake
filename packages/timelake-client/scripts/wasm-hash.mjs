// Prints a SHA-256 over the sources the embedded WASM is built from, their dependencies, and its build script.
// build-wasm.sh records it in src/wasm/inline.js, and `build-wasm.sh --check` compares: rebuilding
// to compare bytes wouldn't work, since wasm-opt's output differs between hosts.
// The hash says which sources the build saw, not that the module was compiled from them: that rests on
// cargo, which build-wasm.sh always gives this checkout's own target directory.
// The versions come from the crate's own lock file, which has only its packages (those of its tests among them). The
// repository's Cargo.lock isn't used, and of its Cargo.toml only what timelake-format takes from there counts, so an
// update of anything else doesn't ask for a new module.
import { createHash } from "node:crypto"
import { readdirSync, readFileSync, statSync } from "node:fs"
import path from "node:path"

const ROOT = path.resolve(import.meta.dirname, "../../..")
const INPUTS = [
  "crates/timelake-wasm/src",
  "crates/timelake-wasm/Cargo.toml",
  "crates/timelake-wasm/Cargo.lock",
  "crates/timelake-wasm/rust-toolchain.toml",
  "crates/timelake-format/src",
  "crates/timelake-format/Cargo.toml",
  "packages/timelake-client/scripts/build-wasm.sh",
]

/** Files under `rel` (or `rel` itself), as sorted repo-relative paths with `/` separators. */
function files(rel) {
  const abs = path.join(ROOT, rel)
  if (!statSync(abs).isDirectory()) return [rel]
  return readdirSync(abs, { recursive: true, encoding: "utf8" })
    .filter((f) => statSync(path.join(abs, f)).isFile())
    .map((f) => `${rel}/${f.split(path.sep).join("/")}`)
}

const sha256 = (data) => createHash("sha256").update(data).digest("hex")
const read = (rel) => readFileSync(path.join(ROOT, rel))
const toml = (rel) => Bun.TOML.parse(read(rel).toString())

/** What timelake-format takes from the repository's Cargo.toml: its version, its edition, and the dependencies it shares. */
function inherited() {
  const { workspace } = toml("Cargo.toml")
  const { edition, version } = workspace.package // files name the version that wrote them
  const crate = toml("crates/timelake-format/Cargo.toml")
  const tables = [crate, ...Object.values(crate.target ?? {})].map((t) => t.dependencies ?? {})
  const shared = tables.flatMap((t) => Object.keys(t).filter((name) => t[name].workspace))
  const dependencies = shared.toSorted().map((name) => [name, workspace.dependencies[name]])
  return JSON.stringify([version, edition, dependencies])
}

const lines = INPUTS.flatMap(files)
  .toSorted()
  .map((f) => `${sha256(read(f))}  ${f}\n`)
console.log(sha256(`${lines.join("")}${sha256(inherited())}  Cargo.toml, as timelake-format has it\n`))
