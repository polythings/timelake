import { mkdirSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs"
import path from "node:path"

import type { Store } from "../src/index"

/** A store over a local directory; `putIfAbsent` is atomic through an exclusive create. */
export function dirStore(root: string): Store {
  const file = (key: string) => path.join(root, key)
  const walk = (dir: string): string[] =>
    readdirSync(dir, { withFileTypes: true }).flatMap((e) =>
      e.isDirectory() ? walk(path.join(dir, e.name)) : [path.join(dir, e.name)],
    )
  return {
    async get(key) {
      try {
        return new Uint8Array(readFileSync(file(key)))
      } catch {
        return null
      }
    },
    async getRange(key, start, length) {
      return new Uint8Array(readFileSync(file(key)).subarray(start, start + length))
    },
    async put(key, body) {
      mkdirSync(path.dirname(file(key)), { recursive: true })
      writeFileSync(file(key), body)
    },
    async putIfAbsent(key, body) {
      mkdirSync(path.dirname(file(key)), { recursive: true })
      try {
        writeFileSync(file(key), body, { flag: "wx" })
        return true
      } catch {
        return false
      }
    },
    async list(prefix) {
      const dir = path.dirname(file(prefix + "x"))
      let files: string[] = []
      try {
        files = walk(dir)
      } catch {
        return []
      }
      return files
        .map((f) => ({ key: path.relative(root, f).split(path.sep).join("/"), size: statSync(f).size }))
        .filter((o) => o.key.startsWith(prefix))
    },
    async delete(keys) {
      for (const k of keys) rmSync(file(k), { force: true })
    },
  }
}
