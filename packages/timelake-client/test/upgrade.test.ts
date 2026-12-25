// Lakes written by every release (fixtures/upgrade, made by scripts/upgrade_fixture.py), read by the WASM reader.
import { expect, test } from "bun:test"
import { readdirSync, readFileSync } from "node:fs"
import path from "node:path"

import { Lake, type Fetch } from "../src/index"

const FIXTURES = path.resolve(import.meta.dir, "../../../fixtures/upgrade")
const RELEASES = readdirSync(FIXTURES).filter((name) => /^\d/.test(name))

interface Expect {
  url: string
  tables: Record<string, { rows: number }>
  latest: Record<string, { device_id: string; time: number; temp: number }[]>
}

/** The lake in a fixture's directory, read as if from its URL. */
function open(name: string): Lake {
  const local: Fetch = async (url, init) => {
    const body = Bun.file(path.join(FIXTURES, name, new URL(url).pathname))
    if (!(await body.exists())) return new Response(null, { status: 404 })
    const range = /^bytes=(\d+)-(\d+)$/.exec(new Headers(init?.headers).get("range") ?? "")
    if (!range) return new Response(body)
    const [start, end] = [Number(range[1]), Math.min(Number(range[2]), body.size - 1)]
    const headers = { "Content-Range": `bytes ${start}-${end}/${body.size}` }
    return new Response(body.slice(start, end + 1), { status: 206, headers })
  }
  return new Lake("http://127.0.0.1/lake", { fetch: local })
}

test("there is a fixture of every release since 0.1.0", () => {
  expect(RELEASES.length).toBeGreaterThanOrEqual(6)
})

for (const release of RELEASES) {
  test(`reads what ${release} wrote`, async () => {
    const want = JSON.parse(readFileSync(path.join(FIXTURES, release, "expect.json"), "utf8")) as Expect
    const lake = open(release)
    for (const [name, rows] of Object.entries(want.latest)) {
      const latest = await lake.table(name).latest({ columns: ["device_id", "time", "temp"] })
      const seen = latest.map((r) => ({ ...r, time: Date.parse(String(r["time"])) / 1000 }))
      expect(seen.toSorted((a, b) => String(a["device_id"]).localeCompare(String(b["device_id"])))).toEqual(rows)
    }
    const compacted = await lake.table("iot.compacted").range({ columns: ["device_id", "temp"] })
    expect(compacted.length).toBe(want.tables["iot.compacted"]?.rows ?? 0)
  })
}

test("refuses a table of a newer format", async () => {
  await expect(open("future").table("iot.compacted").info()).rejects.toThrow("9.0.0")
})
