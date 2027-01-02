// The JavaScript writer as one process of orders.py: the commands of orders_process.py that a writer needs.
// Arguments: the client's module, the server, and the lake's URL.
import readline from "node:readline"
import { pathToFileURL } from "node:url"

const [client, server, root] = process.argv.slice(2)
const { Lake, TableWriter } = await import(pathToFileURL(client).href)
const bucket = `${server}/${new URL(root).host}`
const START = Date.UTC(2026, 0, 1)

/**
 * One request. S3 clients send it again when the store is busy. Not with `once`: `Store` says for some that the writer
 * decides that. Bun would repeat them too, if the server closes a connection that was used before.
 */
async function send(method, url, { ok = [200, 204, 206], once = false, ...init } = {}) {
  for (;;) {
    const answer = await fetch(url, { method, keepalive: !once, ...init })
    const body = new Uint8Array(await answer.arrayBuffer())
    if (answer.status === 503 && !once) continue
    if (!ok.includes(answer.status)) throw new Error(`${method} ${new URL(url).pathname}: HTTP ${answer.status}`)
    return { status: answer.status, body }
  }
}

const unescape = (text) => text.replaceAll("&lt;", "<").replaceAll("&gt;", ">").replaceAll("&amp;", "&")
const escape = (text) => text.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;")

/** The writer's store: S3 with one request per call, as on a Worker with an R2 binding. */
const store = {
  async get(key) {
    const { status, body } = await send("GET", `${bucket}/${key}`, { ok: [200, 404] })
    return status === 200 ? body : null
  },
  async getRange(key, start, length) {
    const headers = { range: `bytes=${start}-${start + length - 1}` }
    return (await send("GET", `${bucket}/${key}`, { headers })).body
  },
  async put(key, body) {
    await send("PUT", `${bucket}/${key}`, { body })
  },
  async putIfAbsent(key, body) {
    const init = { body, headers: { "if-none-match": "*" }, ok: [200, 412], once: true }
    return (await send("PUT", `${bucket}/${key}`, init)).status === 200
  },
  async list(prefix) {
    const found = []
    for (let next = ""; ; ) {
      const query = new URLSearchParams({ "list-type": "2", prefix, ...(next && { "continuation-token": next }) })
      const page = new TextDecoder().decode((await send("GET", `${bucket}?${query}`)).body)
      for (const [, key, size] of page.matchAll(/<Contents><Key>(.*?)<\/Key>.*?<Size>(\d+)<\/Size>/g))
        found.push({ key: unescape(key), size: Number(size) })
      next = unescape(/<NextContinuationToken>(.*?)</.exec(page)?.[1] ?? "")
      if (!next) return found
    }
  },
  async delete(keys) {
    const objects = keys.map((key) => `<Object><Key>${escape(key)}</Key></Object>`).join("")
    await send("POST", `${bucket}?delete`, { body: `<Delete>${objects}</Delete>`, once: true })
  },
  async exists(key) {
    return (await send("HEAD", `${bucket}/${key}`, { ok: [200, 404] })).status === 200
  },
}

let writer
let refreshed = false
const commands = {
  /**
   * A new writer that holds the newest version and knows its files: a run of maintenance with nothing to do, since
   * these tables keep all their rows.
   */
  async open(table) {
    writer = new TableWriter(store, root, table)
    return (await writer.maintain({ compact: false, expire: false })).version
  },
  /** `open` has done it. */
  async warm() {},
  /** Drops the partitions past the retention: that's what `open` does. */
  async retain(table) {
    await commands.open(table)
  },
  /** Merges the table's files. */
  async compact(table) {
    writer = new TableWriter(store, root, table)
    await writer.maintain({ retention: false, expire: false })
  },
  /** A writer has no such call: one append says that the table has to be loaded again, and the next one does that. */
  async refresh() {
    refreshed = true
  },
  async append(name, first, batchId) {
    const row = { time: new Date(START + first * 1000), name, value: first }
    const attempt = async () => (await writer.append([row], batchId ? { batchId } : {})).version
    const again = refreshed
    refreshed = false
    return attempt().catch((e) => (again && /load it again/.test(e.message) ? attempt() : Promise.reject(e)))
  },
  async many(name, first, commits) {
    let last = 0
    for (let i = 0; i < commits; i++) last = Math.max(last, await commands.append(name, first + i))
    return last
  },
  /** How many rows of each name the client's reader sees. */
  async read(name) {
    const local = (url, init) => fetch(url.replace(/^s3:\//, server), init)
    const rows = await new Lake(root.replace(/^s3:\//, server), { fetch: local }).table(name).range({ columns: ["name"] })
    const counts = {}
    for (const row of rows) counts[row.name] = (counts[row.name] ?? 0) + 1
    return counts
  },
}

for await (const line of readline.createInterface({ input: process.stdin })) {
  const [name, args] = JSON.parse(line)
  let answer
  try {
    answer = { ok: (await commands[name](...args)) ?? null }
  } catch (e) {
    answer = { error: `${e.name}: ${e.message}`.slice(0, 400) }
  }
  console.log(JSON.stringify(answer))
}
