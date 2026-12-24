// A version of the TypeScript client reading tables, for compat.py: see process.py for how it is driven.
// Arguments: the client's module, the server, and the lake's path on it.
import readline from "node:readline"
import { pathToFileURL } from "node:url"

const [client, server, lake] = process.argv.slice(2)
const { Lake } = await import(pathToFileURL(client).href)

/** A new lake for every command, as in a new process. The tables name their files by s3:// URLs. */
const local = (url, init) => fetch(url.replace(/^s3:\//, server), init)
const open = (table) => new Lake(`${server}/${lake}`, { fetch: local }).table(table)
const commands = {
  range: (table, columns) => open(table).range({ columns }),
  latest: (table, columns) => open(table).latest({ columns }),
}
const plain = (_, value) => (typeof value === "bigint" ? Number(value) : value)

for await (const line of readline.createInterface({ input: process.stdin })) {
  const [name, args] = JSON.parse(line)
  let answer
  try {
    answer = { ok: await commands[name](...args) }
  } catch (e) {
    answer = { error: `${e.name}: ${e.message}`.slice(0, 600) }
  }
  console.log(JSON.stringify(answer, plain))
}
