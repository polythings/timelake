// Writes to a table on local disk, for tests in other languages (bench/tests/test_iceberg_readers.py):
//   bun write.ts file:///path/of/the/warehouse namespace.table < rows.json    appends an array of rows
//   bun write.ts file:///path/of/the/warehouse namespace.table --maintain     compacts, and applies the retention
import { TableWriter } from "../src/index"
import { dirStore } from "./store"

const [warehouse, table, maintain] = process.argv.slice(2)
if (!warehouse || !table) throw new Error("usage: write.ts <warehouse> <table> [--maintain]")
const writer = new TableWriter(dirStore("/"), warehouse, table)
const report = maintain
  ? await writer.maintain()
  : await writer.append((await Bun.stdin.json()) as Record<string, unknown>[])
console.log(JSON.stringify(report))
