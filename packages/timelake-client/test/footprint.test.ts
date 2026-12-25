// How footprint.ts judges its numbers; measuring them is a step of its own in CI.
import { expect, test } from "bun:test"

import { differences, overLimit, type Footprints } from "./footprint"

const most = (memory: number, reads: number): Footprints => ({
  append: { memory: 16.9, reads: 15, writes: 8 },
  merge: { memory, reads, writes: 19 },
})

test("a footprint is compared with the baseline in both directions", () => {
  const baseline = { wide: most(60, 400), gone: most(1, 1) }
  expect(differences(baseline, { wide: most(62.9, 400), gone: most(1.9, 1) })).toEqual([])
  expect(differences(baseline, { wide: most(56.9, 401), other: most(1, 1) })).toEqual([
    "wide, merge: memory 60 → 56.9",
    "wide, merge: reads 400 → 401",
    "gone: not measured",
    "other: not in the baseline",
  ])
})

test("no baseline can hold more than a Worker has", () => {
  expect(overLimit({ wide: most(100, 981) })).toEqual([])
  expect(overLimit({ wide: most(100.1, 982) })).toEqual([
    "wide, merge: 100.1 MiB of memory, at most 100",
    "wide, merge: 1001 operations, at most 1000",
  ])
})
