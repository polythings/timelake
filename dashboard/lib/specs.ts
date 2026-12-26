/**
 * The specs, milestones, decision records, and background pages (spec/ at the repository root), as scripts/spec_index.py
 * lists them in specs.json, milestones.json, decisions.json, and background.json. The roadmap is the milestones.
 */
import { z } from "zod/mini"

import BACKGROUND_LIST from "./background.json"
import DECISION_LIST from "./decisions.json"
import MILESTONE_LIST from "./milestones.json"
import SPEC_LIST from "./specs.json"

// zod/mini: client components (the spec sidebar) import these lists too, and it keeps their bundle small.
const SpecStatusSchema = z.enum(["done", "in-progress", "planned", "dropped"])
const MilestoneStatusSchema = z.enum(["done", "in-progress", "planned", "exploring"])
export type SpecStatus = z.infer<typeof SpecStatusSchema>
export type MilestoneStatus = z.infer<typeof MilestoneStatusSchema>

const SpecSchema = z.object({
  number: z.number(),
  /** The file name without `.md`, which is also the page's path: /spec/<slug>. */
  slug: z.string(),
  title: z.string(),
  area: z.string(),
  status: SpecStatusSchema,
  updated: z.string(),
  /** The releases that changed it, oldest first; `unreleased` for changes not in a release yet. */
  versions: z.array(z.string()),
  summary: z.string(),
  related: z.array(z.number()),
  issues: z.array(z.number()),
  /** The slugs of the milestones it is part of. */
  milestones: z.array(z.string()),
})
export type Spec = z.infer<typeof SpecSchema>

const MilestoneSchema = z.object({
  number: z.number(),
  /** The file name without `.md` in spec/milestones/, and the page's path: /roadmap/<slug>. */
  slug: z.string(),
  title: z.string(),
  status: MilestoneStatusSchema,
  /** The releases it shipped in, such as `0.1.0`, `0.2.0–0.7.0`, or `0.5.0–` while in progress. */
  versions: z.string(),
  updated: z.string(),
  /** One line in plain words, for the roadmap. */
  description: z.string(),
  summary: z.string(),
  specs: z.array(z.number()),
  issues: z.array(z.number()),
})
export type Milestone = z.infer<typeof MilestoneSchema>

const DecisionStatusSchema = z.enum(["accepted", "rejected", "put-off"])
export type DecisionStatus = z.infer<typeof DecisionStatusSchema>

const DecisionSchema = z.object({
  number: z.number(),
  /** The file name without `.md` in spec/decisions/, and the page's path: /spec/decisions/<slug>. */
  slug: z.string(),
  title: z.string(),
  status: DecisionStatusSchema,
  /** The number of the record that replaces this one. */
  supersededBy: z.nullable(z.number()),
  decided: z.string(),
  confidence: z.enum(["high", "medium", "low"]),
  /** Whether the raw results behind its numbers are in the repository. */
  rawData: z.enum(["all", "some", "none"]),
  summary: z.string(),
  specs: z.array(z.number()),
  issues: z.array(z.number()),
})
export type Decision = z.infer<typeof DecisionSchema>

/** A page in spec/ that isn't a spec: purpose, architecture, landscape, … */
const BackgroundPageSchema = z.object({ slug: z.string(), title: z.string(), updated: z.string(), summary: z.string() })
export type BackgroundPage = z.infer<typeof BackgroundPageSchema>

export const SPECS = z.array(SpecSchema).parse(SPEC_LIST)
export const MILESTONES = z.array(MilestoneSchema).parse(MILESTONE_LIST)
export const DECISIONS = z.array(DecisionSchema).parse(DECISION_LIST)
export const BACKGROUND = z.array(BackgroundPageSchema).parse(BACKGROUND_LIST)

export const AREAS = [...new Set(SPECS.map((s) => s.area))]

export const STATUS_LABEL: Record<SpecStatus, string> = {
  done: "Done",
  "in-progress": "In progress",
  planned: "Planned",
  dropped: "Dropped",
}

export const STATUS_MEANING: Record<SpecStatus, string> = {
  done: "Built and in effect.",
  "in-progress": "Partly built; the open parts have issues.",
  planned: "Agreed or proposed, not built yet.",
  dropped: "Measured or discussed and not done.",
}

/** Milestone statuses in the order the roadmap shows them. */
export const MILESTONE_STATUS_LABEL: Record<MilestoneStatus, string> = {
  "in-progress": "In progress",
  planned: "Planned",
  exploring: "Exploring",
  done: "Done",
}

export const MILESTONE_STATUS_MEANING: Record<MilestoneStatus, string> = {
  "in-progress": "Being built now.",
  planned: "Next, in order of priority.",
  exploring: "Ideas being looked into, which may not happen.",
  done: "Built and released.",
}

export const DECISION_STATUS_LABEL: Record<DecisionStatus, string> = {
  accepted: "Accepted",
  rejected: "Rejected",
  "put-off": "Put off",
}

export const RAW_DATA_LABEL: Record<Decision["rawData"], string> = {
  all: "In the repository",
  some: "Partly in the repository",
  none: "Not in the repository",
}

/** The decision records about a spec. */
export function decisionsAbout(spec: Spec): Decision[] {
  return DECISIONS.filter((d) => d.specs.includes(spec.number))
}

export function decisionByNumber(n: number): Decision | undefined {
  return DECISIONS.find((d) => d.number === n)
}

export function specByNumber(n: number): Spec | undefined {
  return SPECS.find((s) => s.number === n)
}

export function milestoneBySlug(slug: string): Milestone | undefined {
  return MILESTONES.find((m) => m.slug === slug)
}

/** A list of releases in words: `0.5.0, 0.7.0, unreleased`; `since 0.5.0` for an open range. */
export function versionsText(versions: string[] | string): string {
  if (typeof versions === "string") return versions.endsWith("–") ? `since ${versions.slice(0, -1)}` : versions
  return versions.join(", ")
}
