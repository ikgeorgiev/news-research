import type { PreferredItem } from "./types"

const rate = new Intl.NumberFormat("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 4 })
const dollars = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD", minimumFractionDigits: 0 })
// The API sends plain dates. Reading them as UTC keeps the day the same in every time zone.
const day = new Intl.DateTimeFormat("en-US", { year: "numeric", month: "short", day: "numeric", timeZone: "UTC" })

const list = new Intl.ListFormat("en-US")

export const formatDay = (isoDate: string) => day.format(new Date(isoDate))

/** Today in the reader's time zone, as an ISO date. */
export function currentDay(now = new Date()): string {
  return new Date(now.getTime() - now.getTimezoneOffset() * 60_000).toISOString().slice(0, 10)
}

const maturityDate = (issue: PreferredItem) => issue.maturity === "perpetual" ? null : issue.maturity

export function hasMatured(issue: PreferredItem, today: string): boolean {
  const date = maturityDate(issue)
  return date !== null && date < today
}

export const couponText = (issue: PreferredItem) => issue.coupon === null ? "" : `${rate.format(issue.coupon)}%`

/** The name investors use: "5.00% Series K" or "8.75% Notes 2030". */
export function issueName(issue: PreferredItem): string {
  const name = issue.kind === "note"
    ? `Notes ${maturityDate(issue)?.slice(0, 4) ?? ""}`
    : issue.series ? `Series ${issue.series}` : "Preferred"
  return `${couponText(issue)} ${name}`.trim()
}

export function issueKind(issue: PreferredItem): string {
  if (issue.kind === "note") return "Notes"
  if (issue.kind === "convertible") return "Convertible preferred"
  return maturityDate(issue) ? "Term preferred" : "Preferred"
}

function callTerms(call: string | null, today: string): string {
  if (call === null) return "Call date unknown"
  if (call === "none") return "Not callable"
  if (call === "anytime") return "Callable anytime"
  return `Callable ${call <= today ? "since" : "from"} ${formatDay(call)}`
}

function maturityTerms(issue: PreferredItem, today: string): string {
  if (issue.maturity === null) return "Maturity unknown"
  const date = maturityDate(issue)
  if (date === null) return "Perpetual"
  return `${date < today ? "Matured" : "Matures"} ${formatDay(date)}`
}

export function issueTerms(issue: PreferredItem, today: string): string[] {
  return [
    issueKind(issue),
    `${dollars.format(issue.par)} par`,
    ...(hasMatured(issue, today) ? [] : [callTerms(issue.call, today)]),
    maturityTerms(issue, today),
  ]
}

/** "3 preferreds and 4 notes" */
export function countIssues(issues: PreferredItem[], today: string): string {
  const open = issues.filter(issue => !hasMatured(issue, today))
  const notes = open.filter(issue => issue.kind === "note").length
  return list.format([
    [open.length - notes, "preferred"], [notes, "note"], [issues.length - open.length, "matured issue"],
  ].flatMap(([count, name]) => count ? `${count} ${name}${count === 1 ? "" : "s"}` : []))
}

/** Issues of each fund: preferreds, then notes, then anything that has matured. */
export function groupIssues(items: PreferredItem[], today: string): Map<string, PreferredItem[]> {
  const place = (issue: PreferredItem) => hasMatured(issue, today) ? 2 : issue.kind === "note" ? 1 : 0
  const funds = new Map<string, PreferredItem[]>()
  for (const issue of [...items].sort((a, b) => place(a) - place(b) || a.symbol.localeCompare(b.symbol))) {
    funds.set(issue.fund, [...(funds.get(issue.fund) ?? []), issue])
  }
  return funds
}
