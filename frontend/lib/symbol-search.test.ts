import { describe, expect, it } from "vitest"

import { findSymbols, SymbolGroup } from "./symbol-search"
import { makeIssue } from "@/test/issue"

const issue = (symbol: string, fund: string, coupon: number, series: string | null, maturity = "perpetual") =>
  makeIssue({ symbol, fund, coupon, series, maturity, kind: series ? "preferred" : "note" })

const groups: SymbolGroup[] = [
  { fund: "ADX", name: "Adams Diversified Equity Fund", issues: [] },
  { fund: "BGH", name: "Barings Global Short Duration High Yield", issues: [] },
  { fund: "GAB", name: "Gabelli Equity", issues: [issue("GAB-H", "GAB", 5, "H"), issue("GAB-K", "GAB", 5, "K")] },
  { fund: "GDV", name: "Gabelli Dividend & Income", issues: [issue("GDV-K", "GDV", 4.25, "K")] },
  { fund: "OXLC", name: "Oxford Lane Capital Corp", issues: [
    issue("OXLCO", "OXLC", 6, "2029", "2029-08-31"), issue("OXLCZ", "OXLC", 5, null, "2027-01-31"),
    issue("OXLCI", "OXLC", 8.75, null, "2030-06-30"),
  ] },
  { fund: "TY", name: "Tri-Continental", issues: [issue("TY-", "TY", 5, "X")] },
  { fund: "XFLT", name: "XAI Octagon Floating Rate & Alternative Income Trust", issues: [] },
]
const search = (query: string) => {
  const { symbols, best } = findSymbols(groups, query)
  return [symbols.join(" "), best]
}

describe("symbol search", () => {
  it("lists everything before anything is typed", () => {
    expect(findSymbols(groups, "  ").symbols).toHaveLength(14)
    expect(findSymbols(groups, "").best).toBeNull()
  })

  it.each([
    // The symbol comes first, then funds whose name starts the same way.
    ["gab", "GAB GAB-H GAB-K GDV GDV-K", "GAB"],
    ["gdv", "GDV GDV-K", "GDV"],
    ["oxlcz", "OXLC OXLCZ", "OXLCZ"],
    ["ty", "TY TY-", "TY"],
    ["TY-", "TY TY-", "TY-"],
    ["gabelli", "GAB GAB-H GAB-K GDV GDV-K", "GAB"],
    ["gabelli k", "GAB GAB-K GDV GDV-K", "GAB-K"],
    ["series k", "GAB GAB-K GDV GDV-K", "GAB-K"],
    ["4.25", "GDV GDV-K", "GDV-K"],
    ["5%", "GAB GAB-H GAB-K OXLC OXLCZ TY TY-", "GAB-H"],
    ["5.00%", "GAB GAB-H GAB-K OXLC OXLCZ TY TY-", "GAB-H"],
    ["notes 2030", "OXLC OXLCI", "OXLCI"],
    ["baby bond", "OXLC OXLCZ OXLCI", "OXLCZ"],
    ["term preferred", "OXLC OXLCO", "OXLCO"],
    ["capital corp", "OXLC OXLCO OXLCZ OXLCI", "OXLC"],
    ["flt", "XFLT", "XFLT"],
    ["short-duration", "BGH", "BGH"],
    ["zzz", "", null],
    ["-", "", null],
  ])("finds %s", (query, symbols, best) => expect(search(query)).toEqual([symbols, best]))

  it.each(["GAB-K", "gab k", "GAB.PRK", "GAB PR K", "GABPRK", "GAB-PK", "gab/pk"])(
    "understands the spelling %s", query => {
      const { best, groups: [first] } = findSymbols(groups, query)
      expect([best, first.fund, first.issues.map(item => item.symbol)]).toEqual(["GAB-K", "GAB", ["GAB-K"]])
    },
  )
})
