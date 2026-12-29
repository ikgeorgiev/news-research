import { describe, expect, it } from "vitest"

import { countIssues, currentDay, formatDay, groupIssues, hasMatured, issueName, issueTerms } from "./preferreds"
import { makeIssue as issue } from "@/test/issue"

const TODAY = "2026-12-29"

describe("preferred names and terms", () => {
  it.each([
    [issue(), "5.00% Series K"],
    [issue({ coupon: 5.375 }), "5.375% Series K"],
    [issue({ series: null }), "5.00% Preferred"],
    [issue({ coupon: null }), "Series K"],
    [issue({ kind: "note", series: null, coupon: 8.75, maturity: "2030-06-30" }), "8.75% Notes 2030"],
    [issue({ series: "2031", coupon: 8.25, maturity: "2031-03-20" }), "8.25% Series 2031"],
  ])("names %#", (item, name) => expect(issueName(item)).toBe(name))

  it.each([
    [issue(), ["Preferred", "$25 par", "Callable since Dec 16, 2024", "Perpetual"]],
    [issue({ call: TODAY }), ["Preferred", "$25 par", "Callable since Dec 29, 2026", "Perpetual"]],
    [issue({ call: "2028-06-30", maturity: "2030-06-30" }),
      ["Term preferred", "$25 par", "Callable from Jun 30, 2028", "Matures Jun 30, 2030"]],
    [issue({ call: "anytime", par: 50 }), ["Preferred", "$50 par", "Callable anytime", "Perpetual"]],
    [issue({ call: "none", par: 10, maturity: "2027-12-01" }),
      ["Term preferred", "$10 par", "Not callable", "Matures Dec 1, 2027"]],
    [issue({ kind: "convertible", maturity: "2027-01-21" }),
      ["Convertible preferred", "$25 par", "Callable since Dec 16, 2024", "Matures Jan 21, 2027"]],
    // Unknown is said, never guessed. A matured issue can no longer be called.
    [issue({ call: null, maturity: null }), ["Preferred", "$25 par", "Call date unknown", "Maturity unknown"]],
    [issue({ maturity: "2026-10-30" }), ["Term preferred", "$25 par", "Matured Oct 30, 2026"]],
  ])("describes %#", (item, terms) => expect(issueTerms(item, TODAY)).toEqual(terms))

  it("keeps the same day in every time zone and matures the day after the date", () => {
    expect(formatDay("2024-12-16")).toBe("Dec 16, 2024")
    expect(hasMatured(issue({ maturity: TODAY }), TODAY)).toBe(false)
    expect(hasMatured(issue({ maturity: "2026-12-28" }), TODAY)).toBe(true)
    const lateEvening = new Date(2026, 11, 29, 23, 30)
    expect(currentDay(lateEvening)).toBe(TODAY)
  })

  it("lists preferreds, then notes, then matured issues", () => {
    const items = [
      issue({ symbol: "XZ", kind: "note", maturity: "2030-01-01" }), issue({ symbol: "XA", maturity: "2026-01-01" }),
      issue({ symbol: "XM" }), issue({ symbol: "XC" }), issue({ symbol: "YA", fund: "Y" }),
    ]
    const funds = groupIssues(items, TODAY)
    expect(funds.get("GAB")!.map(item => item.symbol)).toEqual(["XC", "XM", "XZ", "XA"])
    expect(funds.get("Y")!.map(item => item.symbol)).toEqual(["YA"])
    expect(countIssues(funds.get("GAB")!, TODAY)).toBe("2 preferreds, 1 note, and 1 matured issue")
    expect(countIssues(funds.get("Y")!, TODAY)).toBe("1 preferred")
  })
})
