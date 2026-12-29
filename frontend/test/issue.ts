import type { PreferredItem } from "@/lib/types"

export function makeIssue(changes: Partial<PreferredItem> = {}): PreferredItem {
  return {
    symbol: "GAB-K", fund: "GAB", kind: "preferred", series: "K", coupon: 5, par: 25,
    call: "2024-12-16", maturity: "perpetual", terms_as_of: "2026-09-02", article_count: 1, ...changes,
  }
}
