import { issueKind, issueName } from "./preferreds"
import type { PreferredItem } from "./types"

export type SymbolGroup = { fund: string; name: string; issues: PreferredItem[] }
type SymbolResults = { groups: SymbolGroup[]; symbols: string[]; best: string | null }

const NO_MATCH = 9
const letters = (text: string) => text.toUpperCase().replace(/[^A-Z0-9]/g, "")
const words = (text: string) => text.toLowerCase().match(/[a-z0-9.%]+/g) ?? []

/** Brokers write GAB-K as GAB.PRK, GAB PR K, GAB-PK and more. */
function spellings(symbol: string): string[] {
  const [root, series] = symbol.split("-")
  return series === undefined ? [root] : [root + series, `${root}PR${series}`, `${root}P${series}`]
}

/** 0 is the exact symbol. Higher numbers are weaker matches. */
function matchRank(symbol: string, description: string[], coupon: number | null, query: string): number {
  const typed = letters(query)
  if (!typed) return NO_MATCH
  const names = spellings(symbol)
  if (query.toUpperCase() === symbol) return 0
  if (names.includes(typed)) return 1
  if (names.some(name => name.startsWith(typed))) return 2
  const matches = words(query).every(part =>
    // "5%" is an exact rate. "5" and "5.2" are the start of one.
    /^[\d.]+%$/.test(part) ? parseFloat(part) === coupon : description.some(word => word.startsWith(part))
  )
  if (matches) return 3
  return typed.length > 1 && names.some(name => name.includes(typed)) ? 4 : NO_MATCH
}

export function findSymbols(groups: SymbolGroup[], search: string): SymbolResults {
  const query = search.trim()
  if (!query) return { groups, symbols: listed(groups), best: null }

  const found: { group: SymbolGroup; rank: number; best: string }[] = []
  for (const group of groups) {
    const fundWords = words(`${group.fund} ${group.name}`)
    const fundRank = matchRank(group.fund, fundWords, null, query)
    const issues = group.issues.map(issue => ({
      issue,
      rank: matchRank(issue.symbol, [
        ...fundWords, ...words(`${issue.symbol} ${issueName(issue)} ${issueKind(issue)}`),
        String(issue.coupon ?? ""), ...(issue.kind === "note" ? ["baby", "bonds"] : []),
      ], issue.coupon, query),
    }))
    const issueRank = Math.min(NO_MATCH, ...issues.map(item => item.rank))
    const rank = Math.min(fundRank, issueRank)
    if (rank === NO_MATCH) continue
    found.push({
      rank,
      best: fundRank <= issueRank ? group.fund : issues.find(item => item.rank === issueRank)!.issue.symbol,
      // A fund brings all its issues. An issue brings only its fund, so the list stays short.
      group: fundRank < NO_MATCH
        ? group
        : { ...group, issues: issues.filter(item => item.rank < NO_MATCH).map(item => item.issue) },
    })
  }
  found.sort((a, b) => a.rank - b.rank)
  const results = found.map(item => item.group)
  return { groups: results, symbols: listed(results), best: found[0]?.best ?? null }
}

const listed = (groups: SymbolGroup[]) => groups.flatMap(group => [group.fund, ...group.issues.map(issue => issue.symbol)])
