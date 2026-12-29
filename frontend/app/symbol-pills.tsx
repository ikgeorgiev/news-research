import { couponText, currentDay, issueName, issueTerms } from "@/lib/preferreds"
import type { NewsItem, PreferredItem } from "@/lib/types"

export type IssueIndex = Map<string, PreferredItem>

/** Each fund, followed by the preferreds and notes of that fund. */
export function groupSymbols({ tickers, preferreds = [] }: NewsItem, issues?: IssueIndex): string[][] {
  const fundOf = (symbol: string) => issues?.get(symbol)?.fund ?? ""
  return [
    ...tickers.map(fund => [fund, ...preferreds.filter(symbol => fundOf(symbol) === fund)]),
    preferreds.filter(symbol => !tickers.includes(fundOf(symbol))),
  ].filter(group => group.length > 0)
}

export function SymbolPills({ issues, item, selected, onSelect }: {
  issues?: IssueIndex
  item: NewsItem
  selected?: string
  onSelect?: (symbol: string) => void
}) {
  const groups = groupSymbols(item, issues)
  if (!groups.length) return <div className="ticker-rack"><span className="ticker-pill">GENERAL</span></div>
  return (
    <div className="ticker-rack">
      {groups.map(group => (
        <span key={group[0]} className="ticker-group">
          {group.map(symbol => {
            const issue = issues?.get(symbol)
            return (
              <button type="button" key={symbol} className="ticker-pill" aria-pressed={symbol === selected}
                data-issue={item.preferreds?.includes(symbol) || undefined}
                title={issue
                  ? [`${symbol} ${issueName(issue)}`, ...issueTerms(issue, currentDay())].join("\n")
                  : `Show ${symbol} news`}
                onClick={event => {
                  event.stopPropagation()
                  onSelect?.(symbol)
                }}>
                {symbol}{issue && <span className="ticker-pill-rate">{couponText(issue)}</span>}
              </button>
            )
          })}
        </span>
      ))}
    </div>
  )
}
