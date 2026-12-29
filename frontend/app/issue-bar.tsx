"use client"

import { useEffect, useRef } from "react"

import { countIssues, currentDay, formatDay, hasMatured, issueName, issueTerms } from "@/lib/preferreds"
import type { SymbolGroup } from "@/lib/symbol-search"

/** A fund's preferreds and notes, with the terms of the chosen one. */
export function IssueBar({ allLabel, group, selected, onSelect }: {
  allLabel: string
  group: SymbolGroup
  selected: string
  onSelect: (symbol: string) => void
}) {
  const tabs = useRef<HTMLDivElement>(null)
  const today = currentDay()
  const issue = group.issues.find(item => item.symbol === selected)

  useEffect(() => {
    const row = tabs.current
    const tab = row?.querySelector<HTMLElement>("[aria-pressed=true]")
    if (row && tab) row.scrollLeft = tab.offsetLeft - (row.clientWidth - tab.offsetWidth) / 2
  }, [selected])

  const tab = (symbol: string, name: string, quiet?: string) => (
    <button type="button" key={symbol} className="issue-tab" aria-pressed={symbol === selected}
      data-issue={symbol !== group.fund || undefined} data-quiet={quiet && true} title={quiet}
      onClick={() => onSelect(symbol)}>
      <span className="issue-tab-symbol">{symbol}</span>
      <span className="issue-tab-name">{name}</span>
    </button>
  )
  return (
    <section className="issue-bar" aria-label={`${group.fund} preferreds and notes`}>
      <div className="issue-tabs" ref={tabs}>
        {tab(group.fund, allLabel)}
        {group.issues.map(item => tab(
          item.symbol, issueName(item),
          hasMatured(item, today) ? "Matured" : item.article_count === 0 ? "No releases yet" : undefined,
        ))}
      </div>
      <p className="issue-terms">
        <strong>{group.name || group.fund}</strong>
        {issue
          ? issueTerms(issue, today).map(term => <span key={term}>{term}</span>)
          : <span>{countIssues(group.issues, today)}</span>}
        {issue && <span className="issue-terms-date">Terms as of {formatDay(issue.terms_as_of)}</span>}
      </p>
    </section>
  )
}
