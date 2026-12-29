"use client"

import { useEffect, useMemo, useState } from "react"

import { fetchNewsIds, fetchPreferreds } from "@/lib/api"
import { currentDay, groupIssues } from "@/lib/preferreds"
import type { SymbolGroup } from "@/lib/symbol-search"
import type { PreferredItem, TickerItem } from "@/lib/types"

const TRACKED_READ_KEYS = 1000

/** Securities to choose from. They load again when the number of saved releases changes. */
export function usePreferreds(tickers: TickerItem[], releaseCount: number) {
  const [items, setItems] = useState<PreferredItem[]>([])
  const [readKeys, setReadKeys] = useState<string[]>([])
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    const controller = new AbortController()
    const { signal } = controller
    fetchPreferreds(signal)
      .then(data => {
        setItems(data.items)
        setError(null)
      })
      .catch((reason: unknown) => {
        if (!signal.aborted) setError(reason instanceof Error ? reason.message : "Failed to load preferreds")
      })
    if (releaseCount) fetchNewsIds({ preferreds: true, limit: TRACKED_READ_KEYS, signal })
      .then(data => setReadKeys(data.read_keys))
      .catch(() => undefined) // The last unread count stays until the next refresh.
    return () => controller.abort()
  }, [releaseCount])

  return useMemo(() => {
    const issues = groupIssues(items, currentDay())
    const groups: SymbolGroup[] = tickers.map(ticker => ({
      fund: ticker.symbol, name: ticker.fund_name ?? "", issues: issues.get(ticker.symbol) ?? [],
    }))
    return {
      error,
      groups,
      issueBySymbol: new Map(items.map(issue => [issue.symbol, issue])),
      preferredReadKeys: readKeys,
    }
  }, [error, items, readKeys, tickers])
}
