import { createRef } from "react"
import { cleanup, fireEvent, render, screen } from "@testing-library/react"
import { afterEach, expect, it, vi } from "vitest"
import { NewsFeedSection } from "./news-feed-section"
import type { NewsItem } from "@/lib/types"

afterEach(() => { cleanup(); vi.unstubAllGlobals() })

const businessWire = "https://www.businesswire.com/news/home/20261106529638/en/"
it.each([
  { provider: "FinancialContent", wire: "Business Wire", original: businessWire },
  { provider: "MarketMinute", wire: "Business Wire", original: businessWire },
  { provider: "MarketMinute", wire: "GlobeNewswire", original: "https://www.globenewswire.com/news-release/2026/11/04/3395763/0/en/oxford-lane.html" },
  { provider: "FinancialContent", wire: "GlobeNewswire", original: "https://www.globenewswire.com/news-release/2026/11/04/3395763/0/en/oxford-lane.html" },
  { provider: "MarketMinute", wire: "ACCESS Newswire", original: "https://www.accessnewswire.com/newsroom/en/closed-end-funds-and-trusts/section-19a-notice-1562884" },
  { provider: "FinancialContent", wire: "ACCESS Newswire", original: "https://www.accessnewswire.com/newsroom/en/closed-end-funds-and-trusts/section-19a-notice-1562884" },
  { provider: "FinanzNachrichten", wire: "ACCESS Newswire", original: "https://www.finanznachrichten.de/nachrichten-2026-12/70483109-section-19-a-notice-200.htm" },
  { provider: "GlobeNewswire", wire: "GlobeNewswire - Industry News on Investment Services", original: "https://www.globenewswire.com/news-release/2026/12/11/3420244/0/en/herzfeld.html" },
  { provider: "GlobeNewswire", wire: "GlobeNewswire - Industry News on Financials", original: "https://www.globenewswire.com/news-release/2026/12/11/3420244/0/en/herzfeld.html" },
  { provider: "GlobeNewswire", wire: "GlobeNewswire - Management Statements", original: "https://www.globenewswire.com/news-release/2026/12/11/3420244/0/en/herzfeld.html" },
])("opens $wire and shows $provider as the discovery provider", async ({ provider, wire, original }) => {
  const usesMirrorUrl = provider === "FinancialContent" && wire === "Business Wire"
  const url = usesMirrorUrl ? "https://markets.chroniclejournal.com/thepilotnews/article/bizwire-2026-11-6-clearbridge" : original
  const item: NewsItem = { id: 1714, title: "ClearBridge statement", url,
    source: wire, provider, summary: usesMirrorUrl ? "View source version on businesswire.com: " + original : null,
    published_at: "2026-11-06T13:00:00Z", first_seen_at: "2026-11-06T13:00:39Z", alert_sent_at: null, read_key: "r", dedupe_group: "g", tickers: ["EMO"] }
  const open = vi.fn((_item, event) => { event.preventDefault(); event.stopPropagation() })
  const toggle = vi.fn()
  const markRead = vi.fn()
  vi.stubGlobal("fetch", vi.fn().mockResolvedValue({ ok: false }))
  render(<NewsFeedSection items={[item]} expandedIds={new Set()} feedContainerRef={createRef()} loadMore={vi.fn()}
    loadPendingArticles={vi.fn()} loading={false} loadingMore={false} markAsRead={markRead} markAsReadAndOpen={open} nextCursor={null}
    pendingNewItems={[]} readKeys={new Set()} toggleRead={vi.fn()} toggleSummary={toggle} viewMode="full" />)
  const headline = screen.getByRole("link", { name: item.title })
  expect(headline).toHaveAttribute("href", original)
  expect(headline).toHaveAttribute("target", "_blank")
  if (provider === "GlobeNewswire") {
    const category = wire.split(" - ")[1].replace("Industry News on ", "")
    expect(screen.getByTitle(provider)).toHaveTextContent(`GlobeNewswire · ${category}`)
  } else {
    expect(screen.getByTitle(`${wire} · received via ${provider}`)).toHaveTextContent(`${provider} · ${wire}`)
  }
  fireEvent.click(headline)
  expect(await screen.findByRole("dialog")).toBeInTheDocument()
  expect(markRead).toHaveBeenCalledWith(item)
  fireEvent.click(screen.getByRole("button", { name: "Close article" }))
  fireEvent.click(screen.getByRole("button", { name: "Read in app" }))
  expect(await screen.findByRole("dialog")).toBeInTheDocument()
  expect(markRead).toHaveBeenCalledTimes(2)
  expect(open).not.toHaveBeenCalled()
  // The row and its open summary both lead to the publisher.
  const publisher = ["GlobeNewswire", "FinanzNachrichten"].includes(provider) ? provider : wire
  for (const link of screen.getAllByRole("link", { name: `Open ${publisher}: ${item.title}` })) {
    expect(link).toHaveAttribute("href", original)
    fireEvent.click(link)
    expect(open).toHaveBeenLastCalledWith(expect.objectContaining({ url: original, id: 1714 }), expect.anything())
  }
  expect(open).toHaveBeenCalledTimes(2)
  expect(toggle).not.toHaveBeenCalled()
  expect(item.url).toBe(url)
})
