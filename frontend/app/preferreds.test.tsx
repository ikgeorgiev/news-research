import { cleanup, fireEvent, render, renderHook, screen, waitFor, within } from "@testing-library/react"
import { beforeEach, describe, expect, it, vi } from "vitest"

import * as api from "@/lib/api"
import type { NewsItem, TickerItem } from "@/lib/types"
import { makeIssue } from "@/test/issue"

import Page from "./page"
import { matchesNewsFilters } from "./page-helpers"
import { groupSymbols } from "./symbol-pills"
import { usePreferreds } from "./use-preferreds"

vi.mock("@/lib/api", async (importOriginal) => ({
  ...await importOriginal<typeof import("@/lib/api")>(),
  fetchNews: vi.fn(),
  fetchNewsIds: vi.fn(),
  fetchPreferreds: vi.fn(),
  fetchSourceStatus: vi.fn(() => Promise.resolve({ problems: [], sources: [], coverage: [] })),
  fetchTickers: vi.fn(),
}))
const mockedApi = vi.mocked(api)

const issues = [
  makeIssue({ symbol: "GAB-G", series: "G", article_count: 0 }),
  makeIssue(),
  makeIssue({ symbol: "TY-", fund: "TY", series: null, par: 50, call: "anytime" }),
]
const tickers: TickerItem[] = [["ADX", "Adams Diversified"], ["GAB", "Gabelli Equity"], ["TY", "Tri-Continental"]]
  .map(([symbol, fund_name]) => ({ symbol, fund_name, sponsor: null, active: true }))

const makeRelease = (id: number, title: string, funds: string[], preferreds: string[], about = true): NewsItem => ({
  id, title, tickers: funds, preferreds, about_preferreds: about, read_key: `key-${id}`, url: `https://example.com/${id}`,
  source: "Business Wire", provider: "Business Wire", summary: "Details", dedupe_group: `group-${id}`,
  published_at: "2026-12-29T06:00:00Z", first_seen_at: "2026-12-29T06:01:00Z", alert_sent_at: null,
})
const releases = [
  makeRelease(1, "Funds declare preferred distributions", ["ADX", "GAB", "TY"], ["GAB-K", "TY-"]),
  makeRelease(2, "ADX declares a distribution", ["ADX"], [], false),
  makeRelease(3, "TY announces preferred dividends", ["TY"], []),
]

const finder = () => screen.getByRole("combobox", { name: "Filter by symbol" })
const options = () => within(screen.getByRole("listbox", { name: "Symbols" })).getAllByRole("option")
  .map(option => option.querySelector(".symbol-option-code")!.textContent)
const lastNewsRequest = () => mockedApi.fetchNews.mock.lastCall![0]
const newsRow = async (index = 0) =>
  (await screen.findByRole("link", { name: releases[index].title })).closest<HTMLElement>("article")!

async function openPage() {
  render(<Page />)
  const row = await newsRow()
  await within(row).findByRole("button", { name: "GAB-K", description: /5\.00% Series K/ })
}

async function chooseSymbol(text: string) {
  fireEvent.change(finder(), { target: { value: text } })
  fireEvent.keyDown(finder(), { key: "Enter" })
  await waitFor(() => expect(lastNewsRequest()).toMatchObject({ tickers: [(finder() as HTMLInputElement).value] }))
}

describe("fund preferreds", () => {
  beforeEach(() => {
    cleanup()
    localStorage.clear()
    vi.clearAllMocks()
    vi.stubGlobal("EventSource", class { addEventListener = vi.fn(); close = vi.fn() })
    mockedApi.fetchTickers.mockResolvedValue({ items: tickers, total: tickers.length })
    mockedApi.fetchPreferreds.mockResolvedValue({ items: issues })
    mockedApi.fetchNewsIds.mockResolvedValue({ ids: [1, 3], read_keys: ["key-1", "key-3"], next_cursor: null })
    mockedApi.fetchNews.mockImplementation(async filters => {
      const items = releases.filter(item => matchesNewsFilters(item, filters))
      return {
        items, next_cursor: null, meta: { count: items.length, limit: 40, sort: "latest" },
        global_summary: { total: 3, tracked_ids: [1, 2, 3], tracked_read_keys: ["key-1", "key-2", "key-3"], tracked_limit: 100 },
      }
    })
  })

  it("filters by one series and shows its terms, then the whole fund", async () => {
    await openPage()
    expect(screen.queryByRole("region", { name: /preferreds and notes/ })).not.toBeInTheDocument()

    await chooseSymbol("gab.prk")
    expect(finder()).toHaveValue("GAB-K")
    const bar = screen.getByRole("region", { name: "GAB preferreds and notes" })
    expect(within(bar).getByRole("button", { name: /^GAB-K ?5.00% Series K$/ })).toHaveAttribute("aria-pressed", "true")
    expect(within(bar).getAllByRole("paragraph")[0]).toHaveTextContent(
      "Gabelli EquityPreferred$25 parCallable since Dec 16, 2024PerpetualTerms as of Sep 2, 2026",
    )

    fireEvent.click(within(bar).getByRole("button", { name: /^GAB ?All news$/ }))
    await waitFor(() => expect(lastNewsRequest()).toMatchObject({ tickers: ["GAB"] }))
    expect(within(bar).getAllByRole("paragraph")[0]).toHaveTextContent("Gabelli Equity2 preferreds")

    await chooseSymbol("adx")
    expect(screen.queryByRole("region", { name: /preferreds and notes/ })).not.toBeInTheDocument()
  })

  it("shows each series after its fund and filters on click without opening the row", async () => {
    await openPage()
    const groups = Array.from((await newsRow()).querySelectorAll(".ticker-group"), group => group.textContent)
    expect(groups).toEqual(["ADX", "GABGAB-K", "TYTY-"])

    const pill = async () => within(await newsRow()).getByRole("button", { name: /^TY-/ })
    expect((await pill()).title).toBe("TY- 5.00% Preferred\nPreferred\n$50 par\nCallable anytime\nPerpetual")
    fireEvent.click(await pill())
    await waitFor(() => expect(lastNewsRequest()).toMatchObject({ tickers: ["TY-"] }))
    expect((await newsRow()).querySelector(".feed-row-details")).toBeNull()
    expect(await pill()).toHaveAttribute("aria-pressed", "true")

    fireEvent.click(await pill())
    await waitFor(() => expect(lastNewsRequest().tickers).toBeUndefined())
    expect(finder()).toHaveValue("")
  })

  it("has a view with only the news about preferreds", async () => {
    await openPage()
    const view = screen.getByRole("button", { name: "Preferreds" })
    const row = view.closest(".watchlist-item")!
    await waitFor(() => expect(row.querySelector(".unread-badge")).toHaveTextContent(/^2$/))

    fireEvent.click(view)
    await waitFor(() => expect(screen.queryByRole("link", { name: releases[1].title })).not.toBeInTheDocument())
    expect(lastNewsRequest()).toMatchObject({ preferreds: true, tickers: undefined, includeUnmappedFromProvider: undefined })
    expect(await newsRow()).toBeInTheDocument()
    expect((await newsRow(2)).querySelector(".ticker-rack")).toHaveTextContent(/^TY$/)

    fireEvent.click(finder())
    expect(options()).toEqual(["GAB", "GAB-G", "GAB-K", "TY", "TY-"])
    await chooseSymbol("gab")
    expect(lastNewsRequest()).toMatchObject({ preferreds: true, tickers: ["GAB"] })
    expect(screen.getByRole("button", { name: /^GAB ?All preferreds$/ })).toHaveAttribute("aria-pressed", "true")
    fireEvent.click(screen.getByRole("button", { name: "Show all symbols" }))

    fireEvent.contextMenu(view)
    expect(screen.queryByRole("button", { name: "Rename" })).not.toBeInTheDocument()
    expect(screen.queryByRole("button", { name: "Delete" })).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole("button", { name: "Mark All Items as Read" }))
    await waitFor(() => expect(row.querySelector(".unread-badge")).toBeNull())
    expect(mockedApi.fetchNewsIds).toHaveBeenLastCalledWith(expect.objectContaining({ preferreds: true, tickers: undefined }))
  })

  it("says when no release names a preferred yet and leads back to its fund", async () => {
    await openPage()
    await chooseSymbol("gab-g")
    expect(await screen.findByText("No release names GAB-G yet")).toBeInTheDocument()
    fireEvent.click(screen.getByRole("button", { name: "Show all GAB news" }))
    expect(await newsRow()).toBeInTheDocument()
    expect(lastNewsRequest()).toMatchObject({ tickers: ["GAB"] })
  })

  it("saves a watchlist of funds and preferreds", async () => {
    await openPage()
    fireEvent.click(screen.getByTitle("New Watchlist"))
    fireEvent.change(screen.getByPlaceholderText("Watchlist Name"), { target: { value: "Income" } })
    const picker = screen.getByRole("combobox", { name: "Watchlist symbols" })
    for (const text of ["gab k", "adams"]) {
      fireEvent.change(picker, { target: { value: text } })
      fireEvent.keyDown(picker, { key: "Enter" })
    }
    fireEvent.click(screen.getByRole("button", { name: "Save" }))
    await waitFor(() => expect(lastNewsRequest()).toMatchObject({ tickers: ["GAB-K", "ADX"] }))
    expect(JSON.parse(localStorage.getItem("customWatchlists")!)).toMatchObject([{ name: "Income", tickers: ["GAB-K", "ADX"] }])
  })

  it("names the series in the reader", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue({ ok: false }))
    await openPage()
    fireEvent.click(within(await newsRow()).getByRole("button", { name: /^Read in app:/ }))
    const symbols = Array.from(screen.getByRole("dialog").querySelectorAll(".reader-tickers > span"), item => item.textContent)
    expect(symbols).toEqual(["ADX", "GAB", "GAB-K", "TY", "TY-"])
  })

  it("keeps funds and symbols usable when the preferred list cannot load", async () => {
    mockedApi.fetchPreferreds.mockRejectedValue(new Error("Preferred request failed: 500"))
    render(<Page />)
    expect(await screen.findByText("Preferred list unavailable")).toHaveAttribute("title", "Preferred request failed: 500")
    const groups = Array.from((await newsRow()).querySelectorAll(".ticker-group"), group => group.textContent)
    expect(groups).toEqual(["ADX", "GAB", "TY", "GAB-KTY-"])
    await chooseSymbol("gab")
    expect(finder()).toHaveValue("GAB")
  })
})

it("loads the list again when releases arrive and keeps the last one if that fails", async () => {
  vi.clearAllMocks()
  mockedApi.fetchPreferreds.mockResolvedValueOnce({ items: issues }).mockRejectedValueOnce(new Error("offline"))
  mockedApi.fetchNewsIds.mockResolvedValue({ ids: [], read_keys: [], next_cursor: null })
  const { result, rerender } = renderHook(({ count }) => usePreferreds(tickers, count), { initialProps: { count: 5 } })
  await waitFor(() => expect(result.current.issueBySymbol.size).toBe(3))
  rerender({ count: 5 })
  expect(mockedApi.fetchPreferreds).toHaveBeenCalledTimes(1)
  rerender({ count: 6 })
  await waitFor(() => expect(result.current.error).toBe("offline"))
  expect(result.current.issueBySymbol.size).toBe(3)
})

it("matches saved news to preferreds the way the server does", () => {
  const [named, other, general] = releases
  expect(matchesNewsFilters(named, { tickers: ["GAB-K"] })).toBe(true)
  expect(matchesNewsFilters(other, { tickers: ["GAB-K"] })).toBe(false)
  expect(matchesNewsFilters(other, { tickers: ["GAB-K", "ADX"] })).toBe(true)
  expect(matchesNewsFilters(named, { preferreds: true })).toBe(true)
  expect(matchesNewsFilters(other, { preferreds: true })).toBe(false)
  expect(matchesNewsFilters(named, { q: "gab-k" })).toBe(true)
  expect(matchesNewsFilters(general, { preferreds: true })).toBe(true)
  expect(matchesNewsFilters(general, { tickers: ["TY-"] })).toBe(false)
})

it("shows a preferred even when its fund is not on the release or not in the list", () => {
  const index = new Map(issues.map(issue => [issue.symbol, issue]))
  const item = makeRelease(3, "Notes", ["ADX"], ["GAB-K", "NEW-A"])
  expect(groupSymbols(item, index)).toEqual([["ADX"], ["GAB-K", "NEW-A"]])
  expect(groupSymbols({ ...item, preferreds: undefined }, index)).toEqual([["ADX"]])
})
