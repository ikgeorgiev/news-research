import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react"
import { beforeEach, describe, expect, it, vi } from "vitest"

import Page from "./page"
import * as pushSubscriptionHook from "@/hooks/usePushSubscription"
import * as api from "@/lib/api"
import * as localStorageApi from "@/lib/local-storage"
import { SymbolPills } from "./symbol-pills"

vi.mock("@/lib/api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/lib/api")>()
  return {
    ...actual,
    fetchNews: vi.fn(),
    fetchNewsIds: vi.fn(),
    fetchPreferreds: vi.fn(() => Promise.resolve({ items: [] })),
    fetchSourceStatus: vi.fn(() => Promise.resolve({ problems: [], sources: [], coverage: [] })),
    fetchTickers: vi.fn(),
  }
})

vi.mock("@/hooks/usePushSubscription", () => ({
  usePushSubscription: vi.fn(() => ({
    activePushScopeCount: 0,
    activePushScopeNames: [],
    isPushScopeEnabled: vi.fn(() => false),
    pushError: null,
    pushScopeSelectionError: null,
    pushScopeSyncError: null,
    pushSubscribed: false,
    togglePushScope: vi.fn(),
    togglePushSubscription: vi.fn(),
  })),
}))

vi.mock("@/lib/local-storage", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/lib/local-storage")>()
  return {
    ...actual,
    persistJson: vi.fn(),
    persistValue: vi.fn(),
  }
})

vi.mock("./symbol-pills", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./symbol-pills")>()
  return { ...actual, SymbolPills: vi.fn(actual.SymbolPills) }
})

const mockedApi = vi.mocked(api)
const mockedLocalStorage = vi.mocked(localStorageApi)
const mockedPushSubscriptionHook = vi.mocked(pushSubscriptionHook)

function makeNewsItem({
  id,
  provider,
  readKey,
  source,
  tickers,
  title,
  summary = null,
}: {
  id: number
  provider: string
  readKey: string
  source: string
  tickers: string[]
  title: string
  summary?: string | null
}) {
  return {
    id,
    read_key: readKey,
    title,
    url: `https://example.com/${id}`,
    source,
    provider,
    summary,
    published_at: "2026-04-21T06:00:00Z",
    first_seen_at: "2026-04-21T06:01:00Z",
    alert_sent_at: null,
    tickers,
    dedupe_group: `group-${id}`,
  }
}

function matchNewsIdsForReadQuery(params: {
  tickers?: string[]
  provider?: string
  includeUnmappedFromProvider?: string
  q?: string
}) {
  const items = [
    makeNewsItem({
      id: 301,
      readKey: "key-gof",
      title: "GOF merger update",
      source: "Example",
      provider: "Yahoo Finance",
      tickers: ["GOF"],
    }),
    makeNewsItem({
      id: 302,
      readKey: "key-utf",
      title: "UTF routine update",
      source: "Example",
      provider: "Business Wire",
      tickers: ["UTF"],
    }),
    makeNewsItem({
      id: 303,
      readKey: "key-bme",
      title: "BME distribution notice",
      source: "Example",
      provider: "PR Newswire",
      tickers: ["BME"],
    }),
  ]

  return items.filter((item) => {
    if (params.tickers && params.tickers.length > 0 && !item.tickers.some((ticker) => params.tickers?.includes(ticker))) {
      return false
    }

    if (params.provider && item.provider !== params.provider) {
      return false
    }

    if (
      params.includeUnmappedFromProvider &&
      item.tickers.length === 0 &&
      item.provider !== params.includeUnmappedFromProvider
    ) {
      return false
    }

    if (params.q) {
      const haystack = [item.title, ...item.tickers]
        .join(" ")
        .toLowerCase()
      if (!haystack.includes(params.q.toLowerCase())) {
        return false
      }
    }

    return true
  })
}

async function chooseSymbol(symbol: string) {
  const finder = screen.getByRole("combobox", { name: "Filter by symbol" })
  fireEvent.change(finder, { target: { value: symbol } })
  await screen.findByRole("option", { name: symbol })
  fireEvent.keyDown(finder, { key: "Enter" })
}

type ReadQueryMockParams = Parameters<typeof matchNewsIdsForReadQuery>[0]

describe("Page refresh requests", () => {
  beforeEach(() => {
    cleanup()
    localStorage.clear()
    vi.clearAllMocks()

    mockedPushSubscriptionHook.usePushSubscription.mockReturnValue({
      activePushScopeCount: 0,
      activePushScopeNames: [],
      isPushScopeEnabled: vi.fn(() => false),
      pushError: null,
      pushScopeSelectionError: null,
      pushScopeSyncError: null,
      pushSubscribed: false,
      togglePushScope: vi.fn(),
      togglePushSubscription: vi.fn(),
    })

    mockedApi.fetchTickers.mockResolvedValue({
      items: [
        { symbol: "UTF", fund_name: null, sponsor: null, active: true },
        { symbol: "BME", fund_name: null, sponsor: null, active: true },
        { symbol: "GOF", fund_name: null, sponsor: null, active: true },
      ],
      total: 3,
    })
    mockedApi.fetchNews.mockResolvedValue({
      items: [],
      next_cursor: null,
      meta: {
        count: 0,
        limit: 40,
        sort: "latest",
      },
      global_summary: {
        total: 2,
        tracked_ids: [101, 102],
        tracked_read_keys: ["key-101", "key-102"],
        tracked_limit: 100,
      },
    })
    mockedApi.fetchNewsIds.mockResolvedValue({
      ids: [],
      read_keys: [],
      next_cursor: null,
    })

    class MockEventSource {
      addEventListener = vi.fn()
      close = vi.fn()
    }

    vi.stubGlobal("EventSource", MockEventSource)
  })

  it("switches order without reusing a cursor and identifies late stories", async () => {
    const item = {
      ...makeNewsItem({ id: 2116, provider: "Business Wire", source: "Business Wire", tickers: ["KF"],
        readKey: "kf", title: "Fund distribution", summary: "Saved summary." }),
      first_seen_at: "2026-04-28T12:00:00Z", reader_status: "held" as const,
    }
    mockedApi.fetchNews.mockResolvedValue({
      items: [item], next_cursor: "old", meta: { count: 1, limit: 40, sort: "latest" },
    })
    localStorage.setItem("newsSort", "invalid")
    render(<Page />)
    const trigger = screen.getByRole("combobox", { name: "Sort news" })
    expect(trigger).toHaveValue("published")
    expect(await screen.findByRole("link", { name: "Fund distribution" })).toBeInTheDocument()
    fireEvent.change(trigger, { target: { value: "received" } })
    await waitFor(() => expect(mockedApi.fetchNews).toHaveBeenLastCalledWith(
      expect.objectContaining({ sort: "received" })
    ))
    expect(mockedApi.fetchNews.mock.calls.at(-1)?.[0].cursor).toBeUndefined()
    expect(await screen.findByText(/Published Apr/)).toHaveAttribute("dateTime", item.published_at)
    expect(screen.getByText(/^Received .*2026/)).toHaveAttribute("dateTime", item.first_seen_at)
    expect(mockedLocalStorage.persistValue).toHaveBeenCalledWith("newsSort", "received")
  })

  it("uses only the main news request for initial load and manual refresh", async () => {
    render(<Page />)

    await waitFor(() => expect(mockedApi.fetchNews).toHaveBeenCalledTimes(1))
    expect(mockedApi.fetchNews).toHaveBeenCalledWith(
      expect.objectContaining({
        includeGlobalSummary: true,
        limit: 40,
      })
    )
    await waitFor(() => expect(screen.getByTitle("Refresh Data")).toBeInTheDocument())
    fireEvent.click(screen.getByTitle("Refresh Data"))

    await waitFor(() => expect(mockedApi.fetchNews).toHaveBeenCalledTimes(2))
  })

  it("shows a push scope synchronization failure while push remains enabled", async () => {
    mockedPushSubscriptionHook.usePushSubscription.mockReturnValue({
      activePushScopeCount: 1,
      activePushScopeNames: ["All News"],
      isPushScopeEnabled: vi.fn(() => true),
      pushError: null,
      pushScopeSelectionError: null,
      pushScopeSyncError: "Failed to sync push notification scopes: server rejected the update",
      pushSubscribed: true,
      togglePushScope: vi.fn(),
      togglePushSubscription: vi.fn(),
    })

    render(<Page />)

    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Failed to sync push notification scopes: server rejected the update"
    )
    expect(screen.getByRole("button", { name: "Push On" })).toBeInTheDocument()
  })

  it("clears the prior feed and cursor when a new query fails", async () => {
    mockedApi.fetchNews
      .mockResolvedValueOnce({
        items: [
          makeNewsItem({
            id: 151,
            readKey: "old-query-key",
            title: "Old query article",
            source: "Example",
            provider: "Business Wire",
            tickers: ["GOF"],
          }),
        ],
        next_cursor: "old-query-cursor",
        meta: {
          count: 1,
          limit: 40,
          sort: "latest",
        },
        global_summary: {
          total: 1,
          tracked_ids: [151],
          tracked_read_keys: ["old-query-key"],
          tracked_limit: 100,
        },
      })
      .mockRejectedValueOnce(new Error("new query failed"))

    render(<Page />)

    expect(await screen.findByRole("link", { name: "Old query article" })).toBeInTheDocument()

    fireEvent.change(screen.getAllByRole("combobox")[1], {
      target: { value: "Yahoo Finance" },
    })

    expect(await screen.findByText("Error: new query failed")).toBeInTheDocument()
    expect(screen.queryByRole("link", { name: "Old query article" })).not.toBeInTheDocument()

    expect(screen.queryByRole("button", { name: /Load More|End of results/ })).not.toBeInTheDocument()
    expect(mockedApi.fetchNews).toHaveBeenCalledTimes(2)
  })

  it("does not mark a row read when only expanding its summary", async () => {
    mockedApi.fetchNews.mockResolvedValue({
      items: [
        {
          id: 201,
          read_key: "fresh-article-key",
          title: "Fresh article",
          url: "https://example.com/fresh",
          source: "Example",
          provider: "Business Wire",
          summary: "Inline summary.",
          published_at: "2026-04-21T06:00:00Z",
          first_seen_at: "2026-04-21T06:01:00Z",
          alert_sent_at: null,
          tickers: [],
          dedupe_group: "fresh-group",
        },
      ],
      next_cursor: null,
      meta: {
        count: 1,
        limit: 40,
        sort: "latest",
      },
      global_summary: {
        total: 1,
        tracked_ids: [201],
        tracked_read_keys: ["fresh-article-key"],
        tracked_limit: 100,
      },
    })

    render(<Page />)

    const link = await screen.findByRole("link", { name: "Fresh article" })
    const row = link.closest(".feed-row")
    const article = link.closest("article")

    expect(row).not.toBeNull()
    expect(article).not.toBeNull()
    expect(article).toHaveClass("unread")

    fireEvent.click(row as HTMLElement)

    expect(await screen.findByText("Inline summary.")).toBeInTheDocument()
    expect(article).toHaveClass("unread")

    fireEvent.click(link)

    await waitFor(() => expect(article).toHaveClass("read"))
  })

  it("keeps an article read when its full text brings another link", async () => {
    const answer = (keys: string[]) => mockedApi.fetchNews.mockResolvedValue({
      items: keys.map((readKey, id) => makeNewsItem({ id: id + 1, readKey, title: `Notice ${id + 1}`, provider: "FinanzNachrichten",
        source: "ACCESS Newswire", tickers: [] })),
      next_cursor: null, meta: { count: 2, limit: 40, sort: "latest" },
      global_summary: { total: 2, tracked_ids: [1, 2], tracked_read_keys: keys, tracked_limit: 100 },
    })
    const row = async (title: string) => (await screen.findByRole("link", { name: title })).closest("article")
    answer(["headline-1", "headline-2"])
    render(<Page />)
    expect(await row("Notice 1")).toHaveClass("unread")
    fireEvent.click(screen.getAllByTitle("Mark as read")[0])
    expect(await row("Notice 1")).toHaveClass("read")
    answer(["release-1", "release-2"])
    fireEvent.click(screen.getByTitle("Refresh Data"))
    await waitFor(() => expect(mockedLocalStorage.persistJson).toHaveBeenLastCalledWith("readNewsKeys", ["release-1"]))
    expect(await row("Notice 1")).toHaveClass("read")
    expect(await row("Notice 2")).toHaveClass("unread")
    expect(screen.getByText(/1 Unread \/ 2 Total/)).toBeInTheDocument()
  })

  it("redraws only the row of the article that is opened, marked or closed", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue({ ok: false, status: 404 }))
    mockedApi.fetchNews.mockResolvedValue({
      items: matchNewsIdsForReadQuery({}), next_cursor: null, meta: { count: 3, limit: 40, sort: "latest" },
    })
    render(<Page />)
    const [first, second] = [await screen.findByRole("link", { name: "GOF merger update" }), screen.getByRole("link", { name: "UTF routine update" })]
    const drawn = async (change: () => void) => {
      vi.mocked(SymbolPills).mockClear()
      change()
      await waitFor(() => expect(screen.queryByRole("status")).not.toBeInTheDocument())
      return new Set(vi.mocked(SymbolPills).mock.calls.map(([{ item }]) => item.id))
    }
    expect(await drawn(() => fireEvent.click(first))).toEqual(new Set([301]))
    expect(await drawn(() => fireEvent.click(second))).toEqual(new Set([301, 302]))
    expect(await drawn(() => fireEvent.click(screen.getByRole("button", { name: "Close article" })))).toEqual(new Set([302]))
    expect(await drawn(() => fireEvent.click(screen.getAllByTitle("Mark as read")[0]))).toEqual(new Set([303]))
  })

  it("closes the menu of a watchlist with Escape and leaves the article open", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue({ ok: false, status: 404 }))
    mockedApi.fetchNews.mockResolvedValue({
      items: matchNewsIdsForReadQuery({}), next_cursor: null, meta: { count: 3, limit: 40, sort: "latest" },
    })
    render(<Page />)
    fireEvent.click(await screen.findByRole("link", { name: "GOF merger update" }))
    const reader = screen.getByRole("dialog")
    fireEvent.contextMenu(screen.getByText("All News"))
    expect(screen.getByText("Mark All Items as Read")).toBeInTheDocument()
    fireEvent.keyDown(reader, { key: "Escape" })
    expect(screen.queryByText("Mark All Items as Read")).not.toBeInTheDocument()
    expect(reader).toBeInTheDocument()
    fireEvent.keyDown(reader, { key: "Escape" })
    expect(reader).not.toBeInTheDocument()
  })

  it("hydrates legacy provider/query watchlists without dropping their filters", async () => {
    localStorage.setItem(
      "customWatchlists",
      JSON.stringify([
        {
          id: "legacy-provider-watchlist",
          name: "Legacy Provider",
          provider: "Business Wire",
          q: "rights offering",
          tickers: [],
        },
      ])
    )

    render(<Page />)

    await waitFor(() => expect(screen.getByText("Legacy Provider")).toBeInTheDocument())
    fireEvent.click(screen.getByText("Legacy Provider"))

    await waitFor(() =>
      expect(mockedApi.fetchNews).toHaveBeenLastCalledWith(
        expect.objectContaining({
          provider: "Business Wire",
          q: "rights offering",
          includeUnmappedFromProvider: "Business Wire",
          includeGlobalSummary: true,
          limit: 40,
        })
      )
    )
  })

  it("keeps seeded read preferences from being overwritten on mount", async () => {
    localStorage.setItem("readNewsKeys", JSON.stringify(["seed-read-key"]))
    localStorage.setItem("newsViewMode", "full")
    localStorage.setItem(
      "customWatchlists",
      JSON.stringify([
        {
          id: "seed-watchlist",
          name: "Seed Watchlist",
          provider: "Business Wire",
          q: "rights offering",
          tickers: [],
        },
      ])
    )

    render(<Page />)

    await waitFor(() => expect(screen.getByTitle("Refresh Data")).toBeInTheDocument())

    expect(mockedLocalStorage.persistJson).not.toHaveBeenCalledWith("readNewsKeys", [])
    expect(mockedLocalStorage.persistValue).not.toHaveBeenCalledWith("newsViewMode", "list")
  })

  it("keeps a corrupt readNewsKeys entry from blocking a valid newsViewMode", async () => {
    const consoleErrorSpy = vi.spyOn(console, "error").mockImplementation(() => {})
    localStorage.setItem("readNewsKeys", "{")
    localStorage.setItem("newsViewMode", "full")

    try {
      render(<Page />)

      await waitFor(() => expect(screen.getByTitle("Refresh Data")).toBeInTheDocument())

      expect(consoleErrorSpy).toHaveBeenCalledWith(
        "Failed to parse readNewsKeys from local storage",
        expect.any(SyntaxError),
      )
      expect(mockedLocalStorage.persistValue).toHaveBeenCalledWith("newsViewMode", "full")
      expect(mockedLocalStorage.persistValue).not.toHaveBeenCalledWith("newsViewMode", "list")
    } finally {
      consoleErrorSpy.mockRestore()
    }
  })

  it("lets the main provider control clear a saved watchlist provider", async () => {
    localStorage.setItem(
      "customWatchlists",
      JSON.stringify([
        {
          id: "legacy-provider-watchlist",
          name: "Legacy Provider",
          provider: "Business Wire",
          q: "rights offering",
          tickers: [],
        },
      ])
    )

    render(<Page />)

    await waitFor(() => expect(screen.getByText("Legacy Provider")).toBeInTheDocument())
    fireEvent.click(screen.getByText("Legacy Provider"))

    await waitFor(() =>
      expect(mockedApi.fetchNews).toHaveBeenLastCalledWith(
        expect.objectContaining({
          provider: "Business Wire",
          q: "rights offering",
          includeUnmappedFromProvider: "Business Wire",
          includeGlobalSummary: true,
          limit: 40,
        })
      )
    )

    fireEvent.change(screen.getByDisplayValue("Business Wire"), {
      target: { value: "" },
    })

    await waitFor(() =>
      expect(mockedApi.fetchNews).toHaveBeenLastCalledWith(
        expect.objectContaining({
          q: "rights offering",
          includeUnmappedFromProvider: "Business Wire",
          includeGlobalSummary: true,
          limit: 40,
        })
      )
    )
    expect(mockedApi.fetchNews.mock.lastCall?.[0].provider).toBeUndefined()
  })

  it("keeps seeded custom watchlists from being overwritten on mount", async () => {
    localStorage.setItem("readNewsKeys", JSON.stringify(["seed-read-key"]))
    localStorage.setItem("newsViewMode", "full")
    localStorage.setItem(
      "customWatchlists",
      JSON.stringify([
        {
          id: "seed-watchlist",
          name: "Seed Watchlist",
          provider: "Business Wire",
          q: "rights offering",
          tickers: [],
        },
      ])
    )

    render(<Page />)

    await waitFor(() => expect(screen.getByText("Seed Watchlist")).toBeInTheDocument())

    expect(mockedLocalStorage.persistJson).not.toHaveBeenCalledWith("customWatchlists", [])
  })

  it("keeps a corrupt customWatchlists entry from crashing the page", async () => {
    const consoleErrorSpy = vi.spyOn(console, "error").mockImplementation(() => {})
    localStorage.setItem("customWatchlists", "{")

    try {
      render(<Page />)

      await waitFor(() => expect(screen.getByTitle("Refresh Data")).toBeInTheDocument())
      expect(consoleErrorSpy).toHaveBeenCalledWith("Failed to parse stored watchlists", expect.any(SyntaxError))
      expect(mockedLocalStorage.persistJson).toHaveBeenCalledWith("customWatchlists", [])
    } finally {
      consoleErrorSpy.mockRestore()
    }
  })

  it("lets the main search control clear a saved watchlist query", async () => {
    localStorage.setItem(
      "customWatchlists",
      JSON.stringify([
        {
          id: "legacy-provider-watchlist",
          name: "Legacy Provider",
          provider: "Business Wire",
          q: "rights offering",
          tickers: [],
        },
      ])
    )

    render(<Page />)

    await waitFor(() => expect(screen.getByText("Legacy Provider")).toBeInTheDocument())
    fireEvent.click(screen.getByText("Legacy Provider"))

    await waitFor(() =>
      expect(mockedApi.fetchNews).toHaveBeenLastCalledWith(
        expect.objectContaining({
          provider: "Business Wire",
          q: "rights offering",
          includeUnmappedFromProvider: "Business Wire",
          includeGlobalSummary: true,
          limit: 40,
        })
      )
    )

    fireEvent.change(screen.getByDisplayValue("rights offering"), {
      target: { value: "" },
    })
    fireEvent.click(screen.getByRole("button", { name: "Search" }))

    await waitFor(() =>
      expect(mockedApi.fetchNews).toHaveBeenLastCalledWith(
        expect.objectContaining({
          provider: "Business Wire",
          includeUnmappedFromProvider: "Business Wire",
          includeGlobalSummary: true,
          limit: 40,
        })
      )
    )
    expect(mockedApi.fetchNews.mock.lastCall?.[0].q).toBeUndefined()
  })

  it("lets an explicit ticker narrow a watchlist instead of broadening it", async () => {
    localStorage.setItem(
      "customWatchlists",
      JSON.stringify([
        {
          id: "ticker-watchlist",
          name: "Ticker Watchlist",
          provider: "Business Wire",
          q: "rights offering",
          tickers: ["UTF", "BME"],
        },
      ])
    )

    render(<Page />)

    await waitFor(() => expect(screen.getByText("Ticker Watchlist")).toBeInTheDocument())
    fireEvent.click(screen.getByText("Ticker Watchlist"))

    await waitFor(() =>
      expect(mockedApi.fetchNews).toHaveBeenLastCalledWith(
        expect.objectContaining({
          tickers: ["UTF", "BME"],
          provider: "Business Wire",
          q: "rights offering",
          includeUnmappedFromProvider: undefined,
          includeGlobalSummary: true,
          limit: 40,
        })
      )
    )

    await chooseSymbol("GOF")

    await waitFor(() =>
      expect(mockedApi.fetchNews).toHaveBeenLastCalledWith(
        expect.objectContaining({
          tickers: ["GOF"],
          provider: "Business Wire",
          q: "rights offering",
          includeUnmappedFromProvider: undefined,
          includeGlobalSummary: true,
          limit: 40,
        })
      )
    )
  })

  it("marks only the active watchlist ticker when the view is narrowed by ticker", async () => {
    localStorage.setItem(
      "customWatchlists",
      JSON.stringify([
        {
          id: "ticker-watchlist",
          name: "Ticker Watchlist",
          tickers: ["UTF", "BME"],
        },
      ])
    )

    mockedApi.fetchNews.mockResolvedValue({
      items: [
        makeNewsItem({
          id: 301,
          readKey: "key-gof",
          title: "GOF merger update",
          source: "Example",
          provider: "Yahoo Finance",
          tickers: ["GOF"],
        }),
        makeNewsItem({
          id: 302,
          readKey: "key-utf",
          title: "UTF routine update",
          source: "Example",
          provider: "Business Wire",
          tickers: ["UTF"],
        }),
        makeNewsItem({
          id: 303,
          readKey: "key-bme",
          title: "BME distribution notice",
          source: "Example",
          provider: "PR Newswire",
          tickers: ["BME"],
        }),
      ],
      next_cursor: null,
      meta: {
        count: 3,
        limit: 40,
        sort: "latest",
      },
      global_summary: {
        total: 3,
        tracked_ids: [301, 302, 303],
        tracked_read_keys: ["key-gof", "key-utf", "key-bme"],
        tracked_limit: 100,
      },
    })
    mockedApi.fetchNewsIds.mockImplementation(async (params: ReadQueryMockParams) => ({
      ids: matchNewsIdsForReadQuery(params).map((item) => item.id),
      read_keys: matchNewsIdsForReadQuery(params).map((item) => item.read_key),
      next_cursor: null,
    }))

    render(<Page />)

    await waitFor(() => expect(screen.getByText("Ticker Watchlist")).toBeInTheDocument())
    fireEvent.click(screen.getByText("Ticker Watchlist"))

    await waitFor(() =>
      expect(mockedApi.fetchNews).toHaveBeenLastCalledWith(
        expect.objectContaining({
          tickers: ["UTF", "BME"],
          provider: undefined,
          q: undefined,
          includeUnmappedFromProvider: undefined,
          includeGlobalSummary: true,
          limit: 40,
        })
      )
    )

    await chooseSymbol("GOF")

    await waitFor(() =>
      expect(mockedApi.fetchNews).toHaveBeenLastCalledWith(
        expect.objectContaining({
          tickers: ["GOF"],
          provider: undefined,
          q: undefined,
          includeUnmappedFromProvider: undefined,
          includeGlobalSummary: true,
          limit: 40,
        })
      )
    )

    fireEvent.contextMenu(screen.getByRole("button", { name: "Ticker Watchlist" }))
    await waitFor(() => expect(screen.getByText("Mark All Items as Read")).toBeInTheDocument())
    fireEvent.click(screen.getByText("Mark All Items as Read"))

    await waitFor(() =>
      expect(mockedApi.fetchNewsIds).toHaveBeenLastCalledWith(
        expect.objectContaining({
          tickers: ["GOF"],
          limit: 1000,
        })
      )
    )

    expect(screen.getByRole("link", { name: "GOF merger update" }).closest("article")).toHaveClass("read")
    expect(screen.getByRole("link", { name: "UTF routine update" }).closest("article")).toHaveClass("unread")
    expect(screen.getByRole("link", { name: "BME distribution notice" }).closest("article")).toHaveClass("unread")
  })

  it("respects active all-news ticker, provider, and search filters when marking all read", async () => {
    mockedApi.fetchNews.mockResolvedValue({
      items: [
        makeNewsItem({
          id: 401,
          readKey: "key-gof",
          title: "GOF merger update",
          source: "Example",
          provider: "Yahoo Finance",
          tickers: ["GOF"],
        }),
        makeNewsItem({
          id: 402,
          readKey: "key-utf",
          title: "UTF routine update",
          source: "Example",
          provider: "Business Wire",
          tickers: ["UTF"],
        }),
        makeNewsItem({
          id: 403,
          readKey: "key-bme",
          title: "BME merger update",
          source: "Example",
          provider: "Yahoo Finance",
          tickers: ["BME"],
        }),
      ],
      next_cursor: null,
      meta: {
        count: 3,
        limit: 40,
        sort: "latest",
      },
      global_summary: {
        total: 3,
        tracked_ids: [401, 402, 403],
        tracked_read_keys: ["key-gof", "key-utf", "key-bme"],
        tracked_limit: 100,
      },
    })
    mockedApi.fetchNewsIds.mockImplementation(async (params: ReadQueryMockParams) => ({
      ids: matchNewsIdsForReadQuery(params).map((item) => item.id),
      read_keys: matchNewsIdsForReadQuery(params).map((item) => item.read_key),
      next_cursor: null,
    }))

    render(<Page />)

    await waitFor(() => expect(screen.getByText("All News")).toBeInTheDocument())
    await chooseSymbol("GOF")
    fireEvent.change(screen.getAllByRole("combobox")[1], {
      target: { value: "Yahoo Finance" },
    })
    fireEvent.change(screen.getByPlaceholderText("Search news..."), {
      target: { value: "merger" },
    })
    fireEvent.click(screen.getByRole("button", { name: "Search" }))

    await waitFor(() =>
      expect(mockedApi.fetchNews).toHaveBeenLastCalledWith(
        expect.objectContaining({
          tickers: ["GOF"],
          provider: "Yahoo Finance",
          q: "merger",
          includeUnmappedFromProvider: undefined,
          includeGlobalSummary: true,
          limit: 40,
        })
      )
    )

    fireEvent.contextMenu(screen.getByText("All News"))
    await waitFor(() => expect(screen.getByText("Mark All Items as Read")).toBeInTheDocument())
    fireEvent.click(screen.getByText("Mark All Items as Read"))

    await waitFor(() =>
      expect(mockedApi.fetchNewsIds).toHaveBeenLastCalledWith(
        expect.objectContaining({
          tickers: ["GOF"],
          provider: "Yahoo Finance",
          q: "merger",
          limit: 1000,
        })
      )
    )

    expect(screen.getByRole("link", { name: "GOF merger update" }).closest("article")).toHaveClass("read")
    expect(screen.getByRole("link", { name: "UTF routine update" }).closest("article")).toHaveClass("unread")
    expect(screen.getByRole("link", { name: "BME merger update" }).closest("article")).toHaveClass("unread")
  })

  it("keeps the Business Wire unmapped include when marking provider/query-only all-news views", async () => {
    mockedApi.fetchNews.mockResolvedValue({
      items: [
        makeNewsItem({
          id: 451,
          readKey: "key-bw",
          title: "Business Wire rights offering",
          source: "Example",
          provider: "Business Wire",
          tickers: [],
        }),
        makeNewsItem({
          id: 452,
          readKey: "key-gof",
          title: "GOF rights offering",
          source: "Example",
          provider: "Business Wire",
          tickers: ["GOF"],
        }),
      ],
      next_cursor: null,
      meta: {
        count: 2,
        limit: 40,
        sort: "latest",
      },
      global_summary: {
        total: 2,
        tracked_ids: [451, 452],
        tracked_read_keys: ["key-bw", "key-gof"],
        tracked_limit: 100,
      },
    })
    mockedApi.fetchNewsIds.mockImplementation(async (params: ReadQueryMockParams) => ({
      ids: matchNewsIdsForReadQuery(params).map((item) => item.id),
      read_keys: matchNewsIdsForReadQuery(params).map((item) => item.read_key),
      next_cursor: null,
    }))

    render(<Page />)

    await waitFor(() => expect(screen.getByText("All News")).toBeInTheDocument())
    fireEvent.change(screen.getAllByRole("combobox")[1], {
      target: { value: "Business Wire" },
    })
    fireEvent.change(screen.getByPlaceholderText("Search news..."), {
      target: { value: "rights" },
    })
    fireEvent.click(screen.getByRole("button", { name: "Search" }))

    await waitFor(() =>
      expect(mockedApi.fetchNews).toHaveBeenLastCalledWith(
        expect.objectContaining({
          provider: "Business Wire",
          q: "rights",
          includeUnmappedFromProvider: "Business Wire",
          includeGlobalSummary: true,
          limit: 40,
        })
      )
    )

    fireEvent.contextMenu(screen.getByText("All News"))
    await waitFor(() => expect(screen.getByText("Mark All Items as Read")).toBeInTheDocument())
    fireEvent.click(screen.getByText("Mark All Items as Read"))

    await waitFor(() =>
      expect(mockedApi.fetchNewsIds).toHaveBeenLastCalledWith(
        expect.objectContaining({
          provider: "Business Wire",
          q: "rights",
          includeUnmappedFromProvider: "Business Wire",
          limit: 1000,
        })
      )
    )
  })

  it("fallback marks mapped non-Business-Wire items in the default all-news view", async () => {
    mockedApi.fetchNews.mockResolvedValue({
      items: [
        makeNewsItem({
          id: 501,
          readKey: "key-gof",
          title: "GOF mapped Yahoo update",
          source: "Example",
          provider: "Yahoo Finance",
          tickers: ["GOF"],
        }),
        makeNewsItem({
          id: 502,
          readKey: "key-bw",
          title: "Business Wire general update",
          source: "Example",
          provider: "Business Wire",
          tickers: [],
        }),
        makeNewsItem({
          id: 503,
          readKey: "key-prn",
          title: "PRN general update",
          source: "Example",
          provider: "PR Newswire",
          tickers: [],
        }),
      ],
      next_cursor: null,
      meta: {
        count: 3,
        limit: 40,
        sort: "latest",
      },
      global_summary: {
        total: 3,
        tracked_ids: [501, 502, 503],
        tracked_read_keys: ["key-gof", "key-bw", "key-prn"],
        tracked_limit: 100,
      },
    })
    mockedApi.fetchNewsIds.mockRejectedValue(new Error("ids unavailable"))

    render(<Page />)

    await waitFor(() => expect(screen.getByText("All News")).toBeInTheDocument())
    fireEvent.contextMenu(screen.getByText("All News"))
    await waitFor(() => expect(screen.getByText("Mark All Items as Read")).toBeInTheDocument())
    fireEvent.click(screen.getByText("Mark All Items as Read"))

    await waitFor(() =>
      expect(mockedApi.fetchNewsIds).toHaveBeenLastCalledWith(
        expect.objectContaining({
          includeUnmappedFromProvider: "Business Wire",
          limit: 1000,
        })
      )
    )

    expect(screen.getByRole("link", { name: "GOF mapped Yahoo update" }).closest("article")).toHaveClass("read")
    expect(screen.getByRole("link", { name: "Business Wire general update" }).closest("article")).toHaveClass("read")
    expect(screen.getByRole("link", { name: "PRN general update" }).closest("article")).toHaveClass("unread")
  })

  it("matches watchlist queries against titles and tickers only", async () => {
    localStorage.setItem(
      "customWatchlists",
      JSON.stringify([
        {
          id: "query-watchlist",
          name: "Query Watchlist",
          q: "rights offering",
          tickers: [],
        },
      ])
    )
    mockedApi.fetchNews.mockResolvedValue({
      items: [
        makeNewsItem({
          id: 551,
          readKey: "key-provider-only",
          title: "Quarterly distribution update",
          source: "Rights Offering Desk",
          provider: "Rights Offering",
          summary: "Rights offering background",
          tickers: ["GOF"],
        }),
        makeNewsItem({
          id: 552,
          readKey: "key-title-match",
          title: "Fund announces rights offering",
          source: "Example",
          provider: "Yahoo Finance",
          tickers: ["UTF"],
        }),
      ],
      next_cursor: null,
      meta: {
        count: 2,
        limit: 40,
        sort: "latest",
      },
      global_summary: {
        total: 2,
        tracked_ids: [551, 552],
        tracked_read_keys: ["key-provider-only", "key-title-match"],
        tracked_limit: 100,
      },
    })
    mockedApi.fetchNewsIds.mockRejectedValue(new Error("ids unavailable"))

    render(<Page />)

    const watchlistLabel = await screen.findByText("Query Watchlist")
    const watchlistRow = watchlistLabel.closest(".watchlist-item")
    expect(watchlistRow).not.toBeNull()
    expect(watchlistRow?.querySelector(".unread-badge")).toHaveTextContent("1")

    fireEvent.contextMenu(watchlistLabel)
    await waitFor(() => expect(screen.getByText("Mark All Items as Read")).toBeInTheDocument())
    fireEvent.click(screen.getByText("Mark All Items as Read"))

    await waitFor(() =>
      expect(mockedApi.fetchNewsIds).toHaveBeenLastCalledWith(
        expect.objectContaining({
          q: "rights offering",
          limit: 1000,
        })
      )
    )

    expect(screen.getByRole("link", { name: "Quarterly distribution update" }).closest("article"))
      .toHaveClass("unread")
    expect(screen.getByRole("link", { name: "Fund announces rights offering" }).closest("article"))
      .toHaveClass("read")
  })

  it("exposes watchlist selection and its context actions to keyboard users", async () => {
    localStorage.setItem("customWatchlists", JSON.stringify([{ id: "fund", name: "My fund", tickers: ["UTF"] }]))
    render(<Page />)
    const all = await screen.findByRole("button", { name: "All News" })
    const fund = await screen.findByRole("button", { name: "My fund" })
    expect(all).toHaveAttribute("aria-current", "true")
    fireEvent.click(fund)
    expect(fund).toHaveAttribute("aria-current", "true")
    fireEvent.keyDown(fund, { key: "F10", shiftKey: true })
    const action = await screen.findByRole("button", { name: "Enable Push" })
    expect(action).toHaveFocus()
    expect(screen.getByRole("button", { name: "Mark All Items as Read" })).toBeInTheDocument()
    fireEvent.keyDown(action, { key: "Escape" })
    expect(screen.queryByRole("button", { name: "Mark All Items as Read" })).not.toBeInTheDocument()
    expect(fund).toHaveFocus()
  })

  it("uses the same mapped articles and field boundaries for a saved query badge and offline mark-all-read", async () => {
    localStorage.setItem("customWatchlists", JSON.stringify([{ id: "income", name: "Income UTF news", q: "income UTF", tickers: [] }]))
    const makeItem = (id: number, title: string, tickers: string[]) => makeNewsItem({
      id, readKey: `income-${id}`, title, tickers, source: "Example", provider: "Business Wire",
    })
    const items = [
      makeItem(1, "Income UTF update", ["UTF"]),
      makeItem(2, "Fund income", ["UTF"]),
      makeItem(3, "Income UTF general announcement", []),
    ]
    mockedApi.fetchNews.mockResolvedValue({ items, next_cursor: null, meta: { count: 3, limit: 40, sort: "latest" } })
    mockedApi.fetchNewsIds.mockRejectedValue(new Error("offline"))
    render(<Page />)
    await screen.findByRole("link", { name: items[0].title })
    const label = await screen.findByText("Income UTF news")
    expect(label.closest(".watchlist-item")?.querySelector(".unread-badge")).toHaveTextContent(/^1$/)
    fireEvent.contextMenu(label)
    fireEvent.click(await screen.findByText("Mark All Items as Read"))
    await waitFor(() => expect(screen.getByRole("link", { name: items[0].title }).closest("article")).toHaveClass("read"))
    for (const item of items.slice(1)) {
      expect(screen.getByRole("link", { name: item.title }).closest("article")).toHaveClass("unread")
    }
  })

  it("includes general Business Wire articles when the current provider overrides a saved query's provider", async () => {
    localStorage.setItem("customWatchlists", JSON.stringify([{ id: "income", name: "Income news", q: "income", tickers: [] }]))
    render(<Page />)
    const label = await screen.findByText("Income news")
    fireEvent.click(label)
    fireEvent.change(screen.getByLabelText("Filter by source"), { target: { value: "Business Wire" } })
    const filters = { provider: "Business Wire", q: "income", includeUnmappedFromProvider: "Business Wire" }
    await waitFor(() => expect(mockedApi.fetchNews).toHaveBeenLastCalledWith(expect.objectContaining(filters)))
    fireEvent.contextMenu(label)
    fireEvent.click(await screen.findByText("Mark All Items as Read"))
    expect(mockedApi.fetchNewsIds).toHaveBeenCalledWith(expect.objectContaining(filters))
  })

  it("can create a provider/query-only watchlist from the sidebar form", async () => {
    render(<Page />)

    await waitFor(() => expect(screen.getByTitle("New Watchlist")).toBeInTheDocument())
    fireEvent.click(screen.getByTitle("New Watchlist"))

    fireEvent.change(screen.getByPlaceholderText("Watchlist Name"), {
      target: { value: "BW Specials" },
    })
    fireEvent.change(screen.getByLabelText("Watchlist Provider"), {
      target: { value: "Business Wire" },
    })
    fireEvent.change(screen.getByLabelText("Watchlist Query"), {
      target: { value: "rights offering" },
    })
    fireEvent.click(screen.getByRole("button", { name: "Save" }))

    expect(await screen.findByRole("button", { name: "BW Specials" })).toHaveAttribute("aria-current", "true")
    await waitFor(() =>
      expect(mockedApi.fetchNews).toHaveBeenLastCalledWith(
        expect.objectContaining({
          provider: "Business Wire",
          q: "rights offering",
          includeUnmappedFromProvider: "Business Wire",
          includeGlobalSummary: true,
          limit: 40,
        })
      )
    )
  })
})
