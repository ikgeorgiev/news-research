import { act, cleanup, renderHook, waitFor } from "@testing-library/react"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"

import { useEventSource } from "@/hooks/useEventSource"
import * as api from "@/lib/api"

import { useNewsFeed } from "./use-news-feed"

vi.mock("@/lib/api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/lib/api")>()
  return {
    ...actual,
    fetchNews: vi.fn(),
    fetchTickers: vi.fn(),
  }
})

vi.mock("@/hooks/useEventSource", () => ({
  useEventSource: vi.fn(),
}))

const mockedApi = vi.mocked(api)
const mockedUseEventSource = vi.mocked(useEventSource)
const originalServiceWorkerDescriptor = Object.getOwnPropertyDescriptor(navigator, "serviceWorker")

describe("useNewsFeed auto refresh", () => {
  let autoRefreshTimer: (() => void) | null
  let now: number
  let serviceWorkerMessageListener: ((event: MessageEvent) => void) | null
  let sseEventListener: (() => void) | null

  beforeEach(() => {
    vi.clearAllMocks()
    localStorage.removeItem("newsSort")
    autoRefreshTimer = null
    now = 10_000
    serviceWorkerMessageListener = null
    sseEventListener = null
    vi.spyOn(Date, "now").mockImplementation(() => now)
    const originalSetInterval = globalThis.setInterval
    vi.spyOn(globalThis, "setInterval").mockImplementation((handler, timeout, ...args) => {
      if (
        typeof handler === "function"
        && (timeout === 30_000 || timeout === 120_000)
      ) {
        autoRefreshTimer = handler
        return -1 as unknown as ReturnType<typeof setInterval>
      }
      return originalSetInterval(handler, timeout, ...args)
    })

    mockedApi.fetchTickers.mockResolvedValue({
      items: [],
      total: 0,
    })
    mockedApi.fetchNews.mockResolvedValue({
      items: Array.from({ length: 1 }, (_, index) => ({
        id: index + 1,
        read_key: `key-${index + 1}`,
        title: `Article ${index + 1}`,
        url: `https://example.com/${index + 1}`,
        source: "Example",
        provider: "Business Wire",
        summary: null,
        published_at: "2026-07-29T12:00:00Z",
        first_seen_at: "2026-07-29T12:01:00Z",
        alert_sent_at: null,
        tickers: [],
        dedupe_group: `group-${index + 1}`,
      })),
      next_cursor: null,
      meta: {
        count: 1,
        limit: 40,
        sort: "latest",
      },
      global_summary: {
        total: 1,
        tracked_ids: [],
        tracked_read_keys: [],
        tracked_limit: 100,
      },
    })

    mockedUseEventSource.mockImplementation((_url, onEvent, enabled) => {
      if (enabled) sseEventListener = onEvent
      return false
    })

    Object.defineProperty(navigator, "serviceWorker", {
      configurable: true,
      value: {
        addEventListener: vi.fn((type: string, listener: (event: MessageEvent) => void) => {
          if (type === "message") serviceWorkerMessageListener = listener
        }),
        removeEventListener: vi.fn(),
      },
    })
  })

  afterEach(() => {
    cleanup()
    vi.useRealTimers()
    vi.restoreAllMocks()
    if (originalServiceWorkerDescriptor) {
      Object.defineProperty(navigator, "serviceWorker", originalServiceWorkerDescriptor)
    } else {
      Reflect.deleteProperty(navigator, "serviceWorker")
    }
  })

  it("dedupes bursts across SSE, timer, focus, visibility, and service-worker events", async () => {
    const { result } = renderHook(() =>
      useNewsFeed({
        activeWatchlistId: "all",
        provider: "",
        searchQuery: "",
        ticker: "",
      })
    )

    await waitFor(() => expect(mockedApi.fetchNews).toHaveBeenCalledTimes(1))
    await waitFor(() => expect(result.current.items).toHaveLength(1))
    await waitFor(() => expect(sseEventListener).not.toBeNull())
    await waitFor(() => expect(serviceWorkerMessageListener).not.toBeNull())

    act(() => {
      sseEventListener?.()
    })
    await waitFor(() => expect(mockedApi.fetchNews).toHaveBeenCalledTimes(2))

    now += 500
    act(() => {
      autoRefreshTimer?.()
      window.dispatchEvent(new Event("focus"))
      document.dispatchEvent(new Event("visibilitychange"))
      serviceWorkerMessageListener?.(
        new MessageEvent("message", {
          data: { type: "push-notification" },
        })
      )
    })

    expect(mockedApi.fetchNews).toHaveBeenCalledTimes(2)

    act(() => {
      result.current.triggerRefresh("manual")
    })
    await waitFor(() => expect(mockedApi.fetchNews).toHaveBeenCalledTimes(3))

    now += 500
    act(() => {
      sseEventListener?.()
    })
    expect(mockedApi.fetchNews).toHaveBeenCalledTimes(3)
  })

  it("shows a release announced during the refresh window without waiting for the fallback poll", async () => {
    mockedUseEventSource.mockImplementation((_url, onEvent, enabled) => {
      if (enabled) sseEventListener = onEvent
      return enabled
    })
    const { result } = renderHook(() => useNewsFeed({
      activeWatchlistId: "all", provider: "", searchQuery: "", ticker: "",
    }))
    await waitFor(() => expect(result.current.items).toHaveLength(1))
    await waitFor(() => expect(sseEventListener).not.toBeNull())
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] })

    // First notification reads a snapshot before the next release is committed.
    await act(async () => { sseEventListener?.() })
    expect(mockedApi.fetchNews).toHaveBeenCalledTimes(2)
    const previous = await mockedApi.fetchNews.mock.results[1].value
    mockedApi.fetchNews.mockResolvedValue({
      ...previous,
      items: [{ ...previous.items[0], id: 2, title: "Newly committed release" }, ...previous.items],
    })

    now += 500
    await act(async () => { sseEventListener?.() })
    now += 500
    await act(async () => { sseEventListener?.() })
    expect(mockedApi.fetchNews).toHaveBeenCalledTimes(2)

    // No more notifications or fallback polls occur: the pending update must run.
    now += 1_000
    await act(async () => { await vi.advanceTimersByTimeAsync(1_500) })
    expect(mockedApi.fetchNews).toHaveBeenCalledTimes(3)
    expect(result.current.items[0].title).toBe("Newly committed release")
  })

  it.each(["manual", "unmount"])("cancels a queued refresh on %s", async (action) => {
    const { result, unmount } = renderHook(() => useNewsFeed({
      activeWatchlistId: "all", provider: "", searchQuery: "", ticker: "",
    }))
    await waitFor(() => expect(result.current.items).toHaveLength(1))
    await waitFor(() => expect(sseEventListener).not.toBeNull())
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] })
    await act(async () => { sseEventListener?.() })
    now += 500
    await act(async () => { sseEventListener?.() })
    expect(mockedApi.fetchNews).toHaveBeenCalledTimes(2)
    if (action === "manual") {
      await act(async () => { result.current.triggerRefresh("manual") })
    } else {
      unmount()
    }
    now += 2_000
    await act(async () => { await vi.advanceTimersByTimeAsync(2_000) })
    expect(mockedApi.fetchNews).toHaveBeenCalledTimes(action === "manual" ? 3 : 2)
  })

  it.each(["foreground", "background"])(
    "finishes a slow %s request during continuous events, then catches up once",
    async (mode) => {
      if (mode === "background") {
        const defaultResponse = mockedApi.fetchNews.getMockImplementation()!
        mockedApi.fetchNews.mockImplementationOnce(async (params) => {
          const data = await defaultResponse(params)
          return {
            ...data,
            items: Array.from({ length: 50 }, (_, index) => ({ ...data.items[0], id: index + 1 })),
          }
        })
      }
      const { result } = renderHook(() => useNewsFeed({
        activeWatchlistId: "all", provider: "", searchQuery: "", ticker: "",
      }))
      await waitFor(() => expect(result.current.items).toHaveLength(mode === "background" ? 50 : 1))
      await waitFor(() => expect(sseEventListener).not.toBeNull())
      const baseline = await mockedApi.fetchNews.mock.results[0].value
      if (mode === "background") {
        result.current.feedContainerRef.current = { scrollTop: 200 } as HTMLElement
      }

      type Response = Awaited<ReturnType<typeof api.fetchNews>>
      const requests: { resolve: (data: Response) => void; signal?: AbortSignal }[] = []
      mockedApi.fetchNews.mockImplementation(({ signal }) => new Promise((resolve, reject) => {
        requests.push({ resolve, signal })
        signal?.addEventListener("abort", () => reject(new DOMException("Aborted", "AbortError")), { once: true })
      }))
      await act(async () => { sseEventListener?.() })
      for (let event = 0; event < 3; event += 1) {
        now += 2_100
        await act(async () => { sseEventListener?.() })
      }
      expect(requests[0].signal?.aborted).toBe(false)
      expect(requests).toHaveLength(1)

      const first = { ...baseline.items[0], id: 1001, title: "First slow response" }
      const second = { ...baseline.items[0], id: 1002, title: "Latest committed release" }
      await act(async () => { requests[0].resolve({ ...baseline, items: [first, ...baseline.items] }) })
      const visible = () => mode === "background" ? result.current.pendingNewItems : result.current.items
      expect(visible()[0].id).toBe(1001)
      expect(requests).toHaveLength(2)
      await act(async () => { requests[1].resolve({ ...baseline, items: [second, first, ...baseline.items] }) })
      expect(visible()[0].id).toBe(1002)
      expect(visible().filter((item) => item.id === 1001)).toHaveLength(1)
      expect(mockedApi.fetchNews).toHaveBeenCalledTimes(3)
    }
  )

  it.each(["manual", "filter", "unmount"])(
    "cancels an active request and clears its queued event on %s",
    async (action) => {
      const { result, rerender, unmount } = renderHook(({ ticker }) => useNewsFeed({
        activeWatchlistId: "all", provider: "", searchQuery: "", ticker,
      }), { initialProps: { ticker: "" } })
      await waitFor(() => expect(result.current.items).toHaveLength(1))
      await waitFor(() => expect(sseEventListener).not.toBeNull())
      const baseline = await mockedApi.fetchNews.mock.results[0].value
      type Response = Awaited<ReturnType<typeof api.fetchNews>>
      const requests: { resolve: (data: Response) => void; signal?: AbortSignal }[] = []
      mockedApi.fetchNews.mockImplementation(({ signal }) => new Promise((resolve, reject) => {
        requests.push({ resolve, signal })
        signal?.addEventListener("abort", () => reject(new DOMException("Aborted", "AbortError")), { once: true })
      }))
      await act(async () => { sseEventListener?.() })
      now += 2_100
      await act(async () => { sseEventListener?.() })
      await act(async () => {
        if (action === "manual") result.current.triggerRefresh("manual")
        else if (action === "filter") rerender({ ticker: "UTF" })
        else unmount()
      })
      expect(requests[0].signal?.aborted).toBe(true)
      if (action === "unmount") {
        expect(mockedApi.fetchNews).toHaveBeenCalledTimes(2)
        return
      }
      expect(requests).toHaveLength(2)
      now += 2_100
      await act(async () => { requests[1].resolve(baseline) })
      expect(mockedApi.fetchNews).toHaveBeenCalledTimes(3)
    }
  )

  it.each([
    ["foreground", "page-3"], ["background", "page-3"],
    ["foreground", null], ["background", null],
  ])(
    "refreshes article details in a paginated %s feed with cursor %s without dropping older rows",
    async (mode, nextCursor) => {
      const defaultResponse = mockedApi.fetchNews.getMockImplementation()!
      const baseline = await defaultResponse({})
      const firstPage = Array.from({ length: 40 }, (_, index) => ({ ...baseline.items[0], id: 100 - index }))
      const secondPage = Array.from({ length: 40 }, (_, index) => ({ ...baseline.items[0], id: 60 - index }))
      mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: firstPage, next_cursor: "page-2" })
      const { result } = renderHook(() => useNewsFeed({
        activeWatchlistId: "all", provider: "", searchQuery: "", ticker: "",
      }))
      await waitFor(() => expect(result.current.items).toHaveLength(40))
      await waitFor(() => expect(sseEventListener).not.toBeNull())
      mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: secondPage, next_cursor: nextCursor })
      await act(async () => { await result.current.loadMore() })
      expect(result.current.items).toHaveLength(80)
      const scrollTo = vi.fn()
      result.current.feedContainerRef.current = { scrollTop: mode === "background" ? 200 : 0, scrollTo } as unknown as HTMLElement
      const refreshed = { ...firstPage[0], summary: "Verified publisher body", tickers: ["MFM", "MMT"] }
      const newRelease = { ...firstPage[0], id: 101, title: "New release" }
      mockedApi.fetchNews.mockResolvedValue({
        ...baseline, items: [newRelease, refreshed, ...firstPage.slice(1, 39)], next_cursor: "new-head-cursor",
      })
      await act(async () => { sseEventListener?.() })
      expect(result.current.items.find((item) => item.id === 100)).toEqual(refreshed)
      expect(result.current.items.slice(-40)).toEqual(secondPage)
      expect(result.current.nextCursor).toBe(nextCursor)
      expect(scrollTo).not.toHaveBeenCalled()
      if (mode === "background") {
        expect(result.current.items.map((item) => item.id)).toEqual([...firstPage, ...secondPage].map((item) => item.id))
        expect(result.current.pendingNewItems).toEqual([newRelease])
        const enrichedNewRelease = { ...newRelease, summary: "New release full summary", tickers: ["PDI"] }
        mockedApi.fetchNews.mockResolvedValue({
          ...baseline, items: [enrichedNewRelease, refreshed, ...firstPage.slice(1, 39)], next_cursor: "new-head-cursor",
        })
        now += 2_100
        await act(async () => { sseEventListener?.() })
        expect(result.current.pendingNewItems).toEqual([enrichedNewRelease])
        act(() => { result.current.loadPendingArticles() })
        expect(result.current.items[0]).toEqual(enrichedNewRelease)
      } else {
        expect(result.current.items[0]).toEqual(newRelease)
        expect(result.current.pendingNewItems).toHaveLength(0)
      }
      expect(result.current.items).toHaveLength(81)
      expect(new Set(result.current.items.map((item) => item.id)).size).toBe(81)
    }
  )

  it.each(["top", "scrolled"])("drops reclassified articles when a paginated watchlist returns a complete snapshot while %s", async position => {
    const baseline = await mockedApi.fetchNews.getMockImplementation()!({})
    const article = (id: number) => ({ ...baseline.items[0], id, tickers: ["UTF"] })
    const page = (latest: number) => Array.from({ length: 40 }, (_, index) => article(latest - index))
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: page(100), next_cursor: "older" })
    const { result } = renderHook(() => useNewsFeed({ activeWatchlistId: "utf", provider: "", searchQuery: "", ticker: "UTF" }))
    await waitFor(() => expect(result.current.nextCursor).toBe("older"))
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: page(60), next_cursor: "another" })
    await act(async () => { await result.current.loadMore() })
    const container = document.createElement("section")
    const scrollTo = vi.fn()
    container.scrollTo = scrollTo
    result.current.feedContainerRef.current = container
    container.scrollTop = position === "scrolled" ? 200 : 0
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: page(102), next_cursor: "new-head" })
    await act(async () => { result.current.triggerRefresh("auto") })
    const latest = [article(102), { ...article(96), title: "Updated story" }, article(25)]
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: latest, next_cursor: null })
    now += 2_100
    await act(async () => { result.current.triggerRefresh("auto") })
    expect(result.current.nextCursor).toBeNull()
    expect(scrollTo).not.toHaveBeenCalled()
    if (position === "scrolled") {
      expect(result.current.items).toEqual(latest.slice(1))
      expect(result.current.pendingNewItems).toEqual(latest.slice(0, 1))
      act(() => { result.current.loadPendingArticles() })
    }
    expect(result.current.items).toEqual(latest)
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: [], next_cursor: null })
    now += 2_100
    await act(async () => { result.current.triggerRefresh("auto") })
    expect(result.current.items).toEqual([])
    expect(result.current.pendingNewItems).toEqual([])
  })

  it("queues live stories while reading down the initial page", async () => {
    const baseline = await mockedApi.fetchNews.getMockImplementation()!({})
    const page = (latest: number) => Array.from({ length: 40 }, (_, index) => ({ ...baseline.items[0], id: latest - index }))
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: page(40), next_cursor: "original-tail" })
    const { result } = renderHook(() => useNewsFeed({ activeWatchlistId: "all", provider: "", searchQuery: "", ticker: "" }))
    await waitFor(() => expect(result.current.nextCursor).toBe("original-tail"))
    const container = document.createElement("section")
    result.current.feedContainerRef.current = container
    container.scrollTop = 200
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: page(41), next_cursor: "new-head" })
    await act(async () => { result.current.triggerRefresh("auto") })
    expect(result.current.items).toEqual(page(40))
    expect(result.current.pendingNewItems.map(item => item.id)).toEqual([41])
    container.scrollTop = 0
    now += 2_100
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: page(42), next_cursor: "newer-head" })
    await act(async () => { result.current.triggerRefresh("auto") })
    expect(result.current.items.map(item => item.id)).toEqual(Array.from({ length: 42 }, (_, n) => 42 - n))
    expect(result.current.pendingNewItems).toHaveLength(0)
    expect(result.current.nextCursor).toBe("original-tail")
  })

  it("uses the saved received order for the first request, pagination and live merges", async () => {
    localStorage.setItem("newsSort", "received")
    const baseline = await mockedApi.fetchNews.getMockImplementation()!({})
    const arrivals = (...times: number[]) => times.map(time => ({
      ...baseline.items[0], id: 100 - time, first_seen_at: `2026-07-29T12:01:00.00000${time}Z`,
      published_at: `2026-07-2${9 - time}T10:00:00Z`,
    }))
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: arrivals(5, 4), next_cursor: "old" })
    const { result } = renderHook(() => useNewsFeed({
      activeWatchlistId: "all", ticker: "", provider: "", searchQuery: "",
    }))
    await waitFor(() => expect(result.current.nextCursor).toBe("old"))
    expect(mockedApi.fetchNews).toHaveBeenCalledTimes(1)
    expect(mockedApi.fetchNews.mock.calls[0][0].sort).toBe("received")
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: arrivals(3, 2), next_cursor: "end" })
    await act(async () => { await result.current.loadMore() })
    expect(mockedApi.fetchNews).toHaveBeenLastCalledWith(expect.objectContaining({ sort: "received", cursor: "old" }))
    result.current.feedContainerRef.current = { scrollTop: 220, scrollTo: vi.fn() } as unknown as HTMLElement
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: arrivals(6, 5), next_cursor: "new" })
    await act(async () => { result.current.triggerRefresh("auto") })
    expect(result.current.pendingNewItems).toEqual(arrivals(6))
    expect(result.current.items).toEqual(arrivals(5, 4, 3, 2))
    expect(result.current.nextCursor).toBe("end")
    await act(async () => { result.current.changeSort("published") })
    expect(result.current.pendingNewItems).toEqual([])
    expect(result.current.feedContainerRef.current.scrollTop).toBe(0)
    expect(result.current.nextCursor).toBeNull()
    expect(localStorage.getItem("newsSort")).toBe("published")
  })

  it.each(["top", "scrolled"])("reconciles an overlapping watchlist page in server order while %s", async position => {
    const baseline = await mockedApi.fetchNews.getMockImplementation()!({})
    const articles = (...times: number[]) => times.map(time => ({
      ...baseline.items[0], id: 100 - time, published_at: `2026-07-29T12:00:00.00000${time}Z`, tickers: ["UTF"],
    }))
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: articles(7, 6, 4, 3), next_cursor: "older" })
    const { result } = renderHook(() => useNewsFeed({
      activeWatchlistId: "utf", ticker: "UTF", provider: "", searchQuery: "",
    }))
    await waitFor(() => expect(result.current.nextCursor).toBe("older"))
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: articles(2, 1), next_cursor: null })
    await act(async () => { await result.current.loadMore() })
    result.current.feedContainerRef.current = {
      scrollTop: position === "scrolled" ? 200 : 0, scrollTo: vi.fn(),
    } as unknown as HTMLElement

    // The story at time 6 no longer matches. The delayed story at 5 belongs below 7.
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: articles(8, 7, 5, 4), next_cursor: "after-4" })
    await act(async () => { result.current.triggerRefresh("auto") })
    if (position === "scrolled") {
      expect(result.current.pendingNewItems).toEqual(articles(8))
      expect(result.current.items).toEqual(articles(7, 5, 4, 3, 2, 1))
      act(() => result.current.loadPendingArticles())
    }
    expect(result.current.items).toEqual(articles(8, 7, 5, 4, 3, 2, 1))
    expect(result.current.nextCursor).toBeNull()
  })

  it("enables pagination when older articles arrive after the initial complete page", async () => {
    const baseline = await mockedApi.fetchNews.getMockImplementation()!({})
    const items = Array.from({ length: 40 }, (_, index) => ({ ...baseline.items[0], id: 41 - index }))
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items })
    const { result } = renderHook(() => useNewsFeed({
      activeWatchlistId: "all", ticker: "", provider: "", searchQuery: "",
    }))
    await waitFor(() => expect(result.current.items).toHaveLength(40))
    result.current.feedContainerRef.current = { scrollTop: 200 } as HTMLElement
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items, next_cursor: "new-older-page" })
    await act(async () => result.current.triggerRefresh("auto"))
    expect(result.current.nextCursor).toBe("new-older-page")
    await act(async () => { await result.current.loadMore() })
    expect(result.current.items).toEqual([...items, ...baseline.items])
    expect(result.current.nextCursor).toBeNull()
  })

  it.each(["top", "scrolled"])("can page through a disjoint snapshot after a long outage while %s", async (position) => {
    const baseline = await mockedApi.fetchNews.getMockImplementation()!({})
    const page = (latest: number) => Array.from({ length: 40 }, (_, index) => ({ ...baseline.items[0], id: latest - index }))
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: page(80), next_cursor: "below-41" })
    const { result } = renderHook(() => useNewsFeed({ activeWatchlistId: "all", provider: "", searchQuery: "", ticker: "" }))
    await waitFor(() => expect(result.current.nextCursor).toBe("below-41"))
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: page(40) })
    await act(async () => { await result.current.loadMore() })
    result.current.feedContainerRef.current = {
      scrollTop: position === "scrolled" ? 200 : 0, scrollTo: vi.fn(),
    } as unknown as HTMLElement
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: page(140), next_cursor: "below-101" })
    await act(async () => { result.current.triggerRefresh("auto") })
    if (position === "scrolled") {
      expect(result.current.items[0].id).toBe(80)
      expect(result.current.pendingNewItems).toHaveLength(40)
      // Another overlapping head must retain the cursor after the queued page.
      now += 2_100
      mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: page(141), next_cursor: "below-102" })
      await act(async () => { result.current.triggerRefresh("auto") })
      act(() => { result.current.loadPendingArticles() })
    }
    expect(result.current.nextCursor).toBe("below-101")
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: page(100), next_cursor: "below-61" })
    await act(async () => { await result.current.loadMore() })
    const first = position === "scrolled" ? 141 : 140
    expect(result.current.items.map(item => item.id)).toEqual(Array.from({ length: first - 60 }, (_, n) => first - n))
  })

  it("keeps queued releases that roll off the first page before a reader scrolls to the top", async () => {
    const baseline = await mockedApi.fetchNews.getMockImplementation()!({})
    const page = (latest: number) => Array.from({ length: 40 }, (_, index) => ({
      ...baseline.items[0], id: latest - index,
    }))
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: page(80), next_cursor: "older" })
    const { result } = renderHook(() => useNewsFeed({ activeWatchlistId: "all", provider: "", searchQuery: "", ticker: "" }))
    await waitFor(() => expect(result.current.nextCursor).toBe("older"))
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: page(40) })
    await act(async () => { await result.current.loadMore() })
    const container = document.createElement("section")
    result.current.feedContainerRef.current = container
    container.scrollTop = 200
    for (const latest of [100, 120]) {
      mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: page(latest), next_cursor: "head-" + latest })
      now += 2_100
      await act(async () => { result.current.triggerRefresh("auto") })
    }
    expect(result.current.pendingNewItems).toHaveLength(40)
    container.scrollTop = 0
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: page(140), next_cursor: "head-140" })
    now += 2_100
    await act(async () => { result.current.triggerRefresh("auto") })
    expect(result.current.pendingNewItems).toHaveLength(0)
    expect(result.current.items.map(item => item.id)).toEqual(Array.from({ length: 140 }, (_, index) => 140 - index))
    expect(result.current.nextCursor).toBeNull()
  })

  it.each(["top", "scrolled"])("can page across a gap when the sole shared article was republished while %s", async position => {
    const baseline = await mockedApi.fetchNews.getMockImplementation()!({})
    const original = Array.from({ length: 40 }, (_, i) => ({ ...baseline.items[0], id: 80 - i }))
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: original, next_cursor: "old-page" })
    const { result } = renderHook(() => useNewsFeed({
      activeWatchlistId: "all", ticker: "", provider: "", searchQuery: "",
    }))
    await waitFor(() => expect(result.current.nextCursor).toBe("old-page"))
    await act(async () => { await result.current.loadMore() })
    result.current.feedContainerRef.current = {
      scrollTop: position === "scrolled" ? 200 : 0, scrollTo: vi.fn(),
    } as unknown as HTMLElement
    const newHead = [
      ...Array.from({ length: 39 }, (_, i) => ({
        ...baseline.items[0], id: 200 - i, published_at: "2026-07-29T12:02:00Z",
      })),
      { ...original[0], published_at: "2026-07-29T12:01:00Z" },
    ]
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: newHead, next_cursor: "after-republication" })
    await act(async () => result.current.triggerRefresh("auto"))
    if (position === "scrolled") act(() => result.current.loadPendingArticles())
    expect(result.current.nextCursor).toBe("after-republication")
    const missed = { ...baseline.items[0], id: 81, published_at: "2026-07-29T12:00:30Z" }
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: [missed, ...original.slice(1)], next_cursor: "older" })
    await act(async () => { await result.current.loadMore() })
    expect(result.current.items).toEqual([...newHead, missed, ...original.slice(1)])
  })

  it("keeps loaded pages across a watchlist rename and reloads when its symbols change", async () => {
    const baseline = await mockedApi.fetchNews.getMockImplementation()!({})
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: [{ ...baseline.items[0], id: 2 }], next_cursor: "older" })
    const watchlist = { id: "funds", name: "Funds", tickers: ["GOF", "UTF"] }
    const { result, rerender } = renderHook(({ watchlist }) => useNewsFeed({
      activeWatchlist: watchlist, activeWatchlistId: watchlist.id, provider: "", searchQuery: "", ticker: "",
    }), { initialProps: { watchlist } })
    await waitFor(() => expect(result.current.nextCursor).toBe("older"))
    await act(async () => { await result.current.loadMore() })

    rerender({ watchlist: { ...watchlist, name: "Income funds", tickers: ["UTF", "GOF"] } })
    expect(mockedApi.fetchNews).toHaveBeenCalledTimes(2)
    expect(result.current.items.map(item => item.id)).toEqual([2, 1])

    rerender({ watchlist: { ...watchlist, tickers: ["UTF"] } })
    await waitFor(() => expect(result.current.items.map(item => item.id)).toEqual([1]))
    expect(mockedApi.fetchNews).toHaveBeenLastCalledWith(expect.objectContaining({ tickers: ["UTF"] }))
  })

  it.each(["head first", "older page first"])("keeps both pages when a live refresh overlaps Load More (%s)", async (order) => {
    const baseline = await mockedApi.fetchNews.getMockImplementation()!({})
    const article = (id: number) => ({ ...baseline.items[0], id })
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, items: [article(3), article(2)], next_cursor: "older" })
    const { result } = renderHook(() => useNewsFeed({ activeWatchlistId: "all", provider: "", searchQuery: "", ticker: "" }))
    await waitFor(() => expect(result.current.nextCursor).toBe("older"))
    let finishOlder!: () => void
    let finishHead!: () => void
    mockedApi.fetchNews.mockImplementationOnce(() => new Promise(resolve => {
      finishOlder = () => resolve({ ...baseline, items: [article(1)], next_cursor: null })
    })).mockImplementationOnce(() => new Promise(resolve => {
      finishHead = () => resolve({ ...baseline, items: [article(4), article(3)], next_cursor: "new-head-cursor" })
    }))
    act(() => { void result.current.loadMore() })
    act(() => { result.current.triggerRefresh("auto") })
    const completions = order === "head first" ? [finishHead, finishOlder] : [finishOlder, finishHead]
    for (const complete of completions) await act(async () => { complete() })
    expect(result.current.items.map(item => item.id)).toEqual([4, 3, 2, 1])
    expect(result.current.nextCursor).toBeNull()
  })

  it("allows the new filter to paginate while a canceled older page is settling", async () => {
    const baseline = await mockedApi.fetchNews.getMockImplementation()!({})
    mockedApi.fetchNews.mockResolvedValueOnce({ ...baseline, next_cursor: "original-page" })
    const { result, rerender } = renderHook(({ ticker }) => useNewsFeed({
      activeWatchlistId: "all", provider: "", searchQuery: "", ticker,
    }), { initialProps: { ticker: "" } })
    await waitFor(() => expect(result.current.nextCursor).toBe("original-page"))
    let finishOldPage!: () => void
    mockedApi.fetchNews.mockImplementationOnce(() => new Promise(resolve => {
      finishOldPage = () => resolve(baseline)
    })).mockResolvedValueOnce({ ...baseline, next_cursor: "filtered-page" })
    act(() => { void result.current.loadMore() })
    const oldSignal = mockedApi.fetchNews.mock.lastCall![0].signal
    rerender({ ticker: "UTF" })
    await waitFor(() => expect(result.current.nextCursor).toBe("filtered-page"))
    expect(oldSignal?.aborted).toBe(true)
    expect(result.current.loadingMore).toBe(false)
    let finishNewPage!: () => void
    mockedApi.fetchNews.mockImplementationOnce(() => new Promise(resolve => {
      finishNewPage = () => resolve({ ...baseline, items: [{ ...baseline.items[0], id: 2 }] })
    }))
    act(() => { void result.current.loadMore() })
    await act(async () => { finishOldPage() })
    expect(result.current.loadingMore).toBe(true)
    expect(result.current.nextCursor).toBe("filtered-page")
    await act(async () => { finishNewPage() })
    expect(result.current.items.map(item => item.id)).toEqual([1, 2])
    expect(result.current.loadingMore).toBe(false)
  })

  it("times out a stuck request so its queued update can complete", async () => {
    const { result } = renderHook(() => useNewsFeed({
      activeWatchlistId: "all", provider: "", searchQuery: "", ticker: "",
    }))
    await waitFor(() => expect(result.current.items).toHaveLength(1))
    await waitFor(() => expect(sseEventListener).not.toBeNull())
    const baseline = await mockedApi.fetchNews.mock.results[0].value
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] })
    let stuckSignal: AbortSignal | undefined
    mockedApi.fetchNews.mockImplementationOnce(({ signal }) => new Promise((_resolve, reject) => {
      stuckSignal = signal
      signal?.addEventListener("abort", () => reject(signal.reason), { once: true })
    }))
    mockedApi.fetchNews.mockResolvedValue({
      ...baseline, items: [{ ...baseline.items[0], id: 2, title: "Recovered update" }],
    })
    await act(async () => { sseEventListener?.() })
    now += 500
    await act(async () => { sseEventListener?.() })
    expect(mockedApi.fetchNews).toHaveBeenCalledTimes(2)
    now += 14_500
    await act(async () => { await vi.advanceTimersByTimeAsync(15_000) })
    expect(stuckSignal?.aborted).toBe(true)
    expect(stuckSignal?.reason.name).toBe("TimeoutError")
    expect(mockedApi.fetchNews).toHaveBeenCalledTimes(3)
    expect(result.current.items[0].title).toBe("Recovered update")
    expect(result.current.error).toBeNull()
  })
})
