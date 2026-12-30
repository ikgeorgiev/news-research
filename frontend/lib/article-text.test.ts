import { afterEach, beforeEach, expect, it, vi } from "vitest"

import type { ArticleBody } from "./article-body"
import type { NewsItem } from "./types"

const globe = "https://www.globenewswire.com/news-release/2026/12/11/3420244/0/en/fund.html"
const news = (values: Partial<NewsItem> = {}): NewsItem => ({
  id: 7, read_key: "k", title: "Fund distribution", url: "https://example.com/a", source: "Example", provider: "Yahoo Finance",
  summary: "Excerpt.", published_at: "2026-12-11T12:00:00Z", first_seen_at: "2026-12-11T12:00:00Z", alert_sent_at: null,
  tickers: ["FUND"], dedupe_group: "g", reader_status: "archived", ...values,
})
const bodyOf = (item: NewsItem): ArticleBody => ({
  version: 1, article_id: item.id, wire_key: "gnw:3420244:en", title: item.title, source_url: globe, original_url: globe,
  published_at: item.published_at, blocks: [{ type: "paragraph", text: "Full text." }],
})
const answer = (item: NewsItem) => ({ ok: true, status: 200, json: async () => bodyOf(item) })
const missing = { ok: false, status: 404 }

const fetchMock = vi.fn()
let texts: typeof import("./article-text")

beforeEach(async () => {
  vi.resetModules()
  texts = await import("./article-text")
  fetchMock.mockReset()
  vi.stubGlobal("fetch", fetchMock)
})
afterEach(() => { vi.useRealTimers(); vi.unstubAllGlobals() })

it("asks once for the text of an article and keeps it", async () => {
  fetchMock.mockResolvedValue(answer(news()))
  expect(texts.knownText(news())).toBeUndefined()
  const [first, second] = await Promise.all([texts.loadText(news()), texts.loadText(news())])
  expect(first).toBe(second)
  expect(texts.knownText(news())).toBe(first)
  expect(await texts.loadText(news())).toBe(first)
  expect(fetchMock).toHaveBeenCalledExactlyOnceWith("/api/v1/news/7/body", expect.objectContaining({ method: "GET" }))
})

it("lets the server get a wire text only for an article without one", () => {
  expect(texts.textOnRequest(news({ url: globe, reader_status: null }))).toBe(true)
  expect(texts.textOnRequest(news({ url: "https://www.prnewswire.com/news-releases/fund-news-302975897.html", reader_status: null }))).toBe(true)
  for (const item of [
    news({ url: globe }),
    news({ url: globe, reader_status: "held" }),
    news({ reader_status: null }),
    news({ url: "https://www.businesswire.com/news/home/20261229669858/en/", reader_status: null }),
  ]) expect(texts.textOnRequest(item)).toBe(false)
})

it("gets a text on request with POST, never ahead of time", async () => {
  const item = news({ url: globe, reader_status: null })
  texts.preloadText(item)
  texts.preloadText(undefined)
  expect(fetchMock).not.toHaveBeenCalled()
  fetchMock.mockResolvedValue(answer(item))
  expect((await texts.loadText(item))?.blocks).toHaveLength(1)
  expect(fetchMock).toHaveBeenCalledExactlyOnceWith("/api/v1/news/7/body", expect.objectContaining({ method: "POST" }))
})

it("prepares a saved text, and a failure there leaves the next try open", async () => {
  fetchMock.mockRejectedValueOnce(new TypeError("offline")).mockResolvedValue(answer(news()))
  texts.preloadText(news())
  await vi.waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(1))
  await new Promise(resolve => setTimeout(resolve))
  expect(await texts.loadText(news())).not.toBeNull()
  expect(fetchMock).toHaveBeenCalledTimes(2)
})

it("asks again after there was no text", async () => {
  const item = news({ reader_status: null })
  fetchMock.mockResolvedValueOnce(missing).mockResolvedValue(answer(item))
  expect(await texts.loadText(item)).toBeNull()
  expect(await texts.loadText(item)).not.toBeNull()
})

it("reports a failed request, but not a text of another article", async () => {
  fetchMock.mockResolvedValueOnce({ ok: false, status: 503 })
  await expect(texts.loadText(news())).rejects.toThrow("503")
  fetchMock.mockResolvedValueOnce(answer(news({ id: 8 })))
  expect(await texts.loadText(news())).toBeNull()
  fetchMock.mockResolvedValueOnce(answer(news()))
  // The article names a different release than the saved text.
  expect(await texts.loadText(news({ url: globe.replace("3420244", "3420245") }))).toBeNull()
  expect(texts.knownText(news())).toBeUndefined()
})

it("gives up on a request that does not answer", async () => {
  vi.useFakeTimers()
  fetchMock.mockImplementation((_url, { signal }) => new Promise((_resolve, reject) => {
    signal.addEventListener("abort", () => reject(signal.reason))
  }))
  const text = texts.loadText(news())
  const result = expect(text).rejects.toThrow()
  await vi.advanceTimersByTimeAsync(8_000)
  await result
})

it("drops the oldest text once it holds many", async () => {
  for (let id = 1; id <= 101; id++) {
    fetchMock.mockResolvedValueOnce(answer(news({ id })))
    await texts.loadText(news({ id }))
  }
  expect(texts.knownText(news({ id: 1 }))).toBeUndefined()
  expect(texts.knownText(news({ id: 2 }))).toBeDefined()
  expect(texts.knownText(news({ id: 101 }))).toBeDefined()
})
