import { act, cleanup, createEvent, fireEvent, render, screen, waitFor, within } from "@testing-library/react"
import { ComponentProps, createRef } from "react"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ArticleBody, parseArticleBody } from "@/lib/article-body"
import { NewsItem } from "@/lib/types"
import { NewsFeedSection } from "./news-feed-section"

const release = "https://www.businesswire.com/news/home/20261030641475/en/"
const globe = "https://www.globenewswire.com/news-release/2026/12/11/3420244/0/en/fund.html"
let lastId = 0 // The reader keeps texts by article, so every test has its own articles.

function news(values: Partial<NewsItem> = {}): NewsItem {
  const id = ++lastId
  return { id, read_key: `r${id}`, title: `Fund news ${id}`, url: `https://example.com/${id}`, source: "Business Wire",
    provider: "FinancialContent", summary: `Excerpt ${id}.`, published_at: "2026-10-30T20:30:00Z", first_seen_at: "2026-10-30T20:30:11Z",
    alert_sent_at: null, tickers: ["BCX"], dedupe_group: `g${id}`, reader_status: "archived", ...values }
}

const cells = (texts: string[]) => texts.map(text => ({ text, header: false, colspan: 1, rowspan: 1 }))
const bodyOf = (item: NewsItem, values: Partial<ArticleBody> = {}): ArticleBody => ({
  version: 1, article_id: item.id, wire_key: "bw:20261030641475:en", title: item.title, source_url: item.url,
  original_url: release, published_at: item.published_at, blocks: [
    { type: "paragraph", text: `Full text ${item.id}.` },
    { type: "table", caption: "Distributions", rows: [cells(["Fund", "Per share"]), cells(["BCX", "$0.069700"])] },
    { type: "list", ordered: true, items: ["First", "Second"] },
    { type: "paragraph", text: '<img src=x onerror="alert(1)">' },
  ], ...values,
})
const answer = (body: ArticleBody) => ({ ok: true, status: 200, json: async () => body })
const missing = { ok: false, status: 404 }

const fetchMock = vi.fn()
beforeEach(() => {
  fetchMock.mockReset().mockResolvedValue(missing)
  vi.stubGlobal("fetch", fetchMock)
  Element.prototype.setPointerCapture = vi.fn()
})
afterEach(() => { cleanup(); vi.unstubAllGlobals(); vi.useRealTimers(); localStorage.clear() })

type Props = ComponentProps<typeof NewsFeedSection>
function renderFeed(items: NewsItem[], values: Partial<Props> = {}) {
  const props: Props = {
    items, expandedIds: new Set(), feedContainerRef: createRef(), loadMore: vi.fn(), loadPendingArticles: vi.fn(),
    loading: false, loadingMore: false, markAsRead: vi.fn(), markAsReadAndOpen: vi.fn((_item, event) => event.preventDefault()),
    nextCursor: null, onSelectSymbol: vi.fn(), pendingNewItems: [], readKeys: new Set(), toggleRead: vi.fn(), toggleSummary: vi.fn(),
    viewMode: "list", ...values,
  }
  const { rerender } = render(<NewsFeedSection {...props} />)
  return { props, update: (changes: Partial<Props>) => rerender(<NewsFeedSection {...props} {...changes} />) }
}
const headline = (item: NewsItem) => screen.getByRole("link", { name: item.title })
const open = (item: NewsItem) => fireEvent.click(headline(item))
const reader = () => screen.getByRole("dialog")
const page = () => document.querySelector(".window-page")!
const press = (key: string, target: Element = page(), values = {}) => fireEvent.keyDown(target, { key, ...values })

describe("reading an article", () => {
  it("opens over the list on a click, shows real cells, and gives the focus back", async () => {
    const item = news()
    const before = JSON.stringify(item)
    fetchMock.mockResolvedValue(answer(bodyOf(item)))
    const { props } = renderFeed([item])
    expect(fetchMock).not.toHaveBeenCalled()
    open(item)
    expect(reader()).toHaveAccessibleName(item.title)
    expect(reader()).not.toHaveAttribute("aria-modal")
    expect(await screen.findByRole("cell", { name: "$0.069700" })).toBeInTheDocument()
    expect(screen.getAllByRole("columnheader").map(cell => cell.textContent)).toEqual(["Fund", "Per share"])
    expect(screen.getByText(`Full text ${item.id}.`).tagName).toBe("P")
    expect(screen.getByRole("list")).toHaveTextContent("FirstSecond")
    expect(reader()).toHaveTextContent('<img src=x onerror="alert(1)">')
    expect(reader().querySelector("img")).toBeNull()
    expect(reader()).not.toHaveTextContent("Excerpt")
    expect(fetchMock).toHaveBeenCalledExactlyOnceWith(`/api/v1/news/${item.id}/body`, expect.objectContaining({ method: "GET" }))
    expect(props.markAsRead).toHaveBeenCalledExactlyOnceWith(item)
    expect(props.markAsReadAndOpen).not.toHaveBeenCalled()
    expect(props.toggleSummary).not.toHaveBeenCalled()
    expect(document.activeElement).toBe(page())
    expect(headline(item).closest("article")).toHaveAttribute("data-reading")
    fireEvent.click(screen.getByRole("button", { name: "Close article" }))
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument()
    expect(document.activeElement).toBe(headline(item))
    expect(headline(item).closest("article")).not.toHaveAttribute("data-reading")
    expect(JSON.stringify(item)).toBe(before)
  })

  it.each(["ctrlKey", "metaKey", "shiftKey"])("leaves a click with %s to the browser", key => {
    const item = news({ url: release })
    const { props } = renderFeed([item])
    fireEvent.click(headline(item), { [key]: true })
    expect(props.markAsReadAndOpen).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({ id: item.id, url: release }), expect.anything())
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument()
  })

  it("shows a saved text at once when it was opened before", async () => {
    const item = news()
    fetchMock.mockResolvedValue(answer(bodyOf(item)))
    renderFeed([item])
    open(item)
    await screen.findByRole("table")
    press("Escape")
    open(item)
    expect(screen.getByRole("table")).toBeInTheDocument()
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it("prepares the article under the pointer and the ones next to the open article", async () => {
    const items = [news(), news(), news({ reader_status: null }), news()]
    renderFeed(items)
    const asked = () => fetchMock.mock.calls.map(([url]) => Number(url.match(/\d+(?=\/body)/)[0]))
    fireEvent.pointerDown(headline(items[1]))
    expect(asked()).toEqual([items[1].id])
    open(items[1])
    await waitFor(() => expect(asked()).toEqual([items[1].id, items[0].id]))
  })

  it("shows the excerpt while the text loads", async () => {
    const item = news()
    let resolve: (value: unknown) => void = () => {}
    fetchMock.mockReturnValue(new Promise(done => { resolve = done }))
    renderFeed([item])
    open(item)
    expect(screen.getByRole("status")).toHaveTextContent("Loading full text…")
    expect(reader()).toHaveTextContent(`Excerpt ${item.id}.`)
    expect(screen.queryByRole("link", { name: /^Full article on/ })).not.toBeInTheDocument()
    await act(async () => resolve(answer(bodyOf(item))))
    expect(screen.getByRole("table")).toBeInTheDocument()
    expect(screen.queryByRole("status")).not.toBeInTheDocument()
    expect(reader()).not.toHaveTextContent(`Excerpt ${item.id}.`)
  })

  it("does not come back when the text arrives after closing", async () => {
    const item = news()
    let resolve: (value: unknown) => void = () => {}
    fetchMock.mockReturnValue(new Promise(done => { resolve = done }))
    renderFeed([item])
    open(item)
    press("Escape")
    await act(async () => resolve(answer(bodyOf(item))))
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument()
  })

  it("says when the text did not load and tries again", async () => {
    const item = news()
    fetchMock.mockRejectedValueOnce(new TypeError("offline")).mockResolvedValue(answer(bodyOf(item)))
    renderFeed([item])
    open(item)
    expect(await screen.findByRole("alert")).toHaveTextContent("The full text did not load.")
    expect(reader()).toHaveTextContent(`Excerpt ${item.id}.`)
    fireEvent.click(screen.getByRole("button", { name: "Try again" }))
    expect(await screen.findByRole("table")).toBeInTheDocument()
    expect(screen.queryByRole("alert")).not.toBeInTheDocument()
  })

  it.each([
    ["there is no text", () => missing],
    ["the text is of another article", (item: NewsItem) => answer(bodyOf(item, { article_id: 9999 }))],
    ["the text is of another release", (item: NewsItem) => answer(bodyOf(item, { wire_key: "bw:20261106529638:en",
      original_url: release.replace("20261030641475", "20261106529638") }))],
  ])("shows the excerpt and its source when %s", async (_case, response) => {
    const item = news({ url: release, provider: "Business Wire", summary: "The fund declared per share d" })
    fetchMock.mockResolvedValue(response(item))
    renderFeed([item])
    open(item)
    const link = await screen.findByRole("link", { name: /^Full article on Business Wire/ })
    expect(link).toHaveAttribute("href", release)
    expect(reader()).toHaveTextContent("The fund declared per share d…")
    expect(reader().querySelector(".article-meta")).toHaveTextContent(/ · Excerpt$/)
    expect(screen.queryByRole("table")).not.toBeInTheDocument()
    expect(screen.queryByRole("alert")).not.toBeInTheDocument()
  })

  it("shows a summary that holds the whole article as the article", async () => {
    const summary = "The fund declared a distribution. ".repeat(60).trim()
    const item = news({ summary })
    renderFeed([item])
    open(item)
    await waitFor(() => expect(screen.queryByRole("status")).not.toBeInTheDocument())
    const paragraphs = [...reader().querySelectorAll(".article-body > p")]
    expect(paragraphs.length).toBeGreaterThan(1)
    expect(paragraphs.map(p => p.textContent).join(" ")).toBe(summary)
    expect(reader().querySelector(".article-meta")).not.toHaveTextContent("Excerpt")
    expect(screen.queryByRole("link", { name: /^Full article on/ })).not.toBeInTheDocument()
  })

  it("names the publisher and opens its page", async () => {
    const item = news()
    fetchMock.mockResolvedValue(answer(bodyOf(item)))
    const { props } = renderFeed([item])
    open(item)
    const link = await within(reader()).findByRole("link", { name: /^Business Wire/ })
    expect(link).toHaveAttribute("href", release)
    expect(reader().querySelector(".article-meta")).toHaveTextContent(/^Business Wire via FinancialContent · /)
    expect(reader().querySelector("time")).toHaveAttribute("datetime", item.published_at)
    fireEvent.click(link)
    expect(props.markAsReadAndOpen).toHaveBeenCalledWith(expect.objectContaining({ id: item.id, url: release }), expect.anything())
  })

  it("filters the list by a symbol of the article", () => {
    const { props } = renderFeed([news()])
    open(props.items[0])
    fireEvent.click(within(reader()).getByRole("button", { name: "BCX" }))
    expect(props.onSelectSymbol).toHaveBeenCalledWith("BCX")
  })
})

describe("articles without a text here", () => {
  it.each(["expired", "held"] as const)("shows both sources at once for %s checks", reader_status => {
    const yahoo = "https://finance.yahoo.com/markets/stocks/articles/distributions-120000123.html"
    const item = news({ url: release, provider: "Business Wire", reader_status, summary: "Saved excerpt.",
      release_links: { alternate_name: "Yahoo Finance", alternate_url: yahoo, original_url: release } })
    renderFeed([item])
    expect(screen.getByRole("link", { name: `Open Business Wire: ${item.title}` })).toHaveAttribute("href", release)
    open(item)
    expect(reader()).toHaveTextContent("Saved excerpt.")
    expect(screen.queryByRole("status")).not.toBeInTheDocument()
    expect(screen.getByRole("link", { name: /^Full article on Yahoo Finance/ })).toHaveAttribute("href", yahoo)
    expect(within(reader()).getByRole("link", { name: /^Business Wire/ })).toHaveAttribute("href", release)
    expect(fetchMock).not.toHaveBeenCalled()
  })

  it.each([
    { original_url: release, alternate_url: "javascript:alert(1)" },
    { original_url: release + "other", alternate_url: "https://user@example.com/news" },
    { original_url: release.replace("641475", "641476"), alternate_url: "https://finance.yahoo.com/news/other.html" },
  ])("does not show an unsafe or wrong link: $alternate_url", pair => {
    const item = news({ url: release, reader_status: "held", release_links: { ...pair, alternate_name: "Other site" } })
    renderFeed([item])
    open(item)
    expect(screen.queryByRole("link", { name: /Other site/ })).not.toBeInTheDocument()
  })

  it("asks for a wire text only when the reader rests on its article", async () => {
    vi.useFakeTimers()
    const items = [1, 2, 3].map(n => news({ url: globe.replace("3420244", `342024${n}`), provider: "GlobeNewswire", reader_status: null }))
    renderFeed(items)
    open(items[0])
    await act(async () => { await vi.advanceTimersByTimeAsync(100) })
    press("ArrowRight")
    await act(async () => { await vi.advanceTimersByTimeAsync(249) })
    expect(fetchMock).not.toHaveBeenCalled()
    await act(async () => { await vi.advanceTimersByTimeAsync(1) })
    expect(fetchMock).toHaveBeenCalledExactlyOnceWith(`/api/v1/news/${items[1].id}/body`, expect.objectContaining({ method: "POST" }))
  })

  it("loads the text once the server has it", async () => {
    const item = news({ reader_status: null })
    const { update } = renderFeed([item])
    open(item)
    await screen.findByRole("link", { name: /^Full article on/ })
    update({ items: [{ ...item }] })
    expect(fetchMock).toHaveBeenCalledTimes(1)
    fetchMock.mockResolvedValue(answer(bodyOf(item)))
    update({ items: [{ ...item, reader_status: "archived" }] })
    expect(await screen.findByRole("table")).toBeInTheDocument()
    expect(fetchMock).toHaveBeenCalledTimes(2)
  })
})

describe("moving through the list", () => {
  it("steps with the keys and the buttons, and marks each article as read", () => {
    const items = [news(), news(), news()]
    const { props } = renderFeed(items)
    const reads = (n: number) => {
      expect(reader()).toHaveAccessibleName(items[n].title)
      expect(document.querySelectorAll("[data-reading]")).toHaveLength(1)
      expect(headline(items[n]).closest("article")).toHaveAttribute("data-reading")
      expect(document.activeElement).toBe(page())
    }
    open(items[0])
    press("ArrowLeft"); reads(0)
    press("ArrowRight"); reads(1)
    press("j"); reads(2)
    press("ArrowRight"); reads(2)
    press("k"); reads(1)
    press("ArrowLeft"); reads(0)
    expect(screen.getByRole("button", { name: "Previous article" })).toBeDisabled()
    fireEvent.click(screen.getByRole("button", { name: "Next article" })); reads(1)
    expect(vi.mocked(props.markAsRead).mock.calls.map(([item]) => item.id)).toEqual([0, 1, 2, 1, 0, 1].map(n => items[n].id))
    open(items[2]); reads(2)
    expect(screen.getByRole("button", { name: "Next article" })).toBeDisabled()
  })

  it("leaves keys alone that are meant for something else", async () => {
    const items = [news(), news()]
    fetchMock.mockResolvedValue(answer(bodyOf(items[0])))
    renderFeed(items, { children: <input aria-label="Search" /> })
    open(items[0])
    const table = (await screen.findByRole("table")).parentElement!
    press("j", screen.getByLabelText("Search"))
    press("Escape", screen.getByLabelText("Search"))
    press("ArrowRight", page(), { altKey: true })
    press("ArrowRight", page(), { shiftKey: true }) // This extends a selection.
    press("j", page(), { ctrlKey: true })
    press("ArrowRight", table) // This scrolls the table.
    expect(reader()).toHaveAccessibleName(items[0].title)
    press("j", table)
    expect(reader()).toHaveAccessibleName(items[1].title)
    press("K") // Caps Lock is on.
    expect(reader()).toHaveAccessibleName(items[0].title)
    press("Escape", headline(items[0]))
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument()
  })

  it("loads more articles near the end of the list", () => {
    const items = [news(), news(), news(), news()]
    const { props, update } = renderFeed(items, { nextCursor: "next" })
    open(items[0])
    press("j")
    expect(props.loadMore).not.toHaveBeenCalled()
    press("j")
    expect(props.loadMore).toHaveBeenCalledTimes(1)
    press("j")
    expect(props.loadMore).toHaveBeenCalledTimes(1)
    update({ items: [...items, news()], nextCursor: "after" })
    press("j")
    expect(reader()).toHaveAccessibleName(/Fund news/)
    expect(props.loadMore).toHaveBeenCalledTimes(2)
  })

  it("keeps an article open that left the list, and goes on from the top", () => {
    const items = [news(), news()]
    const { update } = renderFeed(items)
    open(items[0])
    update({ items: [items[1]] })
    expect(reader()).toHaveAccessibleName(items[0].title)
    expect(screen.getByRole("button", { name: "Previous article" })).toBeDisabled()
    press("j")
    expect(reader()).toHaveAccessibleName(items[1].title)
    update({ items: [] })
    press("Escape")
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument()
  })

  it.each([true, false])("closes with the Back button of a phone only (touch: %s)", touch => {
    const watchers: (EventTarget & { destroy: () => void })[] = []
    vi.stubGlobal("matchMedia", (query: string) => ({ matches: touch && query === "(pointer: coarse)" }))
    vi.stubGlobal("CloseWatcher", class extends EventTarget {
      destroy = vi.fn()
      constructor() { super(); watchers.push(this) }
    })
    const item = news()
    renderFeed([item])
    expect(watchers).toHaveLength(0)
    open(item)
    if (!touch) return expect(watchers).toHaveLength(0) // Esc in the search box would close it as well.
    act(() => { watchers.at(-1)!.dispatchEvent(new Event("close")) })
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument()
    for (const watcher of watchers) expect(watcher.destroy).toHaveBeenCalledTimes(1)
  })
})

describe("the window", () => {
  const head = () => reader().querySelector("header")!
  const place = () => ["left", "top", "width", "height"].map(side => reader().style.getPropertyValue(side))
  const drag = (handle: Element, x: number, y: number, button = 0) => {
    fireEvent.pointerDown(handle, { button, clientX: 100, clientY: 100, pointerId: 1 })
    fireEvent.pointerMove(handle, { clientX: 100 + x, clientY: 100 + y, pointerId: 1 })
    fireEvent(handle, new Event("lostpointercapture"))
    fireEvent.pointerMove(handle, { clientX: 900, clientY: 900, pointerId: 1 })
  }

  it("moves and changes its size, and comes back in the same place", () => {
    const item = news()
    renderFeed([item])
    open(item)
    vi.spyOn(reader(), "getBoundingClientRect").mockReturnValue({ left: 400, top: 100, width: 500, height: 400 } as DOMRect)
    drag(head(), 50, 60)
    expect(place()).toEqual(["450px", "160px", "500px", "400px"])
    drag(reader().querySelector('[data-edge="sw"]')!, -20, 30)
    expect(place()).toEqual(["380px", "100px", "520px", "430px"])
    press("Escape")
    open(item)
    expect(place()).toEqual(["380px", "100px", "520px", "430px"])
  })

  it("does not move with another mouse button or by its own buttons", () => {
    const item = news()
    renderFeed([item])
    open(item)
    const before = place()
    drag(head(), 50, 60, 2)
    drag(screen.getByRole("button", { name: "Large text" }), 50, 60)
    drag(within(head()).getByRole("link"), 50, 60)
    expect(place()).toEqual(before)
    expect(localStorage.getItem("readerWindow")).toBeNull()
  })

  it("fills the screen and goes back, also after closing", () => {
    const item = news()
    renderFeed([item])
    open(item)
    drag(head(), 50, 60)
    const before = place()
    fireEvent.click(screen.getByRole("button", { name: "Maximize window" }))
    expect(reader()).toHaveAttribute("data-full")
    drag(head(), 50, 60)
    expect(place()).toEqual(before)
    press("Escape")
    open(item)
    expect(reader()).toHaveAttribute("data-full")
    fireEvent.doubleClick(head())
    expect(reader()).not.toHaveAttribute("data-full")
    expect(place()).toEqual(before)
    fireEvent.doubleClick(screen.getByRole("button", { name: "Next article" }))
    expect(reader()).not.toHaveAttribute("data-full")
  })

  it("keeps the scroll keys on the article when another part of it is clicked", () => {
    const item = news()
    renderFeed([item])
    open(item)
    headline(item).focus()
    const click = createEvent.mouseDown(head())
    fireEvent(head(), click)
    expect(click.defaultPrevented).toBe(true)
    expect(document.activeElement).toBe(page())
    const select = createEvent.mouseDown(page())
    fireEvent(page(), select)
    expect(select.defaultPrevented).toBe(false)
  })

  it("remembers the text size", () => {
    const item = news()
    renderFeed([item])
    open(item)
    const chosen = () => screen.getByRole("group", { name: "Text size" }).querySelector('[aria-pressed="true"]')
    expect(chosen()).toHaveAccessibleName("Small text")
    fireEvent.click(screen.getByRole("button", { name: "Large text" }))
    press("Escape")
    open(item)
    expect(chosen()).toHaveAccessibleName("Large text")
    expect(reader().querySelector("article")).toHaveAttribute("data-size", "large")
  })

  it.each(["{", '"left"', '{"box":{"left":1}}'])("opens even when the saved place is broken: %s", saved => {
    localStorage.setItem("readerWindow", saved)
    localStorage.setItem("readerTextSize", "huge")
    const item = news()
    renderFeed([item])
    open(item)
    expect(reader()).toBeInTheDocument()
  })
})

describe("reader document validation", () => {
  const item = news({ id: 1634 })
  const body = bodyOf(item)
  it("accepts the expected article only", () => {
    expect(parseArticleBody(body, 1634, item.title)).not.toBeNull()
    expect(parseArticleBody(body, 1623, item.title)).toBeNull()
    expect(parseArticleBody(body, 1634, "Different release")).toBeNull()
  })
  it.each(["script", "iframe", "html"])("rejects executable block type %s", type => {
    expect(parseArticleBody({ ...body, blocks: [{ type, text: "unsafe" }] }, 1634)).toBeNull()
  })
  it.each([0, 41, Infinity, "2"])("rejects invalid spans %s", colspan => {
    const blocks = [{ type: "table", caption: "", rows: [[{ text: "x", header: false, rowspan: 1, colspan }]] }]
    expect(parseArticleBody({ ...body, blocks }, 1634)).toBeNull()
  })
  it("rejects a nonnumeric archive heading level", () => {
    expect(parseArticleBody({ ...body, blocks: [{ type: "heading", level: "02", text: "Distributions" }] }, 1634)).toBeNull()
  })
})
