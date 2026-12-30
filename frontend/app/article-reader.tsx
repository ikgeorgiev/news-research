"use client"

import { MouseEvent, RefObject, useEffect, useMemo, useState } from "react"

import { articleLink, readerLinks, stoppedCheck } from "@/lib/article-link"
import { readableParagraphs, readerBlocks, readSummary } from "@/lib/article-layout"
import { knownText, loadText, preloadText, textOnRequest } from "@/lib/article-text"
import { persistValue, readEnumValue } from "@/lib/local-storage"
import { NewsItem } from "@/lib/types"

import { ArticleContent } from "./article-content"
import { FloatingWindow } from "./floating-window"
import { formatDetailedDate } from "./page-helpers"
import { BackIcon, ForwardIcon } from "./page-icons"
import { IssueIndex, SymbolPills } from "./symbol-pills"

const SIZE_KEY = "readerTextSize"
const SIZES = ["small", "medium", "large"] as const
type TextSize = typeof SIZES[number]

const STEPS: Record<string, number> = { ArrowLeft: -1, k: -1, K: -1, ArrowRight: 1, j: 1, J: 1 }
/** Skipping past an article must not make the server ask its publisher for the text. */
const REQUEST_DELAY_MS = 250

function useArticleText(item: NewsItem) {
  const [finished, setFinished] = useState<{ id: number; failed: boolean }>()
  const [attempt, setAttempt] = useState(0)
  const text = knownText(item)
  const canLoad = !text && !stoppedCheck(item)
  useEffect(() => {
    if (!canLoad) return
    let current = true
    const finish = (failed: boolean) => { if (current) setFinished({ id: item.id, failed }) }
    const load = () => { loadText(item).then(() => finish(false), () => finish(true)) }
    const timer = textOnRequest(item) ? setTimeout(load, REQUEST_DELAY_MS) : undefined
    if (!timer) load()
    return () => { current = false; clearTimeout(timer) }
    // The list replaces its items when it refreshes. Only a new status can bring a text.
  }, [item.id, item.reader_status, attempt])
  const done = finished?.id === item.id
  return {
    text,
    loading: canLoad && !done,
    failed: canLoad && done && finished.failed,
    retry: () => { setFinished(undefined); setAttempt(attempt + 1) },
  }
}

function savedSize(): TextSize {
  try {
    return readEnumValue(SIZE_KEY, SIZES) ?? "small"
  } catch {
    return "small"
  }
}

type ArticleReaderProps = {
  issues?: IssueIndex
  item: NewsItem
  listRef: RefObject<HTMLElement | null>
  next?: NewsItem
  onClose: () => void
  onOpen: (item: NewsItem) => void
  onSelectSymbol?: (symbol: string) => void
  openSource: (item: NewsItem, event: MouseEvent) => void
  previous?: NewsItem
  selectedSymbol?: string
}

export function ArticleReader({
  issues, item, listRef, next, onClose, onOpen, onSelectSymbol, openSource, previous, selectedSymbol,
}: ArticleReaderProps) {
  const [size, setSize] = useState(savedSize)
  const { text, loading, failed, retry } = useArticleText(item)
  const blocks = useMemo(() => text && readerBlocks(text.blocks), [text])

  const link = articleLink(item, text)
  const links = readerLinks(item, text)
  const publisher = link?.original ? link.publisher : item.provider || item.source
  const summary = readSummary(item.summary)
  const excerpt = !text && !loading && summary.excerpt

  useEffect(() => { [next, previous].forEach(preloadText) }, [next, previous])

  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      const target = event.target as Element
      if (event.defaultPrevented || event.ctrlKey || event.metaKey || event.altKey || event.shiftKey) return
      if (target.closest?.("input, select, textarea, dialog")) return
      if (event.key === "Escape") return onClose()
      const step = STEPS[event.key]
      const neighbour = step && (step > 0 ? next : previous)
      if (!neighbour || (event.key.startsWith("Arrow") && target.closest?.(".article-table"))) return
      event.preventDefault()
      onOpen(neighbour)
    }
    document.addEventListener("keydown", onKeyDown)
    return () => document.removeEventListener("keydown", onKeyDown)
  }, [next, onClose, onOpen, previous])

  // The Back button of an Android phone closes the reader, not the app. On a computer this would react to Esc in a text box.
  useEffect(() => {
    const { CloseWatcher } = window as { CloseWatcher?: new () => EventTarget & { destroy: () => void } }
    const touch = window.matchMedia?.("(pointer: coarse)").matches
    const watcher = touch && CloseWatcher ? new CloseWatcher() : undefined
    watcher?.addEventListener("close", onClose)
    return () => watcher?.destroy()
  }, [onClose])

  const sourceLink = (source: { url: string; publisher: string }, className: string, label = source.publisher) => (
    <a key={source.url} className={className} href={source.url} target="_blank" rel="noopener noreferrer"
      onClick={event => openSource({ ...item, url: source.url }, event)}>
      {label} <span aria-hidden="true">↗</span>
    </a>
  )

  const tools = <>
    <button type="button" className="window-button" disabled={!previous} onClick={() => previous && onOpen(previous)}
      aria-label="Previous article" title="Previous (←)"><BackIcon /></button>
    <button type="button" className="window-button" disabled={!next} onClick={() => next && onOpen(next)}
      aria-label="Next article" title="Next (→)"><ForwardIcon /></button>
    <div className="article-sizes" role="group" aria-label="Text size">
      {SIZES.map(option => (
        <button key={option} type="button" className="window-button" data-size={option} aria-pressed={option === size}
          aria-label={`${option[0].toUpperCase()}${option.slice(1)} text`}
          onClick={() => { setSize(option); persistValue(SIZE_KEY, option) }}>A</button>
      ))}
    </div>
    {links[0] && sourceLink(links[0], "article-source")}
  </>

  return (
    <FloatingWindow labelledBy="article-title" listRef={listRef} onClose={onClose} page={item.id} tools={tools}
      title={<><strong>News</strong> {item.tickers.join(" ")}</>}>
      <article className="article" data-size={size}>
        <p className="article-meta">
          {publisher}{publisher !== item.provider && ` via ${item.provider}`}
          {" · "}<time dateTime={item.published_at}>{formatDetailedDate(item.published_at)}</time>
          {excerpt && " · Excerpt"}
        </p>
        <h1 id="article-title">{item.title}</h1>
        <SymbolPills item={item} issues={issues} selected={selectedSymbol} onSelect={onSelectSymbol} />
        <div className="article-body" data-loading={loading || undefined}>
          {blocks ? <ArticleContent blocks={blocks} /> : <>
            {readableParagraphs(summary.text).map((paragraph, n) => <p key={n}>{paragraph}</p>)}
            {loading && <p className="article-note" role="status">Loading full text…</p>}
            {failed && <p className="article-note" role="alert">
              The full text did not load. <button type="button" onClick={retry}>Try again</button>
            </p>}
            {excerpt && <div className="article-full-links">
              {links.map((source, n) => sourceLink(source, "article-full-link", n ? source.publisher : `Full article on ${source.publisher}`))}
            </div>}
          </>}
        </div>
      </article>
    </FloatingWindow>
  )
}
