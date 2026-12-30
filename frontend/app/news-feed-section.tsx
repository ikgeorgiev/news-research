"use client"

import { MouseEvent, ReactNode, RefObject, useCallback, useEffect, useState } from "react"

import { NewsItem, NewsSort } from "@/lib/types"

import { ArticleReader } from "./article-reader"
import { FeedRow } from "./feed-row"
import { formatDetailedDate } from "./page-helpers"
import { IssueIndex } from "./symbol-pills"

type NewsFeedSectionProps = {
  children?: ReactNode
  emptyState?: ReactNode
  expandedIds: Set<number>
  feedContainerRef: RefObject<HTMLElement | null>
  issues?: IssueIndex
  items: NewsItem[]
  loadMore: () => void
  loadPendingArticles: () => void
  loading: boolean
  loadingMore: boolean
  markAsRead: (item: NewsItem) => void
  markAsReadAndOpen: (item: NewsItem, event: MouseEvent) => void
  nextCursor: string | null
  onSelectSymbol?: (symbol: string) => void
  pendingNewItems: NewsItem[]
  readKeys: Set<string>
  selectedSymbol?: string
  sort?: NewsSort
  toggleRead: (item: NewsItem, event?: MouseEvent) => void
  toggleSummary: (item: NewsItem) => void
  viewMode: "list" | "full"
}

const rowOf = (item: NewsItem) => document.querySelector<HTMLElement>(`[data-news-id="${item.id}"]`)

export function NewsFeedSection({
  children,
  emptyState,
  expandedIds,
  feedContainerRef,
  issues,
  items,
  loadMore,
  loadPendingArticles,
  loading,
  loadingMore,
  markAsRead,
  markAsReadAndOpen,
  nextCursor,
  onSelectSymbol,
  pendingNewItems,
  readKeys,
  selectedSymbol,
  sort = "published",
  toggleRead,
  toggleSummary,
  viewMode,
}: NewsFeedSectionProps) {
  const [openItem, setOpenItem] = useState<NewsItem | null>(null)
  const openIndex = openItem ? items.findIndex(item => item.id === openItem.id) : -1
  // The list can have newer details of the open article. An article that left the list stays open.
  const reading = items[openIndex] ?? openItem

  const openReader = useCallback((item: NewsItem) => {
    markAsRead(item)
    setOpenItem(item)
  }, [markAsRead])

  const step = useCallback((item: NewsItem) => {
    openReader(item)
    rowOf(item)?.scrollIntoView?.({ block: "nearest" })
  }, [openReader])

  const closeReader = useCallback(() => {
    if (openItem) rowOf(openItem)?.querySelector<HTMLElement>(".headline a")?.focus({ preventScroll: true })
    setOpenItem(null)
  }, [openItem])

  const nearEnd = openIndex >= 0 && openIndex >= items.length - 2
  useEffect(() => {
    if (nearEnd && nextCursor && !loadingMore) loadMore()
    // One page each time the reader gets near the end, not one after each failed attempt.
  }, [nearEnd, nextCursor])

  return (
    <section className="feed-container" ref={feedContainerRef} aria-busy={loading || loadingMore}>
      <div className="feed-top">
        {pendingNewItems.length > 0 && (
          <button type="button" className="new-articles-banner" onClick={loadPendingArticles}>
            {pendingNewItems.length} new article{pendingNewItems.length !== 1 ? "s" : ""} available
            {" "}click to load
          </button>
        )}
        {children}
      </div>
      {!loading && items.length === 0 && (
        <div className="feed-empty-state">
          {emptyState ?? <>
            <p className="feed-empty-title">No news found</p>
            <p className="feed-empty-subtitle">
              Try adjusting your filters or switching watchlists.
            </p>
          </>}
        </div>
      )}
      {items.map(item => (
        <FeedRow
          key={item.id}
          isExpanded={viewMode === "full" || expandedIds.has(item.id)}
          isOpen={item.id === openItem?.id}
          isRead={readKeys.has(item.read_key)}
          issues={issues}
          item={item}
          onSelectSymbol={onSelectSymbol}
          openReader={openReader}
          openSource={markAsReadAndOpen}
          published={formatDetailedDate(item.published_at)}
          received={formatDetailedDate(item.first_seen_at)}
          selectedSymbol={selectedSymbol}
          sort={sort}
          toggleRead={toggleRead}
          toggleSummary={toggleSummary}
        />
      ))}

      {items.length > 0 && <div className="load-more-container">
        <button className="primary" disabled={loading || !nextCursor || loadingMore} onClick={loadMore}>
          {loadingMore ? "Loading..." : nextCursor ? "Load More" : "End of results"}
        </button>
      </div>}
      {reading && <ArticleReader
        issues={issues}
        item={reading}
        listRef={feedContainerRef}
        next={items[openIndex + 1]}
        onClose={closeReader}
        onOpen={step}
        onSelectSymbol={onSelectSymbol}
        openSource={markAsReadAndOpen}
        previous={items[openIndex - 1]}
        selectedSymbol={selectedSymbol}
      />}
    </section>
  )
}
