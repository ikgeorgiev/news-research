"use client"

import { MouseEvent, RefObject, useState } from "react"

import { NewsItem, NewsSort } from "@/lib/types"

import { CheckIcon } from "./page-icons"
import { ArticleSummary } from "./article-summary"
import { ArticleReader } from "./article-reader"
import { articleLink } from "@/lib/article-link"
import { formatDetailedDate } from "./page-helpers"

type NewsFeedSectionProps = {
  expandedIds: Set<number>
  feedContainerRef: RefObject<HTMLElement | null>
  items: NewsItem[]
  loadMore: () => void
  loadPendingArticles: () => void
  loading: boolean
  loadingMore: boolean
  markAsRead: (item: NewsItem) => void
  markAsReadAndOpen: (item: NewsItem, event: MouseEvent) => void
  nextCursor: string | null
  pendingNewItems: NewsItem[]
  readKeys: Set<string>
  sort?: NewsSort
  toggleRead: (item: NewsItem, event?: MouseEvent) => void
  toggleSummary: (item: NewsItem) => void
  viewMode: "list" | "full"
}

export function NewsFeedSection({
  expandedIds,
  feedContainerRef,
  items,
  loadMore,
  loadPendingArticles,
  loading,
  loadingMore,
  markAsRead,
  markAsReadAndOpen,
  nextCursor,
  pendingNewItems,
  readKeys,
  sort = "published",
  toggleRead,
  toggleSummary,
  viewMode,
}: NewsFeedSectionProps) {
  const [readingItem, setReadingItem] = useState<NewsItem | null>(null)
  const openReader = (item: NewsItem) => {
    markAsRead(item)
    setReadingItem(item)
  }
  return (
    <section className="feed-container" ref={feedContainerRef} aria-busy={loading || loadingMore}>
      {pendingNewItems.length > 0 && (
        <button type="button" className="new-articles-banner" onClick={loadPendingArticles}>
          {pendingNewItems.length} new article{pendingNewItems.length !== 1 ? "s" : ""} available
          {" "}click to load
        </button>
      )}
      {!loading && items.length === 0 && (
        <div className="feed-empty-state">
          <p className="feed-empty-title">No news found</p>
          <p className="feed-empty-subtitle">
            Try adjusting your filters or switching watchlists.
          </p>
        </div>
      )}
      {items.map((item) => {
        const isRead = readKeys.has(item.read_key)
        const isExpanded = viewMode === "full" || expandedIds.has(item.id)
        const excerpt = item.reader_status === "held" && !!item.summary
        const link = articleLink(item)
        const safeItemUrl = link?.url
        const category = item.provider === "GlobeNewswire"
          ? item.source.match(/^GlobeNewswire - (?:Industry News on )?(Investment Services|Financials|Management Statements)$/)?.[1]
          : undefined

        return (
          <article key={item.id} data-news-id={item.id} className={`feed-row-wrapper ${isRead ? "read" : "unread"}`}>
            <div className="feed-row" onClick={() => toggleSummary(item)}>
              <div className="main-col">
                <div className="headline-content">
                  <div className="headline">
                    <a
                      href={safeItemUrl ?? "#"}
                      target="_blank"
                      rel="noreferrer"
                      aria-disabled={!safeItemUrl}
                      title={link ? `Open ${link.publisher}` : undefined}
                      onClick={(event) => markAsReadAndOpen({ ...item, url: safeItemUrl ?? "" }, event)}
                    >
                      {item.title}
                    </a>
                  </div>
                </div>
                <div className="metadata-row">
                  <div className="source-and-tickers">
                    <span className="source" title={link?.original && item.provider !== link.publisher ? `${link.publisher} · received via ${item.provider}` : item.provider}>
                      {item.provider}
                      {category && <span className="source-origin"> · {category}</span>}
                      {link?.original && item.provider !== link.publisher && <span className="source-origin"> · {link.publisher}</span>}
                    </span>
                    <div className="ticker-rack">
                      {item.tickers.length > 0 ? (
                        item.tickers.map((ticker) => (
                          <span key={ticker} className="ticker-pill">
                            {ticker}
                          </span>
                        ))
                      ) : (
                        <span className="ticker-pill">GENERAL</span>
                      )}
                    </div>
                  </div>
                  <ArticleTime item={item} sort={sort} />
                </div>
              </div>

              <div className="actions">
                <button className="feed-reader-button"
                  title={excerpt ? "Full article check on hold. Read the saved excerpt." : "Read in app"}
                  aria-label={`${excerpt ? "Read excerpt" : "Read in app"}: ${item.title}`} onClick={event => {
                  event.stopPropagation()
                  openReader(item)
                }}>{excerpt ? "Excerpt" : "Read"}</button>
                <button
                  className="icon-button"
                  title={isRead ? "Mark as unread" : "Mark as read"}
                  onClick={(event) => toggleRead(item, event)}
                >
                  <CheckIcon />
                </button>
              </div>
            </div>

            {isExpanded && (
              <div className="feed-row-details">
                <ArticleSummary item={item} openArticle={markAsReadAndOpen} openReader={openReader} />
                <p>
                  <strong>Published</strong> {formatDetailedDate(item.published_at)}
                </p>
                <p>
                  <strong>Received</strong> {formatDetailedDate(item.first_seen_at)}
                </p>
                <p>
                  <strong>First alert recorded</strong>{" "}
                  {item.alert_sent_at ? formatDetailedDate(item.alert_sent_at) : "None"}
                </p>
              </div>
            )}
          </article>
        )
      })}

      {(!loading || items.length > 0) && <div className="load-more-container">
        <button className="primary" disabled={loading || !nextCursor || loadingMore} onClick={loadMore}>
          {loadingMore ? "Loading..." : nextCursor ? "Load More" : "End of results"}
        </button>
      </div>}
      {readingItem && <ArticleReader key={readingItem.id} item={readingItem} openArticle={markAsReadAndOpen} onClose={() => setReadingItem(null)} />}
    </section>
  )
}

const shortDate = new Intl.DateTimeFormat("en-US", { month: "short", day: "numeric" })

function ArticleTime({ item, sort }: { item: NewsItem; sort: NewsSort }) {
  const received = sort === "received"
  const primary = received ? item.first_seen_at : item.published_at
  const secondary = received ? item.published_at : item.first_seen_at
  const delay = Date.parse(item.first_seen_at) - Date.parse(item.published_at)
  const title = "Published " + formatDetailedDate(item.published_at) + "\nReceived " + formatDetailedDate(item.first_seen_at)
  return (
    <span className="stamp" title={title}>
      {delay >= 86_400_000 && (
        <time className="arrival-note" dateTime={secondary}>
          {received ? "Published " : "Received "}{shortDate.format(new Date(secondary))}
        </time>
      )}
      <time dateTime={primary}>
        {received ? "Received " : delay >= 86_400_000 ? "Published " : <span className="sr-only">Published </span>}
        {formatDetailedDate(primary)}
      </time>
    </span>
  )
}
