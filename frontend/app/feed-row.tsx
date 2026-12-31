import { memo, MouseEvent } from "react"

import { articleLink } from "@/lib/article-link"
import { preloadText } from "@/lib/article-text"
import { NewsItem, NewsSort } from "@/lib/types"

import { ArticleSummary } from "./article-summary"
import { formatDetailedDate } from "./page-helpers"
import { CheckIcon, ExternalIcon } from "./page-icons"
import { IssueIndex, SymbolPills } from "./symbol-pills"

type FeedRowProps = {
  isExpanded: boolean
  isOpen: boolean
  isRead: boolean
  issues?: IssueIndex
  item: NewsItem
  onSelectSymbol?: (symbol: string) => void
  openReader: (item: NewsItem) => void
  openSource: (item: NewsItem, event: MouseEvent) => void
  published: string
  received: string
  selectedSymbol?: string
  sort: NewsSort
  toggleRead: (item: NewsItem, event?: MouseEvent) => void
  toggleSummary: (item: NewsItem) => void
}

/** One article of the list. It redraws only when something in it changes. */
export const FeedRow = memo(function FeedRow({
  isExpanded, isOpen, isRead, issues, item, onSelectSymbol, openReader, openSource, published, received,
  selectedSymbol, sort, toggleRead, toggleSummary,
}: FeedRowProps) {
  const link = articleLink(item)
  // FinanzNachrichten has a page of its own for each release of another wire.
  const wire = link?.original ? link.publisher : item.provider === "FinanzNachrichten" ? item.source : undefined
  const publisher = wire !== item.provider ? wire : undefined
  const category = item.provider === "GlobeNewswire"
    ? item.source.match(/^GlobeNewswire - (?:Industry News on )?(Investment Services|Financials|Management Statements)$/)?.[1]
    : undefined

  return (
    <article data-news-id={item.id} data-reading={isOpen || undefined} className={`feed-row-wrapper ${isRead ? "read" : "unread"}`}>
      <div className="feed-row" onClick={() => toggleSummary(item)}>
        <div className="main-col">
          <div className="headline-content">
            <div className="headline">
              <a
                href={link?.url ?? "#"}
                target="_blank"
                rel="noreferrer"
                onPointerDown={() => preloadText(item)}
                onClick={event => {
                  // With Ctrl, Shift or Cmd the browser opens the publisher's page.
                  if (link && (event.ctrlKey || event.metaKey || event.shiftKey)) return openSource({ ...item, url: link.url }, event)
                  event.preventDefault()
                  event.stopPropagation()
                  openReader(item)
                }}
              >
                {item.title}
              </a>
            </div>
          </div>
          <div className="metadata-row">
            <div className="source-and-tickers">
              <span className="source" title={publisher ? `${publisher} · received via ${item.provider}` : item.provider}>
                {item.provider}
                {category && <span className="source-origin"> · {category}</span>}
                {publisher && <span className="source-origin"> · {publisher}</span>}
              </span>
              <SymbolPills item={item} issues={issues} selected={selectedSymbol} onSelect={onSelectSymbol} />
            </div>
            <ArticleTime item={item} published={published} received={received} sort={sort} />
          </div>
        </div>

        <div className="actions">
          {link && <a
            className="icon-button"
            href={link.url}
            target="_blank"
            rel="noreferrer"
            title={`Open ${link.publisher}`}
            aria-label={`Open ${link.publisher}: ${item.title}`}
            onClick={event => openSource({ ...item, url: link.url }, event)}
          >
            <ExternalIcon />
          </a>}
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
          <ArticleSummary item={item} openArticle={openSource} openReader={openReader} />
          <p>
            <strong>Published</strong> {published}
          </p>
          <p>
            <strong>Received</strong> {received}
          </p>
          <p>
            <strong>First alert recorded</strong>{" "}
            {item.alert_sent_at ? formatDetailedDate(item.alert_sent_at) : "None"}
          </p>
        </div>
      )}
    </article>
  )
})

const shortDate = new Intl.DateTimeFormat("en-US", { month: "short", day: "numeric" })

function ArticleTime({ item, published, received, sort }: Pick<FeedRowProps, "item" | "published" | "received" | "sort">) {
  const byArrival = sort === "received"
  const primary = byArrival ? item.first_seen_at : item.published_at
  const secondary = byArrival ? item.published_at : item.first_seen_at
  const delay = Date.parse(item.first_seen_at) - Date.parse(item.published_at)
  return (
    <span className="stamp" title={`Published ${published}\nReceived ${received}`}>
      {delay >= 86_400_000 && (
        <time className="arrival-note" dateTime={secondary}>
          {byArrival ? "Published " : "Received "}{shortDate.format(new Date(secondary))}
        </time>
      )}
      <time dateTime={primary}>
        {byArrival ? "Received " : delay >= 86_400_000 ? "Published " : <span className="sr-only">Published </span>}
        {byArrival ? received : published}
      </time>
    </span>
  )
}
