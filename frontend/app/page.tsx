"use client"

import { usePageController } from "./use-page-controller"
import { IssueBar } from "./issue-bar"
import { NewsFeedSection } from "./news-feed-section"
import { BellIcon } from "./page-icons"
import { ResponsiveNavigation } from "./responsive-navigation"
import { SourceMonitor } from "./source-monitor"
import { SymbolFinder } from "./symbol-finder"

export default function Page() {
  const controller = usePageController()
  const { filters, newsFeed, preferences, push, sidebar, symbols, triggerRefresh } = controller
  const { onlyPreferreds, selectedGroup, selectedIssue } = symbols
  const unnamedIssue = selectedIssue?.article_count === 0 ? selectedIssue : undefined

  return (
    <div className="deck-root">
      <ResponsiveNavigation sidebar={sidebar} />

      {/* Main Content */}
      <main className="main-content">
        <section className="filter-rack">
          <form className="news-search-form" onSubmit={filters.onSearchSubmit}>
            <input
              value={filters.searchInput}
              onChange={(event) => filters.setSearchInput(event.target.value)}
              placeholder="Search news..."
              aria-label="Search news"
            />
            <button className="primary" type="submit">Search</button>
          </form>

          <div className="news-symbol-filter">
            <SymbolFinder groups={symbols.groups} value={filters.ticker} onChange={filters.setTicker} />
            {newsFeed.tickerError ? (
              <span className="ticker-error" title={newsFeed.tickerError}>
                Ticker list unavailable
              </span>
            ) : symbols.error && !symbols.issueBySymbol.size && (
              <span className="ticker-error" title={symbols.error}>
                Preferred list unavailable
              </span>
            )}
          </div>

          <select aria-label="Filter by source" value={filters.provider} onChange={(event) => filters.setProvider(event.target.value)}>
            <option value="">All sources</option>
            {filters.providerOptions.map((item) => (
              <option key={item} value={item}>{item}</option>
            ))}
          </select>

          <select
            aria-label="Sort news"
            className="feed-order"
            value={newsFeed.sort}
            onChange={event => newsFeed.changeSort(event.target.value === "received" ? "received" : "published")}
          >
            <option value="published">Latest published</option>
            <option value="received">Recently received</option>
          </select>
          <SourceMonitor />
        </section>

        <section className="status-strip">
          <div className="status-summary">
            <span>
              {newsFeed.loading
                ? "Refreshing..."
                : `${preferences.unreadCount} Unread / ${newsFeed.totalCount} Total`}
              {newsFeed.items.length !== newsFeed.totalCount ? ` • ${newsFeed.items.length} shown` : ""}
            </span>
            {newsFeed.error && <span className="status-error">Error: {newsFeed.error}</span>}
          </div>

          {preferences.mounted && (
            <div className="status-actions">
              <button
                className="icon-button status-button"
                onClick={() => triggerRefresh("manual")}
                title="Refresh Data"
              >
                <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
                  <path d="M21.5 2v6h-6M21.34 15.57a10 10 0 1 1-.59-9.21l5.67-1.16" />
                </svg>
                Refresh
              </button>
              <button
                className={`icon-button status-button${
                  push.pushSubscribed
                    ? " status-button-active"
                    : push.pushError
                      ? " status-button-error"
                      : ""
                }`}
                onClick={push.togglePushSubscription}
                aria-pressed={push.pushSubscribed}
                title={
                  push.pushSubscribed
                    ? "Disable push notifications"
                    : "Enable push notifications"
                }
              >
                <BellIcon active={push.pushSubscribed} />
                {push.pushSubscribed ? "Push On" : push.pushError ? "Push Failed" : "Push"}
              </button>
              {push.pushError && (
                <span className="push-error-text push-error-compact" title={push.pushError}>
                  {push.pushError}
                </span>
              )}
              {push.pushScopeSelectionError && (
                <span role="alert" className="push-error-text" title={push.pushScopeSelectionError}>
                  {push.pushScopeSelectionError}
                </span>
              )}
              {push.pushScopeSyncError && (
                <span role="alert" className="push-error-text" title={push.pushScopeSyncError}>
                  {push.pushScopeSyncError}
                </span>
              )}
              <span
                className={`push-scope-badge${push.activePushScopeCount > 0 ? " push-scope-badge-active" : ""}`}
                title={
                  push.activePushScopeCount > 0
                    ? `Enabled push scopes: ${push.activePushScopeNames.join(", ")}`
                    : "No push scopes enabled"
                }
              >
                Push scopes: {push.activePushScopeCount}
              </span>
              <div className="view-mode-toggle">
                <button
                  className={`icon-button view-mode-button${preferences.viewMode === "list" ? " active" : ""}`}
                  onClick={() => preferences.setViewMode("list")}
                  aria-pressed={preferences.viewMode === "list"}
                  title="List View"
                >
                  List
                </button>
                <button
                  className={`icon-button view-mode-button${preferences.viewMode === "full" ? " active" : ""}`}
                  onClick={() => preferences.setViewMode("full")}
                  aria-pressed={preferences.viewMode === "full"}
                  title="Full View"
                >
                  Full
                </button>
              </div>
            </div>
          )}
        </section>

        <NewsFeedSection
          emptyState={unnamedIssue && <>
            <p className="feed-empty-title">No release names {unnamedIssue.symbol} yet</p>
            <button type="button" onClick={() => filters.setTicker(unnamedIssue.fund)}>
              Show {onlyPreferreds ? `all ${unnamedIssue.fund} preferreds` : `all ${unnamedIssue.fund} news`}
            </button>
          </>}
          expandedIds={preferences.expandedIds}
          feedContainerRef={newsFeed.feedContainerRef}
          issues={symbols.issueBySymbol}
          items={newsFeed.items}
          loadMore={newsFeed.loadMore}
          loadPendingArticles={newsFeed.loadPendingArticles}
          loading={newsFeed.loading}
          loadingMore={newsFeed.loadingMore}
          markAsRead={preferences.markAsRead}
          markAsReadAndOpen={preferences.markAsReadAndOpen}
          nextCursor={newsFeed.nextCursor}
          onSelectSymbol={symbols.toggle}
          pendingNewItems={newsFeed.pendingNewItems}
          readKeys={preferences.readKeys}
          selectedSymbol={filters.ticker}
          sort={newsFeed.sort}
          toggleRead={preferences.toggleRead}
          toggleSummary={preferences.toggleSummary}
          viewMode={preferences.viewMode}
        >
          {selectedGroup && (
            <IssueBar
              allLabel={onlyPreferreds ? "All preferreds" : "All news"}
              group={selectedGroup}
              selected={filters.ticker}
              onSelect={filters.setTicker}
            />
          )}
        </NewsFeedSection>
      </main>
    </div>
  )
}
