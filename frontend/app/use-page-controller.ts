"use client"

import { FormEvent, MouseEvent, useCallback, useState } from "react"

import { usePushSubscription } from "@/hooks/usePushSubscription"
import type { SymbolGroup } from "@/lib/symbol-search"
import { Watchlist } from "@/lib/types"

import {
  buildNewsFilters,
  matchesNewsFilters,
  PREFERREDS_VIEW,
  STATIC_PROVIDER_OPTIONS,
} from "./page-helpers"
import { useFeedPreferences } from "./use-feed-preferences"
import { useNewsFeed } from "./use-news-feed"
import { usePreferreds } from "./use-preferreds"
import { ContextMenuState, DEFAULT_WATCHLISTS, useWatchlists } from "./use-watchlists"

export type WatchlistSidebarModel = {
  activeWatchlistId: string
  activeWatchlistName?: string
  closeContextMenu: () => void
  contextMenu: ContextMenuState
  customWatchlists: ReturnType<typeof useWatchlists>["customWatchlists"]
  handleContextDelete: (watchlistId: string) => void
  handleCreateWatchlist: ReturnType<typeof useWatchlists>["handleCreateWatchlist"]
  handleFinishRename: () => void
  handleMarkAllRead: (watchlistId: string) => void
  handleStartRename: (watchlistId: string) => void
  handleTogglePushScope: (watchlistId: string, event?: MouseEvent) => void
  handleWatchlistContextMenu: ReturnType<typeof useWatchlists>["handleWatchlistContextMenu"]
  isCreatingWatchlist: boolean
  isPushScopeEnabled: (watchlistId: string) => boolean
  newWatchlistName: string
  newWatchlistProvider: string
  newWatchlistQuery: string
  preferredUnreadCount: number
  providerOptions: string[]
  readKeys: Set<string>
  renameValue: string
  renamingWatchlistId: string | null
  selectWatchlist: (watchlistId: string, watchlist?: Watchlist) => void
  selectedTickers: Set<string>
  setIsCreatingWatchlist: (value: boolean) => void
  setNewWatchlistName: (value: string) => void
  setNewWatchlistProvider: (value: string) => void
  setNewWatchlistQuery: (value: string) => void
  setRenameValue: (value: string) => void
  setRenamingWatchlistId: (value: string | null) => void
  symbolGroups: SymbolGroup[]
  togglePushScope: (watchlistId: string) => void
  toggleTickerSelection: (symbol: string) => void
  trackedUnreadItems: ReturnType<typeof useFeedPreferences>["trackedUnreadItems"]
  unreadCount: number
}

export function usePageController() {
  const [ticker, setTicker] = useState("")
  const [provider, setProvider] = useState("")
  const [searchInput, setSearchInput] = useState("")
  const [searchQuery, setSearchQuery] = useState("")

  // Choosing the current symbol in the news again shows everything.
  const toggleTicker = useCallback((symbol: string) => setTicker(current => current === symbol ? "" : symbol), [])

  const syncFiltersToWatchlist = (watchlist?: Watchlist) => {
    const nextProvider = watchlist?.provider || ""
    const nextQuery = watchlist?.q || ""
    setTicker("")
    setProvider(nextProvider)
    setSearchQuery(nextQuery)
    setSearchInput(nextQuery)
  }

  const watchlists = useWatchlists({
    onSelectWatchlist: syncFiltersToWatchlist,
  })

  const newsFeed = useNewsFeed({
    activeWatchlist: watchlists.activeWatchlist,
    activeWatchlistId: watchlists.activeWatchlistId,
    provider,
    searchQuery,
    ticker,
  })

  const symbols = usePreferreds(newsFeed.tickers, newsFeed.totalCount)
  const onlyPreferreds = watchlists.activeWatchlistId === PREFERREDS_VIEW
  const selectedIssue = symbols.issueBySymbol.get(ticker)
  const selectedGroup = symbols.groups.find(group => group.fund === (selectedIssue?.fund ?? ticker))

  const preferences = useFeedPreferences({
    globalTrackedReadKeys: newsFeed.globalTrackedReadKeys,
    items: newsFeed.items,
    pendingNewItems: newsFeed.pendingNewItems,
    totalCount: newsFeed.totalCount,
  })

  const push = usePushSubscription({
    customWatchlists: watchlists.customWatchlists,
    mounted: preferences.mounted,
  })

  const handleTogglePushScope = (watchlistId: string, event?: MouseEvent) => {
    event?.preventDefault()
    event?.stopPropagation()
    push.togglePushScope(watchlistId)
  }

  const onSearchSubmit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault()
    setSearchQuery(searchInput.trim())
  }

  const handleMarkAllRead = (watchlistId: string) => {
    watchlists.closeContextMenu()

    const watchlist = watchlists.customWatchlists.find((item) => item.id === watchlistId)
    if (!watchlist && !DEFAULT_WATCHLISTS.some(view => view.id === watchlistId)) return
    const params = watchlistId === watchlists.activeWatchlistId
      ? newsFeed.filters
      : buildNewsFilters(watchlistId, watchlist)

    preferences.markReadByQuery(params)
      .catch(() => {
        const matchingKeys = preferences.trackedUnreadItems
          .filter((item) => matchesNewsFilters(item, params))
          .map((item) => item.read_key)
        preferences.addReadKeys(matchingKeys)
      })
  }

  const sidebar: WatchlistSidebarModel = {
    activeWatchlistId: watchlists.activeWatchlistId,
    activeWatchlistName: watchlists.activeWatchlist?.name,
    closeContextMenu: watchlists.closeContextMenu,
    contextMenu: watchlists.contextMenu,
    customWatchlists: watchlists.customWatchlists,
    handleContextDelete: watchlists.handleContextDelete,
    handleCreateWatchlist: watchlists.handleCreateWatchlist,
    handleFinishRename: watchlists.handleFinishRename,
    handleMarkAllRead,
    handleStartRename: watchlists.handleStartRename,
    handleTogglePushScope,
    handleWatchlistContextMenu: watchlists.handleWatchlistContextMenu,
    isCreatingWatchlist: watchlists.isCreatingWatchlist,
    isPushScopeEnabled: push.isPushScopeEnabled,
    newWatchlistName: watchlists.newWatchlistName,
    newWatchlistProvider: watchlists.newWatchlistProvider,
    newWatchlistQuery: watchlists.newWatchlistQuery,
    preferredUnreadCount: symbols.preferredReadKeys.filter(key => !preferences.readKeys.has(key)).length,
    providerOptions: STATIC_PROVIDER_OPTIONS,
    readKeys: preferences.readKeys,
    renameValue: watchlists.renameValue,
    renamingWatchlistId: watchlists.renamingWatchlistId,
    selectWatchlist: watchlists.selectWatchlist,
    selectedTickers: watchlists.selectedTickers,
    setIsCreatingWatchlist: watchlists.setIsCreatingWatchlist,
    setNewWatchlistName: watchlists.setNewWatchlistName,
    setNewWatchlistProvider: watchlists.setNewWatchlistProvider,
    setNewWatchlistQuery: watchlists.setNewWatchlistQuery,
    setRenameValue: watchlists.setRenameValue,
    setRenamingWatchlistId: watchlists.setRenamingWatchlistId,
    symbolGroups: symbols.groups,
    togglePushScope: push.togglePushScope,
    toggleTickerSelection: watchlists.toggleTickerSelection,
    trackedUnreadItems: preferences.trackedUnreadItems,
    unreadCount: preferences.unreadCount,
  }

  return {
    filters: {
      onSearchSubmit,
      provider,
      providerOptions: STATIC_PROVIDER_OPTIONS,
      searchInput,
      setProvider,
      setSearchInput,
      setTicker,
      ticker,
    },
    newsFeed,
    preferences,
    push,
    sidebar,
    symbols: {
      error: symbols.error,
      groups: onlyPreferreds ? symbols.groups.filter(group => group.issues.length) : symbols.groups,
      issueBySymbol: symbols.issueBySymbol,
      onlyPreferreds,
      selectedGroup: selectedGroup?.issues.length ? selectedGroup : undefined,
      selectedIssue,
      toggle: toggleTicker,
    },
    triggerRefresh: newsFeed.triggerRefresh,
  }
}
