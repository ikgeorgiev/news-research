import type { NewsFilterParams, NewsIdsRequestParams } from "./api"
import type { NewsIdsResponse } from "./types"

export type ReadQueryParams = NewsFilterParams

type FetchNewsIdsPage = (params: NewsIdsRequestParams) => Promise<NewsIdsResponse>

type SetReadKeys = (updater: (previous: Set<string>) => Set<string>) => void


export function trimSet<T>(input: Set<T>, maxSize: number): Set<T> {
  if (input.size <= maxSize) return input
  const trimmed = Array.from(input).slice(input.size - maxSize)
  return new Set(trimmed)
}


export async function markReadKeysByQuery({
  params,
  fetchIds,
  setReadKeys,
  pageSize,
  maxPersistedKeys,
}: {
  params: ReadQueryParams
  fetchIds: FetchNewsIdsPage
  setReadKeys: SetReadKeys
  pageSize: number
  maxPersistedKeys: number
}): Promise<void> {
  if (maxPersistedKeys <= 0) {
    return
  }

  let cursor: string | undefined
  const collectedKeys = new Set<string>()
  const seenCursors = new Set<string>()
  try {
    for (;;) {
      const data = await fetchIds({ ...params, limit: pageSize, cursor })
      for (const key of data.read_keys) {
        collectedKeys.add(key)
        if (collectedKeys.size >= maxPersistedKeys) break
      }
      if (collectedKeys.size >= maxPersistedKeys || !data.next_cursor || !data.ids.length) break
      cursor = data.next_cursor
      if (seenCursors.has(cursor)) throw new Error("Repeated pagination cursor")
      seenCursors.add(cursor)
    }
  } finally {
    if (collectedKeys.size) {
      // Reinsert oldest first so trimming retains the newest keys, including previously read articles.
      const oldestFirst = Array.from(collectedKeys).reverse()
      setReadKeys(previous => {
        const next = new Set(previous)
        for (const key of oldestFirst) {
          next.delete(key)
          next.add(key)
        }
        return trimSet(next, maxPersistedKeys)
      })
    }
  }
}
