import { buildApiUrl } from "./api-base"
import { ArticleBody, parseArticleBody } from "./article-body"
import { itemWireLink, originalWireLink } from "./article-link"
import type { NewsItem } from "./types"

const TIMEOUT_MS = 8_000
const KEPT_TEXTS = 100
const texts = new Map<number, ArticleBody>()
const requests = new Map<number, Promise<ArticleBody | null>>()

/** The server can get the text of these from their own page, once, when they are opened. */
export function textOnRequest(item: NewsItem): boolean {
  return !item.reader_status && ["PR Newswire", "GlobeNewswire"].includes(originalWireLink(item.url)?.publisher ?? "")
}

/** A text that is already in this tab. A saved text never changes. */
export function knownText(item: NewsItem): ArticleBody | undefined {
  return texts.get(item.id)
}

async function requestText(item: NewsItem): Promise<ArticleBody | null> {
  const abort = new AbortController()
  const timeout = setTimeout(() => abort.abort(), TIMEOUT_MS)
  try {
    const response = await fetch(buildApiUrl(`/api/v1/news/${item.id}/body`), {
      method: textOnRequest(item) ? "POST" : "GET", signal: abort.signal,
    })
    if (response.status === 404) return null
    if (!response.ok) throw new Error(`Article text failed: ${response.status}`)
    return parseArticleBody(await response.json(), item.id, item.title, itemWireLink(item)?.wireKey)
  } finally {
    clearTimeout(timeout)
  }
}

/** The full text, or null when there is none. Calls for the same article share one request. */
export function loadText(item: NewsItem): Promise<ArticleBody | null> {
  const known = texts.get(item.id)
  if (known) return Promise.resolve(known)
  let request = requests.get(item.id)
  if (!request) {
    request = requestText(item).then(body => {
      if (body) texts.set(item.id, body)
      if (texts.size > KEPT_TEXTS) texts.delete(texts.keys().next().value!)
      return body
    }).finally(() => requests.delete(item.id))
    requests.set(item.id, request)
  }
  return request
}

/** Get a saved text ready before it is opened. This never makes the server contact a publisher. */
export function preloadText(item?: NewsItem): void {
  if (item?.reader_status === "archived") loadText(item).catch(() => { /* Opening it tries again. */ })
}
