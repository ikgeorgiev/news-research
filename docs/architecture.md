# Architecture & Operations Notes

Detailed implementation notes for the CEF News Feed ingestion pipeline, reader archives, real-time delivery, optional discovery workers, and observability.

## Ingestion & Scheduling

- **Asked right after each minute:** Fund releases come out at whole minutes, so every feed has its own seconds after the minute (`FeedDef.seconds` in `app/sources.py`, `next_look` in `app/release_clock.py`). See [Release timing](#release-timing). `INGEST_COOLDOWN_SECONDS` stays the shortest pause between two polls of the same job. After a start every feed is asked at once.
- **Independent source schedules:** `SourceCoordinator` schedules each enabled wire source on its own within `INGESTION_MAX_WORKERS`, preserving per-feed/source controls. Feeds of one source that are asked at different seconds run as separate jobs. The feeds of one job run serially, and a feed that fails unexpectedly does not stop the feeds after it. When `INGESTION_PARALLEL_YAHOO=true`, Yahoo chunks schedule independently within the same worker budget, with due wire jobs prioritized over queued Yahoo chunks.
- **One owner:** On PostgreSQL the coordinator holds an advisory lock for its lifetime, so a second copy of the app never polls the same feeds. SQLite has no such lock and polls one source at a time.
- **Plan refresh & maintenance:** Source plans refresh every `SOURCE_PLAN_REFRESH_SECONDS` (default `30`). Maintenance tasks (post-ingestion remaps, stale revalidation, raw-feed pruning, and poll compaction) run on a single worker every `INGESTION_MAINTENANCE_SECONDS` (default `60`).
- **HTTP transport & caching:** The backend uses a shared `httpx.Client` (HTTP/2 + connection pooling) with conditional GET (`ETag` / `Last-Modified`). HTTP cache validators advance only after response processing finishes so a mid-feed database failure retains earlier commits while allowing unprocessed entries to be retried.
- **Unchanged items:** `app/settled_entries.py` remembers, in memory and per feed, the items each poll finished. Later polls skip an item while its feed text, the ticker registry, the feed policy and its attachment to an article stay the same. An item is checked again when any of those change, when its page retry is due, when another source publishes its exact URL, after one hour, and after a restart. Attached rows seen again in another feed refresh `fetched_at` at most once a day.
- **PostgreSQL JIT:** Connections made with `get_engine_kwargs` set `jit=off`, because compiling the feed queries takes longer than running them. To turn it back on, add `?options=-c%20jit%3Don` to `DATABASE_URL`.
- **Language filtering:** Entries with an explicit non-English language signal (RSS metadata, Business Wire `/news/home/<id>/<lang>` URLs/GUIDs, GlobeNewswire `/news-release/.../<lang>/` URLs, or unambiguous locale path prefixes) are skipped across all sources before persistence or page fetches. Entries without language metadata are kept.
- **Lock ordering:** Entry transactions release article/raw deduplication locks before moving to the next entry to avoid deadlocks when overlapping feeds list articles in opposite orders.

### Release timing

All 460 fund releases of the 120 days before 30 December 2026 carry a whole minute as their time, most of them a multiple of five. What decides the delay is when the publisher shows the release, how long its server keeps an old copy of the page, and when the app asks.

| Source | A release is there | Old copies | Asked at second |
| --- | --- | --- | --- |
| Business Wire, FinancialContent listing | 2 to 5 s after its minute | none | 4, 8 |
| Business Wire, MarketMinute listing | 10 to 60 s | none | 22, 45 |
| Business Wire, own feeds | up to 5 minutes | 5 minutes | 15 |
| PR Newswire, own list | 4 to 10 s, one in five later in that minute | 10 minutes per address | 6, 14, 26, 44 |
| PR Newswire, feeds | up to 10 minutes | 10 minutes | 30 |
| GlobeNewswire, feeds | mostly 45 to 75 s | 1 minute per address | 57 (RSS), 17 (Atom) |
| Other republisher listings | minutes | none | 20 |
| Yahoo Finance | minutes | none | every 20 s, batches spread evenly |

- **PR Newswire's list:** `app/prnewswire_list.py` reads the public [list of all releases](https://www.prnewswire.com/news-releases/news-releases-list/). Its server keeps each address for up to 10 minutes. The page accepts an hour and a day, and a day in the future returns the newest releases whatever the hour. The app takes 48 such addresses in turn, so it never asks for the same one twice within 10 minutes and always gets a new page. The list carries every company's news, so only releases that name a covered fund are saved (`split_fund_releases`), and law-firm notices are left out. No page is opened for the others. The list shows the first words of a release. When a feed brings the full summary later, it replaces the short text.
- **GlobeNewswire's feeds:** Public Companies and Investment Services carry nearly all fund releases, so they are asked twice a minute, once as RSS and once as Atom. Both forms hold the same releases and links. The site keeps a copy of each address for a minute and accepts it in capital or small letters, so every minute the app uses the other spelling. Atom also gives the second of publication, which is dropped so that both copies of an entry stay equal.
- **Connections:** PR Newswire, GlobeNewswire and Business Wire keep a connection open for more than a minute, so the next look needs no name lookup and no handshake (`app/http_client.py`). A connection that the site has closed is replaced at once. In Docker the backend does not ask for IPv6 addresses (`dns_opt` in `docker-compose.yml`), because some routers need a second or more to answer that question.
- **One missed look:** After a failure a feed pauses for 10 to 30 seconds, so usually only that look is lost. A FinancialContent or MarketMinute listing is asked again at its next planned second. After repeated 404 responses the pause grows to 1, 2, 4 and 8 minutes, and the sixth in a row holds the route.

## Ticker Extraction, Enrichment & Retries

- **Tiered extraction:** Matching combines context, exchange-qualified labels (including parenthesized exchange groups), parentheticals, inline fund tables, validated tokens, and confidence scoring against per-symbol validation keywords (auto-generated from sponsor brand + fund name, overridable in `data/cef_tickers.csv`). A fund name of three or more words can match a headline by itself. A two-word name such as "Korea Fund" matches only as a complete legal name ("Korea Fund, Inc.") that opens the headline or follows "The". Numbered funds stay separate, so "Income Strategy Fund II" never matches "Income Strategy Fund".
- **Feed-first prioritization:** For sources with page fallback (Business Wire, PR Newswire, GlobeNewswire), entries with sufficient feed-level ticker evidence commit first before slower page lookups run.
- **Body extraction cache:** Successful `trafilatura` extractions are cached by HTML digest (up to 128 entries / 16 MiB); changed HTML reparses and failed extractions remain retryable. Ticker validation still runs against current keywords on every call.
- **Page-lookup budgets & pending retries:** Capped page lookups (e.g., Business Wire strict finance feed: 3 uncached lookups per poll; GlobeNewswire configurable via `GLOBENEWSWIRE_SOURCE_PAGE_MAX_FETCHES_PER_FEED`) retain retry state on the saved raw item when pages are unavailable or deferred. Up to three due retries per feed are reconsidered even on HTTP 304 or after items leave the feed, backing off from 1 minute to 1 hour. With at least two lookup slots, due retries leave one slot for unresolved current-feed items.
- **Post-commit full-page coverage queue:** Accepted wire articles that committed from feed metadata alone enqueue one full-page coverage job in `article_enrichment` (migration `20261027_0003`). `ArticleEnrichmentWorker` checks up to 3 due jobs every 5 seconds without holding DB locks across HTTP requests, adds any newly discovered ticker mappings without removing existing ones, and emits a zero-count `new_articles` SSE refresh when mappings are added. Disable with `POSTCOMMIT_ENRICHMENT_ENABLED=false`.

### Business Wire page access

RSS polling, ticker matches and reader archives are independent. A held or expired `article_enrichment` job belongs to a saved headline. The Sources panel separates 403 refusals, redirects, other holds and expired checks. The worker stops page attempts after 12 attempts or one day. It skips up to 32 expired rows in a claim, locking one row at a time with [SKIP LOCKED](https://www.postgresql.org/docs/16/sql-select.html#SQL-FOR-UPDATE-SHARE). A pending refresh for committed ticker changes remains deliverable regardless of age or page attempts.

The news API reports `reader_status` as `archived` when a saved body exists. Otherwise a stopped page check reports `held` or `expired`. All other rows return null. An unarchived Business Wire release can include `release_links` with the original and a second reading option. The API looks up links in batches only for affected rows. It never follows them or changes saved article attribution, source holds or alert state.

An alternate feed link must already belong to the same article and match its exact headline and publication time. FinancialContent and MarketMinute copies must also match the English wire ID. Reviewed issuer publications and alternate copies in [businesswire_links.json](../data/businesswire_links.json) take priority. Each key is the public wire ID and language. Verify the issuer, title, release date and any explicit wire citation before adding a URL. Only approved HTTPS hosts and article paths are accepted. Restart after editing the file. The coverage counts `archived` and `linked` refer to held checks. `expired_archived` and `expired_linked` cover expired ones. Linked counts include only articles without a local archive, and do not guarantee that the third-party page remains available.

Automatic redirects remain disabled. For a new [307 response](https://www.rfc-editor.org/rfc/rfc9110.html#section-15.4.8), one canonical slug change is allowed only on the same HTTPS Business Wire host, release ID and language. This rechecks the live lease and host limits, counts both requests and excludes query strings, credentials, ports and redirect chains. An explicit wait stops the hop. [Access refusals](https://www.rfc-editor.org/rfc/rfc9110.html#section-15.5.4) stay recorded across restarts. Earlier holds have no trusted redirect target and are never automatically replayed.

## Fund Preferreds

- **List:** `data/fund_preferreds.csv` is read directly, and again when it changes. A broken file keeps the last good list. The database stores only the links (`article_preferreds`) and which version of the list each fund's saved articles were matched with (`preferred_scans`). Both come from migration `20261229_0011`.
- **Matching:** A release belongs to a series only when its text names it: by symbol in any common spelling (`GAB Pr K`, `GABPRK`, `GAB-K`), by series and rate (`5.00% Series K`), or by rate and type (`5.00% Notes due 2027`). Only series of funds already matched to the release count. Issuers often open with all their symbols, as in "(NasdaqGS: OXLC, OXLCL, OXLCN)". That names the company, so those symbols are ignored. When several series fit, none is linked. "Preferred Stock" without a series counts only for a fund with a single preferred, and only until it matures. A headline about preferreds or notes in general links the release to the fund's own symbol. That adds it to the Preferreds view without naming a series.
- **When:** Articles are matched on arrival, and again when a page lookup, a saved reader body or another fund match adds information. These steps only add links. When the list or `MATCHER_VERSION` changes, the maintenance worker matches the saved articles of the affected funds again. It uses saved text only and sends no alerts for them.
- **Filters and alerts:** `ticker` accepts funds and preferreds together, and `preferreds=true` returns releases with any of these links. Watchlist scopes accept the same symbols. The push scope `include_preferreds` covers the same releases as `preferreds=true`. Notifications name the series after the funds.
- **Counts:** `/preferreds` counts all saved releases of a series. The page loads the list again when the number of saved releases changes.

## Reader Archives

- **Immutable database archives:** After an article transaction and notification commit, validated publisher HTML bodies are normalized into inert JSON blocks (paragraphs, headings, lists, tables) and persisted once in PostgreSQL (`article_bodies`, migration `20261210_0007`, max 1 MiB, `ON CONFLICT DO NOTHING`). Legacy on-disk exports in `data/article-bodies/` can be imported idempotently with `backend/scripts/import_article_bodies.py`.
- **Backend-served API:** The in-app reader fetches `GET /api/v1/news/{id}/body`, which reads from `article_bodies` and validates the schema, article ID, wire key, and bounds without issuing any outbound publisher HTTP requests.
- **On request:** Articles that were already old when first seen have no archive. For a PR Newswire or GlobeNewswire article without one, the reader sends `POST /api/v1/news/{id}/body` once the article has been open for a quarter of a second. The backend requests the publisher's page through the same cache and limits as the workers, saves the body and returns it. This sends no alert. Nothing is requested while the scheduler, post-commit enrichment or that source is off. Business Wire refuses most page requests, so its articles are not requested this way.

## Feed order

`/news` and `/news/ids` accept `sort=published` (default) or `sort=received` (first observation). Both follow the same [timestamp and ID ordering](https://docs.gitlab.com/development/database/pagination_performance_guidelines/), descending. Each cursor carries the matching timestamp field plus the article ID. Old publication cursors remain valid. A cursor for the wrong mode or an invalid cursor returns HTTP 400. Start again without a cursor after changing filters or order. The `from` and `to` bounds always refer to publication. The live feed compares the same timestamp down to microseconds and resets pending items and older pages when the order changes.

## Real-Time Delivery & Push Notifications

[PostgreSQL sequence values](https://www.postgresql.org/docs/16/functions-sequence.html) are allocated before a transaction commits. An older article can also become a watchlist match after enrichment. The dispatcher checks all matching articles for a missing `(subscription_id, article_id)` receipt. The unique key covers overlapping scopes. A browser receives at most `PUSH_MAX_PER_CYCLE` distinct articles per delivery. The subscription row is locked while sending and saving the result.

Migration `20261228_0010` adds `push_receipts` and `receipts_initialized`. Under the row lock, the first dispatch or edit imports the previous per-scope cutoffs as a baseline for existing matches. Its null `sent_at` records suppression of history. Pending articles above the old cutoffs remain eligible. Already missed historical alerts cannot be identified reliably. Enabling or broadening a watchlist establishes a baseline for newly included history while preserving pending matches. The old `last_notified_json` counters remain for compatibility only.

A non-null receipt time records acceptance by the push service. [Web Push](https://www.rfc-editor.org/rfc/rfc8030.html) cannot establish that the user saw the notification. A crash between service acceptance and the database commit can cause a repeat. Failed sends leave articles eligible while the subscription remains active. [NOTIFY](https://www.postgresql.org/docs/16/sql-notify.html) wakes the dispatcher on insertion and ticker changes. It also checks for pending work after 60 seconds of silence. A downgrade refuses to discard existing receipts.

- **SSE (`GET /api/v1/events/news`):** Each committed article fires `pg_notify('new_articles', '1')`. `SSEBroadcaster` runs a dedicated `LISTEN` thread and fans out events to connected clients via per-client `asyncio.Queue` instances. Streams end within about a second when the server is told to stop, so an open page does not hold up a restart. When Postgres `LISTEN/NOTIFY` is unavailable, the frontend falls back from 120s adaptive polling to 30s polling.
- **Frontend refresh coalescing:** Closely spaced SSE events coalesce into a single trailing refresh, queueing at most one follow-up while an in-flight request finishes (15s timeout). Manual refreshes and filter changes abort and replace the active request immediately.
- **Web Push:** Configured via `VAPID_PUBLIC_KEY`, `VAPID_PRIVATE_KEY`, and `VAPID_CONTACT_EMAIL`. For SSRF protection, subscription endpoints are allowlisted to standard Google, Mozilla, Apple, and Windows browser push-service domains.

## Retention & Compaction

- **Raw feed items:** Pruned in bounded batches (`RAW_FEED_RETENTION_DAYS`, `RAW_FEED_PRUNE_BATCH_SIZE`, `RAW_FEED_PRUNE_MAX_BATCHES`, `RAW_FEED_PRUNE_INTERVAL_SECONDS`).
- **Poll history:** `ingestion_runs` keeps one row for each poll that inserted an article, failed, left a diagnostic note or recorded an issuer baseline. Polls that found nothing are counted in memory and added to `ingestion_poll_daily` per UTC day and source every `INGESTION_MAINTENANCE_SECONDS` (default `60`) and at shutdown, so a crash loses at most the last minute of counts. A poll skipped because its feed is waiting out a delay is not counted. Migration `20261228_0009` moved older routine rows into the daily counts. Query totals via `GET /api/v1/admin/ingest/daily?days=30`.

## Optional Discovery Workers

### Direct GlobeNewswire categories

With `SOURCE_ENABLE_GN=true`, set `GLOBENEWSWIRE_CATEGORY_START` once to the current UTC time in ISO 8601 format and reload the backend. The scheduler adds Investment Services, Financials and Management Statements alongside Public Companies. Each [public feed](https://www.globenewswire.com/rss/list) runs continuously. It is asked once a minute, with longer delays on errors. Keep the same activation time across restarts. A category item must have a publication time after activation. Existing ticker checks and subscriber preferences apply. When a category delivers a new story first, the feed shows its name beside GlobeNewswire. Further copies of the release keep the original attribution.

Run `python -m scripts.gnw_category_timing` from `backend` to compare the first recorded RSS response times for active funds. The report pairs one English GlobeNewswire ID with Yahoo only when the article, normalized headline and UTC publication minute agree. A positive `yahoo_minus_category_seconds` means the app received the category first. A release present in several categories counts once in the total. The report uses retained raw items, so older observations expire with raw feed retention. It measures arrival at the app, including polling and caching delays. It cannot establish when an upstream site first listed a release or when an alert reached a subscriber.

### FinancialContent (`SOURCE_ENABLE_FINANCIALCONTENT`)

- Opt-in production republisher worker (`backend/app/financialcontent/`) backed by `data/financialcontent.sqlite` (`FINANCIALCONTENT_STATE_PATH`, in Docker the `discovery_state` volume) on weekdays from 10:00 to 02:00 Kyiv time (normally until 7 PM in New York).
- Polls reviewed Business Wire and Franklin/Legg Mason listing indexes, tracks durable per-route/host holds and `Retry-After` deadlines, validates original wire identities before committing to PostgreSQL, and saves validated reader archives to `article_bodies`.

With `SOURCE_ENABLE_FINANCIALCONTENT_GNW=true`, the worker also polls FinancialContent’s public GlobeNewswire listing every minute during its weekday session. The first listing ever read is a baseline. New candidates require fund ticker evidence from the release and a confirmed GlobeNewswire original. The first provider to deliver a verified release keeps attribution in the feed. A FinancialContent discovery displays **FinancialContent · GlobeNewswire**, opens the original publisher link, and uses the existing alert settings.

Both workers also poll the site’s ACCESS Newswire listing every minute, without another setting. ACCESS Newswire turns automatic readers away, so its own pages are never requested. Each copy ends with a link to the original press release, and the number in that link identifies the release. A copy is refused unless it names exactly one English original this way, and the release then arrives through Yahoo Finance as before. These releases display **FinancialContent · ACCESS Newswire** or **MarketMinute · ACCESS Newswire** and open the original publisher link.

- FinancialContent and MarketMinute share these rules. Only the first listing ever read is a baseline, so releases that appear while the app is closed are still checked when it opens, up to four days after publication. A request interrupted by a crash is repeated after the restart. If a worker fails, for example while PostgreSQL restarts, it starts again after 30 seconds.

### MarketMinute live feed

For already fetched Business Wire releases with validated ticker evidence, the worker can save one structured reader document after the article commits. The restart queue and raw provenance stay metadata-only. The reader keeps the verified article subtree, strips active content and navigation and checks text preservation. Ambiguous layouts and archive failures leave the headline intact. A restart between metadata capture and archiving can leave an article without a body. The worker never repeats a publisher request solely for display.

Set `SOURCE_ENABLE_MARKETMINUTE=true` to poll the public Business Wire listing twice a minute while the backend scheduler is running. The worker remembers its first listing as a baseline in `data/marketminute.sqlite` and queues newly listed candidates across restarts and midnight. It selects candidates by headline and linked fund symbols, checks the article's headline, timestamp, original Business Wire ID and CEF ticker evidence, and saves release metadata. Releases discovered here show **MarketMinute · Business Wire** in the feed and open the original publisher link. The existing watchlist and alert filters apply. The `marketminute.listing_health` section of `/health` shows the latest poll and any provider backoff.

Set `SOURCE_ENABLE_MARKETMINUTE_GNW=true` alongside the MarketMinute switch to watch its GlobeNewswire listing every minute. The first snapshot establishes a separate baseline. The worker records each new headline’s first appearance, checks the fund symbols in the article, and confirms the English GlobeNewswire original before delivery. A linked original can be confirmed from its publisher page. For copies without a release link, the worker matches the headline and publication minute to a direct GlobeNewswire record and checks the named issuer, excerpt, or publisher article. It saves the MarketMinute body evidence while waiting for confirmation. Eligible releases first delivered by this route display **MarketMinute · GlobeNewswire** and use the existing alert settings.

During a GlobeNewswire timing trial, `python tools/marketminute_gnw_timing.py <reference-capture.json> --follow` compares the two live workers with the direct GlobeNewswire feeds sampled by the trial. For releases seen on both republishers, the comparison checks the headline, issuer, publication time and body text. The report keeps the FinancialContent trial observer’s timestamps and the live worker’s timestamps separately. The `financialcontent_live` section compares new releases after the live baseline and records when polling windows overlap.

### Measuring MarketMinute and NewsRPM discovery latency

The standalone trial reads the active CEF registry and enabled RSS plan from the project database. It polls the reference feeds directly, so it can run while the backend is stopped. Run it from `backend/` with the project virtual environment.

```powershell
.\.venv\Scripts\python.exe -m scripts.news_source_trial --source marketminute --polls 9 --interval 60
```

The public trial samples one MarketMinute Business Wire listing. It selects likely CEF announcements using linked symbols and the existing headline matcher, verifies fund tickers in the article, and reads the publisher's original wire link. For the API trial, set `NEWSRPM_API_KEY` in the project `.env` and use `--source newsrpm`. That mode queries press releases in ticker batches, 40 symbols per request by default. It records candidates returned by the ticker filter. An original wire ID is still required for timing. [NewsRPM API documentation](https://www.cloudquote.io/docs/newsrpm-api)

Each run writes a UTC-stamped JSON file under `data/news-trials/` and updates it after each poll. The file includes per-feed poll outcomes, candidate URLs, and first receipt times. A positive lead means the candidate appeared in a sampled response before the same wire ID appeared in a reference response. The initial snapshots and known pre-trial releases are excluded from lead statistics. Same-title copies without a wire ID are marked unconfirmed. An unmatched release indicates the reference samples lacked an exact ID by the end of the run. The polling interval limits how precisely the samples can establish when a publisher made a release available.

## Observability & Monitoring

- **Structured latency logs:**
  - `article_latency`: emitted per newly committed article (`feed_request_ms`, `wait_before_processing_ms`, `processing_ms`, `page_lookup_ms`, `commit_ms`, `receipt_to_commit_ms`, `notification_call_ms`, `discovery_kind`). Note that `page_lookup_ms` is included inside `processing_ms`.
  - `article_enrichment_latency`: emitted by the post-commit enrichment worker (`queue_age`, `page_lookup`, `validation`, `commit`, `notification_call`).
  - `source_page_latency` records each uncached page check with its final status and any canonical hop. HTTP request metrics count each hop individually.
- **Prometheus & Grafana:** `/metrics` exposes ingestion cycle durations (`p50`/`p95`), outcomes, API latency (`http_request_duration_seconds`), article commit/stage histograms, and source-page HTTP status counts. Alert rules live in `monitoring/prometheus/alerts.yml` (stalled ingestion, repeated failures, zero recent inserts, high API 5xx rate), and Grafana auto-loads `CEF / CEF Ingestion Overview`.

The status endpoint and Prometheus scrape compare [worker timestamps](https://prometheus.io/docs/practices/instrumentation/) with the current time. They flag polls stuck or queued for five minutes, five minutes overdue beyond the configured cooldown, or failing three consecutive times. Each parallel Yahoo batch is checked separately and grouped under Yahoo Finance. Skipped polls preserve the last real success. Disabled jobs leave the plan. Listing workers also report frozen snapshots, route holds and prolonged backoff. `source_poll_unhealthy{source}` has a bounded set of source labels. The `SourcePollUnhealthy` warning fires after one additional minute. Historical page holds have no effect on this gauge.
