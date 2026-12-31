# CEF News Feed

Local-first news and press-release aggregation platform for closed-end funds (CEFs).

## Stack

- **Backend:** FastAPI + SQLAlchemy + Alembic + `httpx` (HTTP/2) + `trafilatura`
- **Frontend:** Next.js 16 (App Router) + React 19
- **Database:** PostgreSQL 16 (SQLite fallback for unit tests)
- **Sources:** Yahoo Finance, PR Newswire, GlobeNewswire, Business Wire, FinanzNachrichten (first headlines of ACCESS Newswire), plus opt-in FinancialContent and MarketMinute workers, which also bring ACCESS Newswire
- **Observability:** Prometheus + Grafana (optional Docker Compose profile)

## Key Features

- Continuous independent-source RSS ingestion with conditional GETs, failure backoff, and daily poll compaction
- Tiered CEF ticker extraction with confidence scoring, sponsor/fund keyword validation, table-row extraction, and post-commit full-page coverage checks
- Preferreds and notes issued by the covered funds: each release shows the exact series it names, with filters, watchlists and alerts per series
- URL + title-window deduplication and admin maintenance workflows (remap, revalidate, false-positive purge, dedupe)
- Immutable reader body archives stored in PostgreSQL (`article_bodies`) and served via `GET /api/v1/news/{id}/body` for the in-app article reader
- Real-time SSE updates via PostgreSQL `LISTEN/NOTIFY` (with adaptive polling fallback) and Web Push (VAPID) notifications
- Watchlists, unread tracking, search, ticker and provider filters, and a saved choice of publication or arrival order
- A Sources panel with last successful polls, stalled workers, held article checks and saved reader coverage

## Reading the feed

**Latest published** uses the publisher's date. Choose **Recently received** to see late arrivals near the top. A story received at least a day after publication shows both dates. Expand any row to see both timestamps.

Open **Sources** to check live polling and historical article coverage. A **held** check stopped after a publisher response. An **expired** check ran out of time or attempts. The headlines are still saved. The panel counts local archives separately from links to other sources.

Click a headline to read the article in a window over the list. The window can be moved, resized and maximized, and it opens in the same place next time. The arrow keys, or `J` and `K`, go to the next and previous article. `Esc` closes it. To open the publisher's page instead, hold Ctrl or Cmd, or use the ↗ button.

Some articles only have an excerpt here. The reader then links to the full article, and to another source when one is available. A PR Newswire or GlobeNewswire article without saved text is requested from its publisher when you open it. External links open in a new tab and need an internet connection.

### Preferreds and notes

Type a symbol, fund name, rate or maturity year in the symbol field. `GAB-K`, `gab pr k`, `GAB.PRK` and `5% series k` all find the same preferred. A fund that issued preferreds or notes shows them above its news. Select one to see its terms and the date of those terms. A dimmed symbol has matured or has no releases yet.

**Preferreds** in the sidebar lists every release that names one, or whose headline is about a fund's preferreds or notes in general. It has its own unread count and alerts. Watchlists can mix funds and series. Select a symbol under a headline to filter by it, and again to show everything.

### Updating

Existing installations should run `python migrate.py` from `backend/` before starting the new backend. The development launcher already does this. Migration `20261228_0010` adds per-browser push receipts. The first dispatch imports previous alert positions without replaying the historical feed. Migration `20261229_0011` adds the tables that link releases to preferreds. Saved releases are matched soon after the backend starts, without sending alerts. See [delivery details and limitations](docs/architecture.md#real-time-delivery--push-notifications).

## Project Layout

- `backend/` — FastAPI service, ingestion engine, Alembic migrations, CLI helpers (`backend/scripts/`), and tests
- `frontend/` — Next.js UI, hooks, and Vitest suite
- `data/cef_tickers.csv` — CEF ticker universe (367 funds)
- `data/fund_preferreds.csv` — preferreds and notes issued by those funds (45 issues of 26 funds)
- `monitoring/` — Prometheus config/alerts and provisioned Grafana dashboard
- `docs/architecture.md` — detailed ingestion, enrichment, reader archive, discovery worker, and monitoring notes

## Everyday Use

1. **Create `.env` from template** (repo root `.env` is the single canonical env file):
   ```powershell
   Copy-Item .env.example .env
   ```
2. **Build and start the app in Docker**
   ```powershell
   .\start
   ```
3. **Open** http://127.0.0.1:3005

You need `.\start` only once. Docker then starts the app when you sign in to Windows, and again after a crash or after the computer sleeps. No terminal has to stay open. For this, Docker Desktop itself has to start with Windows (*Settings → General → Start Docker Desktop when you sign in*). `.\start` tells you when that is off.

- **Update:** get the new version with `git pull`, then run `.\start` again. The running copy keeps working while the new one is built.
- **Stop:** `.\stop`. The app then stays off until the next `.\start`. PostgreSQL keeps running.
- **Look at the log:** `docker compose logs --tail 100 backend`

## Development (Docker DB + Local App)

Keep PostgreSQL in Docker and run backend/frontend locally with hot reload. Both ways use the same addresses and the same database, so only one can run at a time. Run `.\stop` first when the app runs in Docker.

1. **Create `.env`** as above.
2. **Start PostgreSQL, the backend and the frontend in one terminal**
   ```powershell
   .\dev -StartDb
   ```
   When PostgreSQL is already running, just run `.\dev`. Press **Ctrl+C** to stop both app servers and leave PostgreSQL running.
3. **Open:**
   - UI: http://127.0.0.1:3005
   - API docs: http://127.0.0.1:8001/docs

### Helper Script Notes

- `dev.ps1` runs both app helpers in the same PowerShell terminal on Windows. Use `-StartDb` to start Docker's PostgreSQL service and wait for it, or `-DisableScheduler` to skip background polling.
- `dev-db.ps1` starts only the `db` service (`docker compose up -d db`).
- `dev-backend.ps1` manages `backend/.venv`, syncs exact pins when stale, ensures the target DB exists, runs `python migrate.py`, and starts Uvicorn. Hot reload watches `backend/app` only and restarts only the backend. Restart after changing migrations or environment settings. Pass `-DisableScheduler` to disable background polling for one run, or `-Port` / `-BindHost` / `-DbHost` / `-DbPort` to override defaults. If `ADMIN_API_KEY` is blank in `.env`, a temporary undisclosed key is generated.
- `dev-frontend.ps1` syncs `frontend/node_modules` via `npm ci` when stale and points `NEXT_PUBLIC_API_BASE` at `http://127.0.0.1:8001` (override with `-Port` / `-ApiBase`).
- `clean-local.ps1` removes generated build/test caches (`-Dependencies` also removes `backend/.venv` and `frontend/node_modules`).

### Manual Local Dev (Without Helper Scripts)

```powershell
# Backend
cd backend
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt -r requirements-dev.txt
python migrate.py
uvicorn app.main:app --reload --reload-dir app --host 127.0.0.1 --port 8001 --timeout-graceful-shutdown 5

# Frontend
cd frontend
npm ci
npm run dev
```

## Docker Notes

- `.\start` builds and runs the `db`, `backend` and `frontend` services of `docker-compose.yml`. On other systems use `docker compose up -d --build` with `NEXT_PUBLIC_API_BASE` set.
- Published Compose ports bind to `127.0.0.1` by default (`POSTGRES_PORT=5433`, `BACKEND_PORT=8001`, `FRONTEND_PORT=3005`).
- The backend mounts `./data:/app/data` for `cef_tickers.csv` and `fund_preferreds.csv`. The SQLite discovery state lives in the `discovery_state` volume. The first start copies the state that `.\dev` keeps in `data/`. Archived reader bodies live in PostgreSQL (`article_bodies`), and the frontend container has no filesystem mount.
- Before exposing beyond localhost, replace placeholder values in `.env` (`POSTGRES_PASSWORD`, `GRAFANA_PASSWORD`, `ADMIN_API_KEY`). If running behind a reverse proxy, set `BEHIND_PROXY=true` and `TRUSTED_PROXY_IPS`.

## Monitoring (Prometheus + Grafana)

Start the optional monitoring profile alongside Docker or a locally bound backend (`.\dev-backend.ps1 -BindHost 0.0.0.0 -Port 8001`):

```powershell
docker compose --profile monitoring up -d --no-deps prometheus grafana
```

- Metrics endpoint: http://127.0.0.1:8001/metrics
- Prometheus (alerts in `monitoring/prometheus/alerts.yml`): http://127.0.0.1:9090
- Grafana (`CEF / CEF Ingestion Overview` dashboard): http://127.0.0.1:3006

## API Endpoints

### Public
- `GET /health` — database, scheduler, and listing worker status
- `GET /api/v1/sources/status` — active sources, polling problems and counts of held article checks
- `GET /api/v1/tickers` — list active tickers (`?q=` prefix search)
- `GET /api/v1/preferreds` — preferreds and notes of active funds, with terms, their date and the number of releases naming each
- `GET /api/v1/news` — cursor-paginated articles (`sort=published` or `sort=received`, `ticker` for funds and preferreds, `preferreds=true` for releases about preferreds or notes, `provider`, `source`, `q`, `from`, `to`, `include_unmapped`, `include_unmapped_from_provider`)
- `GET /api/v1/news/ids` — the same filters and order, returning article IDs and read keys (`limit`, `cursor`)
- `GET /api/v1/news/{id}` — single article detail
- `GET /api/v1/news/{id}/body` — validated database-archived reader body (never fetches upstream)
- `POST /api/v1/news/{id}/body` — the same body, after requesting a missing PR Newswire or GlobeNewswire text from its publisher
- `GET /api/v1/events/news` — SSE stream for real-time article updates

### Web Push
- `GET /api/v1/push/vapid-key` — VAPID public key (or `enabled: false`)
- `PUT /api/v1/push/subscription` — create/update subscription
- `DELETE /api/v1/push/subscription` — remove subscription

Generate VAPID keys with `python -m app.vapid_keygen` (from `backend/`) and set `VAPID_PUBLIC_KEY`, `VAPID_PRIVATE_KEY`, and `VAPID_CONTACT_EMAIL` in `.env`.

### Admin (`X-API-Key` header required)
- `GET /api/v1/admin/ingest/status` — recent ingestion run history
- `GET /api/v1/admin/ingest/daily?days=30` — UTC daily totals by source (1–366 days)
- `POST /api/v1/admin/tickers/reload` — reload `data/cef_tickers.csv` and remap recent unmapped articles
- `POST /api/v1/admin/remap/{source_code}` — re-extract tickers (`businesswire`, `prnewswire`, `globenewswire`)
- `POST /api/v1/admin/revalidate` — revalidate stale `article_tickers` mappings
- `POST /api/v1/admin/purge/false-positives` — remove token-only false-positive mappings (`?dry_run=true` default)
- `POST /api/v1/admin/dedupe/businesswire-url-variants` / `POST /api/v1/admin/dedupe/title` — merge duplicates
- `POST /api/v1/news/alerts/sent` — mark articles as alerted

## Ticker Universe

Edit `data/cef_tickers.csv` (`ticker,fund_name,sponsor,active,validation_keywords`). `validation_keywords` is optional and overrides auto-generated sponsor/fund keywords when provided (comma-separated). After editing while running, call `POST /api/v1/admin/tickers/reload`.

## Fund Preferreds

`data/fund_preferreds.csv` comes from the pref-project list. An empty field means the value is unknown. With pref-project running, update the file from `backend/`:

```powershell
.\.venv\Scripts\python.exe scripts\sync_fund_preferreds.py
```

Add `--files <folder>` to read the saved files of a pref-project folder instead. The command prints what was added, removed or changed. It leaves the file alone when the source is incomplete. A running backend picks up the new file and matches saved releases again within about a minute.

## Running Tests

```powershell
# Backend unit & SQLite tests (from backend/)
.\.venv\Scripts\python.exe -m pytest -q tests

# News timing tools (from backend/)
$env:DATABASE_URL = "sqlite:///:memory:"; .\.venv\Scripts\python.exe -m pytest -q ..\tools; Remove-Item Env:DATABASE_URL

# Frontend tests & production build (from frontend/)
npm ci
npm test
npm run build
```

For PostgreSQL 16 integration tests, point both `DATABASE_URL` and `CEF_DISPOSABLE_TEST_URL` to a disposable `cef_study_disposable` database, run `python migrate.py` from `backend/`, and execute the Postgres test selection in `.github/workflows/ci.yml`.

## Troubleshooting

- **Next.js lock error (`Unable to acquire lock ... .next/dev/lock`):** remove `frontend\.next\dev\lock` (or clear `frontend\.next\dev`) and re-run `.\dev-frontend.ps1`.
- **Port conflicts:** the app runs either from `.\start` or from `.\dev`, not both. For another copy pass `-Port` to `dev-backend.ps1` / `dev-frontend.ps1`. If changing `POSTGRES_PORT` from `5433`, update the port in `DATABASE_URL` to match.

See [docs/architecture.md](docs/architecture.md) for full details on scheduling, enrichment, retention, discovery workers, and metrics.
