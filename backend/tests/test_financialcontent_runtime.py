import asyncio
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace

import httpx
import pytest

from app.financialcontent import runtime
from app.financialcontent.financialcontent_adapter import fetch_article, ArticleUnavailable, InvalidArticle
from app.financialcontent.listings import MAX_RELEASE_AGE, REPUBLISHER_ROUTES
from app.financialcontent.store import Store

ROUTE = 'financialcontent-bw-index'
LISTING = REPUBLISHER_ROUTES[ROUTE]
TITLE = 'ZZZ Announces Monthly Distribution'
CTX = SimpleNamespace(known_symbols={'ZZZ'}, symbol_keywords={})


def article(n):
    return {'url': f'https://markets.chroniclejournal.com/thepilotnews/article/bizwire-2026-11-9-fund-{n}', 'title': TITLE}


@pytest.fixture
def store(tmp_path):
    return Store(tmp_path / 'fc.sqlite')


def front(store, n, now, **kwargs):
    assert store.begin_listing(ROUTE, now=now, interval=30) is not None
    return store.finish_listing(ROUTE, status=200, now=now,
        items=[article(i) for i in n], context=CTX, **kwargs)


def candidate(store, now=130):
    front(store, [0], now-30)
    front(store, [1, 0], now)
    return store.claim_body(now)


def row(store, url=None):
    with store.connect() as db:
        return dict(db.execute('SELECT * FROM fc_candidate WHERE url=?', (url or article(1)['url'],)).fetchone())


def test_a_foreign_database_is_refused(tmp_path):
    import sqlite3
    path = tmp_path/'study.sqlite'
    with closing(sqlite3.connect(path)) as db, db:
        db.execute('CREATE TABLE candidates(id INTEGER)')
    with pytest.raises(ValueError, match='not the production'):
        Store(path)


def test_only_the_first_listing_ever_is_a_baseline(store):
    assert front(store, [0], 100) == 0
    assert store.begin_listing(ROUTE, now=129, interval=30) is None
    assert front(store, [1, 0], 130) == 1
    assert row(store)['last_absent'] == 100
    assert front(Store(store.path), [1, 0], 160) == 0
    # A release that appeared overnight or over a weekend is still news.
    assert front(store, [2, 1], 86400 * 3) == 1
    assert row(store)['observed'] == 130


def test_headlines_without_fund_evidence_are_not_queued(store):
    front(store, [0], 100)
    assert store.begin_listing(ROUTE, now=130, interval=30) is not None
    other = {**article(5), 'title': 'An unrelated company opens an office'}
    assert store.finish_listing(ROUTE, status=200, now=130, items=[other, article(0)], context=CTX) == 0
    assert store.inspect()['counts'] == {}


def test_no_fine_absence_across_downtime(store):
    front(store, [0], 100)
    front(store, [1, 0], 500)
    assert row(store)['last_absent'] is None


def test_conditional_response_does_not_advance_absence(store):
    front(store, [0], 100, headers={'etag':'v1'})
    assert store.begin_listing(ROUTE, now=130, interval=30) == {'If-None-Match':'v1'}
    store.finish_listing(ROUTE, status=304, now=130)
    front(store, [1, 0], 160)
    assert row(store)['last_absent'] == 100


@pytest.mark.parametrize('status', [401, 403])
def test_host_refusal_from_either_task_survives_restart(store, status):
    item = candidate(store)
    assert store.begin_body(item, 130)
    store.fail_body(item, 131, status=status)
    restarted = Store(store.path)
    assert restarted.begin_listing('financialcontent-franklin-index', now=500, interval=60) is None
    assert restarted.inspect()['controls']['disabled'] == str(status)


def test_429_applies_across_candidates_and_listings(store):
    item = candidate(store)
    store.begin_body(item, 130)
    store.fail_body(item, 131, status=429, retry_until=4000)
    assert store.claim_body(2000) is None
    assert store.begin_listing(ROUTE, now=2000, interval=30) is None
    assert float(store.inspect()['controls']['backoff_until']) == 4000


def test_404_terminal_per_url_and_saved_history_is_not_replayed(store):
    item = candidate(store)
    store.begin_body(item, 130)
    store.fail_body(item, 131, status=404)
    with store.connect() as db:
        db.execute("INSERT INTO fc_candidate(url, title, route, observed, status, due) "
                   "VALUES(?, '', 'imported-evidence', 0, 'prior_history', 0)", (article(3)['url'],))
    front(store, [1, 2, 3], 160)
    assert store.claim_body(160)['url'] == article(2)['url']
    assert store.claim_body(160) is None
    assert row(store)['status'] == 'refused'
    assert row(store, article(3)['url'])['status'] == 'prior_history'


def test_requests_interrupted_by_a_crash_are_repeated(store):
    item = candidate(store)
    assert store.begin_body(item, 130)
    assert store.begin_listing(ROUTE, now=160, interval=30) is not None

    restarted = Store(store.path)
    restarted.recover_owned_work()
    again = restarted.claim_body(170)
    assert again['url'] == item['url'] and again['attempts'] == 1
    assert restarted.begin_body(again, 170)
    assert restarted.begin_listing(ROUTE, now=190, interval=30) == {}


def test_a_candidate_waits_through_a_closed_weekend(store):
    item = candidate(store)
    monday = 130 + 3 * 86400
    store.begin_body(item, 130)
    Store(store.path).recover_owned_work()
    assert store.claim_body(monday)['url'] == item['url']


@pytest.mark.parametrize('days, accepted', [(0, True), (3, True), (5, False)])
def test_releases_are_accepted_for_four_days(days, accepted):
    now = datetime(2026, 12, 21, 10, tzinfo=timezone.utc)
    entry = {'published': (now - timedelta(days=days)).isoformat()}
    if accepted:
        runtime.validate_recent(entry, now.timestamp())
    else:
        with pytest.raises(InvalidArticle, match='recent-release window'):
            runtime.validate_recent(entry, now.timestamp())


def test_saved_body_survives_retry_without_another_fetch(store):
    item = candidate(store)
    store.begin_body(item, 130)
    store.save_body(item, {'id':'bw:123456:en'}, 131)
    Store(store.path).recover_owned_work()
    recovered = store.claim_body(160)
    assert json.loads(recovered['entry'])['id'] == 'bw:123456:en'
    assert not store.begin_body(recovered, 160)
    store.finish_body(recovered, 'done', result={'article_id':1})
    assert Store(store.path).claim_body(1000) is None


def test_attempts_and_age_are_bounded(store):
    item = candidate(store)
    for now in [130, 190, 310, 550]:
        if now != 130:
            item = store.claim_body(now)
        assert item is not None
        store.begin_body(item, now)
        store.fail_body(item, now, error='timeout')
    assert row(store)['status'] == 'held_attempts'
    front(store, [2], 700)
    assert store.claim_body(701 + MAX_RELEASE_AGE) is None
    assert row(store, article(2)['url'])['status'] == 'held_age'


@pytest.mark.parametrize('when, active, day', [
    ('2026-11-09T07:59:59+00:00', False, '2026-11-09'),  # Monday 09:59 Kyiv
    ('2026-11-09T22:30:00+00:00', True, '2026-11-09'),   # past midnight, still Monday's session
    ('2026-11-09T23:59:29+00:00', True, '2026-11-09'),
    ('2026-11-09T23:59:30+00:00', False, '2026-11-09'),
    ('2026-11-10T00:00:00+00:00', False, '2026-11-10'),  # Tuesday 02:00 Kyiv
    ('2026-11-13T23:00:00+00:00', True, '2026-11-13'),   # Friday's session on Saturday morning
    ('2026-11-08T23:00:00+00:00', False, '2026-11-08'),  # Sunday has no session to continue
])
def test_listings_run_past_midnight_as_one_session(when, active, day):
    worker = runtime.FinancialContentWorker(SimpleNamespace(), None)
    assert worker.session(datetime.fromisoformat(when))[:2] == (active, day)


def test_singleton_and_disabled_worker(tmp_path):
    path = tmp_path/'fc.lock'
    lock = runtime.singleton_lock(path)
    assert lock and runtime.singleton_lock(path) is None
    lock.close()
    lock = runtime.singleton_lock(path)
    assert lock
    lock.close()
    worker = runtime.FinancialContentWorker(SimpleNamespace(scheduler_enabled=True, source_enable_financialcontent=False), None)
    worker.start()
    assert worker.thread is None


@pytest.mark.parametrize('status', [301,401,403,404,429])
def test_body_request_is_one_bounded_nonredirecting_request(status):
    calls = []
    def respond(request):
        calls.append(request)
        return httpx.Response(status, headers={'location':'https://example.com','retry-after':'120'})
    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            with pytest.raises(ArticleUnavailable) as exc:
                await fetch_article(client, article(1)['url'])
            assert exc.value.status == status and exc.value.retry_after == '120'
    asyncio.run(run())
    assert len(calls) == 1


def test_transport_byte_and_wall_limits(monkeypatch):
    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, content=b'x'*(1024*1024+1)))) as client:
            with pytest.raises(InvalidArticle, match='one MiB'):
                await fetch_article(client, article(1)['url'])
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, content=b'x'*(4*1024*1024+1)))) as client:
            with pytest.raises(ValueError, match='four MiB'):
                await runtime.fetch_listing(client, LISTING, {})
        async def slow(request):
            await asyncio.sleep(.1)
            return httpx.Response(200, content=b'')
        monkeypatch.setattr(runtime, 'REQUEST_SECONDS', .01)
        async with httpx.AsyncClient(transport=httpx.MockTransport(slow)) as client:
            with pytest.raises(TimeoutError):
                await runtime.fetch_listing(client, LISTING, {})
    asyncio.run(run())


def test_archive_failure_does_not_replay_delivery(store, monkeypatch):
    now = datetime.now(timezone.utc)
    item = candidate(store, now.timestamp())
    entry = {'id':'bw:123456:en', 'published':now.isoformat()}
    store.save_body(item, entry, now.timestamp())
    item = row(store)
    calls = []
    monkeypatch.setattr(runtime, 'deliver', lambda *a, **k: calls.append(1) or {'article_id':2, 'created':True})
    def fail(*a):
        raise OSError('disk full')
    monkeypatch.setattr(runtime, 'write_reader_archive', fail)
    worker = runtime.FinancialContentWorker(SimpleNamespace(), None)
    worker.store = store
    asyncio.run(worker.process_body(None, item))
    assert calls == [1] and row(store)['status'] == 'done'
    assert row(store)['archive_status'] == 'error:OSError'
    store.recover_owned_work()
    assert store.claim_body(now.timestamp()+1) is None


@pytest.mark.parametrize('source', [runtime.FinancialContentWorker, runtime.MarketMinuteWorker])
def test_worker_restarts_after_a_database_failure(tmp_path, monkeypatch, source):
    monkeypatch.setattr(runtime, 'RESTART_SECONDS', 0.01)
    worker = source(SimpleNamespace(**{f'{source.source_code}_state_path': str(tmp_path / 'state.sqlite')}), None)
    runs = []

    async def run():
        runs.append(worker.state['status'])
        if len(runs) < 3:
            raise ConnectionError('database is restarting')
        worker.stop_event.set()

    monkeypatch.setattr(worker, '_run', run)
    worker._thread_main()
    assert runs == ['disabled', 'failed', 'failed']


def test_worker_starts_when_a_closing_copy_releases_its_lock(tmp_path, monkeypatch):
    monkeypatch.setattr(runtime, 'RESTART_SECONDS', 0.01)
    worker = runtime.FinancialContentWorker(SimpleNamespace(financialcontent_state_path=str(tmp_path / 'fc.sqlite')), None)
    held = runtime.singleton_lock(str(tmp_path / 'fc.sqlite') + '.lock')
    wait = worker.stop_event.wait

    def release_then_wait(seconds):
        assert worker.state['status'] == 'already_owned'
        held.close()
        return wait(seconds)

    async def run():
        worker.stop_event.set()

    monkeypatch.setattr(worker.stop_event, 'wait', release_then_wait)
    monkeypatch.setattr(worker, '_run', run)
    worker._thread_main()
    assert held.closed and worker.store is not None


def test_worker_remembers_when_a_listing_began_to_fail(store, monkeypatch):
    worker = runtime.FinancialContentWorker(SimpleNamespace(), None)
    worker.store = store
    clock = [1000.0]
    monkeypatch.setattr(runtime.time, 'time', lambda: clock[0])
    answers = iter([500, 503, 304])

    async def poll():
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(next(answers)))) as client:
            await worker.poll_listing(client, ROUTE, LISTING, 30, CTX)

    for expected in ({ROUTE: 1000.0}, {ROUTE: 1000.0}, {}):
        asyncio.run(poll())
        assert worker.failing_since == expected
        clock[0] += 120
