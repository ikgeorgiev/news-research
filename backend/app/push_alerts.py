"""Web Push (VAPID) delivery engine and advisory-locked batch dispatch."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import logging
import time
from typing import Any

import psycopg
from sqlalchemy import func, select, update
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session

from app.config import Settings
from app.models import Article, PushSubscription
from app.monitoring import record_push_delivery, record_push_delivery_duration, set_push_active_subscriptions
from app.push_dispatcher import PushAlertDispatcher, push_dispatcher_is_active
from app.push_scopes import (
    ALL_SCOPE_KEY,
    MAX_PUSH_PLAINTEXT_BYTES,
    NormalizedPushScopes,
    NormalizedPushWatchlist,
    PreparedSubscriptionDispatch,
    PushScopeQuery,
    build_vapid_sub_claim,
    encode_push_payload,
    hash_manage_token,
    normalize_scopes,
    prepare_subscription_dispatch,
    seed_last_notified_watermarks,
)
from app.query_utils import iter_chunks
from app.schemas import validate_push_subscription_endpoint

logger = logging.getLogger(__name__)

MAX_ERROR_TEXT_LEN = 500

try:
    from pywebpush import WebPushException, webpush
except ImportError:  # pragma: no cover - guarded at runtime
    WebPushException = Exception  # type: ignore[assignment]
    webpush = None

__all__ = [
    "ALL_SCOPE_KEY",
    "MAX_ERROR_TEXT_LEN",
    "MAX_PUSH_PLAINTEXT_BYTES",
    "NormalizedPushScopes",
    "NormalizedPushWatchlist",
    "PreparedSubscriptionDispatch",
    "PushAlertDispatcher",
    "PushScopeQuery",
    "SubscriptionOutcome",
    "WebPushException",
    "check_and_send_alerts",
    "check_and_send_alerts_locked",
    "hash_manage_token",
    "normalize_scopes",
    "psycopg",
    "push_dispatcher_is_active",
    "push_runtime_enabled",
    "seed_last_notified_watermarks",
    "webpush",
]


def push_runtime_enabled(settings: Settings) -> bool:
    if webpush is None:
        return False
    return bool(
        (settings.vapid_public_key or "").strip()
        and (settings.vapid_private_key or "").strip()
        and (settings.vapid_contact_email or "").strip()
    )


def _send_push_notification(
    settings: Settings,
    *,
    subscription: PushSubscription,
    payload: dict[str, Any],
) -> tuple[str, str | None]:
    try:
        endpoint = validate_push_subscription_endpoint(subscription.endpoint)
    except ValueError as exc:
        # Legacy rows may predate request validation. Treat an unsafe endpoint
        # as permanently unusable so the dispatcher never hands it to pywebpush.
        return "gone", f"Invalid push subscription endpoint: {exc}"

    if webpush is None:
        return "error", "pywebpush is not available"

    vapid_private_key = (settings.vapid_private_key or "").strip()
    vapid_contact = build_vapid_sub_claim((settings.vapid_contact_email or "").strip())

    try:
        webpush(
            subscription_info={
                "endpoint": endpoint,
                "keys": {
                    "p256dh": subscription.key_p256dh,
                    "auth": subscription.key_auth,
                },
            },
            data=encode_push_payload(payload),
            vapid_private_key=vapid_private_key,
            vapid_claims={"sub": vapid_contact},
            timeout=settings.push_send_timeout_seconds,
        )
        return "success", None
    except WebPushException as exc:  # type: ignore[misc]
        response = getattr(exc, "response", None)
        status_code = getattr(response, "status_code", None)
        message = str(exc)
        if status_code in (404, 410):
            return "gone", message
        return "error", message
    except Exception as exc:  # pragma: no cover - defensive guard
        return "error", str(exc)


def _truncate_error(value: str | None) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if len(text) <= MAX_ERROR_TEXT_LEN:
        return text
    return text[:MAX_ERROR_TEXT_LEN]


@dataclass(slots=True)
class SubscriptionOutcome:
    sent: int = 0
    failed: int = 0
    deactivated: int = 0


def _record_push_failure(
    subscription: PushSubscription,
    error_text: str | None,
    max_consecutive_failures: int,
    outcome: SubscriptionOutcome,
) -> None:
    outcome.failed += 1
    subscription.failure_count = int(subscription.failure_count or 0) + 1
    subscription.last_error = _truncate_error(error_text)
    if int(subscription.failure_count or 0) >= max_consecutive_failures:
        subscription.active = False
        outcome.deactivated += 1
        record_push_delivery("error_deactivated")
    else:
        record_push_delivery("error")


def _process_subscription_alerts(
    db: Session,
    settings: Settings,
    subscription: PushSubscription,
    max_consecutive_failures: int,
) -> SubscriptionOutcome:
    outcome = SubscriptionOutcome()

    try:
        dispatch = prepare_subscription_dispatch(db, settings, subscription)
        if dispatch is None:
            db.commit()
            return outcome

        subscription.alert_scopes_json = dispatch.scopes_payload
        # Keep stable watermark by default; only advance after successful push.
        subscription.last_notified_json = dispatch.stable_watermarks

        if not dispatch.payload:
            db.commit()
            return outcome

        started_at = time.perf_counter()
        status, error_text = _send_push_notification(
            settings,
            subscription=subscription,
            payload=dispatch.payload,
        )
        record_push_delivery_duration(time.perf_counter() - started_at)

        now_utc = datetime.now(timezone.utc)
        if status == "success":
            outcome.sent += 1
            delivered_article_ids: list[int] = list(dispatch.payload.get("article_ids", []))
            for scope_key, fresh_ids in dispatch.fresh_ids_by_scope.items():
                dispatch.advanced_watermarks[scope_key] = max(fresh_ids)
            subscription.last_notified_json = dispatch.advanced_watermarks
            subscription.failure_count = 0
            subscription.last_error = None
            subscription.last_success_at = now_utc
            for chunk in iter_chunks(sorted(delivered_article_ids)):
                db.execute(
                    update(Article)
                    .where(
                        Article.id.in_(chunk),
                        Article.first_alert_sent_at.is_(None),
                    )
                    .values(first_alert_sent_at=now_utc)
                )
            record_push_delivery("success")
        elif status == "gone":
            outcome.deactivated += 1
            subscription.active = False
            subscription.failure_count = int(subscription.failure_count or 0) + 1
            subscription.last_error = _truncate_error(error_text)
            record_push_delivery("gone")
        else:
            _record_push_failure(
                subscription, error_text, max_consecutive_failures, outcome
            )
        db.commit()
    except Exception as exc:  # pragma: no cover - defensive guard
        db.rollback()
        logger.exception("Push delivery loop failed for subscription id=%s", subscription.id)
        _record_push_failure(
            subscription, str(exc), max_consecutive_failures, outcome
        )
        db.commit()

    return outcome


def check_and_send_alerts_locked(
    db: Session,
    settings: Settings,
) -> dict[str, int] | None:
    bind = db.get_bind()
    if bind is None:
        return check_and_send_alerts(db, settings)

    dialect_name = getattr(getattr(bind, "dialect", None), "name", None)
    if dialect_name != "postgresql":
        return check_and_send_alerts(db, settings)

    engine: Engine = bind if isinstance(bind, Engine) else bind.engine
    lock_key = int(settings.push_dispatch_advisory_lock_key)
    with engine.connect() as lock_conn:
        acquired = lock_conn.execute(select(func.pg_try_advisory_lock(lock_key))).scalar()
        lock_conn.commit()
        if not acquired:
            return None
        try:
            return check_and_send_alerts(db, settings)
        finally:
            try:
                unlocked = lock_conn.execute(select(func.pg_advisory_unlock(lock_key))).scalar()
                lock_conn.commit()
                if not unlocked:
                    logger.warning("Push advisory unlock returned false (key=%s)", lock_key)
            except Exception:
                logger.exception("Failed to release push advisory lock")
                lock_conn.invalidate()


def check_and_send_alerts(db: Session, settings: Settings) -> dict[str, int]:
    active_before = db.scalar(
        select(func.count()).select_from(
            select(PushSubscription.id).where(PushSubscription.active.is_(True)).subquery()
        )
    )
    set_push_active_subscriptions(int(active_before or 0))

    if not push_runtime_enabled(settings):
        return {
            "scanned": 0,
            "sent": 0,
            "failed": 0,
            "deactivated": 0,
        }

    scanned = 0
    sent = 0
    failed = 0
    deactivated = 0
    max_consecutive_failures = max(1, int(settings.push_max_consecutive_failures or 20))
    # Snapshot IDs ordered by updated_at so that partially aborted runs
    # resume with the least-recently-processed subscriptions first,
    # preventing starvation of higher-ID subscriptions across restarts.
    snapshot_ids = db.scalars(
        select(PushSubscription.id)
        .where(PushSubscription.active.is_(True))
        .order_by(PushSubscription.updated_at.asc(), PushSubscription.id.asc())
    ).all()

    for sub_id in snapshot_ids:
        # A user may edit or remove this subscription while earlier ones send.
        # Lock just this row until its delivery and watermark update finish.
        subscription = db.scalar(
            select(PushSubscription)
            .where(PushSubscription.id == sub_id, PushSubscription.active.is_(True))
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        if subscription is None:
            continue
        scanned += 1
        outcome = _process_subscription_alerts(db, settings, subscription, max_consecutive_failures)
        sent += outcome.sent
        failed += outcome.failed
        deactivated += outcome.deactivated

    active_after = db.scalar(
        select(func.count()).select_from(
            select(PushSubscription.id).where(PushSubscription.active.is_(True)).subquery()
        )
    )
    set_push_active_subscriptions(int(active_after or 0))

    return {
        "scanned": scanned,
        "sent": sent,
        "failed": failed,
        "deactivated": deactivated,
    }
