"""Count polls that found nothing instead of keeping a row for each."""
import sqlalchemy as sa
from alembic import op

revision = "20261228_0009"
down_revision = "20261227_0008"
branch_labels = None
depends_on = None

ROUTINE = """
    finished_at IS NOT NULL AND items_inserted = 0
    AND source_id IN (
        SELECT id FROM sources WHERE code IN ('businesswire', 'globenewswire', 'prnewswire', 'yahoo')
    )
    AND (
        (status = 'success' AND (error_text IS NULL OR error_text = ''))
        OR (status = 'skipped_backoff' AND items_seen = 0
            AND (error_text IS NULL OR error_text = '' OR error_text LIKE 'Feed is in backoff until %+00:00'))
    )
"""


def upgrade():
    connection = op.get_bind()
    postgres = connection.dialect.name == "postgresql"
    day = "CAST(started_at AT TIME ZONE 'UTC' AS date)" if postgres else "substr(started_at, 1, 10)"
    connection.execute(sa.text(f"""
        INSERT INTO ingestion_poll_daily (day, source_id, runs, items_seen, backoff_skips)
        SELECT {day}, source_id, COUNT(*), SUM(items_seen),
               SUM(CASE WHEN status = 'skipped_backoff' THEN 1 ELSE 0 END)
        FROM ingestion_runs WHERE {ROUTINE} GROUP BY 1, 2
        ON CONFLICT (day, source_id) DO UPDATE SET
            runs = ingestion_poll_daily.runs + excluded.runs,
            items_seen = ingestion_poll_daily.items_seen + excluded.items_seen,
            backoff_skips = ingestion_poll_daily.backoff_skips + excluded.backoff_skips
    """))
    connection.execute(sa.text(f"DELETE FROM ingestion_runs WHERE {ROUTINE}"))
    # Rows are now written when a poll ends, so nothing would ever finish these.
    connection.execute(sa.text("""
        UPDATE ingestion_runs SET status = 'failed', finished_at = CURRENT_TIMESTAMP,
            error_text = 'The app stopped during this poll.'
        WHERE status = 'running'
    """))
    op.drop_index("ix_ingestion_runs_routine", table_name="ingestion_runs", if_exists=True)


def downgrade():
    # The counted polls stay in ingestion_poll_daily, where revision 0006 also reads them.
    routine = sa.text("""
        finished_at IS NOT NULL AND items_inserted = 0 AND (
            (status = 'success' AND (error_text IS NULL OR error_text = ''))
            OR (status = 'skipped_backoff' AND items_seen = 0)
        )
    """)
    op.create_index(
        "ix_ingestion_runs_routine", "ingestion_runs", ["finished_at"],
        postgresql_where=routine, sqlite_where=routine,
    )
