"""Drop indexes that repeat a primary key or the first column of a wider index."""
from alembic import op

revision = "20261227_0008"
down_revision = "20261210_0007"
branch_labels = None
depends_on = None

REDUNDANT_INDEXES = (
    ("tickers", "id"),
    ("sources", "id"),
    ("feed_poll_state", "id"),
    ("articles", "id"),
    ("article_tickers", "id"),
    ("raw_feed_items", "id"),
    ("ingestion_runs", "id"),
    ("push_subscriptions", "id"),
    ("article_tickers", "article_id"),  # uq_article_ticker
    ("raw_feed_items", "source_id"),  # ix_raw_feed_items_source_guid
    ("ingestion_runs", "source_id"),  # ix_runs_source_started
)


def upgrade():
    for table, column in REDUNDANT_INDEXES:
        op.drop_index(f"ix_{table}_{column}", table_name=table, if_exists=True)


def downgrade():
    for table, column in REDUNDANT_INDEXES:
        op.create_index(f"ix_{table}_{column}", table, [column])
