"""Record which preferreds and notes of a fund each article names."""
import sqlalchemy as sa
from alembic import op

revision = "20261229_0011"
down_revision = "20261228_0010"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "article_preferreds",
        sa.Column("article_id", sa.Integer(), sa.ForeignKey("articles.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("symbol", sa.String(16), primary_key=True),
        sa.Column("ticker_id", sa.Integer(), sa.ForeignKey("tickers.id", ondelete="CASCADE"), nullable=False),
    )
    op.create_index("ix_article_preferreds_symbol", "article_preferreds", ["symbol", "article_id"])
    op.create_table(
        "preferred_scans",
        sa.Column("ticker_id", sa.Integer(), sa.ForeignKey("tickers.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("fingerprint", sa.String(64), nullable=False),
    )


def downgrade():
    # Both tables are derived from saved articles, so nothing is lost.
    op.drop_table("preferred_scans")
    op.drop_table("article_preferreds")
