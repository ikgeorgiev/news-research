"""Remember individual articles per browser, including out-of-order arrivals."""
import sqlalchemy as sa
from alembic import op

revision = "20261228_0010"
down_revision = "20261228_0009"
branch_labels = None
depends_on = None


def upgrade():
    # Import the old per-scope cutoffs once, under the subscription row lock,
    # using the same eligibility rules as normal dispatch.
    columns = sa.inspect(op.get_bind()).get_columns("push_subscriptions")
    if "receipts_initialized" not in {c["name"] for c in columns}:
        op.add_column("push_subscriptions", sa.Column(
            "receipts_initialized", sa.Boolean(), nullable=False, server_default=sa.false(),
        ))
    op.create_table(
        "push_receipts",
        sa.Column("subscription_id", sa.Integer(), sa.ForeignKey("push_subscriptions.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("article_id", sa.Integer(), sa.ForeignKey("articles.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("sent_at", sa.DateTime(timezone=True)),
    )
    op.create_index("ix_push_receipts_article_id", "push_receipts", ["article_id"])


def downgrade():
    if op.get_bind().scalar(sa.text("SELECT 1 FROM push_receipts LIMIT 1")):
        raise RuntimeError(
            "Push receipts exist. Export and clear them or restore a pre-upgrade backup before downgrading."
        )
    op.drop_table("push_receipts")
    op.drop_column("push_subscriptions", "receipts_initialized")
