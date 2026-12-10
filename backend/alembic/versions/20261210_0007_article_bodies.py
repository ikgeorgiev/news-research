"""Store immutable archived reader article bodies in the database."""
from alembic import op
import sqlalchemy as sa

revision = "20261210_0007"
down_revision = "20261121_0006"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "article_bodies",
        sa.Column("article_id", sa.Integer(), sa.ForeignKey("articles.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("wire_key", sa.String(64), nullable=False),
        sa.Column("body_json", sa.Text(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )


def downgrade():
    op.drop_table("article_bodies")
