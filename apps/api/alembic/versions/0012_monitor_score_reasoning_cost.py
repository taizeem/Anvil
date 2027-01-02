"""Add judge reasoning and cost to monitor scores (issue #280).

Both are nullable with no default: rows written earlier are unknown, not free.

Revision ID: 0012
Revises: 0011
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0012"
down_revision = "0011"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("monitor_scores", sa.Column("judge_reasoning", postgresql.JSONB, nullable=True))
    op.add_column("monitor_scores", sa.Column("cost_usd", sa.Numeric(12, 6), nullable=True))


def downgrade() -> None:
    op.drop_column("monitor_scores", "cost_usd")
    op.drop_column("monitor_scores", "judge_reasoning")
