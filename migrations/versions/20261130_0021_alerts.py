"""Alerts (C3): what a rule found wrong on the machine, firing until it is resolved. At
most one firing row per `(rule, key)`.

Revision ID: 0021
Revises: 0020
Create Date: 2026-11-30
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0021"
down_revision: str | None = "0020"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

TZ = sa.DateTime(timezone=True)


def upgrade() -> None:
    op.create_table(
        "alerts",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("rule", sa.Text(), nullable=False),
        sa.Column("key", sa.Text(), nullable=False),
        sa.Column("severity", sa.Text(), nullable=False),
        sa.Column("state", sa.Text(), server_default=sa.text("'firing'"), nullable=False),
        sa.Column("target", sa.Text(), nullable=False),
        sa.Column("title", sa.Text(), nullable=False),
        sa.Column("subtitle", sa.Text(), nullable=True),
        sa.Column(
            "detail",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column("started_at", TZ, nullable=False),
        sa.Column("updated_at", TZ, server_default=sa.text("now()"), nullable=False),
        sa.Column("resolved_at", TZ, nullable=True),
        sa.Column("notified_at", TZ, nullable=True),
        sa.Column("acked_at", TZ, nullable=True),
        sa.Column("acked_by", sa.Text(), nullable=True),
        sa.CheckConstraint("severity IN ('warn','alert')", name=op.f("ck_alerts_severity")),
        sa.CheckConstraint("state IN ('firing','resolved')", name=op.f("ck_alerts_state")),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_alerts")),
    )
    op.create_index(
        "uq_alerts_rule_key_firing",
        "alerts",
        ["rule", "key"],
        unique=True,
        postgresql_where=sa.text("state = 'firing'"),
    )
    op.create_index(
        op.f("ix_alerts_state_started_at"), "alerts", ["state", "started_at"], unique=False
    )


def downgrade() -> None:
    op.drop_index(op.f("ix_alerts_state_started_at"), table_name="alerts")
    op.drop_index("uq_alerts_rule_key_firing", table_name="alerts")
    op.drop_table("alerts")
