"""Timeline (C2): one row per thing that happened on the machine - a boot, a start of the
backend, a watched unit going down or coming back, what an app asked of llama-server, a
failed run, a missed schedule, a package transaction, a cron incident. `(kind, ref)` is
unique, so what is read twice is written once.

Revision ID: 0020
Revises: 0019
Create Date: 2026-11-30
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0020"
down_revision: str | None = "0019"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

TZ = sa.DateTime(timezone=True)


def upgrade() -> None:
    op.create_table(
        "timeline_events",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("at", TZ, nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("category", sa.Text(), nullable=False),
        sa.Column("severity", sa.Text(), server_default=sa.text("'info'"), nullable=False),
        sa.Column("ref", sa.Text(), nullable=False),
        sa.Column("title", sa.Text(), nullable=False),
        sa.Column("subtitle", sa.Text(), nullable=True),
        sa.Column(
            "detail",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column("created_at", TZ, server_default=sa.text("now()"), nullable=False),
        sa.CheckConstraint(
            "severity IN ('info','warn','alert')", name=op.f("ck_timeline_events_severity")
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_timeline_events")),
        sa.UniqueConstraint("kind", "ref", name=op.f("uq_timeline_events_kind_ref")),
    )
    op.create_index(op.f("ix_timeline_events_at_id"), "timeline_events", ["at", "id"], unique=False)
    op.create_index(
        op.f("ix_timeline_events_category_at"),
        "timeline_events",
        ["category", "at"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index(op.f("ix_timeline_events_category_at"), table_name="timeline_events")
    op.drop_index(op.f("ix_timeline_events_at_id"), table_name="timeline_events")
    op.drop_table("timeline_events")
