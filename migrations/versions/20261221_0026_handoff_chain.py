"""Handoffs go on (AT1b-2): a chat remembers the handoff it started from - its text is a
part of the chat's pinned block -, and a handoff's file that a consolidated one replaced
steps back (kept, but not in the chats' file index).

Revision ID: 0026
Revises: 0025
Create Date: 2026-12-21
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0026"
down_revision: str | None = "0025"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("conversations", sa.Column("handoff_id", sa.UUID(), nullable=True))
    op.create_foreign_key(
        op.f("fk_conversations_handoff_id_handoffs"),
        "conversations",
        "handoffs",
        ["handoff_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_index(op.f("ix_conversations_handoff_id"), "conversations", ["handoff_id"])
    op.add_column(
        "project_files",
        sa.Column("superseded", sa.Boolean(), server_default=sa.text("false"), nullable=False),
    )


def downgrade() -> None:
    op.drop_column("project_files", "superseded")
    op.drop_index(op.f("ix_conversations_handoff_id"), table_name="conversations")
    op.drop_constraint(
        op.f("fk_conversations_handoff_id_handoffs"), "conversations", type_="foreignkey"
    )
    op.drop_column("conversations", "handoff_id")
