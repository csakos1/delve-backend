"""Notes (J1): folders and notes the phone, the desktop app and the agent share. One
sequence (`note_seq`) orders every change of both tables, the clients' download cursor;
`note_agent_events` keeps the ids of the agent's applied events.

Revision ID: 0023
Revises: 0022
Create Date: 2026-12-12
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0023"
down_revision: str | None = "0022"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

TZ = sa.DateTime(timezone=True)


def upgrade() -> None:
    op.execute("CREATE SEQUENCE note_seq")
    op.create_table(
        "note_folders",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("kind", sa.Text(), server_default=sa.text("'notes'"), nullable=False),
        sa.Column("position", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("is_default", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("rev", sa.Integer(), server_default=sa.text("1"), nullable=False),
        sa.Column("seq", sa.BigInteger(), nullable=False),
        sa.Column("updated_at", TZ, nullable=False),
        sa.Column("updated_by", sa.Text(), server_default=sa.text("''"), nullable=False),
        sa.Column("deleted_at", TZ, nullable=True),
        sa.Column("created_at", TZ, server_default=sa.text("now()"), nullable=False),
        sa.CheckConstraint("kind IN ('notes','checklist')", name=op.f("ck_note_folders_kind")),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_note_folders")),
    )
    op.create_index(op.f("ix_note_folders_seq"), "note_folders", ["seq"], unique=False)
    op.create_index(
        "uq_note_folders_default",
        "note_folders",
        ["is_default"],
        unique=True,
        postgresql_where=sa.text("is_default"),
    )
    op.create_table(
        "notes",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("folder_id", sa.UUID(), nullable=False),
        sa.Column("title", sa.Text(), server_default=sa.text("''"), nullable=False),
        sa.Column("body", sa.Text(), server_default=sa.text("''"), nullable=False),
        sa.Column("done", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("pinned", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("position", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("rev", sa.Integer(), server_default=sa.text("1"), nullable=False),
        sa.Column("body_rev", sa.Integer(), server_default=sa.text("1"), nullable=False),
        sa.Column("seq", sa.BigInteger(), nullable=False),
        sa.Column("created_at", TZ, nullable=False),
        sa.Column("updated_at", TZ, nullable=False),
        sa.Column("updated_by", sa.Text(), server_default=sa.text("''"), nullable=False),
        sa.Column("trashed_at", TZ, nullable=True),
        sa.Column("purged", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.ForeignKeyConstraint(
            ["folder_id"], ["note_folders.id"], name=op.f("fk_notes_folder_id_note_folders")
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_notes")),
    )
    op.create_index(op.f("ix_notes_folder_id"), "notes", ["folder_id"], unique=False)
    op.create_index(op.f("ix_notes_seq"), "notes", ["seq"], unique=False)
    op.create_table(
        "note_agent_events",
        sa.Column("id", sa.Text(), nullable=False),
        sa.Column("op", sa.Text(), nullable=False),
        sa.Column("note_id", sa.UUID(), nullable=True),
        sa.Column("result", sa.Text(), nullable=False),
        sa.Column("at", TZ, server_default=sa.text("now()"), nullable=False),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_note_agent_events")),
    )
    op.create_index(op.f("ix_note_agent_events_at"), "note_agent_events", ["at"], unique=False)


def downgrade() -> None:
    op.drop_index(op.f("ix_note_agent_events_at"), table_name="note_agent_events")
    op.drop_table("note_agent_events")
    op.drop_index(op.f("ix_notes_seq"), table_name="notes")
    op.drop_index(op.f("ix_notes_folder_id"), table_name="notes")
    op.drop_table("notes")
    op.drop_index(
        "uq_note_folders_default",
        table_name="note_folders",
        postgresql_where=sa.text("is_default"),
    )
    op.drop_index(op.f("ix_note_folders_seq"), table_name="note_folders")
    op.drop_table("note_folders")
    op.execute("DROP SEQUENCE note_seq")
