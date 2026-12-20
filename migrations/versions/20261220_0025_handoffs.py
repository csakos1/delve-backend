"""Handoffs (AT1): documents written from a chat for a new chat to go on from - written
between runs, one model call a step, stored as a project file or a note. A project keeps
the numbers its next handoff gives its decisions and open items (AX3).

Revision ID: 0025
Revises: 0024
Create Date: 2026-12-20
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0025"
down_revision: str | None = "0024"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

TZ = sa.DateTime(timezone=True)


def upgrade() -> None:
    op.add_column(
        "projects",
        sa.Column("next_decision_no", sa.Integer(), server_default=sa.text("1"), nullable=False),
    )
    op.add_column(
        "projects",
        sa.Column("next_open_no", sa.Integer(), server_default=sa.text("1"), nullable=False),
    )
    op.create_table(
        "handoffs",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("conversation_id", sa.Text(), nullable=False),
        sa.Column("project_id", sa.UUID(), nullable=True),
        sa.Column("status", sa.Text(), server_default=sa.text("'queued'"), nullable=False),
        sa.Column("depth", sa.Text(), server_default=sa.text("'detailed'"), nullable=False),
        sa.Column("mode", sa.Text(), server_default=sa.text("'new'"), nullable=False),
        sa.Column("language", sa.Text(), server_default=sa.text("'Hungarian'"), nullable=False),
        sa.Column("upto_message_id", sa.BigInteger(), nullable=False),
        sa.Column("step", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("steps", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("work", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("text", sa.Text(), nullable=True),
        sa.Column("facts", sa.Text(), nullable=True),
        sa.Column("check", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("transcript_tokens", sa.Integer(), nullable=True),
        sa.Column("file_id", sa.UUID(), nullable=True),
        sa.Column("note_id", sa.UUID(), nullable=True),
        sa.Column("previous_id", sa.UUID(), nullable=True),
        sa.Column("continued_in", sa.Text(), nullable=True),
        sa.Column("decision_from", sa.Integer(), nullable=True),
        sa.Column("decision_to", sa.Integer(), nullable=True),
        sa.Column("open_from", sa.Integer(), nullable=True),
        sa.Column("open_to", sa.Integer(), nullable=True),
        sa.Column("times", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("failures", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("created_by", sa.Text(), server_default=sa.text("''"), nullable=False),
        sa.Column("created_at", TZ, server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", TZ, server_default=sa.text("now()"), nullable=False),
        sa.Column("started_at", TZ, nullable=True),
        sa.Column("finished_at", TZ, nullable=True),
        sa.CheckConstraint(
            "status IN ('queued','running','done','failed','cancelled')",
            name=op.f("ck_handoffs_status"),
        ),
        sa.CheckConstraint(
            "depth IN ('brief','detailed','thorough')", name=op.f("ck_handoffs_depth")
        ),
        sa.CheckConstraint(
            "mode IN ('new','consolidated','supplement')", name=op.f("ck_handoffs_mode")
        ),
        sa.ForeignKeyConstraint(
            ["conversation_id"],
            ["conversations.id"],
            name=op.f("fk_handoffs_conversation_id_conversations"),
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name=op.f("fk_handoffs_project_id_projects"),
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["file_id"],
            ["project_files.id"],
            name=op.f("fk_handoffs_file_id_project_files"),
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["note_id"], ["notes.id"], name=op.f("fk_handoffs_note_id_notes"), ondelete="SET NULL"
        ),
        sa.ForeignKeyConstraint(
            ["previous_id"],
            ["handoffs.id"],
            name=op.f("fk_handoffs_previous_id_handoffs"),
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["continued_in"],
            ["conversations.id"],
            name=op.f("fk_handoffs_continued_in_conversations"),
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_handoffs")),
    )
    op.create_index(op.f("ix_handoffs_conversation_id"), "handoffs", ["conversation_id"])
    op.create_index(op.f("ix_handoffs_project_id"), "handoffs", ["project_id"])
    op.create_index(op.f("ix_handoffs_status_created_at"), "handoffs", ["status", "created_at"])


def downgrade() -> None:
    op.drop_index(op.f("ix_handoffs_status_created_at"), table_name="handoffs")
    op.drop_index(op.f("ix_handoffs_project_id"), table_name="handoffs")
    op.drop_index(op.f("ix_handoffs_conversation_id"), table_name="handoffs")
    op.drop_table("handoffs")
    op.drop_column("projects", "next_open_no")
    op.drop_column("projects", "next_decision_no")
