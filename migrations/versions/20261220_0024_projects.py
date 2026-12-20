"""Projects (PR1): folders of chats with a shared memory, shared files and an instruction.
A chat is in one project or none (`conversations.project_id`); its runs carry the project's
block pinned at the first run (`project_block`) and, later, the changes since then
(`project_seen`, `runs.project_delta`). `runs.preset` names the preset a run went with.

Revision ID: 0024
Revises: 0023
Create Date: 2026-12-20
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0024"
down_revision: str | None = "0023"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

TZ = sa.DateTime(timezone=True)


def upgrade() -> None:
    op.create_table(
        "projects",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("description", sa.Text(), server_default=sa.text("''"), nullable=False),
        sa.Column("icon", sa.Text(), nullable=True),
        sa.Column("color", sa.Text(), nullable=True),
        sa.Column("instructions", sa.Text(), server_default=sa.text("''"), nullable=False),
        sa.Column(
            "instructions_cloud", sa.Boolean(), server_default=sa.text("false"), nullable=False
        ),
        sa.Column("default_kind", sa.Text(), server_default=sa.text("'agent'"), nullable=False),
        sa.Column("default_preset", sa.Text(), nullable=True),
        sa.Column("default_general_model", sa.Text(), nullable=True),
        sa.Column("local_only", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column(
            "auto_accept_handoffs", sa.Boolean(), server_default=sa.text("false"), nullable=False
        ),
        sa.Column("notes_folder_id", sa.UUID(), nullable=True),
        sa.Column("machine_path", sa.Text(), nullable=True),
        sa.Column("position", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("memory_no", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("archived_at", TZ, nullable=True),
        sa.Column("created_at", TZ, server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", TZ, server_default=sa.text("now()"), nullable=False),
        sa.CheckConstraint(
            "default_kind IN ('agent','general','code')", name=op.f("ck_projects_default_kind")
        ),
        sa.ForeignKeyConstraint(
            ["notes_folder_id"],
            ["note_folders.id"],
            name=op.f("fk_projects_notes_folder_id_note_folders"),
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_projects")),
    )
    op.create_table(
        "project_memory",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("project_id", sa.UUID(), nullable=False),
        sa.Column("no", sa.Integer(), nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("text", sa.Text(), nullable=False),
        sa.Column("state", sa.Text(), server_default=sa.text("'accepted'"), nullable=False),
        sa.Column("closed_note", sa.Text(), nullable=True),
        sa.Column("closes_id", sa.UUID(), nullable=True),
        sa.Column("cloud", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("source", sa.Text(), server_default=sa.text("'user'"), nullable=False),
        sa.Column("conversation_id", sa.Text(), nullable=True),
        sa.Column("created_by", sa.Text(), server_default=sa.text("''"), nullable=False),
        sa.Column("created_at", TZ, server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", TZ, server_default=sa.text("now()"), nullable=False),
        sa.Column("decided_at", TZ, nullable=True),
        sa.Column("closed_at", TZ, nullable=True),
        sa.CheckConstraint(
            "kind IN ('fact','decision','open','preference','todo')",
            name=op.f("ck_project_memory_kind"),
        ),
        sa.CheckConstraint(
            "state IN ('proposed','accepted','rejected','closed')",
            name=op.f("ck_project_memory_state"),
        ),
        sa.CheckConstraint(
            "source IN ('user','agent','handoff','digest')", name=op.f("ck_project_memory_source")
        ),
        sa.ForeignKeyConstraint(
            ["closes_id"],
            ["project_memory.id"],
            name=op.f("fk_project_memory_closes_id_project_memory"),
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["conversation_id"],
            ["conversations.id"],
            name=op.f("fk_project_memory_conversation_id_conversations"),
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name=op.f("fk_project_memory_project_id_projects"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_project_memory")),
        sa.UniqueConstraint("project_id", "no", name=op.f("uq_project_memory_project_id_no")),
    )
    op.create_index(
        op.f("ix_project_memory_project_id_state"),
        "project_memory",
        ["project_id", "state"],
        unique=False,
    )
    op.create_table(
        "project_files",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("project_id", sa.UUID(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("source", sa.Text(), server_default=sa.text("'upload'"), nullable=False),
        sa.Column("link_path", sa.Text(), nullable=True),
        sa.Column("disk_name", sa.Text(), nullable=True),
        sa.Column("mime", sa.Text(), nullable=False),
        sa.Column("size_bytes", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.Column("sha256", sa.Text(), nullable=True),
        sa.Column("text_state", sa.Text(), server_default=sa.text("'none'"), nullable=False),
        sa.Column("text_chars", sa.Integer(), nullable=True),
        sa.Column("summary", sa.Text(), nullable=True),
        sa.Column("cloud", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("always", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("snapshot_at", TZ, nullable=True),
        sa.Column("created_by", sa.Text(), server_default=sa.text("''"), nullable=False),
        sa.Column("created_at", TZ, server_default=sa.text("now()"), nullable=False),
        sa.Column("updated_at", TZ, server_default=sa.text("now()"), nullable=False),
        sa.CheckConstraint("source IN ('upload','link')", name=op.f("ck_project_files_source")),
        sa.CheckConstraint(
            "text_state IN ('none','pending','ok','failed','unsupported')",
            name=op.f("ck_project_files_text_state"),
        ),
        sa.ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name=op.f("fk_project_files_project_id_projects"),
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_project_files")),
    )
    op.create_index(
        op.f("ix_project_files_project_id"), "project_files", ["project_id"], unique=False
    )
    op.create_table(
        "project_agent_events",
        sa.Column("id", sa.Text(), nullable=False),
        sa.Column("op", sa.Text(), nullable=False),
        sa.Column("project_id", sa.UUID(), nullable=True),
        sa.Column("result", sa.Text(), nullable=False),
        sa.Column("at", TZ, server_default=sa.text("now()"), nullable=False),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_project_agent_events")),
    )
    op.create_index(
        op.f("ix_project_agent_events_at"), "project_agent_events", ["at"], unique=False
    )
    op.add_column("conversations", sa.Column("project_id", sa.UUID(), nullable=True))
    op.add_column("conversations", sa.Column("project_block", sa.Text(), nullable=True))
    op.add_column(
        "conversations",
        sa.Column("project_seen", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
    )
    op.create_foreign_key(
        op.f("fk_conversations_project_id_projects"),
        "conversations",
        "projects",
        ["project_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_index(
        op.f("ix_conversations_project_id"), "conversations", ["project_id"], unique=False
    )
    op.add_column("runs", sa.Column("preset", sa.Text(), nullable=True))
    op.add_column("runs", sa.Column("project_delta", sa.Text(), nullable=True))


def downgrade() -> None:
    op.drop_column("runs", "project_delta")
    op.drop_column("runs", "preset")
    op.drop_index(op.f("ix_conversations_project_id"), table_name="conversations")
    op.drop_constraint(
        op.f("fk_conversations_project_id_projects"), "conversations", type_="foreignkey"
    )
    op.drop_column("conversations", "project_seen")
    op.drop_column("conversations", "project_block")
    op.drop_column("conversations", "project_id")
    op.drop_index(op.f("ix_project_agent_events_at"), table_name="project_agent_events")
    op.drop_table("project_agent_events")
    op.drop_index(op.f("ix_project_files_project_id"), table_name="project_files")
    op.drop_table("project_files")
    op.drop_index(op.f("ix_project_memory_project_id_state"), table_name="project_memory")
    op.drop_table("project_memory")
    op.drop_table("projects")
