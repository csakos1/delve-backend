"""Projects (PR1): the limits, the error and the JSON shapes."""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any

from delve.db.models import Project, ProjectFile, ProjectMemory

NAME_MAX = 80
DESCRIPTION_MAX = 500
INSTRUCTIONS_MAX = 8000
ICON_MAX = 32
COLOR_MAX = 32
MODEL_MAX = 200  # a preset's or a General model's name
PATH_MAX = 1024
MEMORY_TEXT_MAX = 600
CLOSED_NOTE_MAX = 300
SUMMARY_MAX = 200
FILE_MAX_BYTES = 20 * 1024 * 1024  # decision 2752: as an attachment
PROJECT_MAX_BYTES = 1024 * 1024 * 1024  # decision 2752
ALWAYS_MAX_CHARS = 8000  # a file whose text is in every chat's block
TEXT_MAX_CHARS = 2_000_000  # extracted text beyond this is cut
PROJECTS_MAX = 200
CHATS_IN_DETAIL = 200

KINDS = ("agent", "general", "code")
MEMORY_KINDS = ("fact", "decision", "open", "preference", "todo")
MEMORY_STATES = ("proposed", "accepted", "rejected", "closed")
MEMORY_SOURCES = ("user", "agent", "handoff", "digest")
TEXT_STATES = ("none", "pending", "ok", "failed", "unsupported")

_CONTROL = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
_BLANKS = re.compile(r"\n{3,}")


class ProjectError(Exception):
    """A request the project rules refuse; `status` is the HTTP status for REST."""

    def __init__(self, code: str, message: str, status: int = 400) -> None:
        super().__init__(message)
        self.code, self.message, self.status = code, message, status


def clean_line(text: str, limit: int) -> str:
    """One line: control characters out, whitespace collapsed, at most `limit`."""
    return " ".join(_CONTROL.sub("", text).split())[:limit]


def clean_text(text: str, limit: int) -> str:
    """A text: line ends normalised, control characters out, at most two blank lines in a
    row, trimmed, at most `limit` characters."""
    text = _CONTROL.sub("", text.replace("\r\n", "\n").replace("\r", "\n"))
    return _BLANKS.sub("\n\n", text).strip()[:limit]


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value else None


def project_out(p: Project, counts: dict[str, Any] | None = None) -> dict[str, Any]:
    """A project; `counts` (chats, memory, proposals, files, bytes, last_active_at) from
    the service, zero without them."""
    c = counts or {}
    return {
        "id": str(p.id),
        "name": p.name,
        "description": p.description,
        "icon": p.icon,
        "color": p.color,
        "instructions": p.instructions,
        "instructions_cloud": p.instructions_cloud,
        "default_kind": p.default_kind,
        "default_preset": p.default_preset,
        "default_general_model": p.default_general_model,
        "local_only": p.local_only,
        "auto_accept_handoffs": p.auto_accept_handoffs,
        "notes_folder_id": str(p.notes_folder_id) if p.notes_folder_id else None,
        "machine_path": p.machine_path,
        "position": p.position,
        "archived": p.archived_at is not None,
        "archived_at": _iso(p.archived_at),
        "created_at": _iso(p.created_at),
        "updated_at": _iso(p.updated_at),
        "chats": int(c.get("chats", 0)),
        "memory": int(c.get("memory", 0)),
        "proposals": int(c.get("proposals", 0)),
        "files": int(c.get("files", 0)),
        "bytes": int(c.get("bytes", 0)),
        "last_active_at": _iso(c.get("last_active_at")),
    }


def memory_out(m: ProjectMemory, closes_no: int | None = None) -> dict[str, Any]:
    return {
        "id": str(m.id),
        "project_id": str(m.project_id),
        "no": m.no,
        "kind": m.kind,
        "text": m.text,
        "state": m.state,
        "closed_note": m.closed_note,
        "closes_id": str(m.closes_id) if m.closes_id else None,
        "closes_no": closes_no,
        "cloud": m.cloud,
        "source": m.source,
        "conversation_id": m.conversation_id,
        "by": m.created_by,
        "created_at": _iso(m.created_at),
        "updated_at": _iso(m.updated_at),
        "decided_at": _iso(m.decided_at),
        "closed_at": _iso(m.closed_at),
    }


def file_out(f: ProjectFile) -> dict[str, Any]:
    return {
        "id": str(f.id),
        "project_id": str(f.project_id),
        "name": f.name,
        "source": f.source,
        "link_path": f.link_path,
        "available": f.disk_name is not None,
        "mime": f.mime,
        "size_bytes": f.size_bytes,
        "sha256": f.sha256,
        "text_state": f.text_state,
        "text_chars": f.text_chars,
        "summary": f.summary,
        "cloud": f.cloud,
        "always": f.always,
        "superseded": f.superseded,
        "snapshot_at": _iso(f.snapshot_at),
        "by": f.created_by,
        "created_at": _iso(f.created_at),
        "updated_at": _iso(f.updated_at),
    }
