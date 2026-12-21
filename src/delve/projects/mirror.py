"""Projects (PR1): the mirror the agent reads, and the agent's proposals.

The backend writes, two seconds after a change, into the projects directory (2750
`delve:agent`, delve-infra D-74):

    index.json            {v, projects: [{id, name, archived}], conversations:
                          {conversation_id: project_id}} - how the agent's `project` tool
                          knows the project of the chat it runs in
    <project>/project.json  the project for the tool: instruction, bound places, files,
                          memory (every state but rejected), chats
    <project>/index.md    the same for reading
    <project>/memory.md   the accepted memory by kind, the closed entries, the proposals
                          waiting for the user
    <project>/chats/<conversation>.md  the text of each agent chat of the project (the
                          user's and the agent's messages; tool steps as one line a run)

`files/` and `text/` are written when a file comes (`delve.projects.files`).

The agent's `project` tool appends what it proposes to `projects.jsonl` in the card
directory: one JSON line `{v: 1, id: <32 hex>, ts, op: "propose", project_id,
conversation_id, kind, text, closes_no?}`. The backend makes each a proposal once
(`project_agent_events`), as "agent"; only the user accepts it (decision 2760).
"""

from __future__ import annotations

import contextlib
import json
import re
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from delve.db.models import Conversation, Message, Project, ProjectFile, ProjectMemory
from delve.projects.block import KIND_HEADS, ORDER, TEXT_SUBDIR, _local, _size, ordered
from delve.projects.core import MEMORY_KINDS, MEMORY_TEXT_MAX
from delve.projects.files import write_if_changed

INDEX_FILE = "index.json"
PROJECT_FILE = "project.json"
OVERVIEW_FILE = "index.md"
MEMORY_FILE = "memory.md"
CHATS_SUBDIR = "chats"
CHAT_MAX_CHARS = 300_000  # a longer chat keeps its start and its end
CHAT_HEAD_CHARS = 30_000
STRAY_AFTER_S = 600.0
EVENT_VERSION = 1
EVENT_LINE_MAX = 16 * 1024
_EVENT_ID = re.compile(r"[0-9a-f]{32}")
_UUID_DIR = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, indent=1, sort_keys=True) + "\n"


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value else None


def render_index(projects: Sequence[Project], chats: Sequence[tuple[str, uuid.UUID]]) -> str:
    return _json(
        {
            "v": 1,
            "projects": [
                {"id": str(p.id), "name": p.name, "archived": p.archived_at is not None}
                for p in projects
            ],
            "conversations": {cid: str(pid) for cid, pid in chats},
        }
    )


def _entry(r: ProjectMemory, numbers: dict[uuid.UUID, int]) -> dict[str, Any]:
    return {
        "no": r.no,
        "kind": r.kind,
        "state": r.state,
        "text": r.text,
        "closed_note": r.closed_note,
        "closes_no": numbers.get(r.closes_id) if r.closes_id else None,
        "source": r.source,
        "updated": _iso(r.updated_at),
    }


def render_project(
    p: Project,
    rows: Sequence[ProjectMemory],
    files: Sequence[ProjectFile],
    chats: Sequence[Conversation],
    *,
    notes_folder: str | None,
) -> str:
    numbers = {r.id: r.no for r in rows}
    return _json(
        {
            "v": 1,
            "id": str(p.id),
            "name": p.name,
            "description": p.description,
            "instructions": p.instructions,
            "local_only": p.local_only,
            "archived": p.archived_at is not None,
            "notes_folder": (
                {"id": str(p.notes_folder_id), "name": notes_folder}
                if p.notes_folder_id and notes_folder
                else None
            ),
            "machine_path": p.machine_path,
            "files": [
                {
                    "id": str(f.id),
                    "name": f.name,
                    "source": f.source,
                    "link_path": f.link_path,
                    "size": f.size_bytes,
                    "mime": f.mime,
                    "path": f"files/{f.id}/{f.disk_name}" if f.disk_name else None,
                    "text": f"{TEXT_SUBDIR}/{f.id}.txt" if f.text_state == "ok" else None,
                    "text_state": f.text_state,
                    "summary": f.summary,
                    "superseded": f.superseded,
                    "snapshot": _iso(f.snapshot_at),
                    "updated": _iso(f.updated_at),
                }
                for f in files
            ],
            "memory": [_entry(r, numbers) for r in rows if r.state != "rejected"],
            "chats": [
                {
                    "id": c.id,
                    "title": c.title or "(untitled)",
                    "file": f"chats/{c.id}.md",
                    "created": _iso(c.created_at),
                    "updated": _iso(c.updated_at),
                    "archived": c.archived,
                }
                for c in chats
            ],
        }
    )


def render_overview(
    p: Project,
    rows: Sequence[ProjectMemory],
    files: Sequence[ProjectFile],
    chats: Sequence[Conversation],
    *,
    notes_folder: str | None,
) -> str:
    lines = [f"# {p.name}", ""]
    if p.description:
        lines += [p.description, ""]
    lines.append(
        "The user's project, written by Delve (project.json has the same for tools). "
        "Change nothing here: propose memory with the project tool."
    )
    if p.instructions:
        lines += ["", "## Instructions", p.instructions]
    if p.notes_folder_id and notes_folder:
        lines += ["", f"Notes folder: {notes_folder} (folder_id {p.notes_folder_id})"]
    if p.machine_path:
        lines += ["", f"Folder on the machine (the user's): {p.machine_path}"]
    lines += ["", "## Files"]
    if not files:
        lines.append("(none)")
    for f in files:
        where = (
            f"{TEXT_SUBDIR}/{f.id}.txt"
            if f.text_state == "ok"
            else (f"files/{f.id}/{f.disk_name}" if f.disk_name else "no copy yet")
        )
        link = f" (linked: {f.link_path})" if f.source == "link" else ""
        about = f" - {f.summary}" if f.summary else ""
        if f.superseded:
            about += " (an older handoff: a newer one replaced it)"
        lines.append(f"- {f.name}{link}, {_size(f.size_bytes)}: {where}{about}")
    lines += ["", "## Chats (newest first)"]
    if not chats:
        lines.append("(none)")
    for c in chats:
        lines.append(f"- {c.title or '(untitled)'} - {_local(c.updated_at)} - chats/{c.id}.md")
    live = sum(1 for r in rows if r.state == "accepted" and r.closes_id is None)
    waiting = sum(1 for r in rows if r.state == "proposed")
    lines += ["", f"Memory: {live} entries, {waiting} proposals waiting - memory.md"]
    return "\n".join(lines) + "\n"


def render_memory(p: Project, rows: Sequence[ProjectMemory]) -> str:
    numbers = {r.id: r.no for r in rows}
    live = [r for r in rows if r.state == "accepted" and r.closes_id is None]
    lines = [
        f"# {p.name} - project memory",
        "",
        "Accepted by the user. #numbers name the entries (propose closing one with its number).",
    ]
    by_kind: dict[str, list[ProjectMemory]] = {}
    for r in ordered(live):
        by_kind.setdefault(r.kind, []).append(r)
    for kind in ORDER:
        lines += ["", f"## {KIND_HEADS[kind]}"]
        lines += [f"- #{r.no} {r.text}" for r in by_kind.get(kind, [])] or ["(none)"]
    closed = sorted((r for r in rows if r.state == "closed"), key=lambda r: -r.no)
    if closed:
        lines += ["", "## Closed"]
        for r in closed:
            note = f" - {r.closed_note}" if r.closed_note else ""
            lines.append(f"- #{r.no} {r.kind}: {r.text}{note}")
    waiting = [r for r in rows if r.state == "proposed"]
    if waiting:
        lines += ["", "## Proposals waiting for the user"]
        for r in waiting:
            target = numbers.get(r.closes_id) if r.closes_id else None
            what = f"close #{target}" if target else r.kind
            lines.append(f"- #{r.no} ({what}, by {r.source}): {r.text}")
    return "\n".join(lines) + "\n"


def render_chat(
    c: Conversation,
    project: str,
    messages: Sequence[Message],
    steps: dict[str, list[str]],
    models: dict[str, str],
) -> str:
    """A chat's text: front matter, then the user's and the agent's messages."""
    out = [
        "---",
        f"id: {c.id}",
        f"title: {c.title or '(untitled)'}",
        f"project: {project}",
        f"created: {_local(c.created_at)}",
        f"updated: {_local(c.updated_at)}",
        "---",
    ]
    for m in messages:
        if m.role not in ("user", "assistant") or (not m.content and m.role == "user"):
            continue
        head = f"## {m.role} · {_local(m.created_at)}"
        if m.role == "assistant":
            model = models.get(m.run_id or "")
            tools = steps.get(m.run_id or "", [])
            if model:
                head += f" · {model}"
            if tools:
                head += f" · {len(tools)} tool steps ({_tools(tools)})"
            if m.status != "final":
                head += f" · {m.status}"
        out += ["", head, m.content or "(no text)"]
    text = "\n".join(out) + "\n"
    if len(text) > CHAT_MAX_CHARS:
        tail = CHAT_MAX_CHARS - CHAT_HEAD_CHARS
        cut = "\n\n[… the middle of the chat is left out …]\n\n"
        text = f"{text[:CHAT_HEAD_CHARS]}{cut}{text[-tail:]}"
    return text


def _tools(names: Sequence[str]) -> str:
    counts: dict[str, int] = {}
    for n in names:
        counts[n] = counts.get(n, 0) + 1
    return ", ".join(f"{n} ×{k}" if k > 1 else n for n, k in counts.items())


@dataclass(frozen=True, slots=True)
class ProjectFiles:
    """One project's rendered files (chats: conversation id -> text, or None: unchanged)."""

    project_json: str
    overview: str
    memory: str
    chats: dict[str, str | None]


def write_project(directory: Path, rendered: ProjectFiles) -> int:
    """Writes what changed, removes the chat files of chats gone; returns how many files
    it wrote or removed."""
    directory.mkdir(exist_ok=True)  # inherits the group (setgid)
    changed = int(write_if_changed(directory / PROJECT_FILE, rendered.project_json))
    changed += write_if_changed(directory / OVERVIEW_FILE, rendered.overview)
    changed += write_if_changed(directory / MEMORY_FILE, rendered.memory)
    sub = directory / CHATS_SUBDIR
    sub.mkdir(exist_ok=True)
    for cid, text in rendered.chats.items():
        if text is not None:
            changed += write_if_changed(sub / f"{cid}.md", text)
    for path in sub.iterdir():
        if path.suffix == ".md" and path.stem not in rendered.chats:
            path.unlink(missing_ok=True)
            changed += 1
    return changed


def stray_dirs(root: Path, known: set[str], *, older_than_s: float = STRAY_AFTER_S) -> list[Path]:
    """Project directories of projects that are gone (deleted while the backend was down),
    untouched for `older_than_s`: a project made while the mirror was being written has a
    fresh directory, and keeps it."""
    now = time.time()
    out = []
    for p in root.iterdir():
        if not p.is_dir() or not _UUID_DIR.match(p.name) or p.name in known:
            continue
        with contextlib.suppress(OSError):
            if now - p.stat().st_mtime > older_than_s:
                out.append(p)
    return out


# --- the agent's proposals --------------------------------------------------------------------


class InvalidEvent(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class Proposal:
    id: str
    project_id: uuid.UUID
    kind: str
    text: str
    conversation_id: str | None = None
    closes_no: int | None = None


def parse_event(line: bytes) -> Proposal:
    if len(line) > EVENT_LINE_MAX:
        raise InvalidEvent(f"line longer than {EVENT_LINE_MAX} bytes")
    try:
        ev = json.loads(line)
    except ValueError as exc:
        raise InvalidEvent("not JSON") from exc
    if not isinstance(ev, dict):
        raise InvalidEvent("not an object")
    if ev.get("v") != EVENT_VERSION:
        raise InvalidEvent(f"unknown version {ev.get('v')!r}")
    eid = ev.get("id")
    if not isinstance(eid, str) or not _EVENT_ID.fullmatch(eid):
        raise InvalidEvent("id: 32 lowercase hex digits expected")
    if ev.get("op") != "propose":
        raise InvalidEvent(f"unknown op {ev.get('op')!r}")
    try:
        project_id = uuid.UUID(str(ev.get("project_id")))
    except ValueError as exc:
        raise InvalidEvent("project_id: a uuid expected") from exc
    kind = ev.get("kind")
    if kind not in MEMORY_KINDS:
        raise InvalidEvent(f"kind: one of {', '.join(MEMORY_KINDS)}")
    text = ev.get("text")
    if not isinstance(text, str) or not text.strip() or len(text) > MEMORY_TEXT_MAX * 2:
        raise InvalidEvent("text: a short string expected")
    conv = ev.get("conversation_id")
    if conv is not None and not isinstance(conv, str):
        raise InvalidEvent("conversation_id: a string expected")
    closes = ev.get("closes_no")
    if closes is not None and (isinstance(closes, bool) or not isinstance(closes, int)):
        raise InvalidEvent("closes_no: an integer expected")
    return Proposal(eid, project_id, kind, text, conv, closes)
