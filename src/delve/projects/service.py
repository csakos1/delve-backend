"""Projects (PR1): the service - projects, their memory and their files on the database
and in the projects directory. Writes go one at a time (one lock); every change
publishes `projects.updated` (`what`: project | memory | files | deleted), on which the
apps read the project again."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import logging
import mimetypes
import os
import re
import shutil
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sqlalchemy import case, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve.attachments import disk_name, display_name, normalize_mime
from delve.db.models import (
    CardIngestOffset,
    Conversation,
    Message,
    NoteFolder,
    Project,
    ProjectAgentEvent,
    ProjectFile,
    ProjectMemory,
    Run,
    ToolStep,
)
from delve.events import Envelope, EventHub
from delve.notes import fold
from delve.projects import mirror as mirror_mod
from delve.projects.block import (
    BLOCK_WARN_TOKENS,
    MEMORY_BUDGET_CHARS,
    build_block,
    delta,
    general_context,
    tokens,
)
from delve.projects.core import (
    ALWAYS_MAX_CHARS,
    CHATS_IN_DETAIL,
    CLOSED_NOTE_MAX,
    COLOR_MAX,
    DESCRIPTION_MAX,
    FILE_MAX_BYTES,
    ICON_MAX,
    INSTRUCTIONS_MAX,
    KINDS,
    MEMORY_KINDS,
    MEMORY_SOURCES,
    MEMORY_TEXT_MAX,
    MODEL_MAX,
    NAME_MAX,
    PATH_MAX,
    PROJECT_MAX_BYTES,
    PROJECTS_MAX,
    SUMMARY_MAX,
    ProjectError,
    clean_line,
    clean_text,
    file_out,
    memory_out,
    project_out,
)
from delve.projects.files import FileStore, extract_text, kind_of, write_if_changed
from delve.serialize import conversation_out

log = logging.getLogger("delve.projects")

AGENT = "agent"
PROPOSALS_MAX = 50  # an agent's proposals waiting in one project; more are skipped
MIRROR_DELAY_S = 2.0
MAX_READ = 1024 * 1024
SEARCH_MAX = 20
# hub events after which the mirror's chats may have changed
_MIRROR_EVENTS = {"run.finished", "conversation.created", "conversation.updated"}

# memory states a user may move an entry between (proposed -> rejected -> accepted: a
# change of mind; closed -> accepted: reopened)
TRANSITIONS = {
    ("proposed", "accepted"),
    ("proposed", "rejected"),
    ("rejected", "accepted"),
    ("accepted", "closed"),
    ("closed", "accepted"),
}

# the fields of a project a client sets, and how each is cleaned
_TEXT_FIELDS = {
    "name": NAME_MAX,
    "description": DESCRIPTION_MAX,
}
_OPTIONAL_LINES = {
    "icon": ICON_MAX,
    "color": COLOR_MAX,
    "default_preset": MODEL_MAX,
    "default_general_model": MODEL_MAX,
}
_FLAGS = ("instructions_cloud", "local_only", "auto_accept_handoffs")
PROJECT_FIELDS = frozenset(
    {*_TEXT_FIELDS, *_OPTIONAL_LINES, *_FLAGS, "instructions", "default_kind",
     "notes_folder_id", "machine_path", "position", "archived"}
)  # fmt: skip


@dataclass(frozen=True, slots=True)
class MemoryNew:
    kind: str
    text: str
    cloud: bool = False
    state: str = "accepted"  # accepted, or proposed
    source: str = "user"
    conversation_id: str | None = None
    closes_id: uuid.UUID | None = None  # a proposal to close that entry


@dataclass(frozen=True, slots=True)
class FileNew:
    name: str | None
    mime: str | None
    data: bytes
    cloud: bool = False
    always: bool = False


def valid_path(value: str) -> str:
    """A machine path as the user gives it: absolute or `~/…`, one line."""
    path = clean_line(value, PATH_MAX)
    if not (path.startswith("/") or path == "~" or path.startswith("~/")):
        raise ProjectError("invalid_path", "a path starts with / or ~/")
    return path


async def usable_project(s: AsyncSession, project_id: uuid.UUID) -> Project:
    """The project a chat may be put into: there and not archived."""
    project = await s.get(Project, project_id)
    if project is None:
        raise ProjectError("project_not_found", "no such project", 404)
    if project.archived_at is not None:
        raise ProjectError("project_archived", "the project is archived", 409)
    return project


class ProjectService:
    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        hub: EventHub,
        *,
        root: Path,
        events_path: Path | None = None,
        poll_s: float = 0.0,
        mirror_delay_s: float = MIRROR_DELAY_S,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._sm = sessionmaker
        self._hub = hub
        self.store = FileStore(root)
        self.events_path = events_path
        self._poll_s = poll_s
        self._mirror_delay_s = mirror_delay_s
        self._clock = clock or (lambda: datetime.now(UTC))
        self._lock = asyncio.Lock()
        self._bg: set[asyncio.Task[None]] = set()
        self._tasks: list[asyncio.Task[None]] = []
        self._mirror_wanted = asyncio.Event()
        self._chat_marks: dict[str, tuple[int, int, int]] = {}
        self._missing_logged = False
        self._mirror_missing_logged = False
        # called after every change (a project's id, or None)
        self.on_change: Callable[[uuid.UUID | None], None] | None = None

    # --- lifecycle and helpers

    async def start(self) -> None:
        """The agent's proposals and the mirror (poll_s 0: neither - the tests drive them)."""
        if self._poll_s <= 0 or self._tasks:
            return
        self._hub.add_listener(self._listen)
        self._mirror_wanted.set()  # the mirror is written once at the start
        self._tasks = [
            asyncio.create_task(self._poll_loop(), name="projects-events"),
            asyncio.create_task(self._mirror_loop(), name="projects-mirror"),
        ]

    def _listen(self, env: Envelope) -> None:
        if env.type in _MIRROR_EVENTS:
            self._mirror_wanted.set()

    async def _poll_loop(self) -> None:
        while True:
            try:
                await self.poll()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("project events failed")
            await asyncio.sleep(self._poll_s)

    async def _mirror_loop(self) -> None:
        while True:
            await self._mirror_wanted.wait()
            await asyncio.sleep(self._mirror_delay_s)  # a burst of changes: one write
            self._mirror_wanted.clear()
            try:
                await self.mirror()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("projects mirror failed")

    async def close(self) -> None:
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._tasks = []
        tasks = list(self._bg)
        for task in tasks:
            task.cancel()
        for task in tasks:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        self._bg.clear()

    async def wait_background(self) -> None:
        """Waits for the text extractions under way (tests)."""
        while self._bg:
            await asyncio.gather(*list(self._bg), return_exceptions=True)

    def _spawn(self, coro: Any) -> None:
        task: asyncio.Task[None] = asyncio.create_task(coro)
        self._bg.add(task)
        task.add_done_callback(self._bg.discard)

    def _now(self) -> datetime:
        return self._clock()

    def _changed(self, project_id: uuid.UUID | None, what: str, by: str) -> None:
        self._hub.publish(
            "projects.updated",
            {
                "project_id": str(project_id) if project_id else None,
                "what": what,
                "by": by,
                "updated_at": self._now().isoformat(),
            },
        )
        self._mirror_wanted.set()
        if self.on_change is not None:
            self.on_change(project_id)

    async def _project(
        self, s: AsyncSession, project_id: uuid.UUID, *, lock: bool = False
    ) -> Project:
        q = select(Project).where(Project.id == project_id)
        if lock:
            q = q.with_for_update()
        project = (await s.execute(q)).scalar_one_or_none()
        if project is None:
            raise ProjectError("project_not_found", "no such project", 404)
        return project

    async def _counts(
        self, s: AsyncSession, ids: Sequence[uuid.UUID] | None = None
    ) -> dict[uuid.UUID, dict[str, Any]]:
        out: dict[uuid.UUID, dict[str, Any]] = {}

        def row(pid: uuid.UUID) -> dict[str, Any]:
            return out.setdefault(pid, {})

        chats = select(
            Conversation.project_id, func.count(), func.max(Conversation.updated_at)
        ).where(Conversation.project_id.is_not(None))
        mem = select(ProjectMemory.project_id, ProjectMemory.state, func.count()).where(
            ProjectMemory.closes_id.is_(None) | (ProjectMemory.state == "proposed")
        )
        files = select(ProjectFile.project_id, func.count(), func.sum(ProjectFile.size_bytes))
        if ids is not None:
            chats = chats.where(Conversation.project_id.in_(ids))
            mem = mem.where(ProjectMemory.project_id.in_(ids))
            files = files.where(ProjectFile.project_id.in_(ids))
        for pid, n, last in (await s.execute(chats.group_by(Conversation.project_id))).all():
            if pid is not None:
                row(pid).update(chats=n, last_active_at=last)
        grouped = mem.group_by(ProjectMemory.project_id, ProjectMemory.state)
        for pid, state, n in (await s.execute(grouped)).all():
            if state == "accepted":
                row(pid)["memory"] = n
            elif state == "proposed":
                row(pid)["proposals"] = n
        for pid, n, size in (await s.execute(files.group_by(ProjectFile.project_id))).all():
            row(pid).update(files=n, bytes=int(size or 0))
        return out

    async def _out(self, s: AsyncSession, project: Project) -> dict[str, Any]:
        counts = await self._counts(s, [project.id])
        return project_out(project, counts.get(project.id))

    # --- projects

    async def projects(self, *, archived: bool = False) -> dict[str, Any]:
        """The projects in their order (`archived`: only the archived ones)."""
        q = select(Project).where(
            Project.archived_at.is_not(None) if archived else Project.archived_at.is_(None)
        )
        async with self._sm() as s:
            rows = list(
                (
                    await s.execute(q.order_by(Project.position, Project.created_at, Project.id))
                ).scalars()
            )
            counts = await self._counts(s, [p.id for p in rows])
        return {
            "data": [project_out(p, counts.get(p.id)) for p in rows],
            "updated_at": self._now().isoformat(),
        }

    async def get(self, project_id: uuid.UUID) -> dict[str, Any]:
        """A project with its memory (every state), its files and its newest chats."""
        async with self._sm() as s:
            project = await self._project(s, project_id)
            out = await self._out(s, project)
            memory = await self._memory_rows(s, project_id, None)
            files = list(
                (
                    await s.execute(
                        select(ProjectFile)
                        .where(ProjectFile.project_id == project_id)
                        .order_by(ProjectFile.created_at, ProjectFile.id)
                    )
                ).scalars()
            )
            chats = list(
                (
                    await s.execute(
                        select(Conversation)
                        .where(Conversation.project_id == project_id)
                        .order_by(Conversation.updated_at.desc(), Conversation.id.desc())
                        .limit(CHATS_IN_DETAIL)
                    )
                ).scalars()
            )
        info = await self.block_info(project_id)
        info.pop("block")
        return {
            "project": out,
            "memory": _memory_list(memory),
            "files": [file_out(f) for f in files],
            "chats": [conversation_out(c) for c in chats],
            "block": info,
        }

    async def create(
        self, fields: dict[str, Any], *, by: str, project_id: uuid.UUID | None = None
    ) -> tuple[dict[str, Any], bool]:
        """A new project; the same `project_id` again returns it as it is (False)."""
        name = clean_line(str(fields.get("name") or ""), NAME_MAX)
        if not name:
            raise ProjectError("invalid_name", "a project needs a name")
        now = self._now()
        async with self._lock, self._sm() as s:
            if project_id is not None:
                found = await s.get(Project, project_id)
                if found is not None:
                    return await self._out(s, found), False
            live = await s.scalar(select(func.count()).select_from(Project))
            if (live or 0) >= PROJECTS_MAX:
                raise ProjectError("too_many_projects", f"at most {PROJECTS_MAX} projects", 409)
            position = await s.scalar(select(func.max(Project.position))) or 0
            project = Project(
                id=project_id or uuid.uuid4(), name=name, description="", instructions="",
                instructions_cloud=False, default_kind="agent", local_only=False,
                auto_accept_handoffs=False, position=position + 1, memory_no=0,
                created_at=now, updated_at=now,
            )  # fmt: skip
            await self._apply(s, project, {k: v for k, v in fields.items() if k != "name"}, now)
            s.add(project)
            await s.commit()
            out = await self._out(s, project)
        self._changed(project.id, "project", by)
        log.info("project created")
        return out, True

    async def update(
        self, project_id: uuid.UUID, changes: dict[str, Any], *, by: str
    ) -> dict[str, Any]:
        now = self._now()
        async with self._lock, self._sm() as s:
            project = await self._project(s, project_id, lock=True)
            if "name" in changes:
                name = clean_line(str(changes["name"] or ""), NAME_MAX)
                if not name:
                    raise ProjectError("invalid_name", "a project needs a name")
                project.name = name
            await self._apply(s, project, {k: v for k, v in changes.items() if k != "name"}, now)
            project.updated_at = now
            await s.commit()
            out = await self._out(s, project)
        self._changed(project_id, "project", by)
        return out

    async def _apply(
        self, s: AsyncSession, project: Project, fields: dict[str, Any], now: datetime
    ) -> None:
        unknown = set(fields) - PROJECT_FIELDS
        if unknown:
            raise ProjectError("invalid_field", f"unknown fields: {sorted(unknown)}")
        for key, value in fields.items():
            if key in _TEXT_FIELDS:
                setattr(project, key, clean_line(str(value or ""), _TEXT_FIELDS[key]))
            elif key in _OPTIONAL_LINES:
                line = clean_line(str(value), _OPTIONAL_LINES[key]) if value is not None else ""
                setattr(project, key, line or None)
            elif key in _FLAGS:
                setattr(project, key, bool(value))
            elif key == "instructions":
                project.instructions = clean_text(str(value or ""), INSTRUCTIONS_MAX)
            elif key == "default_kind":
                if value not in KINDS:
                    raise ProjectError("invalid_kind", "default_kind: agent, general or code")
                project.default_kind = value
            elif key == "notes_folder_id":
                if value is not None:
                    folder = await s.get(NoteFolder, value)
                    if folder is None or folder.deleted_at is not None:
                        raise ProjectError("invalid_notes_folder", "no such notes folder")
                project.notes_folder_id = value
            elif key == "machine_path":
                project.machine_path = valid_path(value) if value else None
            elif key == "position":
                project.position = int(value)
            elif key == "archived" and bool(value) != (project.archived_at is not None):
                project.archived_at = now if value else None

    async def delete(self, project_id: uuid.UUID, *, by: str) -> int:
        """Deletes the project, its memory and its files; its chats stay, without a project
        (decision 2754). Returns how many chats it left."""
        async with self._lock, self._sm() as s:
            project = await self._project(s, project_id, lock=True)
            chats = list(
                (
                    await s.execute(
                        select(Conversation).where(Conversation.project_id == project_id)
                    )
                ).scalars()
            )
            for c in chats:
                # the block it was pinned with named the project: the next run pins anew
                c.project_id, c.project_block, c.project_seen = None, None, None
            await s.flush()
            await s.delete(project)
            await s.commit()
            outs = [conversation_out(c) for c in chats]
        await asyncio.to_thread(self.store.remove_project, project_id)
        for out in outs:
            self._hub.publish("conversation.updated", out)
        self._changed(project_id, "deleted", by)
        log.info("project deleted", extra={"chats": len(outs)})
        return len(outs)

    # --- memory

    async def _memory_rows(
        self, s: AsyncSession, project_id: uuid.UUID, states: Sequence[str] | None
    ) -> list[ProjectMemory]:
        q = select(ProjectMemory).where(ProjectMemory.project_id == project_id)
        if states:
            q = q.where(ProjectMemory.state.in_(states))
        return list((await s.execute(q.order_by(ProjectMemory.no))).scalars())

    async def memory(
        self, project_id: uuid.UUID, states: Sequence[str] | None = None
    ) -> list[dict[str, Any]]:
        async with self._sm() as s:
            await self._project(s, project_id)
            rows = await self._memory_rows(s, project_id, states)
            if states:  # what the listed proposals close may be outside the filter
                rows_all = await self._memory_rows(s, project_id, None)
                return _memory_list(rows, rows_all)
        return _memory_list(rows)

    async def add_memory(self, project_id: uuid.UUID, new: MemoryNew, *, by: str) -> dict[str, Any]:
        if new.kind not in MEMORY_KINDS:
            raise ProjectError("invalid_kind", f"kind: one of {', '.join(MEMORY_KINDS)}")
        if new.state not in ("accepted", "proposed"):
            raise ProjectError("invalid_state", "a new entry is accepted or proposed")
        if new.source not in MEMORY_SOURCES:
            raise ProjectError("invalid_source", f"source: one of {', '.join(MEMORY_SOURCES)}")
        text = clean_text(new.text, MEMORY_TEXT_MAX)
        if not text:
            raise ProjectError("invalid_text", "an entry needs a text")
        if new.closes_id is not None and new.state != "proposed":
            raise ProjectError("invalid_state", "only a proposal can close an entry")
        now = self._now()
        async with self._lock, self._sm() as s:
            project = await self._project(s, project_id, lock=True)
            row = await self._new_entry(s, project, new, text, by, now)
            await s.commit()
            out = memory_out(row, await self._closes_no(s, row))
        self._changed(project_id, "memory", by)
        return out

    async def _new_entry(
        self,
        s: AsyncSession,
        project: Project,
        new: MemoryNew,
        text: str,
        by: str,
        now: datetime,
    ) -> ProjectMemory:
        """The entry, numbered (the caller holds the project's row lock)."""
        target: ProjectMemory | None = None
        if new.closes_id is not None:
            target = await s.get(ProjectMemory, new.closes_id)
            if target is None or target.project_id != project.id:
                raise ProjectError("memory_not_found", "no such entry to close", 404)
            if target.state != "accepted":
                raise ProjectError("memory_not_open", "that entry is not open", 409)
        conv = new.conversation_id
        if conv is not None and await s.get(Conversation, conv) is None:
            conv = None  # a chat that is gone: the entry stays without it
        state = new.state
        if state == "proposed" and new.source == "handoff" and project.auto_accept_handoffs:
            state = "accepted"
        project.memory_no += 1
        row = ProjectMemory(
            id=uuid.uuid4(), project_id=project.id, no=project.memory_no, kind=new.kind,
            text=text, state=state, closes_id=new.closes_id, cloud=bool(new.cloud),
            source=new.source, conversation_id=conv, created_by=by, created_at=now,
            updated_at=now, decided_at=now if state == "accepted" else None,
        )  # fmt: skip
        s.add(row)
        if state == "accepted" and target is not None:
            self._close(target, text, now)
        project.updated_at = now
        await s.flush()
        return row

    @staticmethod
    def _close(row: ProjectMemory, note: str | None, now: datetime) -> None:
        row.state = "closed"
        row.closed_note = clean_line(note, CLOSED_NOTE_MAX) or None if note else None
        row.closed_at = row.updated_at = now

    async def _closes_no(self, s: AsyncSession, row: ProjectMemory) -> int | None:
        if row.closes_id is None:
            return None
        target = await s.get(ProjectMemory, row.closes_id)
        return target.no if target is not None else None

    async def _entry(
        self, s: AsyncSession, project_id: uuid.UUID, memory_id: uuid.UUID
    ) -> ProjectMemory:
        row = await s.get(ProjectMemory, memory_id, with_for_update=True)
        if row is None or row.project_id != project_id:
            raise ProjectError("memory_not_found", "no such entry", 404)
        return row

    async def update_memory(
        self, project_id: uuid.UUID, memory_id: uuid.UUID, changes: dict[str, Any], *, by: str
    ) -> dict[str, Any]:
        """Text, kind, cloud; the state along TRANSITIONS (a proposal accepted that closes
        an entry closes it; `closed_note` goes with a close)."""
        now = self._now()
        async with self._lock, self._sm() as s:
            project = await self._project(s, project_id, lock=True)
            row = await self._entry(s, project_id, memory_id)
            if "text" in changes:
                text = clean_text(str(changes["text"] or ""), MEMORY_TEXT_MAX)
                if not text:
                    raise ProjectError("invalid_text", "an entry needs a text")
                row.text = text
            if "kind" in changes:
                if changes["kind"] not in MEMORY_KINDS:
                    raise ProjectError("invalid_kind", f"kind: one of {', '.join(MEMORY_KINDS)}")
                row.kind = changes["kind"]
            if "cloud" in changes:
                row.cloud = bool(changes["cloud"])
            state = changes.get("state")
            if state is not None and state != row.state:
                if (row.state, state) not in TRANSITIONS:
                    raise ProjectError(
                        "invalid_transition", f"an entry {row.state} cannot become {state}", 409
                    )
                if state == "closed":
                    self._close(row, changes.get("closed_note"), now)
                else:
                    if state == "accepted" and row.state == "proposed" and row.closes_id:
                        target = await s.get(ProjectMemory, row.closes_id, with_for_update=True)
                        if target is not None and target.state == "accepted":
                            self._close(target, row.text, now)
                    row.state = state
                    row.decided_at = now  # each accept, reject or reopen is the user's
                    if state == "accepted":
                        row.closed_note = row.closed_at = None
            elif "closed_note" in changes and row.state == "closed":
                note = changes["closed_note"]
                row.closed_note = clean_line(note, CLOSED_NOTE_MAX) or None if note else None
            row.updated_at = project.updated_at = now
            await s.commit()
            out = memory_out(row, await self._closes_no(s, row))
        self._changed(project_id, "memory", by)
        return out

    async def delete_memory(self, project_id: uuid.UUID, memory_id: uuid.UUID, *, by: str) -> None:
        async with self._lock, self._sm() as s:
            project = await self._project(s, project_id, lock=True)
            row = await self._entry(s, project_id, memory_id)
            await s.execute(
                update(ProjectMemory)
                .where(ProjectMemory.closes_id == row.id)
                .values(closes_id=None, state="rejected")
                .execution_options(synchronize_session=False)
            )
            await s.delete(row)
            project.updated_at = self._now()
            await s.commit()
        self._changed(project_id, "memory", by)

    # --- files

    async def files_of(self, project_id: uuid.UUID) -> list[dict[str, Any]]:
        async with self._sm() as s:
            await self._project(s, project_id)
            rows = (
                await s.execute(
                    select(ProjectFile)
                    .where(ProjectFile.project_id == project_id)
                    .order_by(ProjectFile.created_at, ProjectFile.id)
                )
            ).scalars()
            return [file_out(f) for f in rows]

    def _need_store(self) -> None:
        if not self.store.available():
            raise ProjectError("projects_no_store", "the projects directory is not set up", 503)

    async def _write(
        self, project_id: uuid.UUID, file_id: uuid.UUID, disk: str, data: bytes
    ) -> None:
        try:
            await asyncio.to_thread(self.store.write, project_id, file_id, disk, data)
        except OSError as exc:
            log.warning("project file not written", extra={"error": type(exc).__name__})
            raise ProjectError(
                "projects_not_writable",
                f"the projects directory cannot be written ({type(exc).__name__})",
                503,
            ) from exc

    async def _room(
        self, s: AsyncSession, project_id: uuid.UUID, size: int, *, replacing: int = 0
    ) -> None:
        if size <= 0:
            raise ProjectError("empty", "the file is empty", 422)
        if size > FILE_MAX_BYTES:
            raise ProjectError("too_large", f"a file may be {FILE_MAX_BYTES} bytes", 413)
        used = await s.scalar(
            select(func.coalesce(func.sum(ProjectFile.size_bytes), 0)).where(
                ProjectFile.project_id == project_id
            )
        )
        if int(used or 0) - replacing + size > PROJECT_MAX_BYTES:
            raise ProjectError(
                "project_full", f"a project's files may be {PROJECT_MAX_BYTES} bytes", 413
            )

    async def add_file(self, project_id: uuid.UUID, new: FileNew, *, by: str) -> dict[str, Any]:
        """An upload: written into the project's directory, its text read in the
        background (`text_state` pending until then)."""
        self._need_store()
        name = display_name(new.name, fallback="file")
        mime = normalize_mime(new.mime)
        now = self._now()
        file_id = uuid.uuid4()
        async with self._lock, self._sm() as s:
            project = await self._project(s, project_id, lock=True)
            await self._room(s, project_id, len(new.data))
            disk = disk_name(name)
            await self._write(project_id, file_id, disk, new.data)
            try:
                row = ProjectFile(
                    id=file_id, project_id=project_id, name=name, source="upload",
                    disk_name=disk, mime=mime, size_bytes=len(new.data),
                    sha256=hashlib.sha256(new.data).hexdigest(),
                    text_state="pending" if kind_of(name, mime) != "none" else "unsupported",
                    cloud=new.cloud, always=new.always, created_by=by, created_at=now,
                    updated_at=now,
                )  # fmt: skip
                s.add(row)
                project.updated_at = now
                await s.commit()
            except BaseException:
                await asyncio.to_thread(self.store.remove_file, project_id, file_id)
                raise
            out = file_out(row)
        if row.text_state == "pending":
            self._spawn(self._extract(file_id))
        self._changed(project_id, "files", by)
        log.info("project file added", extra={"bytes": len(new.data)})
        return out

    async def add_link(
        self,
        project_id: uuid.UUID,
        path: str,
        *,
        name: str | None = None,
        cloud: bool = False,
        always: bool = False,
        by: str,
    ) -> dict[str, Any]:
        """A link to a path on the machine (decision 2751): no copy until the app puts
        one (`put_content`)."""
        link = valid_path(path)
        shown = display_name(name or link.rstrip("/").rsplit("/", 1)[-1], fallback="file")
        mime = mimetypes.guess_type(shown)[0] or "application/octet-stream"
        now = self._now()
        async with self._lock, self._sm() as s:
            project = await self._project(s, project_id, lock=True)
            row = ProjectFile(
                id=uuid.uuid4(), project_id=project_id, name=shown, source="link",
                link_path=link, mime=normalize_mime(mime), size_bytes=0, text_state="none",
                cloud=cloud, always=always, created_by=by, created_at=now, updated_at=now,
            )  # fmt: skip
            s.add(row)
            project.updated_at = now
            await s.commit()
            out = file_out(row)
        self._changed(project_id, "files", by)
        return out

    async def put_content(
        self, project_id: uuid.UUID, file_id: uuid.UUID, data: bytes, mime: str | None, *, by: str
    ) -> dict[str, Any]:
        """A new copy of the file: an upload's new version, or a link's fresh copy."""
        self._need_store()
        now = self._now()
        async with self._lock, self._sm() as s:
            project = await self._project(s, project_id, lock=True)
            row = await self._file(s, project_id, file_id, lock=True)
            await self._room(s, project_id, len(data), replacing=row.size_bytes)
            disk = disk_name(row.name)
            await self._write(project_id, file_id, disk, data)
            row.disk_name = disk
            if mime:
                row.mime = normalize_mime(mime)
            row.size_bytes = len(data)
            row.sha256 = hashlib.sha256(data).hexdigest()
            row.text_state = "pending" if kind_of(row.name, row.mime) != "none" else "unsupported"
            row.text_chars = None
            if row.source == "link":
                row.snapshot_at = now
            row.updated_at = project.updated_at = now
            await s.commit()
            out = file_out(row)
        await asyncio.to_thread(self.store.write_text, project_id, file_id, None)
        if out["text_state"] == "pending":
            self._spawn(self._extract(file_id))
        self._changed(project_id, "files", by)
        return out

    async def _file(
        self, s: AsyncSession, project_id: uuid.UUID, file_id: uuid.UUID, *, lock: bool = False
    ) -> ProjectFile:
        row = await s.get(ProjectFile, file_id, with_for_update=lock)
        if row is None or row.project_id != project_id:
            raise ProjectError("file_not_found", "no such file", 404)
        return row

    async def _extract(self, file_id: uuid.UUID) -> None:
        async with self._sm() as s:
            row = await s.get(ProjectFile, file_id)
            if row is None or row.disk_name is None:
                return
            project_id, name, mime = row.project_id, row.name, row.mime
            path = self.store.file_path(project_id, file_id, row.disk_name)
            sha = row.sha256
        state, text = await extract_text(path, name, mime)
        async with self._lock, self._sm() as s:
            row = await s.get(ProjectFile, file_id, with_for_update=True)
            if row is None or row.sha256 != sha:
                return  # gone, or a newer copy came meanwhile (its own extraction follows)
            await asyncio.to_thread(self.store.write_text, project_id, file_id, text)
            row.text_state = state
            row.text_chars = len(text) if text is not None else None
            if row.always and (text is None or len(text) > ALWAYS_MAX_CHARS):
                row.always = False  # only a small text file can be in every chat
            row.updated_at = self._now()
            await s.commit()
        self._changed(project_id, "files", "extract")

    async def update_file(
        self, project_id: uuid.UUID, file_id: uuid.UUID, changes: dict[str, Any], *, by: str
    ) -> dict[str, Any]:
        now = self._now()
        async with self._lock, self._sm() as s:
            project = await self._project(s, project_id, lock=True)
            row = await self._file(s, project_id, file_id, lock=True)
            if "name" in changes:
                row.name = display_name(str(changes["name"] or ""), fallback=row.name)
            if "cloud" in changes:
                row.cloud = bool(changes["cloud"])
            if "superseded" in changes:  # a handoff a newer one replaced (AT1b-2)
                row.superseded = bool(changes["superseded"])
                if row.superseded:
                    row.always = False
            if "summary" in changes:
                value = changes["summary"]
                row.summary = clean_line(value, SUMMARY_MAX) or None if value else None
            if "link_path" in changes:
                if row.source != "link":
                    raise ProjectError("not_a_link", "only a link has a path")
                row.link_path = valid_path(str(changes["link_path"] or ""))
            if "always" in changes:
                want = bool(changes["always"])
                if want and row.text_state == "ok" and (row.text_chars or 0) > ALWAYS_MAX_CHARS:
                    raise ProjectError(
                        "too_large_for_always",
                        f"only a text of at most {ALWAYS_MAX_CHARS} characters goes in every chat",
                        409,
                    )
                if want and row.text_state in ("unsupported", "failed"):
                    raise ProjectError("no_text", "the file has no text to put in every chat", 409)
                row.always = want
            row.updated_at = project.updated_at = now
            await s.commit()
            out = file_out(row)
        self._changed(project_id, "files", by)
        return out

    async def delete_file(self, project_id: uuid.UUID, file_id: uuid.UUID, *, by: str) -> None:
        async with self._lock, self._sm() as s:
            project = await self._project(s, project_id, lock=True)
            row = await self._file(s, project_id, file_id, lock=True)
            await s.delete(row)
            project.updated_at = self._now()
            await s.commit()
        await asyncio.to_thread(self.store.remove_file, project_id, file_id)
        self._changed(project_id, "files", by)

    async def locate(self, project_id: uuid.UUID, file_id: uuid.UUID) -> tuple[ProjectFile, Path]:
        """The file and its copy's path; 404 without a copy (a link not fetched yet)."""
        async with self._sm() as s:
            row = await self._file(s, project_id, file_id)
        if row.disk_name is None:
            raise ProjectError("file_no_copy", "the app has not fetched this link yet", 404)
        path = self.store.file_path(project_id, file_id, row.disk_name)
        if not path.is_file():
            raise ProjectError("file_gone", "the file's copy is missing", 410)
        return row, path

    async def text_of(self, project_id: uuid.UUID, file_id: uuid.UUID) -> tuple[ProjectFile, str]:
        """The extracted text; 409 while there is none (pending, unsupported, failed)."""
        async with self._sm() as s:
            row = await self._file(s, project_id, file_id)
        text = await asyncio.to_thread(self.store.read_text, project_id, file_id)
        if row.text_state != "ok" or text is None:
            raise ProjectError("no_text", f"no text ({row.text_state})", 409)
        return row, text

    # --- what a chat is told (the run manager)

    async def _parts(
        self, project_id: uuid.UUID
    ) -> tuple[Project, list[ProjectMemory], list[ProjectFile], str | None] | None:
        async with self._sm() as s:
            project = await s.get(Project, project_id)
            if project is None:
                return None
            rows = await self._memory_rows(s, project_id, None)
            files = list(
                (
                    await s.execute(
                        select(ProjectFile)
                        .where(ProjectFile.project_id == project_id)
                        .order_by(ProjectFile.created_at, ProjectFile.id)
                    )
                ).scalars()
            )
            folder = None
            if project.notes_folder_id is not None:
                row = await s.get(NoteFolder, project.notes_folder_id)
                folder = row.name if row is not None and row.deleted_at is None else None
        return project, rows, files, folder

    async def _texts(self, project_id: uuid.UUID, files: Sequence[ProjectFile]) -> dict[str, str]:
        out: dict[str, str] = {}
        for f in files:
            if f.always and f.text_state == "ok":
                text = await asyncio.to_thread(self.store.read_text, project_id, f.id)
                if text is not None:
                    out[str(f.id)] = text
        return out

    async def _block(self, project_id: uuid.UUID, handoff: str | None = None) -> Any:
        parts = await self._parts(project_id)
        if parts is None:
            return None
        project, rows, files, folder = parts
        return build_block(
            project, rows, files,
            directory=str(self.store.project_dir(project_id)),
            always_texts=await self._texts(project_id, files), notes_folder=folder,
            now=self._now(), handoff=handoff,
        )  # fmt: skip

    async def pin(
        self, project_id: uuid.UUID, handoff: str | None = None
    ) -> tuple[str, dict[str, Any]]:
        """The block a chat of the project starts with, and what it tells (its `seen`);
        ("", {}) for a project that is gone. `handoff`: the handoff the chat goes on from
        (its place: before the memory - decision 2744)."""
        block = await self._block(project_id, handoff)
        if block is None:
            return "", {}
        return str(block.text), dict(block.seen)

    async def delta_for(
        self, project_id: uuid.UUID, seen: dict[str, Any]
    ) -> tuple[str | None, dict[str, Any]]:
        """The update for a chat that knows `seen` (None: nothing changed), and what it
        knows after it."""
        parts = await self._parts(project_id)
        if parts is None:
            return None, seen
        _project, rows, files, _folder = parts
        return delta(seen, rows, files)

    async def block_info(self, project_id: uuid.UUID) -> dict[str, Any]:
        """PX15: the block a new agent chat would get, and its size."""
        block = await self._block(project_id)
        if block is None:
            raise ProjectError("project_not_found", "no such project", 404)
        text = str(block.text)
        n = tokens(text)
        return {
            "block": text,
            "chars": len(text),
            "tokens": n,
            "memory_in": block.memory_in,
            "memory_more": block.memory_more,
            "memory_budget_chars": MEMORY_BUDGET_CHARS,
            "always_chars": block.always_chars,
            "warn": n > BLOCK_WARN_TOKENS or block.memory_more > 0,
        }

    async def context(self, project_id: uuid.UUID) -> dict[str, Any]:
        """What a General chat of the project may send to its cloud model (decision 2764);
        403 for a Local only project."""
        parts = await self._parts(project_id)
        if parts is None:
            raise ProjectError("project_not_found", "no such project", 404)
        project, rows, files, _folder = parts
        if project.local_only:
            raise ProjectError("project_local_only", "nothing of this project leaves", 403)
        shared = [f for f in files if f.cloud]
        return general_context(project, rows, files, await self._texts(project_id, shared))

    # --- search (PX2)

    async def search(self, project_id: uuid.UUID, query: str) -> dict[str, Any]:
        """The project's memory, file texts and chats that hold every word of `query` -
        memory and files accents and case aside, chats case aside."""
        words = query.split()
        folded = fold(query).split()
        if not folded:
            raise ProjectError("query_required", "search needs words")
        async with self._sm() as s:
            await self._project(s, project_id)
            rows = await self._memory_rows(s, project_id, None)
            files = list(
                (
                    await s.execute(
                        select(ProjectFile).where(
                            ProjectFile.project_id == project_id, ProjectFile.text_state == "ok"
                        )
                    )
                ).scalars()
            )
            q = (
                select(Message, Conversation.title)
                .join(Conversation, Conversation.id == Message.conversation_id)
                .where(
                    Conversation.project_id == project_id,
                    Message.role.in_(("user", "assistant")),
                    *[Message.content.ilike(f"%{_like(w)}%", escape="\\") for w in words],
                )
                .order_by(Message.id.desc())
                .limit(SEARCH_MAX)
            )
            hits = (await s.execute(q)).all()
        memory = [
            r for r in rows
            if r.state != "rejected" and all(w in fold(r.text) for w in folded)
        ][:SEARCH_MAX]  # fmt: skip
        found_files: list[dict[str, Any]] = []
        for f in files:
            text = await asyncio.to_thread(self.store.read_text, project_id, f.id)
            if text is None:
                continue
            hay = fold(text)
            if all(w in hay for w in folded):
                found_files.append({"file_id": str(f.id), "name": f.name,
                                    "line": _line_with(text, folded)})  # fmt: skip
            if len(found_files) >= SEARCH_MAX:
                break
        return {
            "query": query,
            "memory": _memory_list(memory, rows),
            "files": found_files,
            "chats": [
                {
                    "conversation_id": m.conversation_id,
                    "title": title,
                    "message_id": m.id,
                    "role": m.role,
                    "created_at": m.created_at.isoformat() if m.created_at else None,
                    "line": _line_with(m.content, folded),
                }
                for m, title in hits
            ],
        }

    # --- the agent's proposals (projects.jsonl)

    async def poll(self) -> int:
        """Applies the agent's new proposals; returns how many became one."""
        if self.events_path is None:
            return 0
        try:
            st = os.stat(self.events_path)
        except OSError as exc:
            if not self._missing_logged:
                log.info(
                    "project events not readable",
                    extra={"path": str(self.events_path), "error": type(exc).__name__},
                )
                self._missing_logged = True
            return 0
        self._missing_logged = False
        key = str(self.events_path)
        async with self._sm() as s:
            row = await s.get(CardIngestOffset, key)
        offset = row.offset_bytes if row is not None else 0
        if row is not None and (row.inode != st.st_ino or st.st_size < offset):
            log.info("project events replaced or truncated: reading from the start")
            offset = 0
        if st.st_size == offset:
            return 0
        chunk = await asyncio.to_thread(_read, self.events_path, offset, MAX_READ)
        end = chunk.rfind(b"\n")
        if end < 0:
            if len(chunk) < MAX_READ:
                return 0  # the writer is mid-line
            end = len(chunk) - 1
        consumed = chunk[: end + 1]
        events: list[mirror_mod.Proposal] = []
        for line in consumed.split(b"\n")[:-1]:
            if not line.strip():
                continue
            try:
                events.append(mirror_mod.parse_event(line))
            except mirror_mod.InvalidEvent as exc:
                log.warning("invalid project event skipped", extra={"error": str(exc)})
        applied = 0
        touched: set[uuid.UUID] = set()
        async with self._lock, self._sm() as s:
            for ev in events:
                if await self._apply_event(s, ev):
                    applied += 1
                    touched.add(ev.project_id)
            stmt = insert(CardIngestOffset).values(
                path=key, inode=st.st_ino, offset_bytes=offset + len(consumed),
                updated_at=self._now(),
            )  # fmt: skip
            await s.execute(
                stmt.on_conflict_do_update(
                    index_elements=["path"],
                    set_={
                        "inode": stmt.excluded.inode,
                        "offset_bytes": stmt.excluded.offset_bytes,
                        "updated_at": stmt.excluded.updated_at,
                    },
                )
            )
            await s.commit()
        for pid in touched:
            self._changed(pid, "memory", AGENT)
        if events:
            log.info("project events", extra={"read": len(events), "applied": applied})
        return applied

    async def apply_events(self, events: Sequence[mirror_mod.Proposal]) -> int:
        """The agent's proposals as they are (tests; `poll` reads them from the file)."""
        applied = 0
        touched: set[uuid.UUID] = set()
        async with self._lock, self._sm() as s:
            for ev in events:
                if await self._apply_event(s, ev):
                    applied += 1
                    touched.add(ev.project_id)
            await s.commit()
        for pid in touched:
            self._changed(pid, "memory", AGENT)
        return applied

    async def _apply_event(self, s: AsyncSession, ev: mirror_mod.Proposal) -> bool:
        seen = (
            await s.execute(
                insert(ProjectAgentEvent)
                .values(id=ev.id, op="propose", project_id=ev.project_id, result="pending")
                .on_conflict_do_nothing(index_elements=["id"])
                .returning(ProjectAgentEvent.id)
            )
        ).scalar_one_or_none()
        if seen is None:
            return False
        result = "ok"
        try:
            async with s.begin_nested():
                result = await self._propose(s, ev)
        except ProjectError as exc:
            result = exc.code
        except Exception:
            log.exception("project event failed")
            result = "failed"
        await s.execute(
            update(ProjectAgentEvent).where(ProjectAgentEvent.id == ev.id).values(result=result)
        )
        if result != "ok":
            log.warning("project event skipped", extra={"reason": result})
        return result == "ok"

    async def _propose(self, s: AsyncSession, ev: mirror_mod.Proposal) -> str:
        project = (
            await s.execute(select(Project).where(Project.id == ev.project_id).with_for_update())
        ).scalar_one_or_none()
        if project is None:
            return "no such project"
        if project.archived_at is not None:
            return "archived"
        text = clean_text(ev.text, MEMORY_TEXT_MAX)
        if not text:
            return "empty"
        waiting = await s.scalar(
            select(func.count()).where(
                ProjectMemory.project_id == project.id, ProjectMemory.state == "proposed"
            )
        )
        if (waiting or 0) >= PROPOSALS_MAX:
            return "too many proposals"
        same = await s.scalar(
            select(func.count()).where(
                ProjectMemory.project_id == project.id,
                ProjectMemory.state.in_(("proposed", "accepted")),
                ProjectMemory.text == text,
            )
        )
        if same:
            return "duplicate"
        closes: uuid.UUID | None = None
        if ev.closes_no is not None:
            target = await s.scalar(
                select(ProjectMemory).where(
                    ProjectMemory.project_id == project.id, ProjectMemory.no == ev.closes_no
                )
            )
            if target is None:
                return "no such entry"
            if target.state != "accepted" or target.closes_id is not None:
                return "not open"
            closes = target.id
        new = MemoryNew(
            ev.kind, text, state="proposed", source="agent", conversation_id=ev.conversation_id,
            closes_id=closes,
        )  # fmt: skip
        await self._new_entry(s, project, new, text, AGENT, self._now())
        return "ok"

    async def propose_from_handoff(
        self,
        project_id: uuid.UUID,
        items: Sequence[Mapping[str, Any]],
        *,
        conversation_id: str | None,
        by: str,
    ) -> dict[str, int]:
        """A handoff's proposals for the memory (decision 2767): each `{kind, text}` a
        proposal - accepted at once where the project's `auto_accept_handoffs` is on -,
        each `{kind, text, closes_open: n}` a proposal to close the accepted open entry
        that starts with `N<n>`. Skipped: a text the memory has in any state (a rejected
        one does not come back), a closing with no such open entry or one already asked
        for, and what is over the project's waiting proposals. -> proposed, accepted,
        skipped."""
        out = {"proposed": 0, "accepted": 0, "skipped": 0}
        if not items:
            return out
        now = self._now()
        async with self._lock, self._sm() as s:
            project = await self._project(s, project_id, lock=True)
            if project.archived_at is not None:
                return {**out, "skipped": len(items)}
            rows = list(
                (
                    await s.execute(
                        select(ProjectMemory).where(ProjectMemory.project_id == project_id)
                    )
                ).scalars()
            )
            have = {r.text for r in rows}
            waiting = sum(r.state == "proposed" for r in rows)
            closing = {r.closes_id for r in rows if r.closes_id and r.state == "proposed"}
            for item in items:
                text = clean_text(str(item.get("text") or ""), MEMORY_TEXT_MAX)
                kind = item.get("kind")
                closes: uuid.UUID | None = None
                if item.get("closes_open") is not None:
                    mark = re.compile(rf"^\W*N{int(item['closes_open'])}\b")
                    target = next(
                        (r for r in rows
                         if r.kind == "open" and r.state == "accepted" and r.closes_id is None
                         and mark.match(r.text)),
                        None,
                    )  # fmt: skip
                    if target is None or target.id in closing:
                        out["skipped"] += 1
                        continue
                    closes = target.id
                if (
                    not text or kind not in MEMORY_KINDS or text in have
                    or (waiting >= PROPOSALS_MAX and not project.auto_accept_handoffs)
                ):  # fmt: skip
                    out["skipped"] += 1
                    continue
                new = MemoryNew(
                    str(kind), text, state="proposed", source="handoff",
                    conversation_id=conversation_id, closes_id=closes,
                )  # fmt: skip
                row = await self._new_entry(s, project, new, text, by, now)
                have.add(text)
                if row.state == "accepted":
                    out["accepted"] += 1
                    if closes is not None:  # closed now: no longer an open entry
                        rows = [r for r in rows if r.id != closes]
                else:
                    out["proposed"] += 1
                    waiting += 1
                    if closes is not None:
                        closing.add(closes)
            await s.commit()
        if out["proposed"] or out["accepted"]:
            self._changed(project_id, "memory", by)
        return out

    # --- the mirror

    async def mirror(self) -> int:
        """Writes the mirror for the agent (no directory: nothing); returns how many files
        it wrote or removed."""
        root = self.store.root
        if not root.is_dir():
            if not self._mirror_missing_logged:
                log.info("projects directory missing", extra={"path": str(root)})
                self._mirror_missing_logged = True
            return 0
        self._mirror_missing_logged = False
        async with self._sm() as s:
            projects = list((await s.execute(select(Project).order_by(Project.position))).scalars())
            chats = list(
                (
                    await s.execute(
                        select(Conversation)
                        .where(Conversation.project_id.is_not(None))
                        .order_by(Conversation.updated_at.desc(), Conversation.id.desc())
                    )
                ).scalars()
            )
            rows = list(
                (await s.execute(select(ProjectMemory).order_by(ProjectMemory.no))).scalars()
            )
            files = list(
                (
                    await s.execute(
                        select(ProjectFile).order_by(ProjectFile.created_at, ProjectFile.id)
                    )
                ).scalars()
            )
            folder_ids = {p.notes_folder_id for p in projects if p.notes_folder_id}
            folders = {
                f.id: f.name
                for f in (
                    await s.execute(select(NoteFolder).where(NoteFolder.id.in_(folder_ids)))
                ).scalars()
                if f.deleted_at is None
            }
            marks = await self._marks(s, [c.id for c in chats])
            changed = [c.id for c in chats if marks.get(c.id) != self._chat_marks.get(c.id)]
            texts = await self._chat_texts(s, changed, {p.id: p.name for p in projects}, chats)
        by_project: dict[uuid.UUID, dict[str, Any]] = {
            p.id: {"rows": [], "files": [], "chats": []} for p in projects
        }
        for r in rows:
            by_project[r.project_id]["rows"].append(r)
        for f in files:
            by_project[f.project_id]["files"].append(f)
        for c in chats:
            if c.project_id in by_project:
                by_project[c.project_id]["chats"].append(c)
        rendered: dict[uuid.UUID, mirror_mod.ProjectFiles] = {}
        for p in projects:
            part = by_project[p.id]
            folder = folders.get(p.notes_folder_id) if p.notes_folder_id else None
            rendered[p.id] = mirror_mod.ProjectFiles(
                project_json=mirror_mod.render_project(
                    p, part["rows"], part["files"], part["chats"], notes_folder=folder
                ),
                overview=mirror_mod.render_overview(
                    p, part["rows"], part["files"], part["chats"], notes_folder=folder
                ),
                memory=mirror_mod.render_memory(p, part["rows"]),
                chats={c.id: texts.get(c.id) for c in part["chats"]},
            )
        index = mirror_mod.render_index(
            projects, [(c.id, c.project_id) for c in chats if c.project_id]
        )
        count = await asyncio.to_thread(self._write_mirror, root, index, rendered)
        self._chat_marks = {cid: marks[cid] for cid in marks}
        if count:
            log.info("projects mirror written", extra={"files": count, "projects": len(projects)})
        return count

    @staticmethod
    def _write_mirror(
        root: Path, index: str, rendered: dict[uuid.UUID, mirror_mod.ProjectFiles]
    ) -> int:
        count = 0
        for pid, files in rendered.items():
            count += mirror_mod.write_project(root / str(pid), files)
        for stray in mirror_mod.stray_dirs(root, {str(pid) for pid in rendered}):
            shutil.rmtree(stray, ignore_errors=True)
            count += 1
        count += int(write_if_changed(root / mirror_mod.INDEX_FILE, index))
        return count

    @staticmethod
    async def _marks(s: AsyncSession, ids: Sequence[str]) -> dict[str, tuple[int, int, int]]:
        """Per chat (message count, newest id, messages still streaming): a chat whose
        mark did not change keeps its file."""
        if not ids:
            return {}
        q = (
            select(
                Message.conversation_id,
                func.count(),
                func.max(Message.id),
                func.sum(case((Message.status == "streaming", 1), else_=0)),
            )
            .where(Message.conversation_id.in_(ids))
            .group_by(Message.conversation_id)
        )
        out = {cid: (0, 0, 0) for cid in ids}
        for cid, n, last, streaming in (await s.execute(q)).all():
            out[cid] = (int(n), int(last or 0), int(streaming or 0))
        return out

    @staticmethod
    async def _chat_texts(
        s: AsyncSession,
        ids: Sequence[str],
        names: dict[uuid.UUID, str],
        chats: Sequence[Conversation],
    ) -> dict[str, str]:
        if not ids:
            return {}
        messages = list(
            (
                await s.execute(
                    select(Message).where(Message.conversation_id.in_(ids)).order_by(Message.id)
                )
            ).scalars()
        )
        run_ids = {m.run_id for m in messages if m.run_id}
        steps: dict[str, list[str]] = {}
        models: dict[str, str] = {}
        if run_ids:
            for run_id, tool in (
                await s.execute(
                    select(ToolStep.run_id, ToolStep.tool)
                    .where(ToolStep.run_id.in_(run_ids))
                    .order_by(ToolStep.id)
                )
            ).all():
                steps.setdefault(run_id, []).append(tool)
            for run_id, model in (
                await s.execute(select(Run.run_id, Run.model).where(Run.run_id.in_(run_ids)))
            ).all():
                if model:
                    models[run_id] = model
        by_chat: dict[str, list[Message]] = {}
        for m in messages:
            by_chat.setdefault(m.conversation_id, []).append(m)
        out: dict[str, str] = {}
        for c in chats:
            if c.id in ids and c.project_id is not None:
                out[c.id] = mirror_mod.render_chat(
                    c, names.get(c.project_id, ""), by_chat.get(c.id, []), steps, models
                )
        return out


def _like(word: str) -> str:
    return word.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _line_with(text: str, words: Sequence[str]) -> str:
    """The first line that holds one of the (folded) words, at most 200 characters."""
    for line in text.split("\n"):
        if any(w in fold(line) for w in words):
            return " ".join(line.split())[:200]
    return " ".join(text.split())[:200]


def _read(path: Path, offset: int, limit: int) -> bytes:
    with open(path, "rb") as f:
        f.seek(offset)
        return f.read(limit)


def _memory_list(
    rows: Sequence[ProjectMemory], every: Sequence[ProjectMemory] | None = None
) -> list[dict[str, Any]]:
    numbers = {r.id: r.no for r in (every if every is not None else rows)}
    return [memory_out(r, numbers.get(r.closes_id) if r.closes_id else None) for r in rows]
