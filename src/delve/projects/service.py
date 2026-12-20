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
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve.attachments import disk_name, display_name, normalize_mime
from delve.db.models import Conversation, NoteFolder, Project, ProjectFile, ProjectMemory
from delve.events import EventHub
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
from delve.projects.files import FileStore, extract_text, kind_of
from delve.serialize import conversation_out

log = logging.getLogger("delve.projects")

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
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._sm = sessionmaker
        self._hub = hub
        self.store = FileStore(root)
        self._clock = clock or (lambda: datetime.now(UTC))
        self._lock = asyncio.Lock()
        self._bg: set[asyncio.Task[None]] = set()
        # PR1a-2: the mirror wants to know (a project's id, or None: every project)
        self.on_change: Callable[[uuid.UUID | None], None] | None = None

    # --- lifecycle and helpers

    async def close(self) -> None:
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
        return {
            "project": out,
            "memory": _memory_list(memory),
            "files": [file_out(f) for f in files],
            "chats": [conversation_out(c) for c in chats],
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


def _memory_list(
    rows: Sequence[ProjectMemory], every: Sequence[ProjectMemory] | None = None
) -> list[dict[str, Any]]:
    numbers = {r.id: r.no for r in (every if every is not None else rows)}
    return [memory_out(r, numbers.get(r.closes_id) if r.closes_id else None) for r in rows]
