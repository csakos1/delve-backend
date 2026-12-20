"""Notes (J1): what the user writes down, shared by the phone, the desktop app and the agent.

The phone keeps its notes itself and works without the machine; the backend is where the
copies meet:

    note_folders  name, kind (notes | checklist: every note of it is a task), position;
                  one default folder ("Notes", DEFAULT_FOLDER_ID, which every client knows)
                  that can be renamed but not deleted
    notes         folder, title, body, done (a task's check), pinned, position, trash

A body is a Markdown subset: a `- [ ] ` / `- [x] ` line is a checklist item, everything
else plain text; at most BODY_MAX_BYTES.

Syncing. Every change takes the next value of one sequence (`note_seq`, shared by both
tables); a client downloads what came after its cursor (`changes`) and uploads its own
changes (`upload`). Writes go one at a time (one lock), so the sequence's order is the
order of the commits and a cursor never skips a change. On upload the fields - folder,
title, done, pinned, position, trash - follow the client's `updated_at` (the last write
wins; a clock far ahead is cut to now). The body follows `body_rev`: an upload whose body
started from the server's current one replaces it; one that started from an older one
leaves the server's body and becomes a conflict copy in the same folder ("… (conflict ·
pixel 14:32)") - nothing is lost. The Trash is a field (`trashed_at`); after `trash_days`
a note is purged: title and body emptied, kept as a tombstone for `keep_days`, then
deleted. A client whose cursor is older than the newest deleted row (`notes.floor` in
system_state) gets everything again (`reset`).

The agent. The backend mirrors the live notes into `notes_dir` (2750 delve:agent,
delve-infra D-71): `folders.md`, an index, and `notes/<id>.md` with a front matter - the
agent reads them. Its `notes` tool (agentcards, delve-infra) appends what it does to
`notes.jsonl` in the card directory: create, append, check, move - never a delete, never a
rewrite, never a folder. The backend applies each line once (`note_agent_events`), as
"agent". The General chats' cloud models never see notes.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import re
import secrets
import time
import unicodedata
import uuid
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import delete, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve.db.models import CardIngestOffset, Note, NoteAgentEvent, NoteFolder, SystemState
from delve.events import EventHub

log = logging.getLogger("delve.notes")

DEFAULT_FOLDER_ID = uuid.UUID("00000000-0000-0000-0000-000000000001")
DEFAULT_FOLDER_NAME = "Notes"
KINDS = ("notes", "checklist")
NAME_MAX = 80
TITLE_MAX = 200
BODY_MAX_BYTES = 100 * 1024
UPLOAD_MAX = 200  # folders, and notes, in one upload
CHANGES_MAX = 500  # rows in one download page
CLOCK_AHEAD = timedelta(minutes=1)  # a client's clock further ahead is cut to now
FLOOR_KEY = "notes.floor"
AGENT = "agent"
EVENT_VERSION = 1
EVENT_LINE_MAX = 64 * 1024
EVENT_TEXT_MAX = 32 * 1024
EVENT_ITEMS_MAX = 50
MAX_READ = 1024 * 1024
MIRROR_DELAY_S = 2.0
CLEANUP_EVERY_S = 3600.0
LOCAL_TZ = ZoneInfo("Europe/Budapest")
FOLDERS_FILE = "folders.md"
NOTES_SUBDIR = "notes"

_ITEM = re.compile(r"^(\s*)- \[( |x|X)\] (.*)$")
_EVENT_ID = re.compile(r"[0-9a-f]{32}")
_CONTROL = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")


class NotesError(Exception):
    """What a client asked for cannot be done (`code` goes to the client)."""

    def __init__(self, code: str, message: str, status: int = 400) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status = status


# --- what comes in -------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class FolderIn:
    id: uuid.UUID
    name: str
    kind: str
    position: int
    updated_at: datetime
    deleted: bool = False


@dataclass(frozen=True, slots=True)
class NoteIn:
    id: uuid.UUID
    folder_id: uuid.UUID
    title: str
    body: str
    done: bool
    pinned: bool
    position: int
    created_at: datetime
    updated_at: datetime
    trashed_at: datetime | None = None
    purged: bool = False
    # the server's body_rev the client's body started from; None: a note new to the server
    base_body_rev: int | None = None


@dataclass(frozen=True, slots=True)
class NoteNew:
    """A note made in one call (the assistant, a quick add): idempotent by `id`."""

    id: uuid.UUID
    body: str
    title: str = ""
    folder_id: uuid.UUID | None = None
    created_at: datetime | None = None


# --- what goes out -------------------------------------------------------------------------


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def folder_out(f: NoteFolder) -> dict[str, Any]:
    return {
        "id": str(f.id),
        "name": f.name,
        "kind": f.kind,
        "position": f.position,
        "is_default": f.is_default,
        "rev": f.rev,
        "seq": f.seq,
        "updated_at": _iso(f.updated_at),
        "by": f.updated_by,
        "deleted": f.deleted_at is not None,
    }


def note_out(n: Note) -> dict[str, Any]:
    return {
        "id": str(n.id),
        "folder_id": str(n.folder_id),
        "title": n.title,
        "body": n.body,
        "done": n.done,
        "pinned": n.pinned,
        "position": n.position,
        "rev": n.rev,
        "body_rev": n.body_rev,
        "seq": n.seq,
        "created_at": _iso(n.created_at),
        "updated_at": _iso(n.updated_at),
        "by": n.updated_by,
        "trashed_at": _iso(n.trashed_at),
        "purged": n.purged,
    }


def open_items(body: str) -> int:
    """The unchecked checklist items of a body."""
    return sum(1 for line in body.split("\n") if (m := _ITEM.match(line)) and m.group(2) == " ")


def folder_stat_out(f: NoteFolder, notes: int, open_: int) -> dict[str, Any]:
    """A folder with how many live notes it holds and what is open in it: a checklist
    folder's tasks not done, a notes folder's unchecked items."""
    return {**folder_out(f), "notes": notes, "open": open_}


def uuid7(now_ms: int | None = None) -> uuid.UUID:
    """A time-ordered id (RFC 9562 version 7), as the clients make them."""
    ms = int(time.time() * 1000) if now_ms is None else now_ms
    value = (ms & ((1 << 48) - 1)) << 80 | secrets.randbits(80)
    value = (value & ~(0xF << 76)) | (0x7 << 76)  # version
    value = (value & ~(0x3 << 62)) | (0x2 << 62)  # variant
    return uuid.UUID(int=value)


def _clean_line(text: str, limit: int) -> str:
    return " ".join(_CONTROL.sub("", text).split())[:limit]


def _clean_body(text: str) -> str:
    return _CONTROL.sub("", text.replace("\r\n", "\n").replace("\r", "\n"))


def _fits(body: str) -> bool:
    return len(body.encode("utf-8")) <= BODY_MAX_BYTES


def fold(text: str) -> str:
    """For matching: no accents, no case, single spaces ("Háló" = "halo")."""
    decomposed = unicodedata.normalize("NFKD", text)
    bare = "".join(c for c in decomposed if not unicodedata.combining(c))
    return " ".join(bare.casefold().split())


def conflict_title(title: str, body: str, by: str, at: datetime) -> str:
    base = title.strip() or next((ln.strip() for ln in body.split("\n") if ln.strip()), "")
    base = _ITEM.sub(r"\3", base)[:60] or "Untitled"
    stamp = at.astimezone(LOCAL_TZ).strftime("%H:%M")
    return f"{base} (conflict · {by} {stamp})"[:TITLE_MAX]


# --- the agent's events ----------------------------------------------------------------------


class InvalidEvent(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class AgentEvent:
    id: str
    op: str  # create | append | check | move
    note_id: uuid.UUID
    folder_id: uuid.UUID | None = None
    title: str = ""
    body: str = ""
    text: str = ""
    items: tuple[str, ...] = ()
    item: str | None = None
    line: int | None = None
    checked: bool = True


def _maybe_uuid(value: Any, name: str) -> uuid.UUID | None:
    return None if value is None else _uuid(value, name)


def _uuid(value: Any, name: str) -> uuid.UUID:
    if not isinstance(value, str):
        raise InvalidEvent(f"{name}: a uuid expected")
    try:
        return uuid.UUID(value)
    except ValueError as exc:
        raise InvalidEvent(f"{name}: a uuid expected") from exc


def _text(value: Any, name: str, limit: int) -> str:
    if value is None:
        return ""
    if not isinstance(value, str):
        raise InvalidEvent(f"{name}: a string expected")
    if len(value) > limit:
        raise InvalidEvent(f"{name}: at most {limit} characters")
    return value


def parse_event(line: bytes) -> AgentEvent:
    """One `notes.jsonl` line, as the agent's notes tool writes it:
    `{"v": 1, "id": <32 hex>, "ts", "op", "note_id", …}` - create: folder_id (null: the
    default folder), title, body; append: text and/or items; check: item (its text) and/or
    line (its index in the body), checked (default true; neither item nor line: the
    note's own done); move: folder_id."""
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
    op = ev.get("op")
    note_id = _uuid(ev.get("note_id"), "note_id")
    if op == "create":
        return AgentEvent(
            eid, op, note_id,
            folder_id=_maybe_uuid(ev.get("folder_id"), "folder_id"),
            title=_text(ev.get("title"), "title", TITLE_MAX),
            body=_text(ev.get("body"), "body", EVENT_TEXT_MAX),
        )  # fmt: skip
    if op == "append":
        items = ev.get("items") or []
        if not isinstance(items, list) or len(items) > EVENT_ITEMS_MAX:
            raise InvalidEvent(f"items: a list of at most {EVENT_ITEMS_MAX} strings expected")
        clean = tuple(_clean_line(_text(i, "items[]", 500), 500) for i in items)
        text = _text(ev.get("text"), "text", EVENT_TEXT_MAX)
        if not text.strip() and not any(clean):
            raise InvalidEvent("append: text or items expected")
        return AgentEvent(eid, op, note_id, text=text, items=tuple(i for i in clean if i))
    if op == "check":
        line_no = ev.get("line")
        if line_no is not None and (isinstance(line_no, bool) or not isinstance(line_no, int)):
            raise InvalidEvent("line: an integer expected")
        checked = ev.get("checked", True)
        if not isinstance(checked, bool):
            raise InvalidEvent("checked: true or false expected")
        item = ev.get("item")
        return AgentEvent(
            eid, op, note_id,
            item=_text(item, "item", 500) if item is not None else None,
            line=line_no, checked=checked,
        )  # fmt: skip
    if op == "move":
        folder = _uuid(ev.get("folder_id"), "folder_id")
        return AgentEvent(eid, op, note_id, folder_id=folder)
    raise InvalidEvent(f"unknown op {op!r}")


def find_item(body: str, item: str | None, line: int | None) -> int | None:
    """The index of the checklist line meant: `line` if it is an item (and its text is
    `item`, when given); else the one item whose text is `item` (accents and case aside),
    else the one that contains it. None: no such item, or more than one."""
    lines = body.split("\n")
    items = {i: m.group(3) for i, ln in enumerate(lines) if (m := _ITEM.match(ln))}
    want = fold(item) if item is not None else None
    if line is not None and line in items and (want is None or fold(items[line]) == want):
        return line
    if want is None:
        return None
    exact = [i for i, t in items.items() if fold(t) == want]
    if len(exact) == 1:
        return exact[0]
    if exact:
        return None
    partial = [i for i, t in items.items() if want and want in fold(t)]
    return partial[0] if len(partial) == 1 else None


def set_item(body: str, index: int, checked: bool) -> str:
    lines = body.split("\n")
    m = _ITEM.match(lines[index])
    if m is None:
        return body
    lines[index] = f"{m.group(1)}- [{'x' if checked else ' '}] {m.group(3)}"
    return "\n".join(lines)


def appended(body: str, text: str, items: Sequence[str]) -> str:
    parts = [p for p in (text.strip("\n"), "\n".join(f"- [ ] {i}" for i in items)) if p]
    if not parts:
        return body
    head = body.rstrip("\n")
    return "\n".join([head, *parts]) if head else "\n".join(parts)


# --- the mirror ------------------------------------------------------------------------------


def _yes(value: bool) -> str:
    return "yes" if value else "no"


def _front(value: str) -> str:
    return " ".join(value.split())


def note_label(n: Note) -> str:
    """How a note is named in the index: its title, or its first line."""
    if n.title.strip():
        return _front(n.title)
    for ln in n.body.split("\n"):
        if ln.strip():
            return _front(_ITEM.sub(r"\3", ln))[:80]
    return "(empty)"


def render_note(n: Note, folder: NoteFolder) -> str:
    return (
        "---\n"
        f"id: {n.id}\n"
        f"title: {_front(n.title)}\n"
        f"folder: {_front(folder.name)}\n"
        f"folder_id: {folder.id}\n"
        f"kind: {folder.kind}\n"
        f"done: {_yes(n.done)}\n"
        f"pinned: {_yes(n.pinned)}\n"
        f"updated: {n.updated_at.astimezone(LOCAL_TZ).isoformat(timespec='minutes')}\n"
        f"by: {_front(n.updated_by) or '-'}\n"
        "---\n"
        f"{n.body}\n"
    )


def render_index(folders: Sequence[NoteFolder], notes: Sequence[Note]) -> str:
    """`folders.md`: every folder (the default one first) with its notes, newest first."""
    lines = [
        "# Notes",
        "",
        "The user's notes, written by Delve. One file a note in notes/<id>.md (a front "
        "matter, then the text: `- [ ]` / `- [x]` lines are checklist items). In a "
        "checklist folder every note is a task (`done`). Change them with the notes tool, "
        "never by editing these files.",
    ]
    by_folder: dict[uuid.UUID, list[Note]] = {}
    for n in notes:
        by_folder.setdefault(n.folder_id, []).append(n)
    for f in sorted(folders, key=lambda f: (not f.is_default, f.position, f.name.casefold())):
        own = sorted(by_folder.get(f.id, []), key=lambda n: n.updated_at, reverse=True)
        tag = ", default" if f.is_default else ""
        lines += ["", f"## {_front(f.name)} ({f.kind}{tag}) - folder_id {f.id}"]
        if not own:
            lines.append("(no notes)")
        for n in own:
            mark = ""
            if f.kind == "checklist":
                mark = "[x] " if n.done else "[ ] "
            pin = " (pinned)" if n.pinned else ""
            lines.append(f"- {mark}{note_label(n)}{pin} - {NOTES_SUBDIR}/{n.id}.md")
    return "\n".join(lines) + "\n"


def _write_if_changed(path: Path, text: str) -> bool:
    try:
        if path.read_text(encoding="utf-8") == text:
            return False
    except OSError:
        pass
    tmp = path.with_name(f".{path.name}.part")
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        tmp.replace(path)
    except OSError:
        tmp.unlink(missing_ok=True)
        raise
    return True


def write_mirror(directory: Path, folders: Sequence[NoteFolder], notes: Sequence[Note]) -> int:
    """Writes the index and the note files that changed, removes those of notes gone;
    returns how many files it wrote or removed."""
    names = {f.id: f for f in folders}
    sub = directory / NOTES_SUBDIR
    sub.mkdir(exist_ok=True)  # inherits the group (setgid)
    changed = int(_write_if_changed(directory / FOLDERS_FILE, render_index(folders, notes)))
    keep: set[str] = set()
    for n in notes:
        folder = names.get(n.folder_id)
        if folder is None:
            continue
        name = f"{n.id}.md"
        keep.add(name)
        changed += _write_if_changed(sub / name, render_note(n, folder))
    for path in sub.iterdir():
        if path.name.endswith(".md") and path.name not in keep:
            path.unlink(missing_ok=True)
            changed += 1
    return changed


# --- the service -------------------------------------------------------------------------------


class NotesService:
    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        hub: EventHub,
        *,
        mirror_dir: Path,
        events_path: Path,
        poll_s: float = 2.0,
        trash_days: int = 30,
        keep_days: int = 90,
        mirror_delay_s: float = MIRROR_DELAY_S,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._sm = sessionmaker
        self._hub = hub
        self.mirror_dir = mirror_dir
        self.events_path = events_path
        self._poll_s = poll_s
        self._trash = timedelta(days=trash_days)
        self._keep = timedelta(days=keep_days)
        self._mirror_delay_s = mirror_delay_s
        self._clock = clock or (lambda: datetime.now(UTC))
        self._lock = asyncio.Lock()
        self._tasks: list[asyncio.Task[None]] = []
        self._mirror_wanted = asyncio.Event()
        self._missing_logged = False
        self._mirror_missing_logged = False

    # --- lifecycle

    async def start(self) -> None:
        if self._poll_s <= 0 or self._tasks:
            return
        self._mirror_wanted.set()  # the mirror is written once at the start
        self._tasks = [
            asyncio.create_task(self._poll_loop(), name="notes-events"),
            asyncio.create_task(self._mirror_loop(), name="notes-mirror"),
            asyncio.create_task(self._cleanup_loop(), name="notes-cleanup"),
        ]

    async def close(self) -> None:
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._tasks = []

    async def _poll_loop(self) -> None:
        while True:
            try:
                await self.poll()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("notes events failed", extra={"path": str(self.events_path)})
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
                log.exception("notes mirror failed")

    async def _cleanup_loop(self) -> None:
        while True:
            try:
                await self.cleanup()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("notes cleanup failed")
            await asyncio.sleep(CLEANUP_EVERY_S)

    # --- helpers

    def _now(self) -> datetime:
        return self._clock()

    def _client_time(self, value: datetime) -> datetime:
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        limit = self._now() + CLOCK_AHEAD
        return limit if value > limit else value

    @staticmethod
    async def _next_seq(s: AsyncSession) -> int:
        return int((await s.execute(select(func.nextval("note_seq")))).scalar_one())

    async def _ensure_default(self, s: AsyncSession) -> NoteFolder:
        row = await s.get(NoteFolder, DEFAULT_FOLDER_ID)
        if row is None:
            row = NoteFolder(
                id=DEFAULT_FOLDER_ID, name=DEFAULT_FOLDER_NAME, kind="notes", position=0,
                is_default=True, rev=1, seq=await self._next_seq(s),
                updated_at=datetime(2000, 1, 1, tzinfo=UTC), updated_by="",
            )  # fmt: skip
            s.add(row)
            await s.flush()
        return row

    async def _floor(self, s: AsyncSession) -> int:
        row = await s.get(SystemState, FLOOR_KEY)
        value = row.value.get("seq") if row is not None else None
        return value if isinstance(value, int) else 0

    async def _raise_floor(self, s: AsyncSession, seq: int) -> None:
        if seq <= await self._floor(s):
            return
        stmt = insert(SystemState).values(key=FLOOR_KEY, value={"seq": seq}, updated_at=self._now())
        await s.execute(
            stmt.on_conflict_do_update(
                index_elements=["key"],
                set_={"value": stmt.excluded.value, "updated_at": stmt.excluded.updated_at},
            )
        )

    def _changed(self, by: str, seq: int) -> None:
        self._hub.publish(
            "notes.updated", {"seq": seq, "by": by, "updated_at": self._now().isoformat()}
        )
        self._mirror_wanted.set()

    async def _folder_for(
        self, s: AsyncSession, folder_id: uuid.UUID | None, cache: dict[uuid.UUID, NoteFolder]
    ) -> NoteFolder:
        """The live folder of that id, else the default one."""
        if folder_id is not None:
            folder = cache.get(folder_id) or await s.get(NoteFolder, folder_id)
            if folder is not None:
                cache[folder_id] = folder
                if folder.deleted_at is None:
                    return folder
        default = cache.get(DEFAULT_FOLDER_ID) or await self._ensure_default(s)
        cache[DEFAULT_FOLDER_ID] = default
        return default

    # --- reading

    async def changes(self, since: int, limit: int = CHANGES_MAX) -> dict[str, Any]:
        """Folders and notes changed after `since` (a seq), in their order; `seq`: the
        cursor for the next call; `more`: call again at once. `since` 0 - a first
        download - or a cursor older than the newest deleted row (`reset`: drop what is
        not in the answer) gets every live row in one answer, not in pages: a cursor
        inside such a download could be older than the floor again."""
        limit = max(1, min(limit, CHANGES_MAX))
        async with self._sm() as s:
            await self._ensure_default(s)
            await s.commit()
            floor = await self._floor(s)
            reset = 0 < since < floor
            if reset or since <= 0:
                folders = list(
                    (
                        await s.execute(
                            select(NoteFolder)
                            .where(NoteFolder.deleted_at.is_(None))
                            .order_by(NoteFolder.seq)
                        )
                    ).scalars()
                )
                notes = list(
                    (
                        await s.execute(
                            select(Note).where(Note.purged.is_(False)).order_by(Note.seq)
                        )
                    ).scalars()
                )
                top = max(
                    int((await s.execute(select(func.max(NoteFolder.seq)))).scalar() or 0),
                    int((await s.execute(select(func.max(Note.seq)))).scalar() or 0),
                    floor,
                )
                return {
                    "folders": [folder_out(f) for f in folders],
                    "notes": [note_out(n) for n in notes],
                    "seq": top,
                    "more": False,
                    "reset": reset,
                }
            fq = select(NoteFolder).where(NoteFolder.seq > since).order_by(NoteFolder.seq)
            nq = select(Note).where(Note.seq > since).order_by(Note.seq)
            folders = list((await s.execute(fq.limit(limit + 1))).scalars())
            notes = list((await s.execute(nq.limit(limit + 1))).scalars())
        rows: list[tuple[int, NoteFolder | Note]] = sorted(
            [(f.seq, f) for f in folders] + [(n.seq, n) for n in notes], key=lambda r: r[0]
        )
        page = rows[:limit]
        return {
            "folders": [folder_out(r) for _, r in page if isinstance(r, NoteFolder)],
            "notes": [note_out(r) for _, r in page if isinstance(r, Note)],
            "seq": page[-1][0] if page else since,
            "more": len(rows) > limit,
            "reset": False,
        }

    async def folders(self) -> dict[str, Any]:
        """The live folders in their order (the default one first), each with its counts."""
        async with self._sm() as s:
            await self._ensure_default(s)
            await s.commit()
            folders = list(
                (
                    await s.execute(
                        select(NoteFolder)
                        .where(NoteFolder.deleted_at.is_(None))
                        .order_by(
                            NoteFolder.is_default.desc(), NoteFolder.position, NoteFolder.name
                        )
                    )
                ).scalars()
            )
            live = (
                await s.execute(
                    select(Note.folder_id, Note.done, Note.body).where(
                        Note.trashed_at.is_(None), Note.purged.is_(False)
                    )
                )
            ).all()
            seq = int((await s.execute(select(func.max(NoteFolder.seq)))).scalar() or 0)
            nseq = int((await s.execute(select(func.max(Note.seq)))).scalar() or 0)
        kinds = {f.id: f.kind for f in folders}
        counts: dict[uuid.UUID, list[int]] = {f.id: [0, 0] for f in folders}
        for folder_id, done, body in live:
            c = counts.get(folder_id)
            if c is None:
                continue
            c[0] += 1
            if kinds[folder_id] == "checklist":
                c[1] += 0 if done else 1
            else:
                c[1] += open_items(body)
        return {
            "data": [folder_stat_out(f, *counts[f.id]) for f in folders],
            "seq": max(seq, nseq),
            "updated_at": self._now().isoformat(),
        }

    # --- writing

    async def upload(
        self, folders: Sequence[FolderIn], notes: Sequence[NoteIn], *, by: str
    ) -> dict[str, Any]:
        """A client's changes; returns the server's rows for them (and any conflict copy:
        `conflicts`, their ids), and the seq of the last change."""
        if len(folders) > UPLOAD_MAX or len(notes) > UPLOAD_MAX:
            raise NotesError("too_many", f"at most {UPLOAD_MAX} folders and {UPLOAD_MAX} notes")
        for f in folders:
            if f.kind not in KINDS:
                raise NotesError("invalid_kind", "a folder's kind is notes or checklist")
            if not _clean_line(f.name, NAME_MAX):
                raise NotesError("invalid_name", "a folder needs a name")
        for n in notes:
            if not _fits(n.body):
                raise NotesError("note_too_large", f"a note is at most {BODY_MAX_BYTES} bytes", 413)
        now = self._now()
        out_folders: list[NoteFolder] = []
        out_notes: list[Note] = []
        conflicts: list[str] = []
        last = 0
        async with self._lock, self._sm() as s:
            cache: dict[uuid.UUID, NoteFolder] = {}
            cache[DEFAULT_FOLDER_ID] = await self._ensure_default(s)
            for f in folders:
                row, seq = await self._put_folder(s, f, by, now, cache)
                out_folders.append(row)
                last = max(last, seq)
            for n in notes:
                rows, seq = await self._put_note(s, n, by, now, cache)
                out_notes.extend(rows)
                conflicts.extend(str(r.id) for r in rows[1:])
                last = max(last, seq)
            await s.commit()
            folder_list = [folder_out(r) for r in out_folders]
            note_list = [note_out(r) for r in out_notes]
        if last:
            self._changed(by, last)
            log.info(
                "notes uploaded",
                extra={"folders": len(folders), "notes": len(notes), "conflicts": len(conflicts)},
            )
        return {"folders": folder_list, "notes": note_list, "conflicts": conflicts, "seq": last}

    async def _put_folder(
        self,
        s: AsyncSession,
        f: FolderIn,
        by: str,
        now: datetime,
        cache: dict[uuid.UUID, NoteFolder],
    ) -> tuple[NoteFolder, int]:
        name = _clean_line(f.name, NAME_MAX)
        at = self._client_time(f.updated_at)
        row = cache.get(f.id) or await s.get(NoteFolder, f.id)
        if row is None:
            row = NoteFolder(
                id=f.id, name=name, kind=f.kind, position=f.position, is_default=False, rev=1,
                seq=await self._next_seq(s), updated_at=at, updated_by=by,
                deleted_at=now if f.deleted else None,
            )  # fmt: skip
            s.add(row)
            await s.flush()
            cache[f.id] = row
            return row, row.seq
        cache[f.id] = row
        if row.deleted_at is not None or at < row.updated_at:
            return row, 0  # a deleted folder stays deleted; an older write loses
        changed = False
        for attr, value in (("name", name), ("kind", f.kind), ("position", f.position)):
            if getattr(row, attr) != value:
                setattr(row, attr, value)
                changed = True
        moved = 0
        if f.deleted and not row.is_default:
            row.deleted_at = now
            changed = True
            moved = await self._move_out(s, row.id, by, now)
        if not changed:
            return row, 0
        row.rev += 1
        row.seq = await self._next_seq(s)
        row.updated_at, row.updated_by = at, by
        await s.flush()
        return row, max(row.seq, moved)

    async def _move_out(self, s: AsyncSession, folder_id: uuid.UUID, by: str, now: datetime) -> int:
        """A deleted folder's notes (the Trash's too) go to the default folder."""
        last = 0
        rows = (await s.execute(select(Note).where(Note.folder_id == folder_id))).scalars()
        for n in rows:
            n.folder_id = DEFAULT_FOLDER_ID
            n.rev += 1
            n.seq = last = await self._next_seq(s)
            n.updated_at, n.updated_by = max(n.updated_at, now), by
        return last

    async def _put_note(
        self,
        s: AsyncSession,
        n: NoteIn,
        by: str,
        now: datetime,
        cache: dict[uuid.UUID, NoteFolder],
    ) -> tuple[list[Note], int]:
        """The note's row, then a conflict copy if one was made; and the last seq."""
        title = _clean_line(n.title, TITLE_MAX)
        body = _clean_body(n.body)
        at = self._client_time(n.updated_at)
        row = await s.get(Note, n.id)
        if row is None:
            folder = await self._folder_for(s, n.folder_id, cache)
            purged = n.purged
            row = Note(
                id=n.id, folder_id=folder.id, title="" if purged else title,
                body="" if purged else body, done=n.done, pinned=n.pinned, position=n.position,
                rev=1, body_rev=1, seq=await self._next_seq(s),
                created_at=self._client_time(n.created_at), updated_at=at, updated_by=by,
                trashed_at=(n.trashed_at or now) if purged else n.trashed_at, purged=purged,
            )  # fmt: skip
            s.add(row)
            await s.flush()
            return [row], row.seq
        if row.purged:
            return [row], 0  # gone for good
        if n.purged:
            row.purged, row.title, row.body = True, "", ""
            row.trashed_at = row.trashed_at or now
            row.rev += 1
            row.body_rev += 1
            row.seq = await self._next_seq(s)
            row.updated_at, row.updated_by = max(row.updated_at, at), by
            await s.flush()
            return [row], row.seq

        changed = False
        newer = at >= row.updated_at
        if newer:
            folder = await self._folder_for(s, n.folder_id, cache)
            for attr, value in (
                ("folder_id", folder.id),
                ("title", title),
                ("done", n.done),
                ("pinned", n.pinned),
                ("position", n.position),
                ("trashed_at", n.trashed_at),
            ):
                if getattr(row, attr) != value:
                    setattr(row, attr, value)
                    changed = True
        copy: Note | None = None
        if body != row.body:
            if n.base_body_rev == row.body_rev:
                row.body = body
                row.body_rev += 1
                changed = True
            else:
                copy = Note(
                    id=uuid7(), folder_id=row.folder_id,
                    title=conflict_title(title or row.title, body, by, now), body=body,
                    done=False, pinned=False, position=row.position, rev=1, body_rev=1,
                    seq=await self._next_seq(s), created_at=now, updated_at=now, updated_by=by,
                )  # fmt: skip
                s.add(copy)
        last = copy.seq if copy is not None else 0
        if changed:
            row.rev += 1
            row.seq = last = await self._next_seq(s)
            row.updated_at, row.updated_by = max(row.updated_at, at), by
        await s.flush()
        return ([row, copy] if copy is not None else [row]), last

    async def ensure_folder(self, folder_id: uuid.UUID, name: str, *, by: str) -> bool:
        """A folder the backend keeps (the handoffs', AT1), made at the end of the list when
        it is missing. False: the user deleted it - it stays deleted, the caller makes
        another."""
        async with self._lock, self._sm() as s:
            row = await s.get(NoteFolder, folder_id)
            if row is not None:
                return row.deleted_at is None
            last = await s.scalar(select(func.max(NoteFolder.position)))
            row = NoteFolder(
                id=folder_id, name=_clean_line(name, NAME_MAX), kind="notes",
                position=(last or 0) + 1, is_default=False, rev=1, seq=await self._next_seq(s),
                updated_at=self._now(), updated_by=by,
            )  # fmt: skip
            s.add(row)
            await s.commit()
            seq = row.seq
        self._changed(by, seq)
        log.info("notes folder made", extra={"by": by})
        return True

    async def create(self, new: NoteNew, *, by: str) -> tuple[dict[str, Any], bool]:
        """One note at once (the assistant, a quick add); the same id again returns the
        note as it is (`False`: nothing was made)."""
        body = _clean_body(new.body)
        if not _fits(body):
            raise NotesError("note_too_large", f"a note is at most {BODY_MAX_BYTES} bytes", 413)
        now = self._now()
        async with self._lock, self._sm() as s:
            row = await s.get(Note, new.id)
            if row is not None:
                return note_out(row), False
            folder = await self._folder_for(s, new.folder_id, {})
            at = self._client_time(new.created_at) if new.created_at else now
            row = Note(
                id=new.id, folder_id=folder.id, title=_clean_line(new.title, TITLE_MAX),
                body=body, done=False, pinned=False, position=0, rev=1, body_rev=1,
                seq=await self._next_seq(s), created_at=at, updated_at=at, updated_by=by,
            )  # fmt: skip
            s.add(row)
            await s.commit()
            out = note_out(row)
        self._changed(by, out["seq"])
        log.info("note created", extra={"by_agent": by == AGENT})
        return out, True

    # --- the agent

    async def poll(self) -> int:
        """Applies the agent's new events; returns how many changed a note."""
        try:
            st = os.stat(self.events_path)
        except OSError as exc:
            if not self._missing_logged:
                log.info(
                    "notes events not readable",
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
            log.info("notes events replaced or truncated: reading from the start")
            offset = 0
        if st.st_size == offset:
            return 0
        chunk = await asyncio.to_thread(_read, self.events_path, offset, MAX_READ)
        end = chunk.rfind(b"\n")
        if end < 0:
            if len(chunk) < MAX_READ:
                return 0  # the writer is mid-line
            end = len(chunk) - 1  # one absurd line: skipped whole
        consumed = chunk[: end + 1]
        events: list[AgentEvent] = []
        for line in consumed.split(b"\n")[:-1]:
            if not line.strip():
                continue
            try:
                events.append(parse_event(line))
            except InvalidEvent as exc:
                log.warning("invalid notes event skipped", extra={"error": str(exc)})
        applied = 0
        last = 0
        async with self._lock, self._sm() as s:
            for ev in events:
                seq = await self._apply(s, ev)
                if seq:
                    applied += 1
                    last = max(last, seq)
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
        if last:
            self._changed(AGENT, last)
        if events:
            log.info("notes events", extra={"read": len(events), "applied": applied})
        return applied

    async def apply_events(self, events: Iterable[AgentEvent]) -> int:
        """The agent's events, applied as they are (tests; `poll` reads them from the file)."""
        applied = last = 0
        async with self._lock, self._sm() as s:
            for ev in events:
                seq = await self._apply(s, ev)
                if seq:
                    applied += 1
                    last = max(last, seq)
            await s.commit()
        if last:
            self._changed(AGENT, last)
        return applied

    async def _apply(self, s: AsyncSession, ev: AgentEvent) -> int:
        """One event, in its own savepoint: the seq of its change, 0 when it changed
        nothing (seen before, or skipped - why is logged and kept)."""
        seen = (
            await s.execute(
                insert(NoteAgentEvent)
                .values(id=ev.id, op=ev.op, note_id=ev.note_id, result="pending")
                .on_conflict_do_nothing(index_elements=["id"])
                .returning(NoteAgentEvent.id)
            )
        ).scalar_one_or_none()
        if seen is None:
            return 0
        result, seq = "ok", 0
        try:
            async with s.begin_nested():
                result, seq = await self._apply_one(s, ev)
        except Exception:
            log.exception("notes event failed", extra={"op": ev.op})
            result, seq = "failed", 0
        await s.execute(
            update(NoteAgentEvent).where(NoteAgentEvent.id == ev.id).values(result=result)
        )
        if result != "ok":
            log.warning("notes event skipped", extra={"op": ev.op, "reason": result})
        return seq

    async def _apply_one(self, s: AsyncSession, ev: AgentEvent) -> tuple[str, int]:
        now = self._now()
        row = await s.get(Note, ev.note_id)
        if ev.op == "create":
            if row is not None:
                return "exists", 0
            body = _clean_body(ev.body)
            if not _fits(body):
                return "too large", 0
            folder = await self._folder_for(s, ev.folder_id, {})
            row = Note(
                id=ev.note_id, folder_id=folder.id, title=_clean_line(ev.title, TITLE_MAX),
                body=body, done=False, pinned=False, position=0, rev=1, body_rev=1,
                seq=await self._next_seq(s), created_at=now, updated_at=now, updated_by=AGENT,
            )  # fmt: skip
            s.add(row)
            await s.flush()
            return "ok", row.seq
        if row is None or row.purged:
            return "no such note", 0
        if row.trashed_at is not None:
            return "in the trash", 0
        if ev.op == "append":
            body = appended(row.body, _clean_body(ev.text), ev.items)
            if not _fits(body):
                return "too large", 0
            row.body = body
            row.body_rev += 1
        elif ev.op == "check":
            if ev.item is None and ev.line is None:
                if row.done == ev.checked:
                    return "ok", 0
                row.done = ev.checked
            else:
                index = find_item(row.body, ev.item, ev.line)
                if index is None:
                    return "no such item", 0
                body = set_item(row.body, index, ev.checked)
                if body == row.body:
                    return "ok", 0
                row.body = body
                row.body_rev += 1
        elif ev.op == "move":
            target = await s.get(NoteFolder, ev.folder_id) if ev.folder_id else None
            if target is None or target.deleted_at is not None:
                return "no such folder", 0
            if row.folder_id == target.id:
                return "ok", 0
            row.folder_id = target.id
        else:
            return "unknown op", 0
        row.rev += 1
        row.seq = await self._next_seq(s)
        row.updated_at, row.updated_by = now, AGENT
        await s.flush()
        return "ok", row.seq

    # --- the Trash and the tombstones

    async def cleanup(self) -> int:
        """Purges notes in the Trash longer than trash_days; deletes purged notes, deleted
        folders (once empty) and the agent's event ids older than keep_days. Returns how
        many rows changed."""
        now = self._now()
        changed = last = 0
        async with self._lock, self._sm() as s:
            old = (
                await s.execute(
                    select(Note).where(
                        Note.purged.is_(False),
                        Note.trashed_at.is_not(None),
                        Note.trashed_at < now - self._trash,
                    )
                )
            ).scalars()
            for n in old:
                n.purged, n.title, n.body = True, "", ""
                n.rev += 1
                n.body_rev += 1
                n.seq = last = await self._next_seq(s)
                n.updated_at = now
                changed += 1
            gone = list(
                (
                    await s.execute(
                        select(Note.id, Note.seq).where(
                            Note.purged.is_(True), Note.updated_at < now - self._keep
                        )
                    )
                ).all()
            )
            if gone:
                await s.execute(delete(Note).where(Note.id.in_([g.id for g in gone])))
                await self._raise_floor(s, max(g.seq for g in gone))
                changed += len(gone)
            used = select(Note.folder_id).distinct()
            folders = list(
                (
                    await s.execute(
                        select(NoteFolder.id, NoteFolder.seq).where(
                            NoteFolder.deleted_at.is_not(None),
                            NoteFolder.deleted_at < now - self._keep,
                            NoteFolder.id.not_in(used),
                        )
                    )
                ).all()
            )
            if folders:
                await s.execute(
                    delete(NoteFolder).where(NoteFolder.id.in_([f.id for f in folders]))
                )
                await self._raise_floor(s, max(f.seq for f in folders))
                changed += len(folders)
            await s.execute(delete(NoteAgentEvent).where(NoteAgentEvent.at < now - self._keep))
            await s.commit()
        if last:
            self._changed("cleanup", last)
        if changed:
            log.info("notes cleaned up", extra={"rows": changed})
        return changed

    # --- the mirror

    async def mirror(self) -> int:
        """Writes the live notes for the agent (no directory: nothing); returns the
        number of files written or removed."""
        if not self.mirror_dir.is_dir():
            if not self._mirror_missing_logged:
                log.info("notes mirror directory missing", extra={"path": str(self.mirror_dir)})
                self._mirror_missing_logged = True
            return 0
        self._mirror_missing_logged = False
        async with self._sm() as s:
            folders = list(
                (
                    await s.execute(select(NoteFolder).where(NoteFolder.deleted_at.is_(None)))
                ).scalars()
            )
            notes = list(
                (
                    await s.execute(
                        select(Note).where(Note.trashed_at.is_(None), Note.purged.is_(False))
                    )
                ).scalars()
            )
        changed = await asyncio.to_thread(write_mirror, self.mirror_dir, folders, notes)
        if changed:
            log.info("notes mirror written", extra={"files": changed, "notes": len(notes)})
        return changed


def _read(path: Path, offset: int, limit: int) -> bytes:
    with open(path, "rb") as f:
        f.seek(offset)
        return f.read(limit)
