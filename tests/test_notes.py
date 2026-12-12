"""Notes (J1, API 35): the pure parts (ids, matching, items, the agent's events, the mirror's
files), the service on a database (sync, conflicts, folders, the Trash, the agent, the
mirror) and the routes through the real app."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve import protocol
from delve.db.models import Note, NoteAgentEvent, NoteFolder
from delve.events import EventHub
from delve.notes import (
    AGENT,
    BODY_MAX_BYTES,
    DEFAULT_FOLDER_ID,
    FOLDERS_FILE,
    NOTES_SUBDIR,
    AgentEvent,
    FolderIn,
    InvalidEvent,
    NoteIn,
    NoteNew,
    NotesError,
    NotesService,
    appended,
    conflict_title,
    find_item,
    fold,
    open_items,
    parse_event,
    render_index,
    render_note,
    set_item,
    uuid7,
    write_mirror,
)
from delve.system import Parts, system_out

from .test_api import auth

pg = pytest.mark.pg

NOW = datetime(2026, 12, 12, 1, 0, tzinfo=UTC)
SHOP = uuid.UUID("018f0000-0000-7000-8000-00000000a001")
LOLA = uuid.UUID("018f0000-0000-7000-8000-00000000a002")
N1 = uuid.UUID("018f0000-0000-7000-8000-00000000b001")
N2 = uuid.UUID("018f0000-0000-7000-8000-00000000b002")
N3 = uuid.UUID("018f0000-0000-7000-8000-00000000b003")


class Clock:
    def __init__(self) -> None:
        self.now = NOW

    def __call__(self) -> datetime:
        return self.now


def folder(
    fid: uuid.UUID = SHOP, name: str = "Shopping", kind: str = "checklist", **kw: Any
) -> FolderIn:
    return FolderIn(
        id=fid, name=name, kind=kind, position=kw.pop("position", 1),
        updated_at=kw.pop("updated_at", NOW), deleted=kw.pop("deleted", False),
    )  # fmt: skip


def note(nid: uuid.UUID = N1, body: str = "milk", **kw: Any) -> NoteIn:
    return NoteIn(
        id=nid, folder_id=kw.pop("folder_id", DEFAULT_FOLDER_ID), title=kw.pop("title", ""),
        body=body, done=kw.pop("done", False), pinned=kw.pop("pinned", False),
        position=kw.pop("position", 0), created_at=kw.pop("created_at", NOW),
        updated_at=kw.pop("updated_at", NOW), trashed_at=kw.pop("trashed_at", None),
        purged=kw.pop("purged", False), base_body_rev=kw.pop("base_body_rev", None),
    )  # fmt: skip


def line(op: str, note_id: uuid.UUID, **kw: Any) -> bytes:
    ev = {"v": 1, "id": kw.pop("id", uuid.uuid4().hex), "ts": NOW.isoformat(), "op": op,
          "note_id": str(note_id), **kw}  # fmt: skip
    return json.dumps(ev).encode()


# --- pure ---------------------------------------------------------------------------------


def test_uuid7_is_time_ordered_and_versioned() -> None:
    a, b = uuid7(1_700_000_000_000), uuid7(1_700_000_000_001)
    assert (a.version, a.variant) == (7, uuid.RFC_4122)
    assert a < b
    assert uuid7().version == 7


def test_fold_ignores_accents_case_and_spaces() -> None:
    assert fold("  Háló   ÉS hálózat ") == "halo es halozat"
    assert fold("Őrült") == fold("orult")


def test_items_found_by_line_text_or_part() -> None:
    body = "Lola\n- [ ] Vitorla javítás\n- [x] olaj\n  - [ ] új kötél\nszöveg"
    assert open_items(body) == 2
    assert find_item(body, None, 1) == 1
    assert find_item(body, "vitorla javitas", None) == 1
    assert find_item(body, "kotel", None) == 3  # a part, one item only
    assert find_item(body, "olaj", 1) == 2  # the line says something else: the text wins
    assert find_item(body, "nincs", None) is None
    assert find_item(body, None, 0) is None  # not an item
    two = "- [ ] tej\n- [ ] tejföl"
    assert find_item(two, "tej", None) == 0  # an exact match beats the parts
    assert find_item("- [ ] tejföl\n- [ ] tejszín", "tej", None) is None  # two parts


def test_items_checked_and_appended() -> None:
    body = "x\n  - [ ] kötél"
    assert set_item(body, 1, True) == "x\n  - [x] kötél"
    assert set_item("- [x] a", 0, False) == "- [ ] a"
    assert set_item(body, 0, True) == body
    assert appended("", "", ["tej", "kenyér"]) == "- [ ] tej\n- [ ] kenyér"
    assert appended("Lista\n\n", "megjegyzés", ["tej"]) == "Lista\nmegjegyzés\n- [ ] tej"
    assert appended("a", "", []) == "a"


def test_conflict_title_names_the_device_and_the_time() -> None:
    at = datetime(2026, 12, 12, 13, 32, tzinfo=UTC)  # 14:32 in Budapest
    assert conflict_title("Lola", "", "pixel", at) == "Lola (conflict · pixel 14:32)"
    assert conflict_title("", "\n- [ ] tej\nkenyér", "pixel", at) == "tej (conflict · pixel 14:32)"
    assert conflict_title("", "", "pixel", at).startswith("Untitled")


def test_agent_events_parsed() -> None:
    ev = parse_event(line("create", N1, title="Bevásárlás", body="- [ ] tej", folder_id=None))
    assert (ev.op, ev.note_id, ev.folder_id, ev.title) == ("create", N1, None, "Bevásárlás")
    ev = parse_event(line("append", N1, items=["kenyér", "  ", "vaj"]))
    assert ev.items == ("kenyér", "vaj")
    ev = parse_event(line("check", N1, item="tej", line=0))
    assert (ev.item, ev.line, ev.checked) == ("tej", 0, True)
    assert parse_event(line("check", N1, checked=False)).checked is False
    assert parse_event(line("move", N1, folder_id=str(SHOP))).folder_id == SHOP
    for bad in (
        b"not json",
        b"[]",
        line("delete", N1),  # the agent cannot delete
        line("create", N1, id="nothex"),
        line("append", N1),  # nothing to append
        line("move", N1),  # no folder
        line("check", N1, line="1"),
        json.dumps({"v": 2, "id": "a" * 32, "op": "create", "note_id": str(N1)}).encode(),
        json.dumps({"v": 1, "id": "a" * 32, "op": "create", "note_id": "x"}).encode(),
    ):
        with pytest.raises(InvalidEvent):
            parse_event(bad)


def _rows() -> tuple[list[NoteFolder], list[Note]]:
    default = NoteFolder(
        id=DEFAULT_FOLDER_ID, name="Notes", kind="notes", position=0, is_default=True,
        rev=1, seq=1, updated_at=NOW, updated_by="",
    )  # fmt: skip
    shop = NoteFolder(
        id=SHOP, name="Shopping", kind="checklist", position=1, is_default=False, rev=1,
        seq=2, updated_at=NOW, updated_by="pixel",
    )  # fmt: skip
    notes = [
        Note(id=N1, folder_id=DEFAULT_FOLDER_ID, title="Lola", body="- [ ] vitorla",
             done=False, pinned=True, updated_at=NOW, updated_by="pixel"),
        Note(id=N2, folder_id=SHOP, title="", body="tej\n2 liter", done=True, pinned=False,
             updated_at=NOW - timedelta(hours=1), updated_by=AGENT),
    ]  # fmt: skip
    return [default, shop], notes


def test_mirror_files() -> None:
    folders, notes = _rows()
    index = render_index(folders, notes)
    assert index.index("## Notes (notes, default)") < index.index("## Shopping (checklist)")
    assert f"- Lola (pinned) - notes/{N1}.md" in index
    assert f"- [x] tej - notes/{N2}.md" in index
    text = render_note(notes[1], folders[1])
    assert text.startswith(f"---\nid: {N2}\ntitle: \nfolder: Shopping\nfolder_id: {SHOP}\n")
    assert "kind: checklist\ndone: yes\npinned: no\n" in text
    assert "updated: 2026-12-12T01:00+01:00" in text and "by: agent\n" in text
    assert text.endswith("---\ntej\n2 liter\n")


def test_mirror_writes_what_changed_and_removes_the_rest(tmp_path: Path) -> None:
    folders, notes = _rows()
    assert write_mirror(tmp_path, folders, notes) == 3
    assert write_mirror(tmp_path, folders, notes) == 0  # nothing new
    (tmp_path / NOTES_SUBDIR / "stray.md").write_text("old")
    assert write_mirror(tmp_path, folders, notes[:1]) == 3  # index, N2 and the stray gone
    assert sorted(p.name for p in (tmp_path / NOTES_SUBDIR).iterdir()) == [f"{N1}.md"]
    assert (tmp_path / FOLDERS_FILE).read_text().count(" - notes/") == 1


def test_system_says_when_the_machine_booted() -> None:
    out = system_out(Parts(checked_at=NOW, booted_at=1_765_490_400))
    assert out["host"] == {"booted_at": "2025-12-11T22:00:00+00:00"}
    assert system_out(Parts(checked_at=NOW))["host"] == {"booted_at": None}
    assert protocol.check_event("system.updated", out) is None


# --- the service ------------------------------------------------------------------------------


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def hub() -> EventHub:
    return EventHub(validate=True)


@pytest.fixture
def svc(
    db: async_sessionmaker[AsyncSession], hub: EventHub, tmp_path: Path, clock: Clock
) -> NotesService:
    mirror = tmp_path / "mirror"
    mirror.mkdir()
    return NotesService(
        db, hub, mirror_dir=mirror, events_path=tmp_path / "notes.jsonl", poll_s=0, clock=clock
    )


def updates(hub: EventHub) -> list[dict[str, Any]]:
    return [e.data for e in hub.since(0, hub.epoch) or [] if e.type == "notes.updated"]


@pg
async def test_a_first_download_has_the_default_folder(svc: NotesService) -> None:
    out = await svc.changes(0)
    assert [f["id"] for f in out["folders"]] == [str(DEFAULT_FOLDER_ID)]
    assert out["folders"][0]["is_default"] and out["folders"][0]["name"] == "Notes"
    assert out["notes"] == [] and not out["more"] and not out["reset"]
    again = await svc.changes(out["seq"])
    assert again["folders"] == [] and again["seq"] == out["seq"]


@pg
async def test_upload_and_download(svc: NotesService, hub: EventHub) -> None:
    res = await svc.upload(
        [folder()], [note(N1, "- [ ] tej", folder_id=SHOP), note(N2, "Lola", title="Hajó")],
        by="pixel",
    )  # fmt: skip
    assert [f["id"] for f in res["folders"]] == [str(SHOP)]
    assert [(n["id"], n["rev"], n["body_rev"], n["by"]) for n in res["notes"]] == [
        (str(N1), 1, 1, "pixel"),
        (str(N2), 1, 1, "pixel"),
    ]
    assert res["conflicts"] == [] and res["seq"] == res["notes"][-1]["seq"]
    assert updates(hub) == [{"seq": res["seq"], "by": "pixel", "updated_at": NOW.isoformat()}]

    first = await svc.changes(0)
    assert {f["id"] for f in first["folders"]} == {str(DEFAULT_FOLDER_ID), str(SHOP)}
    assert [n["title"] for n in first["notes"]] == ["", "Hajó"]
    assert first["seq"] == res["seq"]
    # another client's cursor sees only what came after it
    cursor = first["seq"]
    await svc.upload([], [note(N3, "új")], by="desk")
    later = await svc.changes(cursor)
    assert [n["id"] for n in later["notes"]] == [str(N3)] and later["folders"] == []


@pg
async def test_pages_follow_the_sequence_across_both_tables(svc: NotesService) -> None:
    cursor = (await svc.changes(0))["seq"]
    await svc.upload([folder()], [note(N1), note(N2)], by="pixel")
    await svc.upload([folder(LOLA, "Lola", "notes")], [note(N3)], by="pixel")
    # a first download is one answer, whatever the limit
    assert not (await svc.changes(0, limit=2))["more"]
    seen: list[str] = []
    rounds = 0
    while True:
        page = await svc.changes(cursor, limit=2)
        seen += [f["id"] for f in page["folders"]] + [n["id"] for n in page["notes"]]
        cursor, rounds = page["seq"], rounds + 1
        if not page["more"]:
            break
    assert rounds == 3
    assert sorted(seen) == sorted(map(str, [SHOP, N1, N2, LOLA, N3]))


@pg
async def test_fields_follow_the_last_write(svc: NotesService, clock: Clock) -> None:
    await svc.upload([folder()], [note(N1)], by="pixel")
    later = NOW + timedelta(minutes=5)
    res = await svc.upload([], [note(N1, pinned=True, folder_id=SHOP, updated_at=later)], by="desk")
    n = res["notes"][0]
    assert (n["pinned"], n["folder_id"], n["rev"], n["by"]) == (True, str(SHOP), 2, "desk")
    # an older write changes nothing
    res = await svc.upload([], [note(N1, pinned=False, updated_at=NOW)], by="pixel")
    assert res["notes"][0]["pinned"] is True and res["notes"][0]["rev"] == 2 and res["seq"] == 0
    # a clock far ahead is cut to now: a later write can still win
    clock.now = NOW + timedelta(minutes=10)
    ahead = NOW + timedelta(days=30)
    await svc.upload([], [note(N1, title="ahead", updated_at=ahead)], by="pixel")
    clock.now = NOW + timedelta(minutes=20)
    res = await svc.upload([], [note(N1, title="now", updated_at=clock.now)], by="desk")
    assert res["notes"][0]["title"] == "now"


@pg
async def test_a_body_from_an_old_version_leaves_a_conflict_copy(svc: NotesService) -> None:
    await svc.upload([], [note(N1, "tej")], by="pixel")
    res = await svc.upload([], [note(N1, "tej\nvaj", base_body_rev=1)], by="pixel")
    assert (res["notes"][0]["body"], res["notes"][0]["body_rev"]) == ("tej\nvaj", 2)
    # the desktop edited from body_rev 1 too
    res = await svc.upload([], [note(N1, "tej\nkenyér", title="Bolt", base_body_rev=1)], by="desk")
    kept, copy = res["notes"]
    assert (kept["id"], kept["body"], kept["body_rev"]) == (str(N1), "tej\nvaj", 2)
    assert kept["title"] == "Bolt"  # the title is a field: it follows the last write
    assert res["conflicts"] == [copy["id"]]
    assert copy["body"] == "tej\nkenyér" and copy["title"] == "Bolt (conflict · desk 02:00)"
    assert copy["folder_id"] == str(DEFAULT_FOLDER_ID) and uuid.UUID(copy["id"]).version == 7
    # the same body again is no conflict, whatever its base
    res = await svc.upload([], [note(N1, "tej\nvaj", base_body_rev=1)], by="desk")
    assert res["conflicts"] == []


@pg
async def test_unknown_or_deleted_folders_mean_the_default_one(svc: NotesService) -> None:
    res = await svc.upload([], [note(N1, folder_id=LOLA)], by="pixel")
    assert res["notes"][0]["folder_id"] == str(DEFAULT_FOLDER_ID)


@pg
async def test_a_deleted_folder_gives_its_notes_to_the_default_one(svc: NotesService) -> None:
    await svc.upload([folder()], [note(N1, folder_id=SHOP), note(N2, folder_id=SHOP)], by="pixel")
    cursor = (await svc.changes(0))["seq"]
    later = NOW + timedelta(minutes=1)
    res = await svc.upload([folder(deleted=True, updated_at=later)], [], by="pixel")
    assert res["folders"][0]["deleted"] is True
    down = await svc.changes(cursor)
    assert [f["id"] for f in down["folders"]] == [str(SHOP)]
    assert {n["folder_id"] for n in down["notes"]} == {str(DEFAULT_FOLDER_ID)}
    assert len(down["notes"]) == 2
    # the default folder is renamed, never deleted; a deleted one stays deleted
    res = await svc.upload(
        [
            FolderIn(DEFAULT_FOLDER_ID, "Inbox", "notes", 0, later, deleted=True),
            folder(name="Back", updated_at=later + timedelta(minutes=1)),
        ],
        [],
        by="pixel",
    )
    default, shop = res["folders"]
    assert (default["name"], default["deleted"], default["is_default"]) == ("Inbox", False, True)
    assert (shop["name"], shop["deleted"]) == ("Shopping", True)
    assert [f["id"] for f in (await svc.folders())["data"]] == [str(DEFAULT_FOLDER_ID)]


@pg
async def test_folders_count_notes_and_what_is_open(svc: NotesService) -> None:
    await svc.upload(
        [folder(), folder(LOLA, "Lola", "notes", position=2)],
        [
            note(N1, "tej", folder_id=SHOP),
            note(N2, "kenyér", folder_id=SHOP, done=True),
            note(N3, "- [ ] vitorla\n- [x] olaj\n- [ ] kötél", folder_id=LOLA),
            note(uuid7(), "kuka", folder_id=LOLA, trashed_at=NOW),
        ],
        by="pixel",
    )
    data = (await svc.folders())["data"]
    assert [(f["name"], f["notes"], f["open"]) for f in data] == [
        ("Notes", 0, 0),
        ("Shopping", 2, 1),
        ("Lola", 1, 2),
    ]


@pg
async def test_invalid_uploads_are_refused(svc: NotesService) -> None:
    with pytest.raises(NotesError) as big:
        await svc.upload([], [note(N1, "x" * (BODY_MAX_BYTES + 1))], by="pixel")
    assert (big.value.code, big.value.status) == ("note_too_large", 413)
    with pytest.raises(NotesError, match="kind"):
        await svc.upload([folder(kind="todo")], [], by="pixel")
    with pytest.raises(NotesError, match="name"):
        await svc.upload([folder(name=" \t")], [], by="pixel")


@pg
async def test_create_is_idempotent(svc: NotesService, hub: EventHub) -> None:
    out, made = await svc.create(NoteNew(N1, "hívd fel a vitorlást", folder_id=SHOP), by="pixel")
    assert made and out["folder_id"] == str(DEFAULT_FOLDER_ID)  # no such folder: the default
    again, made = await svc.create(NoteNew(N1, "something else"), by="pixel")
    assert not made and again == out
    assert len(updates(hub)) == 1


@pg
async def test_trash_purge_and_an_old_cursor(svc: NotesService, clock: Clock) -> None:
    await svc.upload([folder()], [note(N1), note(N2)], by="pixel")
    cursor = (await svc.changes(0))["seq"]
    res = await svc.upload(
        [], [note(N1, trashed_at=NOW, updated_at=NOW + timedelta(seconds=1))], by="pixel"
    )
    assert res["notes"][0]["trashed_at"] == NOW.isoformat()
    assert await svc.cleanup() == 0  # not 30 days yet
    clock.now = NOW + timedelta(days=31)
    assert await svc.cleanup() == 1
    purged = (await svc.changes(cursor))["notes"]
    assert [(n["id"], n["purged"], n["title"], n["body"]) for n in purged] == [
        (str(N1), True, "", "")
    ]
    # a purged note is gone: an upload changes nothing
    res = await svc.upload([], [note(N1, "back?", updated_at=clock.now)], by="desk")
    assert res["notes"][0]["purged"] is True and res["seq"] == 0
    # a deleted folder and the tombstone go after keep_days; an old cursor starts over
    await svc.upload([folder(deleted=True, updated_at=clock.now)], [], by="pixel")
    clock.now = NOW + timedelta(days=200)
    assert await svc.cleanup() == 2
    old = await svc.changes(cursor)
    assert old["reset"] is True
    assert {f["id"] for f in old["folders"]} == {str(DEFAULT_FOLDER_ID)}
    assert [n["id"] for n in old["notes"]] == [str(N2)]
    assert (await svc.changes(old["seq"]))["reset"] is False


@pg
async def test_purge_and_trash_from_a_client(svc: NotesService) -> None:
    await svc.upload([], [note(N1, "titok")], by="pixel")
    res = await svc.upload([], [note(N1, "titok", purged=True, trashed_at=NOW)], by="pixel")
    n = res["notes"][0]
    assert (n["purged"], n["body"], n["rev"]) == (True, "", 2)
    # made and purged before the server saw it: a tombstone only
    res = await svc.upload([], [note(N2, "x", purged=True)], by="pixel")
    assert res["notes"][0]["purged"] is True and res["notes"][0]["body"] == ""


# --- the agent --------------------------------------------------------------------------------


@pg
async def test_the_agents_events_from_its_file(
    svc: NotesService, db: async_sessionmaker[AsyncSession], hub: EventHub
) -> None:
    await svc.upload([folder()], [note(N1, "- [ ] tej\n- [ ] kenyér", folder_id=SHOP)], by="pixel")
    path = svc.events_path
    lines = [
        line("create", N2, title="Lola", body="- [ ] vitorla", folder_id=None),
        line("append", N1, items=["vaj"]),
        line("check", N1, item="Kenyer"),
        line("move", N2, folder_id=str(SHOP)),
        line("check", N2, checked=True),  # a task's own check
        b"garbage",
        line("check", N1, item="nincs ilyen"),
    ]
    path.write_bytes(b"\n".join(lines) + b"\n" + line("append", N1, text="half")[:10])
    assert await svc.poll() == 5
    rows = {r["id"]: r for r in (await svc.changes(0))["notes"]}
    shop = rows[str(N1)]
    assert shop["body"] == "- [ ] tej\n- [x] kenyér\n- [ ] vaj"
    assert (shop["by"], shop["body_rev"]) == (AGENT, 3)
    lola = rows[str(N2)]
    assert (lola["folder_id"], lola["done"], lola["by"]) == (str(SHOP), True, AGENT)
    assert updates(hub)[-1]["by"] == AGENT
    async with db() as s:
        results = dict((await s.execute(select(NoteAgentEvent.op, NoteAgentEvent.result))).all())
    assert "no such item" in results.values()
    # nothing new, then the half line completed: it is read once whole
    assert await svc.poll() == 0
    with path.open("ab") as f:
        f.write(line("append", N1, text="half")[10:] + b"\n")
    assert await svc.poll() == 1
    body = {r["id"]: r for r in (await svc.changes(0))["notes"]}[str(N1)]["body"]
    assert body.endswith("\nhalf")
    # the file replaced with the same lines (a rotation): nothing is applied twice
    path.unlink()
    path.write_bytes(b"\n".join(lines) + b"\n")
    assert await svc.poll() == 0
    assert {r["id"]: r for r in (await svc.changes(0))["notes"]}[str(N1)]["body"] == body


@pg
async def test_the_agent_cannot_touch_what_is_gone(svc: NotesService) -> None:
    await svc.upload([], [note(N1, "a", trashed_at=NOW)], by="pixel")
    applied = await svc.apply_events(
        [
            AgentEvent("a" * 32, "append", N1, text="b"),
            AgentEvent("b" * 32, "move", N1, folder_id=SHOP),
            AgentEvent("c" * 32, "append", N3, text="b"),
            AgentEvent("d" * 32, "create", N2, body="x" * (BODY_MAX_BYTES + 1)),
        ]
    )
    assert applied == 0
    assert await svc.apply_events([AgentEvent("e" * 32, "create", N3, body="új")]) == 1
    # the same event again changes nothing
    assert await svc.apply_events([AgentEvent("e" * 32, "create", N3, body="új")]) == 0


# --- the mirror -------------------------------------------------------------------------------


@pg
async def test_the_mirror_has_the_live_notes(svc: NotesService) -> None:
    await svc.upload(
        [folder()], [note(N1, "tej", folder_id=SHOP), note(N2, "x", trashed_at=NOW)], by="pixel"
    )
    assert await svc.mirror() == 2
    files = sorted(p.name for p in (svc.mirror_dir / NOTES_SUBDIR).iterdir())
    assert files == [f"{N1}.md"]
    assert "## Shopping (checklist)" in (svc.mirror_dir / FOLDERS_FILE).read_text()
    assert await svc.mirror() == 0


@pg
async def test_no_mirror_without_its_directory(
    db: async_sessionmaker[AsyncSession], hub: EventHub, tmp_path: Path
) -> None:
    svc = NotesService(db, hub, mirror_dir=tmp_path / "none", events_path=tmp_path / "e", poll_s=0)
    assert await svc.mirror() == 0
    assert await svc.poll() == 0  # no events file either


# --- the routes -------------------------------------------------------------------------------


@pg
def test_routes(client: TestClient, token: str) -> None:
    assert client.get("/api/v1/notes/folders").status_code == 401
    r = client.post(
        "/api/v1/notes", headers=auth(token), json={"id": str(N1), "body": "hívd fel Bencét"}
    )
    assert r.status_code == 201 and r.json()["by"] == "pixel"
    r = client.post("/api/v1/notes", headers=auth(token), json={"id": str(N1), "body": "x"})
    assert r.status_code == 200 and r.json()["body"] == "hívd fel Bencét"
    folders = client.get("/api/v1/notes/folders", headers=auth(token)).json()
    assert [(f["name"], f["notes"]) for f in folders["data"]] == [("Notes", 1)]
    up = {
        "folders": [
            {"id": str(SHOP), "name": "Shopping", "kind": "checklist",
             "updated_at": NOW.isoformat()}
        ],
        "notes": [
            {"id": str(N2), "folder_id": str(SHOP), "body": "tej",
             "created_at": NOW.isoformat(), "updated_at": NOW.isoformat()}
        ],
    }  # fmt: skip
    r = client.post("/api/v1/notes/changes", headers=auth(token), json=up)
    assert r.status_code == 200 and r.json()["notes"][0]["folder_id"] == str(SHOP)
    r = client.get("/api/v1/notes/changes?since=0", headers=auth(token)).json()
    assert {n["id"] for n in r["notes"]} == {str(N1), str(N2)}
    big = {**up["notes"][0], "body": "é" * (BODY_MAX_BYTES // 2 + 1)}
    r = client.post("/api/v1/notes/changes", headers=auth(token), json={"notes": [big]})
    assert r.status_code == 413 and r.json()["detail"]["code"] == "note_too_large"
    bad = {**up["folders"][0], "kind": "todo"}
    assert (
        client.post(
            "/api/v1/notes/changes", headers=auth(token), json={"folders": [bad]}
        ).status_code
        == 422
    )
    naive = {**up["notes"][0], "updated_at": "2026-12-12T01:00:00"}
    assert (
        client.post(
            "/api/v1/notes/changes", headers=auth(token), json={"notes": [naive]}
        ).status_code
        == 422
    )
