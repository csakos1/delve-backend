"""Projects (PR1, API 36): the pure parts (what text a file gives, paths), the service on a
database (projects, memory and its states, files and their text, deleting), a chat's
project in the run manager and the routes through the real app."""

from __future__ import annotations

import io
import stat
import time
import uuid
import zipfile
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve.db.models import Conversation, NoteFolder, Project, Run
from delve.events import EventHub
from delve.projects import FileNew, MemoryNew, ProjectError, ProjectService, extract_text
from delve.projects import files as files_mod
from delve.projects import service as service_mod
from delve.projects.files import kind_of, read_docx, read_text_file
from delve.projects.service import valid_path
from delve.runs.manager import ActiveModel

from .harness import Harness
from .test_api import auth

pg = pytest.mark.pg

NOW = datetime(2026, 12, 20, 20, 0, tzinfo=UTC)
P1 = uuid.UUID("018f0000-0000-7000-8000-00000000c001")
W = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"


def docx(*paragraphs: str) -> bytes:
    body = "".join(f"<w:p><w:r><w:t>{p}</w:t></w:r></w:p>" for p in paragraphs)
    xml = f'<?xml version="1.0"?><w:document xmlns:w="{W}"><w:body>{body}</w:body></w:document>'
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("word/document.xml", xml)
    return buf.getvalue()


# --- the pure parts ---------------------------------------------------------------------------


def test_how_a_files_text_is_read() -> None:
    assert kind_of("terv.pdf", "application/octet-stream") == "pdf"
    assert kind_of("x", "application/pdf") == "pdf"
    assert kind_of("Jegyzet.DOCX", "application/octet-stream") == "docx"
    assert kind_of("main.dart", "application/octet-stream") == "text"
    assert kind_of("data", "application/json") == "text"
    assert kind_of("Makefile", "application/octet-stream") == "text"
    assert kind_of("photo.jpg", "image/jpeg") == "none"
    assert kind_of("table.xlsx", "application/octet-stream") == "none"  # decision 2753


def test_text_files_docx_and_binaries(tmp_path: Path) -> None:
    t = tmp_path / "a.md"
    t.write_bytes("# Lola\nárboc ✓\n".encode())
    assert read_text_file(t) == "# Lola\nárboc ✓\n"
    b = tmp_path / "b.txt"
    b.write_bytes(b"MZ\x00\x01binary")
    assert read_text_file(b) is None
    d = tmp_path / "c.docx"
    d.write_bytes(docx("Első bekezdés", "Második"))
    assert read_docx(d) == "Első bekezdés\nMásodik"
    bad = tmp_path / "d.docx"
    with zipfile.ZipFile(bad, "w") as z:
        z.writestr("other.xml", "<x/>")
    with pytest.raises(ValueError, match=r"word/document\.xml"):
        read_docx(bad)


async def test_extraction_states(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pdf = tmp_path / "a.pdf"
    pdf.write_bytes(b"%PDF-1.4 fake")
    monkeypatch.setattr(files_mod.shutil, "which", lambda _name: None)
    assert await extract_text(pdf, "a.pdf", "application/pdf") == ("unsupported", None)

    tool = tmp_path / "bin" / "pdftotext"
    tool.parent.mkdir()
    tool.write_text("#!/bin/sh\nprintf 'Oldal egy\\fOldal ketto\\n'\n")
    tool.chmod(tool.stat().st_mode | stat.S_IXUSR)
    monkeypatch.setattr(files_mod.shutil, "which", lambda _name: str(tool))
    assert await extract_text(pdf, "a.pdf", "application/pdf") == ("ok", "Oldal egy\nOldal ketto")

    tool.write_text("#!/bin/sh\nexit 3\n")
    assert await extract_text(pdf, "a.pdf", "application/pdf") == ("failed", None)
    broken = tmp_path / "x.docx"
    broken.write_bytes(b"not a zip")
    assert await extract_text(broken, "x.docx", "application/octet-stream") == ("failed", None)
    img = tmp_path / "p.png"
    img.write_bytes(b"\x89PNG")
    assert await extract_text(img, "p.png", "image/png") == ("unsupported", None)


def test_machine_paths() -> None:
    assert valid_path(" ~/delve-app ") == "~/delve-app"
    assert valid_path("/mnt/nas/Lola") == "/mnt/nas/Lola"
    for bad in ("delve-app", "./x", "~csakos/x", ""):
        with pytest.raises(ProjectError) as e:
            valid_path(bad)
        assert e.value.code == "invalid_path"


# --- the service ------------------------------------------------------------------------------


@pytest.fixture
def hub() -> EventHub:
    return EventHub(validate=True)


@pytest.fixture
def root(tmp_path: Path) -> Path:
    d = tmp_path / "projects"
    d.mkdir()
    return d


@pytest.fixture
async def svc(
    db: async_sessionmaker[AsyncSession], hub: EventHub, root: Path
) -> AsyncIterator[ProjectService]:
    service = ProjectService(db, hub, root=root, clock=lambda: NOW)
    try:
        yield service
    finally:
        await service.close()


def events(hub: EventHub, kind: str) -> list[dict[str, Any]]:
    return [e.data for e in hub.since(0, hub.epoch) or [] if e.type == kind]


def updates(hub: EventHub) -> list[tuple[str | None, str]]:
    return [(e["project_id"], e["what"]) for e in events(hub, "projects.updated")]


async def _project(svc: ProjectService, **fields: Any) -> str:
    out, _ = await svc.create({"name": "Delve", **fields}, by="pixel")
    return str(out["id"])


@pg
async def test_create_list_update_archive(svc: ProjectService, hub: EventHub) -> None:
    out, made = await svc.create(
        {"name": "  Delve  app ", "description": "Flutter\nkliens", "machine_path": "~/delve-app",
         "icon": "", "instructions": "Mindig magyarul.\r\n\r\n\r\n\r\nRövid."},
        by="pixel", project_id=P1,
    )  # fmt: skip
    assert made and out["id"] == str(P1)
    assert (out["name"], out["description"], out["icon"]) == ("Delve app", "Flutter kliens", None)
    assert out["instructions"] == "Mindig magyarul.\n\nRövid."
    assert (out["machine_path"], out["default_kind"], out["archived"]) == (
        "~/delve-app",
        "agent",
        False,
    )
    again, made = await svc.create({"name": "más"}, by="pixel", project_id=P1)
    assert not made and again["name"] == "Delve app"
    second = await _project(svc, name="Lola")
    assert [p["name"] for p in (await svc.projects())["data"]] == ["Delve app", "Lola"]

    out = await svc.update(
        P1, {"local_only": True, "default_kind": "general", "icon": "⛵"}, by="pixel"
    )
    assert (out["local_only"], out["default_kind"], out["icon"]) == (True, "general", "⛵")
    out = await svc.update(P1, {"icon": None, "archived": True}, by="pixel")
    assert out["icon"] is None and out["archived"] and out["archived_at"] == NOW.isoformat()
    assert [p["name"] for p in (await svc.projects())["data"]] == ["Lola"]
    assert [p["name"] for p in (await svc.projects(archived=True))["data"]] == ["Delve app"]
    for change, code in (
        ({"name": "  "}, "invalid_name"),
        ({"default_kind": "cli"}, "invalid_kind"),
        ({"machine_path": "relative/x"}, "invalid_path"),
        ({"notes_folder_id": uuid.uuid4()}, "invalid_notes_folder"),
        ({"bogus": 1}, "invalid_field"),
    ):
        with pytest.raises(ProjectError) as e:
            await svc.update(uuid.UUID(second), change, by="pixel")
        assert e.value.code == code
    with pytest.raises(ProjectError) as e:
        await svc.get(uuid.uuid4())
    assert (e.value.code, e.value.status) == ("project_not_found", 404)
    assert updates(hub)[0] == (str(P1), "project")


@pg
async def test_a_notes_folder_can_be_bound(
    svc: ProjectService, db: async_sessionmaker[AsyncSession]
) -> None:
    folder = uuid.uuid4()
    async with db() as s:
        s.add(NoteFolder(id=folder, name="Delve", kind="notes", position=1, is_default=False,
                         rev=1, seq=1, updated_at=NOW, updated_by="pixel"))  # fmt: skip
        await s.commit()
    pid = uuid.UUID(await _project(svc))
    out = await svc.update(pid, {"notes_folder_id": folder}, by="pixel")
    assert out["notes_folder_id"] == str(folder)
    out = await svc.update(pid, {"notes_folder_id": None}, by="pixel")
    assert out["notes_folder_id"] is None


@pg
async def test_memory_numbers_states_and_proposals(svc: ProjectService) -> None:
    pid = uuid.UUID(await _project(svc))
    fact = await svc.add_memory(pid, MemoryNew("fact", "Az app Flutterben készül."), by="pixel")
    assert (fact["no"], fact["state"], fact["source"], fact["by"]) == (
        1,
        "accepted",
        "user",
        "pixel",
    )
    assert fact["decided_at"] == NOW.isoformat()
    open_ = await svc.add_memory(pid, MemoryNew("open", "N1188 ellenőrzése"), by="pixel")
    idea = await svc.add_memory(
        pid, MemoryNew("decision", "A blokk a memóriával zárul.", state="proposed", source="agent"),
        by="agent",
    )  # fmt: skip
    assert (idea["no"], idea["state"], idea["decided_at"]) == (3, "proposed", None)
    out = await svc.update_memory(pid, uuid.UUID(idea["id"]), {"state": "accepted"}, by="pixel")
    assert out["state"] == "accepted" and out["decided_at"] == NOW.isoformat()

    closer = await svc.add_memory(
        pid,
        MemoryNew("open", "kész: a fixture lefutott", state="proposed", source="agent",
                  closes_id=uuid.UUID(open_["id"])),
        by="agent",
    )  # fmt: skip
    assert closer["closes_no"] == 2
    await svc.update_memory(pid, uuid.UUID(closer["id"]), {"state": "accepted"}, by="pixel")
    rows = {m["no"]: m for m in await svc.memory(pid)}
    assert (rows[2]["state"], rows[2]["closed_note"]) == ("closed", "kész: a fixture lefutott")
    detail = (await svc.get(pid))["project"]
    assert (detail["memory"], detail["proposals"]) == (2, 0)  # #1 and #3; the closer is not one

    out = await svc.update_memory(pid, uuid.UUID(open_["id"]), {"state": "accepted"}, by="pixel")
    assert out["state"] == "accepted" and out["closed_note"] is None  # reopened
    out = await svc.update_memory(
        pid, uuid.UUID(fact["id"]), {"state": "closed", "closed_note": "már nem igaz"}, by="pixel"
    )
    assert (out["state"], out["closed_note"], out["closed_at"]) == (
        "closed",
        "már nem igaz",
        NOW.isoformat(),
    )
    with pytest.raises(ProjectError) as e:
        await svc.update_memory(pid, uuid.UUID(fact["id"]), {"state": "proposed"}, by="pixel")
    assert (e.value.code, e.value.status) == ("invalid_transition", 409)
    with pytest.raises(ProjectError) as e:  # a closed entry cannot be closed by a proposal
        await svc.add_memory(
            pid,
            MemoryNew("fact", "x", state="proposed", closes_id=uuid.UUID(fact["id"])),
            by="agent",
        )
    assert e.value.code == "memory_not_open"
    with pytest.raises(ProjectError) as e:
        await svc.add_memory(
            pid, MemoryNew("fact", "x", closes_id=uuid.UUID(fact["id"])), by="pixel"
        )
    assert e.value.code == "invalid_state"
    for new, code in (
        (MemoryNew("idea", "x"), "invalid_kind"),
        (MemoryNew("fact", " \n "), "invalid_text"),
        (MemoryNew("fact", "x", state="closed"), "invalid_state"),
    ):
        with pytest.raises(ProjectError) as e:
            await svc.add_memory(pid, new, by="pixel")
        assert e.value.code == code
    edited = await svc.update_memory(
        pid, uuid.UUID(idea["id"]), {"text": "  A blokk  memóriával zárul. ", "cloud": True,
                                     "kind": "preference"}, by="pixel",
    )  # fmt: skip
    assert (edited["text"], edited["cloud"], edited["kind"]) == (
        "A blokk  memóriával zárul.",
        True,
        "preference",
    )
    assert [m["no"] for m in await svc.memory(pid, ("closed",))] == [1]


@pg
async def test_handoff_proposals_may_be_accepted_at_once(svc: ProjectService) -> None:
    pid = uuid.UUID(await _project(svc))
    out = await svc.add_memory(
        pid, MemoryNew("fact", "a", state="proposed", source="handoff"), by="pixel"
    )
    assert out["state"] == "proposed"
    await svc.update(pid, {"auto_accept_handoffs": True}, by="pixel")
    out = await svc.add_memory(
        pid, MemoryNew("fact", "b", state="proposed", source="handoff"), by="pixel"
    )
    assert out["state"] == "accepted"
    out = await svc.add_memory(
        pid, MemoryNew("fact", "c", state="proposed", source="agent"), by="agent"
    )
    assert out["state"] == "proposed"  # the agent's own stay proposals


@pg
async def test_deleting_an_entry_and_the_proposals_that_close_it(svc: ProjectService) -> None:
    pid = uuid.UUID(await _project(svc))
    target = await svc.add_memory(pid, MemoryNew("todo", "APK"), by="pixel")
    closer = await svc.add_memory(
        pid,
        MemoryNew("todo", "kész", state="proposed", closes_id=uuid.UUID(target["id"])),
        by="agent",
    )
    await svc.delete_memory(pid, uuid.UUID(target["id"]), by="pixel")
    rows = await svc.memory(pid)
    assert [(m["id"], m["state"], m["closes_id"]) for m in rows] == [
        (closer["id"], "rejected", None)
    ]
    with pytest.raises(ProjectError) as e:
        await svc.delete_memory(pid, uuid.UUID(target["id"]), by="pixel")
    assert e.value.code == "memory_not_found"


@pg
async def test_files_their_text_and_limits(
    svc: ProjectService, root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pid = uuid.UUID(await _project(svc))
    md = await svc.add_file(
        pid, FileNew("../README.md", "text/markdown", "# Lola\nárboc\n".encode(), always=True),
        by="pixel",
    )  # fmt: skip
    assert (md["name"], md["text_state"], md["available"], md["size_bytes"]) == (
        "README.md",
        "pending",
        True,
        14,
    )
    fid = uuid.UUID(md["id"])
    assert (
        root / str(pid) / "files" / str(fid) / "README.md"
    ).read_bytes() == "# Lola\nárboc\n".encode()
    await svc.wait_background()
    row, text = await svc.text_of(pid, fid)
    assert (row.text_state, row.text_chars, row.always, text) == ("ok", 13, True, "# Lola\nárboc\n")
    assert (root / str(pid) / "text" / f"{fid}.txt").read_text() == "# Lola\nárboc\n"

    img = await svc.add_file(pid, FileNew("p.png", "image/png", b"\x89PNG data"), by="pixel")
    assert img["text_state"] == "unsupported"
    with pytest.raises(ProjectError) as e:
        await svc.text_of(pid, uuid.UUID(img["id"]))
    assert (e.value.code, e.value.status) == ("no_text", 409)
    with pytest.raises(ProjectError) as e:
        await svc.update_file(pid, uuid.UUID(img["id"]), {"always": True}, by="pixel")
    assert e.value.code == "no_text"

    big = await svc.add_file(pid, FileNew("big.txt", "text/plain", b"x" * 9000), by="pixel")
    await svc.wait_background()
    with pytest.raises(ProjectError) as e:
        await svc.update_file(pid, uuid.UUID(big["id"]), {"always": True}, by="pixel")
    assert e.value.code == "too_large_for_always"
    late = await svc.add_file(
        pid, FileNew("late.txt", "text/plain", b"y" * 9000, always=True), by="pixel"
    )
    await svc.wait_background()
    assert [f["always"] for f in await svc.files_of(pid) if f["id"] == late["id"]] == [False]

    change = {"name": "Olvass el.md", "summary": " a projekt  leírása ", "cloud": True}
    out = await svc.update_file(pid, fid, change, by="pixel")
    assert (out["name"], out["summary"], out["cloud"]) == (
        "Olvass el.md",
        "a projekt leírása",
        True,
    )

    with pytest.raises(ProjectError) as e:
        await svc.add_file(pid, FileNew("e.txt", None, b""), by="pixel")
    assert (e.value.code, e.value.status) == ("empty", 422)
    monkeypatch.setattr(service_mod, "PROJECT_MAX_BYTES", 20_000)
    with pytest.raises(ProjectError) as e:
        await svc.add_file(pid, FileNew("more.txt", None, b"z" * 3000), by="pixel")
    assert (e.value.code, e.value.status) == ("project_full", 413)

    await svc.delete_file(pid, fid, by="pixel")
    assert not (root / str(pid) / "files" / str(fid)).exists()
    assert not (root / str(pid) / "text" / f"{fid}.txt").exists()
    with pytest.raises(ProjectError) as e:
        await svc.locate(pid, fid)
    assert e.value.code == "file_not_found"


@pg
async def test_a_link_gets_its_copies_from_the_app(svc: ProjectService, root: Path) -> None:
    pid = uuid.UUID(await _project(svc))
    link = await svc.add_link(pid, "~/delve-app/README.md", by="pixel")
    assert (link["source"], link["name"], link["link_path"], link["available"]) == (
        "link", "README.md", "~/delve-app/README.md", False,
    )  # fmt: skip
    fid = uuid.UUID(link["id"])
    with pytest.raises(ProjectError) as e:
        await svc.locate(pid, fid)
    assert e.value.code == "file_no_copy"
    out = await svc.put_content(pid, fid, b"# Delve\n", "text/markdown", by="pixel")
    assert (out["available"], out["snapshot_at"], out["size_bytes"]) == (True, NOW.isoformat(), 8)
    await svc.wait_background()
    _row, path = await svc.locate(pid, fid)
    assert path == root / str(pid) / "files" / str(fid) / "README.md"
    assert (await svc.text_of(pid, fid))[1] == "# Delve\n"
    out = await svc.put_content(pid, fid, b"# Delve 2\n", None, by="pixel")
    await svc.wait_background()
    assert (await svc.text_of(pid, fid))[1] == "# Delve 2\n"
    with pytest.raises(ProjectError) as e:
        await svc.add_link(pid, "README.md", by="pixel")
    assert e.value.code == "invalid_path"


@pg
async def test_no_files_without_the_directory(
    db: async_sessionmaker[AsyncSession], hub: EventHub, tmp_path: Path
) -> None:
    svc = ProjectService(db, hub, root=tmp_path / "missing", clock=lambda: NOW)
    pid = uuid.UUID(await _project(svc))
    with pytest.raises(ProjectError) as e:
        await svc.add_file(pid, FileNew("a.txt", None, b"a"), by="pixel")
    assert (e.value.code, e.value.status) == ("projects_no_store", 503)
    assert (await svc.get(pid))["files"] == []  # memory and the rest work without it
    locked = tmp_path / "locked"
    locked.mkdir()
    svc = ProjectService(db, hub, root=locked, clock=lambda: NOW)

    def refuse(*_a: Any) -> None:
        raise PermissionError("read-only")

    svc.store.write = refuse  # type: ignore[method-assign]
    with pytest.raises(ProjectError) as e:
        await svc.add_file(pid, FileNew("a.txt", None, b"a"), by="pixel")
    assert (e.value.code, e.value.status) == ("projects_not_writable", 503)


@pg
async def test_deleting_leaves_the_chats_without_a_project(
    svc: ProjectService, hub: EventHub, root: Path, db: async_sessionmaker[AsyncSession]
) -> None:
    pid = uuid.UUID(await _project(svc))
    await svc.add_memory(pid, MemoryNew("fact", "x"), by="pixel")
    await svc.add_file(pid, FileNew("a.txt", None, b"a"), by="pixel")
    await svc.wait_background()
    async with db() as s:
        s.add(Conversation(id="c_1", project_id=pid, project_block="## Project: Delve",
                           project_seen={"m": {}}))  # fmt: skip
        s.add(Conversation(id="c_2"))
        await s.commit()
    detail = await svc.get(pid)
    assert [c["id"] for c in detail["chats"]] == ["c_1"] and detail["chats"][0][
        "project_id"
    ] == str(pid)
    assert detail["project"]["chats"] == 1
    assert await svc.delete(pid, by="pixel") == 1
    async with db() as s:
        conv = await s.get(Conversation, "c_1")
        assert conv is not None
        assert (conv.project_id, conv.project_block, conv.project_seen) == (None, None, None)
        assert (await s.execute(select(Project))).first() is None
    assert not (root / str(pid)).exists()
    assert [e["id"] for e in events(hub, "conversation.updated")] == ["c_1"]
    assert updates(hub)[-1] == (str(pid), "deleted")


# --- a chat's project (the run manager) -------------------------------------------------------


@pg
async def test_a_chat_is_put_into_a_project_and_moved(h: Harness, svc: ProjectService) -> None:
    async def model() -> ActiveModel:
        return ActiveModel("Qwen4 · Q6", True, "toggle", "qwen4-35b-a3b-q6-256k")

    h.mgr.active_model = model
    await h.mgr.start()
    pid = uuid.UUID(await _project(svc))
    h.fake.enqueue("protocol/a")
    conv, _ = await h.send("szia", project_id=pid)
    await h.settle()
    async with h.db() as s:
        row = await s.get(Conversation, conv)
        assert row is not None and row.project_id == pid
        runs = (await s.execute(select(Run).where(Run.conversation_id == conv))).scalars().all()
    assert [r.preset for r in runs] == ["qwen4-35b-a3b-q6-256k"]

    with pytest.raises(ProjectError) as e:
        await h.send("x", project_id=uuid.uuid4())
    assert e.value.code == "project_not_found"
    other = uuid.UUID(await _project(svc, name="Lola"))
    async with h.db() as s:
        row = await s.get(Conversation, conv)
        assert row is not None
        row.project_block, row.project_seen = "## Project: Delve", {"m": {}}
        await s.commit()
    out = await h.mgr.set_conversation(conv, project_id=other)
    assert out["project_id"] == str(other)
    async with h.db() as s:
        row = await s.get(Conversation, conv)
        assert row is not None and (row.project_block, row.project_seen) == (None, None)
    await svc.update(other, {"archived": True}, by="pixel")
    out = await h.mgr.set_conversation(conv, project_id=None)
    assert out["project_id"] is None
    with pytest.raises(ProjectError) as e:
        await h.mgr.set_conversation(conv, project_id=other)
    assert (e.value.code, e.value.status) == ("project_archived", 409)
    out = await h.mgr.set_conversation(conv, thinking=True)  # the project stays as it is
    assert out["project_id"] is None and out["thinking"] is True


# --- the routes -------------------------------------------------------------------------------


@pytest.fixture
def pdir(env: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    d = tmp_path / "projects"
    d.mkdir()
    env.setenv("DELVE_PROJECTS_DIR", str(d))
    return d


def test_routes(pdir: Path, client: TestClient, token: str) -> None:
    h = auth(token)
    assert client.get("/api/v1/projects").status_code == 401
    new = {"id": str(P1), "name": "Delve", "icon": None, "default_kind": None}
    r = client.post("/api/v1/projects", headers=h, json=new)
    assert r.status_code == 201 and r.json()["icon"] is None and r.json()["default_kind"] == "agent"
    assert (
        client.post("/api/v1/projects", headers=h, json={"id": str(P1), "name": "x"}).status_code
        == 200
    )
    assert client.post("/api/v1/projects", headers=h, json={"name": ""}).status_code == 422
    base = f"/api/v1/projects/{P1}"
    r = client.patch(base, headers=h, json={"machine_path": "~/delve-app", "local_only": True})
    assert r.json()["machine_path"] == "~/delve-app" and r.json()["local_only"]
    r = client.patch(base, headers=h, json={"machine_path": "x"})
    assert r.status_code == 400 and r.json()["detail"]["code"] == "invalid_path"
    r = client.patch(base, headers=h, json={"machine_path": None, "name": None})
    assert r.json()["machine_path"] is None and r.json()["name"] == "Delve"

    m = client.post(
        f"{base}/memory", headers=h, json={"kind": "decision", "text": "A sorrend: A"}
    ).json()
    assert (m["no"], m["state"], m["by"]) == (1, "accepted", "pixel")
    p = client.post(f"{base}/memory", headers=h,
                    json={"kind": "open", "text": "N1188", "state": "proposed"}).json()  # fmt: skip
    assert (p["state"], p["source"]) == ("proposed", "handoff")
    r = client.patch(f"{base}/memory/{p['id']}", headers=h, json={"state": "rejected"})
    assert r.json()["state"] == "rejected"
    r = client.patch(f"{base}/memory/{m['id']}", headers=h, json={"state": "proposed"})
    assert r.status_code == 409
    assert [
        x["no"] for x in client.get(f"{base}/memory?state=accepted", headers=h).json()["data"]
    ] == [1]
    assert client.delete(f"{base}/memory/{p['id']}", headers=h).status_code == 204

    plain = {**h, "Content-Type": "text/plain"}
    r = client.post(f"{base}/files?filename=jegyzet.txt&cloud=true", headers=plain,
                    content="árboc".encode())  # fmt: skip
    assert r.status_code == 201
    f = r.json()
    assert (f["name"], f["cloud"], f["mime"]) == ("jegyzet.txt", True, "text/plain")
    r = client.get(f"{base}/files/{f['id']}", headers=h)
    assert r.content == "árboc".encode() and "attachment" in r.headers["content-disposition"]
    for _ in range(100):  # the text is read in the background
        r = client.get(f"{base}/files/{f['id']}/text?offset=1&limit=2", headers=h)
        if r.status_code == 200:
            break
        time.sleep(0.02)
    assert r.json() == {"text": "rb", "offset": 1, "chars": 5, "more": True}
    link = client.post(
        f"{base}/files/link", headers=h, json={"path": "~/delve-app/pubspec.yaml"}
    ).json()
    assert (
        client.get(f"{base}/files/{link['id']}", headers=h).json()["detail"]["code"]
        == "file_no_copy"
    )
    r = client.put(f"{base}/files/{link['id']}/content", headers={**h, "Content-Type": "text/yaml"},
                   content=b"name: delve\n")  # fmt: skip
    assert r.json()["available"] and r.json()["snapshot_at"] is not None
    r = client.patch(f"{base}/files/{f['id']}", headers=h, json={"summary": None, "always": True})
    assert r.json()["always"] and r.json()["summary"] is None
    detail = client.get(base, headers=h).json()
    assert [x["name"] for x in detail["files"]] == ["jegyzet.txt", "pubspec.yaml"]
    assert detail["project"]["files"] == 2 and detail["project"]["memory"] == 1
    assert client.delete(f"{base}/files/{f['id']}", headers=h).status_code == 204
    assert client.get(f"/api/v1/projects/{uuid.uuid4()}", headers=h).status_code == 404

    r = client.patch("/api/v1/conversations/c_none", headers=h, json={"project_id": str(P1)})
    assert r.status_code == 404
    r = client.delete(base, headers=h).json()
    assert r == {"deleted": True, "chats": 0}
    assert client.get("/api/v1/projects", headers=h).json()["data"] == []
