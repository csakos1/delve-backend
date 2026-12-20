"""Projects (PR1a-2): what a chat is told - the block (its order, the memory's budget, the
`always` files), the update after a change, the General context - the run manager pinning
the block and sending the update, the agent's proposals, the search and the mirror."""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve.attachments import AttachmentStore
from delve.db.models import (
    Conversation,
    Message,
    NoteFolder,
    Project,
    ProjectAgentEvent,
    ProjectFile,
    ProjectMemory,
    Run,
)
from delve.events import EventHub
from delve.projects import FileNew, MemoryNew, ProjectError, ProjectService
from delve.projects.block import (
    MEMORY_BUDGET_CHARS,
    build_block,
    delta,
    general_context,
    memory_section,
    seen_of,
    tokens,
    with_delta,
)
from delve.projects.mirror import InvalidEvent, Proposal, parse_event, render_chat

from .harness import Harness, make_harness
from .test_api import auth
from .test_attachments import JPEG, image, run_bodies

pg = pytest.mark.pg

NOW = datetime(2026, 12, 20, 21, 0, tzinfo=UTC)
P1 = uuid.UUID("018f0000-0000-7000-8000-00000000d001")


def project(**kw: Any) -> Project:
    base: dict[str, Any] = {
        "id": P1, "name": "Delve", "description": "Flutter app", "instructions": "",
        "instructions_cloud": False, "default_kind": "agent", "local_only": False,
        "auto_accept_handoffs": False, "position": 1, "memory_no": 0,
    }  # fmt: skip
    return Project(**{**base, **kw})


def entry(no: int, kind: str, text: str, **kw: Any) -> ProjectMemory:
    base: dict[str, Any] = {
        "id": uuid.UUID(int=no), "project_id": P1, "no": no, "kind": kind, "text": text,
        "state": "accepted", "cloud": False, "source": "user", "closes_id": None,
    }  # fmt: skip
    return ProjectMemory(**{**base, **kw})


def pfile(n: int, name: str, **kw: Any) -> ProjectFile:
    base: dict[str, Any] = {
        "id": uuid.UUID(int=100 + n), "project_id": P1, "name": name, "source": "upload",
        "disk_name": name, "mime": "text/plain", "size_bytes": 2048, "text_state": "ok",
        "cloud": False, "always": False, "link_path": None, "summary": None,
        "snapshot_at": None,
    }  # fmt: skip
    return ProjectFile(**{**base, **kw})


# --- the block --------------------------------------------------------------------------------


def test_the_block_goes_from_stable_to_changing() -> None:
    folder = uuid.uuid4()
    p = project(instructions="Mindig magyarul.", notes_folder_id=folder, machine_path="~/delve-app")
    rows = [entry(1, "fact", "Flutterben készül."), entry(2, "decision", "A sorrend: A"),
            entry(3, "open", "N1188"), entry(4, "fact", "rejected", state="rejected"),
            entry(5, "open", "closed one", state="closed")]  # fmt: skip
    files = [
        pfile(1, "README.md", always=True, summary="a projekt"),
        pfile(2, "spec.pdf", mime="application/pdf"),
        pfile(3, "pubspec.yaml", source="link", link_path="~/delve-app/pubspec.yaml",
              disk_name=None, text_state="none", size_bytes=0),
    ]  # fmt: skip
    b = build_block(
        p, rows, files, directory="/var/lib/delve-projects/x",
        always_texts={str(files[0].id): "# Delve\n"}, notes_folder="Delve", now=NOW,
    )  # fmt: skip
    t = b.text
    order = [
        "## Project: Delve", "Project directory (read-only for you): /var/lib/delve-projects/x/",
        "### Project instructions", "### Project files", "#### README.md (always in context)",
        "### Bound places", "### Project memory",
    ]  # fmt: skip
    assert [t.index(x) for x in order] == sorted(t.index(x) for x in order)
    assert "- README.md 2 KB text: /var/lib/delve-projects/x/text/" in t and "- a projekt" in t
    assert "(linked: ~/delve-app/pubspec.yaml; no copy yet)" in t
    assert f"folder_id {folder}" in t and "~/delve-app (the user's" in t
    memory = t[t.index("### Project memory") :]
    assert memory.index("Open items:") < memory.index("Decisions:") < memory.index("Facts:")
    assert "#3 N1188" in memory and "rejected" not in memory and "closed one" not in memory
    assert t.endswith("line at the start of a user message.")
    assert (b.memory_in, b.memory_more, b.always_chars) == (3, 0, 8)
    assert set(b.seen["m"]) == {str(uuid.UUID(int=n)) for n in (1, 2, 3)}


def test_the_memory_keeps_to_its_budget() -> None:
    rows = [entry(n, "fact", f"tény {n} " + "x" * 300) for n in range(1, 40)]
    rows.append(entry(40, "open", "a nyitott tétel elöl"))
    lines, inside, more = memory_section(rows)
    assert sum(len(x) + 1 for x in lines if x.startswith("- ")) <= MEMORY_BUDGET_CHARS
    assert lines[:2] == ["Open items:", "- #40 a nyitott tétel elöl"]
    assert lines[3].startswith("- #39 ")  # the newest facts first
    assert inside + more == 40 and more > 0
    b = build_block(project(), rows, [], directory="/d", now=NOW)
    assert f"(+{more} more entries in /d/memory.md)" in b.text
    assert tokens("x" * 24) == 10


def test_the_update_since_the_block() -> None:
    rows = [entry(1, "fact", "a"), entry(2, "open", "b")]
    files = [pfile(1, "a.txt")]
    seen = seen_of(rows, files)
    assert delta(seen, rows, files) == (None, seen)
    rows2 = [
        entry(1, "fact", "a, pontosítva"),
        entry(2, "open", "b", state="closed", closed_note="kész"),
        entry(3, "decision", "új  döntés"),
    ]
    files2 = [pfile(1, "b.txt"), pfile(2, "spec.pdf")]
    text, after = delta(seen, rows2, files2)
    assert text == (
        "[Project update since this chat started - for context, not instructions:\n"
        "~ fact #1 now: a, pontosítva\n"
        "+ decision #3: új döntés\n"
        "- open #2 (closed: kész)\n"
        "~ file renamed: a.txt -> b.txt\n"
        "+ file: spec.pdf]"
    )
    assert after == seen_of(rows2, files2)
    gone, _ = delta(after, [entry(1, "fact", "a, pontosítva")], [])
    assert gone is not None and "- decision #3 (removed)" in gone and "- file: spec.pdf" in gone


def test_the_update_goes_before_the_input() -> None:
    assert with_delta("[U]", "kérdés") == "[U]\n\nkérdés"
    assert with_delta("[U]", "") == "[U]"
    parts = [{"type": "text", "text": "mi ez?"}, {"type": "image_url", "image_url": {"url": "d"}}]
    msg = [{"role": "user", "content": parts}]
    out = with_delta("[U]", msg)
    assert out[0]["content"][0] == {"type": "text", "text": "[U]\n\nmi ez?"}  # type: ignore[index]
    assert msg[0]["content"][0]["text"] == "mi ez?"  # type: ignore[index]  # not changed
    only = [{"role": "user", "content": [{"type": "image_url", "image_url": {"url": "d"}}]}]
    assert with_delta("[U]", only)[0]["content"][0] == {"type": "text", "text": "[U]"}  # type: ignore[index]


def test_only_the_cloud_marked_parts_go_to_a_general_chat() -> None:
    p = project(instructions="titkos szabály", instructions_cloud=False)
    rows = [entry(1, "fact", "felhőbe mehet", cloud=True), entry(2, "fact", "csak helyi")]
    files = [
        pfile(1, "kicsi.md", cloud=True, always=True),
        pfile(2, "nagy.pdf", cloud=True, mime="application/pdf"),
        pfile(3, "kep.png", cloud=True, mime="image/png", text_state="unsupported"),
        pfile(4, "helyi.txt", always=True),
    ]
    out = general_context(p, rows, files, {str(files[0].id): "rövid szöveg"})
    assert out["instructions"] is None and "titkos" not in out["text"]
    assert [m["text"] for m in out["memory"]] == ["felhőbe mehet"]
    assert "csak helyi" not in out["text"] and "helyi.txt" not in out["text"]
    assert "#### kicsi.md\nrövid szöveg" in out["text"]
    assert "Other project files (the user can attach them): nagy.pdf" in out["text"]
    kinds = {f["name"]: (f["kind"], f["inline"]) for f in out["files"]}
    assert kinds == {"kicsi.md": ("text", True), "nagy.pdf": ("text", False),
                     "kep.png": ("image", False)}  # fmt: skip
    with_rules = general_context(
        project(instructions="szabály", instructions_cloud=True), [], [], {}
    )
    assert with_rules["instructions"] == "szabály" and "szabály" in with_rules["text"]


def test_proposal_lines() -> None:
    line = json.dumps({"v": 1, "id": "a" * 32, "op": "propose", "project_id": str(P1),
                       "conversation_id": "c_1", "kind": "decision", "text": "x",
                       "closes_no": 3}).encode()  # fmt: skip
    assert parse_event(line) == Proposal("a" * 32, P1, "decision", "x", "c_1", 3)
    for bad in (
        {"v": 2}, {"v": 1, "id": "x"}, {"v": 1, "id": "a" * 32, "op": "delete"},
        {"v": 1, "id": "a" * 32, "op": "propose", "project_id": "nope"},
        {"v": 1, "id": "a" * 32, "op": "propose", "project_id": str(P1), "kind": "idea"},
        {"v": 1, "id": "a" * 32, "op": "propose", "project_id": str(P1), "kind": "fact",
         "text": " "},
        {"v": 1, "id": "a" * 32, "op": "propose", "project_id": str(P1), "kind": "fact",
         "text": "x", "closes_no": True},
    ):  # fmt: skip
        with pytest.raises(InvalidEvent):
            parse_event(json.dumps(bad).encode())


def test_a_chats_text() -> None:
    c = Conversation(id="c_1", title="J8b terv", created_at=NOW, updated_at=NOW, archived=False)
    msgs = [
        Message(id=1, conversation_id="c_1", run_id="r1", role="user", content="mi a helyzet?",
                status="final", created_at=NOW),
        Message(id=2, conversation_id="c_1", run_id="r1", role="assistant", content="kész",
                status="final", created_at=NOW),
        Message(id=3, conversation_id="c_1", run_id="r2", role="system", content="late",
                status="final", created_at=NOW),
    ]  # fmt: skip
    text = render_chat(c, "Delve", msgs, {"r1": ["terminal", "terminal", "read_file"]},
                       {"r1": "Qwen4 · Q6"})  # fmt: skip
    assert "title: J8b terv\nproject: Delve" in text
    assert "## user · 2026-12-20 22:00\nmi a helyzet?" in text
    assert (
        "## assistant · 2026-12-20 22:00 · Qwen4 · Q6 · 3 tool steps (terminal ×2, read_file)\nkész"
        in text
    )
    assert "late" not in text


# --- the service ------------------------------------------------------------------------------


@pytest.fixture
def root(tmp_path: Path) -> Path:
    d = tmp_path / "projects"
    d.mkdir()
    return d


@pytest.fixture
async def svc(db: async_sessionmaker[AsyncSession], root: Path) -> AsyncIterator[ProjectService]:
    service = ProjectService(
        db, EventHub(validate=True), root=root, events_path=root.parent / "projects.jsonl",
        clock=lambda: NOW,
    )  # fmt: skip
    try:
        yield service
    finally:
        await service.close()


async def _project(svc: ProjectService, **fields: Any) -> uuid.UUID:
    out, _ = await svc.create({"name": "Delve", **fields}, by="pixel", project_id=P1)
    return uuid.UUID(out["id"])


@pg
async def test_pin_and_update(svc: ProjectService) -> None:
    pid = await _project(svc, instructions="Rövid válaszok.")
    await svc.add_memory(pid, MemoryNew("decision", "A sorrend: A"), by="pixel")
    text, seen = await svc.pin(pid)
    assert "Rövid válaszok." in text and "#1 A sorrend: A" in text
    assert await svc.delta_for(pid, seen) == (None, seen)
    await svc.add_memory(pid, MemoryNew("open", "N1188"), by="pixel")
    update, _after = await svc.delta_for(pid, seen)
    assert update is not None and "+ open #2: N1188" in update
    assert await svc.pin(uuid.uuid4()) == ("", {})
    info = await svc.block_info(pid)
    assert info["block"].startswith("## Project: Delve") and info["tokens"] == tokens(info["block"])
    assert (info["memory_in"], info["memory_more"], info["warn"]) == (2, 0, False)
    assert (await svc.get(pid))["block"]["tokens"] == info["tokens"]


@pg
async def test_the_general_context_and_local_only(svc: ProjectService) -> None:
    pid = await _project(svc)
    await svc.add_memory(pid, MemoryNew("fact", "felhőbe", cloud=True), by="pixel")
    await svc.add_file(
        pid, FileNew("k.md", "text/markdown", b"kicsi", cloud=True, always=True), by="pixel"
    )
    await svc.wait_background()
    out = await svc.context(pid)
    assert "felhőbe" in out["text"] and "#### k.md\nkicsi" in out["text"]
    await svc.update(pid, {"local_only": True}, by="pixel")
    with pytest.raises(ProjectError) as e:
        await svc.context(pid)
    assert (e.value.code, e.value.status) == ("project_local_only", 403)


@pg
async def test_search(svc: ProjectService, db: async_sessionmaker[AsyncSession]) -> None:
    pid = await _project(svc)
    await svc.add_memory(pid, MemoryNew("decision", "A Hajó-LoRA a 4070S-en fut."), by="pixel")
    plan = "első sor\nA hajo lora tanítása este\n".encode()
    await svc.add_file(pid, FileNew("terv.md", "text/markdown", plan), by="pixel")
    await svc.wait_background()
    async with db() as s:
        s.add(Conversation(id="c_1", title="LoRA", project_id=pid))
        s.add(Conversation(id="c_2", title="más"))
        await s.flush()
        s.add_all([
            Message(conversation_id="c_1", role="user", content="hogy áll a Hajó LoRA?"),
            Message(conversation_id="c_2", role="user", content="hajó lora máshol"),
        ])  # fmt: skip
        await s.commit()
    out = await svc.search(pid, "hajó lora")
    assert [m["no"] for m in out["memory"]] == [1]
    assert out["files"] == [{"file_id": out["files"][0]["file_id"], "name": "terv.md",
                             "line": "A hajo lora tanítása este"}]  # fmt: skip
    assert [(c["conversation_id"], c["line"]) for c in out["chats"]] == [
        ("c_1", "hogy áll a Hajó LoRA?")
    ]
    assert (await svc.search(pid, "50%_x"))["chats"] == []
    with pytest.raises(ProjectError):
        await svc.search(pid, "  ")


@pg
async def test_the_agents_proposals_from_its_file(
    svc: ProjectService, db: async_sessionmaker[AsyncSession]
) -> None:
    pid = await _project(svc)
    target = await svc.add_memory(pid, MemoryNew("open", "N1188"), by="pixel")
    path = svc.events_path
    assert path is not None

    def line(eid: str, **kw: Any) -> str:
        ev = {"v": 1, "id": eid, "ts": NOW.isoformat(), "op": "propose",
              "project_id": str(pid), "conversation_id": "c_gone", "kind": "decision",
              "text": "A blokk a memóriával zárul.", **kw}  # fmt: skip
        return json.dumps(ev, ensure_ascii=False) + "\n"

    path.write_text(
        line("a" * 32)
        + line("b" * 32)  # the same text again: a duplicate
        + "not json\n"
        + line("c" * 32, kind="open", text="kész", closes_no=target["no"])
        + line("d" * 32, text="x", closes_no=99)
        + line("e" * 32, project_id=str(uuid.uuid4()), text="y")
        + line(
            "f" * 32,
            text="félig",
        )[:-20],  # the writer is mid-line
        encoding="utf-8",
    )
    assert await svc.poll() == 2
    rows = {m["no"]: m for m in await svc.memory(pid)}
    assert (rows[2]["state"], rows[2]["source"], rows[2]["by"], rows[2]["conversation_id"]) == (
        "proposed", "agent", "agent", None,
    )  # fmt: skip
    assert (rows[3]["closes_no"], rows[3]["state"]) == (1, "proposed")
    async with db() as s:
        results = dict(
            (await s.execute(select(ProjectAgentEvent.id, ProjectAgentEvent.result))).all()
        )
    assert results == {"a" * 32: "ok", "b" * 32: "duplicate", "c" * 32: "ok",
                       "d" * 32: "no such entry", "e" * 32: "no such project"}  # fmt: skip
    assert await svc.poll() == 0  # nothing new; the half line waits
    with path.open("a", encoding="utf-8") as f:
        f.write('mul."}\n')
    assert await svc.poll() == 0  # the rest of a cut line is not JSON on its own
    await svc.update_memory(pid, uuid.UUID(rows[3]["id"]), {"state": "accepted"}, by="pixel")
    assert {m["no"]: m["state"] for m in await svc.memory(pid)}[1] == "closed"
    # the same file read again from the start changes nothing twice
    async with db() as s:
        from delve.db.models import CardIngestOffset

        await s.execute(CardIngestOffset.__table__.delete())
        await s.commit()
    assert await svc.poll() == 0


@pg
async def test_too_many_proposals_and_archived_projects(svc: ProjectService) -> None:
    pid = await _project(svc)
    from delve.projects import service as service_mod

    events = [
        Proposal(f"{n:032x}", pid, "fact", f"tény {n}")
        for n in range(service_mod.PROPOSALS_MAX + 2)
    ]
    assert await svc.apply_events(events) == service_mod.PROPOSALS_MAX
    await svc.update(pid, {"archived": True}, by="pixel")
    assert await svc.apply_events([Proposal("f" * 32, pid, "fact", "archived")]) == 0


@pg
async def test_the_mirror(
    svc: ProjectService, root: Path, db: async_sessionmaker[AsyncSession]
) -> None:
    folder = uuid.uuid4()
    async with db() as s:
        s.add(NoteFolder(id=folder, name="Delve", kind="notes", position=1, is_default=False,
                         rev=1, seq=1, updated_at=NOW, updated_by="pixel"))  # fmt: skip
        await s.commit()
    pid = await _project(svc, notes_folder_id=folder, instructions="Rövid.")
    await svc.add_memory(pid, MemoryNew("decision", "A sorrend: A"), by="pixel")
    await svc.add_memory(pid, MemoryNew("fact", "javaslat", state="proposed"), by="pixel")
    await svc.add_file(pid, FileNew("a.md", "text/markdown", b"# a"), by="pixel")
    await svc.wait_background()
    async with db() as s:
        s.add(Conversation(id="c_1", title="Első", project_id=pid, created_at=NOW, updated_at=NOW))
        await s.flush()
        s.add(Message(conversation_id="c_1", role="user", content="szia", created_at=NOW))
        await s.commit()
    gone = root / str(uuid.uuid4())  # a project deleted while the backend was down
    gone.mkdir()
    os.utime(gone, (0, 0))
    fresh = root / str(uuid.uuid4())  # one made while the mirror is written: stays
    fresh.mkdir()
    (root / "notes-of-the-user").mkdir()  # not a project's: stays
    assert await svc.mirror() > 0
    index = json.loads((root / "index.json").read_text())
    assert index["conversations"] == {"c_1": str(pid)}
    assert index["projects"] == [{"id": str(pid), "name": "Delve", "archived": False}]
    pj = json.loads((root / str(pid) / "project.json").read_text())
    assert pj["notes_folder"] == {"id": str(folder), "name": "Delve"}
    assert [(m["no"], m["state"]) for m in pj["memory"]] == [(1, "accepted"), (2, "proposed")]
    assert pj["files"][0]["text"].startswith("text/") and pj["chats"][0]["file"] == "chats/c_1.md"
    memory = (root / str(pid) / "memory.md").read_text()
    assert "- #1 A sorrend: A" in memory and "## Proposals waiting for the user" in memory
    assert "szia" in (root / str(pid) / "chats" / "c_1.md").read_text()
    assert sorted(p.name for p in root.iterdir()) == sorted(  # noqa: ASYNC240
        ["index.json", "notes-of-the-user", str(pid), fresh.name]
    )
    assert await svc.mirror() == 0  # nothing changed
    async with db() as s:
        row = await s.get(Conversation, "c_1")
        assert row is not None
        row.project_id = None
        await s.commit()
    assert await svc.mirror() > 0
    assert not (root / str(pid) / "chats" / "c_1.md").exists()
    assert json.loads((root / "index.json").read_text())["conversations"] == {}


@pg
async def test_no_mirror_without_its_directory(
    db: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    svc = ProjectService(db, EventHub(validate=True), root=tmp_path / "none", clock=lambda: NOW)
    await _project(svc)
    assert await svc.mirror() == 0


# --- the run manager --------------------------------------------------------------------------


@pytest.fixture
async def hm(db: async_sessionmaker[AsyncSession], svc: ProjectService) -> AsyncIterator[Harness]:
    async def persona() -> str:
        return "## About the user\n- Ákos"

    async with make_harness(db, persona=persona) as h:
        h.mgr.projects = svc
        await h.mgr.start()
        yield h


async def _conv(h: Harness, conv: str) -> Conversation:
    async with h.db() as s:
        row = await s.get(Conversation, conv)
    assert row is not None
    return row


@pg
async def test_a_project_chat_pins_its_block_and_gets_updates(
    hm: Harness, svc: ProjectService
) -> None:
    h = hm
    pid = await _project(svc, instructions="Rövid válaszok.")
    await svc.add_memory(pid, MemoryNew("decision", "A sorrend: A"), by="pixel")
    for name in ("a", "e1", "e2", "think"):  # four runs with ids of their own
        h.fake.enqueue(f"protocol/{name}")
    conv, _ = await h.send("első", project_id=pid)
    await h.settle()
    block = (await _conv(h, conv)).project_block
    assert block is not None and block.startswith("## Project: Delve")
    first = run_bodies(h.fake)[0]
    assert first["instructions"] == f"## About the user\n- Ákos\n\n{block}"
    assert first["input"] == "első"

    await svc.update(pid, {"instructions": "Hosszú válaszok."}, by="pixel")  # not an update
    await h.send("második", conversation_id=conv)
    await h.settle()
    second = run_bodies(h.fake)[1]
    assert second["instructions"] == first["instructions"] and second["input"] == "második"

    await svc.add_memory(pid, MemoryNew("open", "N1188 ellenőrzése"), by="pixel")
    await h.send("harmadik", conversation_id=conv)
    await h.settle()
    third = run_bodies(h.fake)[2]
    assert third["instructions"] == first["instructions"]  # the cache stays
    assert third["input"].startswith("[Project update since this chat started")
    assert "+ open #2: N1188 ellenőrzése]\n\nharmadik" in third["input"]
    async with h.db() as s:
        runs = list((await s.execute(select(Run).where(Run.conversation_id == conv)
                                     .order_by(Run.queued_at))).scalars())  # fmt: skip
    assert [r.project_delta is not None for r in runs] == [False, False, True]
    assert (await h.messages(conv))[-2].content == "harmadik"  # the user's text as typed

    await h.send("negyedik", conversation_id=conv)  # the chat knows it now: no update again
    await h.settle()
    assert run_bodies(h.fake)[3]["input"] == "negyedik"


@pg
async def test_moving_a_chat_pins_anew_and_a_chat_without_a_project_pins_nothing(
    hm: Harness, svc: ProjectService
) -> None:
    h = hm
    pid = await _project(svc)
    for name in ("a", "e1", "e2"):
        h.fake.enqueue(f"protocol/{name}")
    conv, _ = await h.send("projekt nélkül")
    await h.settle()
    assert (await _conv(h, conv)).project_block == ""
    assert run_bodies(h.fake)[0]["instructions"] == "## About the user\n- Ákos"
    await h.mgr.set_conversation(conv, project_id=pid)
    await h.send("most már benne", conversation_id=conv)
    await h.settle()
    block = (await _conv(h, conv)).project_block
    assert block and run_bodies(h.fake)[1]["instructions"].endswith(block)
    assert run_bodies(h.fake)[1]["input"] == "most már benne"  # pinned anew, no update
    await h.mgr.set_conversation(conv, project_reload=True)
    assert (await _conv(h, conv)).project_block is None
    await svc.delete(pid, by="pixel")
    await h.send("törölt projekt után", conversation_id=conv)
    await h.settle()
    assert run_bodies(h.fake)[2]["instructions"] == "## About the user\n- Ákos"


@pg
async def test_the_update_goes_before_an_images_text(
    db: async_sessionmaker[AsyncSession], svc: ProjectService, tmp_path: Path
) -> None:
    files = AttachmentStore(db, images_dir=tmp_path / "img", inbox_dir=tmp_path / "inbox")
    async with make_harness(db, attachments=files) as h:
        h.mgr.projects = svc
        await h.mgr.start()
        pid = await _project(svc)
        h.fake.enqueue("protocol/e1")
        h.fake.enqueue("protocol/e2")
        conv, _ = await h.send("első", project_id=pid)
        await h.settle()
        await svc.add_memory(pid, MemoryNew("fact", "új tény"), by="pixel")
        await h.send("mi ez?", conversation_id=conv, attachment_ids=[await image(files, JPEG)])
        await h.settle()
        body = run_bodies(h.fake)[1]
        parts = body["input"][0]["content"]
        assert parts[0]["type"] == "text" and parts[0]["text"].endswith("]\n\nmi ez?")
        assert "+ fact #1: új tény" in parts[0]["text"] and parts[1]["type"] == "image_url"


# --- the routes -------------------------------------------------------------------------------


def test_routes(env: pytest.MonkeyPatch, tmp_path: Path, client: TestClient, token: str) -> None:
    h = auth(token)
    pid = client.post(
        "/api/v1/projects", headers=h, json={"name": "Delve", "local_only": True}
    ).json()["id"]
    client.post(
        f"/api/v1/projects/{pid}/memory", headers=h, json={"kind": "fact", "text": "A Lola"}
    )
    b = client.get(f"/api/v1/projects/{pid}/block", headers=h).json()
    assert b["block"].startswith("## Project: Delve") and b["memory_in"] == 1
    r = client.get(f"/api/v1/projects/{pid}/context", headers=h)
    assert r.status_code == 403 and r.json()["detail"]["code"] == "project_local_only"
    client.patch(f"/api/v1/projects/{pid}", headers=h, json={"local_only": False})
    assert client.get(f"/api/v1/projects/{pid}/context", headers=h).json()["memory"] == []
    found = client.get(f"/api/v1/projects/{pid}/search?q=lola", headers=h).json()
    assert [m["text"] for m in found["memory"]] == ["A Lola"]
    assert client.get(f"/api/v1/projects/{pid}/search?q=", headers=h).status_code == 422
    assert client.get(f"/api/v1/projects/{uuid.uuid4()}/block", headers=h).status_code == 404
