"""Handoffs (AT1): the text side (masking, parts, the check, the numbers used) and the
service - a request, the steps between runs, the long chat in parts, the fix round, where a
finished one is stored, the project's numbers, failures, cancelling - and the API; then
how they go on (AT1b-2): a consolidated handoff that loses no open item, the replaced
one's file stepping back, and a new chat started from a handoff."""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve.db.models import (
    Conversation,
    Handoff,
    Message,
    Note,
    NoteFolder,
    Project,
    ProjectFile,
    ProjectMemory,
    Run,
    SystemState,
    ToolStep,
)
from delve.events import EventHub
from delve.handoffs import FOLDER_ID, HandoffError, HandoffService
from delve.handoffs import text as tx
from delve.llama import LlamaClient, LlamaUnavailable
from delve.notes import NotesService
from delve.projects import ProjectService

from .fake_hermes import FakeHermes, StreamingASGITransport
from .fake_llama import FakeLlama
from .harness import Harness, make_harness
from .test_api import auth, chat, hello
from .test_attachments import run_bodies

pg = pytest.mark.pg

NOW = datetime(2026, 12, 20, 22, 0, tzinfo=UTC)
P1 = uuid.UUID("018f0000-0000-7000-8000-00000000e001")
# made-up secrets, built here so that a secret scanner does not take the source for a leak
FAKE = "pXq3Lm8v" + "Rt2WsYz7" + "Kd4Nf6Hj"
FAKE_PROSE = "7Qd9vLm2" + "Xs8RkT4w"

GOOD = """## 1. Cél
A `thermo-logger.service` javítása.
## 2. Állapot
- commit `a91d3b7`, `interval_s = 30`.
## 3. Döntések
5. döntés (felhasználó): 4 °C a határ.
6. döntés (felhasználó): a push vár.
## 4. Elvetett / nem működött
—
## 5. Nyitott kérdések és kockázatok
N7. `offset_c = -0.8` – javaslat (asszisztens), nincs válasz.
## 6. Következő lépések
```bash
cd ~/src/pi-thermo && git push
```
## 7. Hivatkozások
- `28-3c01d607e3aa`
## 8. A felhasználó kérései erre a feladatra
—
## 9. Indító üzenet
A riasztás kész, a push vár; első lépés a Grafana-token.
"""


# --- the text side -------------------------------------------------------------------------


def test_mask_keeps_the_key_and_hides_the_value() -> None:
    text = (
        "INFLUX_TOKEN_ADMIN=" + FAKE + "\napi_key: 'zzzzzzzz'\n"
        "https://admin:Kert2026@pi.local/x\nAuthorization: Bearer abcdefghijklmnopqrstu\n"
        "jelszó: Kert2026x\nmax_tokens=250000\nauthor: csakos1\n"
        "a régi tokenje ez volt: " + FAKE_PROSE
    )
    out = tx.mask(text)
    assert "INFLUX_TOKEN_ADMIN=[titok kihagyva]" in out
    assert "api_key: [titok kihagyva]" in out
    assert "https://admin:[titok kihagyva]@pi.local/x" in out
    assert "Bearer [titok kihagyva]" in out
    assert "jelszó: [titok kihagyva]" in out
    assert "max_tokens=250000" in out and "author: csakos1" in out
    assert "a régi tokenje ez volt: [titok kihagyva]" in out  # prose: a random-looking run
    for secret in (FAKE[:8], FAKE_PROSE, "zzzzzzzz", "Kert2026@", "abcdefghijklmnop",
                   "Kert2026x"):  # fmt: skip
        assert secret not in out


def test_random_runs_go_but_hashes_and_names_stay() -> None:
    keep = (
        "a91d3b7c0e5f4a2b9d8e7f6a5b4c3d2e1f0a9b8c 018f0000-0000-7000-8000-00000000e001 "
        "Utf8StringBuilderImpl ModuleNotFoundError Qwen3.8-27B-Q6_K query_id=4f2a9c1e8b7d "
        "w1thermsensor-2.3.0 c_d6af655e7b6c4e13bf81cab8724662a5"
    )
    assert tx.mask(keep) == keep
    text = "régi token: " + FAKE_PROSE + ", és " + FAKE
    out, hidden = tx.redact(text)
    assert hidden == 2 and FAKE_PROSE not in out and FAKE not in out
    assert tx.redact("semmi titok")[1] == 0


def test_a_project_update_goes_before_its_answer() -> None:
    msgs = [
        {"role": "user", "content": "Változott valami?", "created_at": "2026-12-20T21:30"},
        {"role": "assistant", "content": "Igen: ZÖLDFENYŐ.", "run_id": "run_3",
         "created_at": "2026-12-20T21:31"},
    ]  # fmt: skip
    blocks = tx.build_transcript(msgs, {"run_3": "[Project update since …]\n+ #4 ZÖLDFENYŐ"})
    assert blocks[1].startswith("### [project update · 2026-12-20 21:31]\n[Project update")
    assert blocks[2].startswith("### [assistant") and len(blocks) == 3
    assert len(tx.build_transcript(msgs)) == 2


def test_the_check_skips_patterns_and_softens_made_up_paths() -> None:
    source = (
        "cd /opt/pi-thermo && sed -i s/x/y/ requirements.txt; `/opt/pi-thermo/config.toml`; "
        "Successfully installed w1thermsensor-2.3.0; offset_c = -0.8; a .env-ből; "
        "def smooth_4(cfg): ...; 192.168.1.17"
    )
    text = GOOD.replace(
        "- `28-3c01d607e3aa`",
        "- `smooth_N`, `192.168.1.x`, `<prefix>_<szám>`, `step_###`, `value * X / 100`\n"
        "- `w1thermsensor==2.3.0`, `-0.8 °C`\n"
        "- `/opt/pi-thermo/requirements.txt`, `~/src/pi-thermo/.env`\n"
        "- `~/src/pi-thermo/config.toml`",
    )
    check = tx.post_check(text, source + " a91d3b7 thermo-logger.service interval_s = 30 "
                          "offset_c = -0.8 cd ~/src/pi-thermo && git push", "")  # fmt: skip
    found = {i["value"]: (i["kind"], i["closest"]) for i in check["issues"]}
    assert found == {
        "/opt/pi-thermo/requirements.txt": ("path_unverified", None),
        "~/src/pi-thermo/.env": ("path_unverified", None),
        "~/src/pi-thermo/config.toml": ("identifier", "/opt/pi-thermo/config.toml"),
    }, found
    assert tx.fix_wanted(check)
    soft = {"issues": [i for i in check["issues"] if i["kind"] == "path_unverified"]}
    assert not tx.fix_wanted(soft)
    assert "requirements.txt" not in tx.problems_text(check)


def test_prompt_v2_1() -> None:
    sp = tx.fold(tx.system_prompt("detailed", "Hungarian"))
    assert tx.PROMPT_VERSION == "v2.3" and "10. Lezárt" not in sp
    assert "in the user's voice to the new assistant" in sp and "Never address the user" in sp
    assert "also when its result still waits for an approval" in sp
    assert "nothing inferred" in sp and "not even old, revoked or invalid ones" in sp
    assert "Every path, file, service, commit hash" in sp
    mp = tx.fold(tx.map_prompt(1, 3, "Hungarian"))
    assert "Never copy secrets" in mp and "project update" in mp


def _chat(n_short: int, paste: int) -> list[str]:
    blocks = [f"### [user · 2026-12-20 10:{i:02d}]\nrövid üzenet {i}" for i in range(n_short)]
    blocks.append(
        "### [user · 2026-12-20 11:00]\n"
        + "\n".join(f"log sor {i} " + "x" * 60 for i in range(paste))
    )
    blocks += [f"### [assistant · 2026-12-20 12:{i:02d}]\nválasz {i}" for i in range(5)]
    return blocks


def test_parts_lose_nothing_and_the_last_one_is_full() -> None:
    blocks = _chat(40, 3000)  # one paste of ~200K characters
    max_chars = 30_000
    parts = tx.chunks_of(blocks, max_chars)
    assert all(len(p) <= max_chars for p in parts)
    joined = "\n".join(parts)
    lines = [ln for b in blocks for ln in b.split("\n")[1:] if ln]
    assert all(ln in joined for ln in lines)
    assert len(parts[-1]) > max_chars // 2  # the newest messages and the paste's end
    assert "válasz 4" in parts[-1]
    assert "· rész 1/" in joined and "### [user · 2026-12-20 11:00 · rész" in parts[-1]


def test_a_short_chat_is_one_part() -> None:
    assert tx.chunks_of(_chat(3, 10), 30_000) == ["\n\n".join(_chat(3, 10))]
    assert not tx.needs_parts("x" * 1000, 65_536)
    assert tx.needs_parts("x" * int(0.56 * 65_536 * tx.CHARS_PER_TOKEN), 65_536)


def test_the_check_finds_what_a_machine_can_see() -> None:
    source = (
        "### [user · 2026-12-18 19:02]\nA pi-thermo logger a frissítés óta nem ír az "
        "InfluxDB-be. A Pi: pi-thermo.local, a szolgáltatás thermo-logger.service.\n"
        "Beírtam: `dtoverlay=w1-gpio,gpiopin=17`, commit a91d3b7, interval_s = 30, "
        "28-3c01d607e3aa, cd ~/src/pi-thermo && git push"
    )
    bad = (
        GOOD.replace("`interval_s = 30`", "`dtoverlay=w1-gpio,griopin=17` 以及")
        .replace("—\n## 5.", "the user said so\n## 5.")
        .replace("## 8. A felhasználó kérései erre a feladatra\n—\n", "")
        .replace(
            "A riasztás kész, a push vár; első lépés a Grafana-token.",
            "A pi-thermo logger a frissítés óta nem ír az InfluxDB-be. A Pi: pi-thermo.local.",
        )
    )
    first = tx.first_user_text([{"role": "user", "content": source.split("\n", 1)[1]}])
    check = tx.post_check(bad, source, first)
    kinds = check["kinds"]
    assert kinds.get("identifier") == 2  # griopin, and offset_c (not in this source)
    near = {i["value"]: i["closest"] for i in check["issues"] if i["kind"] == "identifier"}
    assert near["dtoverlay=w1-gpio,griopin=17"] == "dtoverlay=w1-gpio,gpiopin=17"
    assert kinds.get("foreign_script") == 1
    assert kinds.get("english") == 1
    assert kinds.get("section_missing") == 1
    assert kinds.get("start_copies_first") == 1
    assert "closest in the conversation: `dtoverlay=w1-gpio,gpiopin=17`" in tx.problems_text(check)
    good = tx.post_check(GOOD, source + " offset_c = -0.8", "")
    assert good["count"] == 0, good


def test_preamble_numbers_and_the_fix_rule() -> None:
    text, cut = tx.cut_preamble("Here is my analysis.\n\n" + GOOD)
    assert text == GOOD and cut > 0
    assert tx.cut_preamble(GOOD) == (GOOD, 0)
    assert tx.numbers_used(GOOD) == (6, 7)
    before = {"count": 3, "kinds": {"identifier": 3}, "issues": []}
    assert tx.fix_kept(before, {"count": 1, "kinds": {"identifier": 1}}, "x" * 100, "x" * 90)
    assert not tx.fix_kept(before, {"count": 1, "kinds": {}}, "x" * 100, "x" * 50)
    assert not tx.fix_kept(before, {"count": 2, "kinds": {"section_missing": 1}}, "x", "x")
    assert not tx.fix_wanted({"issues": [{"kind": "fence_no_bash", "value": "1"}]})


def test_the_prompt_numbers_from_the_project() -> None:
    sp = tx.system_prompt("detailed", "Hungarian", decision_from=12, open_from=40,
                          with_project=True)  # fmt: skip
    assert "from 12. on (12., 13., ...)" in sp and "from N40 on (N40, N41, ...)" in sp
    assert "<project> is the project's memory" in sp
    plain = tx.system_prompt("brief", "Hungarian")
    assert "1., 2., ..." in plain and "N1, N2, ..." in plain and "<project>" not in plain
    assert "{" not in plain.replace("```bash", "")
    assert "## 9. Indító üzenet" in plain


# --- the service ---------------------------------------------------------------------------


@pytest.fixture
def hub() -> EventHub:
    return EventHub(validate=True)


@pytest.fixture
def fl() -> FakeLlama:
    fake = FakeLlama()
    fake.set(task=1, processing=False, tokens=10)
    fake.reply = lambda body: "Elemzés.\n\n" + GOOD
    return fake


class Clock:
    def __init__(self) -> None:
        self.t = 1000.0

    def __call__(self) -> float:
        return self.t


@pytest.fixture
async def hs(
    db: async_sessionmaker[AsyncSession], hub: EventHub, fl: FakeLlama, tmp_path: Path
) -> AsyncIterator[dict[str, Any]]:
    root = tmp_path / "projects"
    root.mkdir()
    (tmp_path / "mirror").mkdir()
    notes = NotesService(db, hub, mirror_dir=tmp_path / "mirror",
                         events_path=tmp_path / "notes.jsonl", poll_s=0)  # fmt: skip
    projects = ProjectService(db, hub, root=root, clock=lambda: NOW)
    llama = LlamaClient("http://llama", transport=StreamingASGITransport(fl.app))
    mono = Clock()
    woke: list[int] = []
    now = [NOW]  # a test that needs an order in time moves it on
    svc = HandoffService(
        db, hub, llama, notes=notes, projects=projects, context=65_536,
        wake=lambda: woke.append(1), clock=lambda: now[0], mono=mono,
    )  # fmt: skip
    try:
        yield {
            "svc": svc, "projects": projects, "notes": notes, "mono": mono, "woke": woke,
            "llama": llama, "now": now,
        }  # fmt: skip
    finally:
        await projects.close()
        await llama.aclose()


async def _seed(
    db: async_sessionmaker[AsyncSession],
    cid: str = "c_1",
    *,
    project_id: uuid.UUID | None = None,
    paste: int = 0,
) -> None:
    async with db() as s:
        s.add(Conversation(id=cid, title="Pi-thermo", project_id=project_id,
                           created_at=NOW, updated_at=NOW))  # fmt: skip
        await s.flush()
        s.add(Run(run_id=f"run_{cid}", conversation_id=cid, idempotency_key=uuid.uuid4(),
                  status="completed", input="x", preset="qwen4-35b-a3b-q6-256k",
                  usage={"input_tokens": 1000, "output_tokens": 50}))  # fmt: skip
        body = "A pi-thermo logger nem ír az InfluxDB-be. INFLUX_TOKEN_ADMIN=" + FAKE
        if paste:
            body += "\n" + "\n".join(f"log sor {i} " + "y" * 60 for i in range(paste))
        s.add(Message(conversation_id=cid, role="user", content=body, created_at=NOW))
        s.add(Message(conversation_id=cid, run_id=f"run_{cid}", role="assistant",
                      content="Beírtam: `interval_s = 30`, commit a91d3b7, 28-3c01d607e3aa. "
                              "Pusholjam? offset_c = -0.8 thermo-logger.service",
                      created_at=NOW))  # fmt: skip
        s.add(ToolStep(run_id=f"run_{cid}", tool="terminal", status="ok", result_raw="ok",
                       preview_start="cd ~/src/pi-thermo && git push"))  # fmt: skip
        await s.commit()


async def _drain(svc: HandoffService, limit: int = 20) -> int:
    n = 0
    while n < limit and await svc.work():
        n += 1
    return n


async def _row(db: async_sessionmaker[AsyncSession], hid: str) -> Handoff:
    async with db() as s:
        h = await s.get(Handoff, uuid.UUID(hid))
        assert h is not None
        return h


@pg
async def test_a_request_is_queued_and_refused_twice(
    db: async_sessionmaker[AsyncSession], hs: dict[str, Any], hub: EventHub
) -> None:
    svc: HandoffService = hs["svc"]
    with pytest.raises(HandoffError) as e:
        await svc.request("nope", by="pixel")
    assert e.value.status == 404
    async with db() as s:
        s.add(Conversation(id="c_0", created_at=NOW, updated_at=NOW))
        await s.commit()
    with pytest.raises(HandoffError) as e:
        await svc.request("c_0", by="pixel")
    assert e.value.code == "empty_chat"
    await _seed(db)
    out = await svc.request("c_1", depth="brief", by="pixel")
    assert out["status"] == "queued" and out["depth"] == "brief" and hs["woke"] == [1]
    with pytest.raises(HandoffError) as e:
        await svc.request("c_1", by="pixel")
    assert e.value.code == "handoff_running"
    kinds = [e.type for e in hub.since(0, hub.epoch) or []]
    assert "handoffs.updated" in kinds


@pg
async def test_a_short_chat_goes_to_the_notes_folder(
    db: async_sessionmaker[AsyncSession], hs: dict[str, Any], fl: FakeLlama
) -> None:
    svc: HandoffService = hs["svc"]
    await _seed(db)
    hid = (await svc.request("c_1", by="pixel"))["id"]
    assert await _drain(svc) == 2  # prepare, write
    h = await _row(db, hid)
    assert h.status == "done" and h.step == h.steps == 1
    assert h.text == GOOD.strip()  # the analysis before "## 1." went
    assert h.note_id is not None and h.file_id is None
    assert h.check is not None and h.check["count"] == 0, h.check
    assert h.decision_from is None  # no project: its own numbers
    assert len(fl.chats) == 1
    body = fl.chats[0]
    system, user = body["messages"][0]["content"], body["messages"][1]["content"]
    assert "You write handoff documents" in system and "1., 2., ..." in system
    assert "<conversation>" in user and "<facts>" in user
    assert FAKE[:8] not in user and "INFLUX_TOKEN_ADMIN=[titok kihagyva]" in user
    assert body["chat_template_kwargs"] == {"enable_thinking": False}
    async with db() as s:
        note = await s.get(Note, h.note_id)
        folder = await s.get(NoteFolder, FOLDER_ID)
        kept = await s.get(SystemState, "handoffs.notes_folder")
    assert note is not None and folder is not None and folder.name == "Átadók"
    assert note.folder_id == FOLDER_ID and note.title == "Átadó – Pi-thermo"
    assert "## Melléklet: Gépi adatok" in note.body and "qwen4-35b-a3b-q6-256k" in note.body
    assert kept is not None and kept.value == {"id": str(FOLDER_ID)}
    assert h.times and h.times[0]["step"] == "write" and h.times[0]["prompt_tokens"] == 230


@pg
async def test_a_deleted_folder_gets_another(
    db: async_sessionmaker[AsyncSession], hs: dict[str, Any]
) -> None:
    svc: HandoffService = hs["svc"]
    assert await hs["notes"].ensure_folder(FOLDER_ID, "Átadók", by="handoff")
    async with db() as s:
        folder = await s.get(NoteFolder, FOLDER_ID)
        assert folder is not None
        folder.deleted_at = NOW
        await s.commit()
    await _seed(db)
    hid = (await svc.request("c_1", by="pixel"))["id"]
    await _drain(svc)
    h = await _row(db, hid)
    async with db() as s:
        note = await s.get(Note, h.note_id)
        kept = await s.get(SystemState, "handoffs.notes_folder")
    assert note is not None and note.folder_id != FOLDER_ID
    assert kept is not None and kept.value == {"id": str(note.folder_id)}


@pg
async def test_a_project_chat_is_a_project_file_and_moves_the_numbers(
    db: async_sessionmaker[AsyncSession], hs: dict[str, Any], fl: FakeLlama
) -> None:
    svc: HandoffService = hs["svc"]
    projects: ProjectService = hs["projects"]
    await projects.create({"name": "Kert"}, by="pixel", project_id=P1)
    async with db() as s:
        p = await s.get(Project, P1)
        assert p is not None
        p.next_decision_no, p.next_open_no = 5, 7
        s.add(ProjectMemory(id=uuid.uuid4(), project_id=P1, no=3, kind="decision",
                            text="Reggel öntöz.", state="accepted", cloud=False, source="user",
                            created_by="pixel"))  # fmt: skip
        await s.commit()
    await _seed(db, project_id=P1)
    hid = (await svc.request("c_1", by="pixel"))["id"]
    await _drain(svc)
    h = await _row(db, hid)
    assert h.status == "done" and h.file_id is not None and h.note_id is None
    assert (h.decision_from, h.decision_to, h.open_from, h.open_to) == (5, 6, 7, 7)
    system, user = fl.chats[0]["messages"][0]["content"], fl.chats[0]["messages"][1]["content"]
    assert "from 5. on" in system and "from N7 on" in system
    assert '<project name="Kert">\n#3 decision: Reggel öntöz.' in user
    async with db() as s:
        p = await s.get(Project, P1)
        f = await s.get(ProjectFile, h.file_id)
    assert p is not None and (p.next_decision_no, p.next_open_no) == (7, 8)
    assert f is not None and f.name.startswith("Átadó – Pi-thermo – ") and f.name.endswith(".md")
    assert "project Kert" in (h.facts or "")


@pg
async def test_a_long_chat_goes_in_parts(
    db: async_sessionmaker[AsyncSession], hs: dict[str, Any], fl: FakeLlama
) -> None:
    svc: HandoffService = hs["svc"]
    fl.props = {**fl.props, "default_generation_settings": {"n_ctx": 8192}}
    await _seed(db, paste=600)  # ~43K characters: past 0.55 × 8192 tokens

    def reply(body: dict[str, Any]) -> str:
        sys = body["messages"][0]["content"]
        return "- jegyzet: `a91d3b7`" if sys.startswith("Below is part") else GOOD

    fl.reply = reply
    hid = (await svc.request("c_1", by="pixel"))["id"]
    steps = await _drain(svc)
    h = await _row(db, hid)
    assert h.status == "done", h.error
    parts = (h.work or {})["parts"]
    assert parts >= 3 and steps == parts + 1  # prepare, parts - 1 maps, write
    maps = [c for c in fl.chats if c["messages"][0]["content"].startswith("Below is part")]
    assert len(maps) == parts - 1
    last = fl.chats[-1]["messages"][1]["content"]
    assert "<notes>" in last and "<last_part_verbatim>" in last and '<notes part="1">' in last
    assert [t["step"] for t in h.times or []] == [*(f"map {i}" for i in range(1, parts)), "write"]


@pg
async def test_thorough_fixes_once_and_keeps_only_a_better_text(
    db: async_sessionmaker[AsyncSession], hs: dict[str, Any], fl: FakeLlama
) -> None:
    svc: HandoffService = hs["svc"]
    bad = GOOD.replace("`a91d3b7`", "`a91d3b8`")
    answers = iter([bad, GOOD])
    fl.reply = lambda body: next(answers)
    await _seed(db)
    hid = (await svc.request("c_1", depth="thorough", by="pixel"))["id"]
    await _drain(svc)
    h = await _row(db, hid)
    assert h.status == "done" and h.text == GOOD.strip() and h.step == h.steps == 2
    assert (h.work or {})["fixed"] == {"kept": True, "before": 1, "after": 0}
    fix = fl.chats[-1]["messages"]
    assert fix[0]["content"].startswith("An automatic check found")
    assert "`a91d3b8` does not occur in the conversation" in fix[1]["content"]
    assert "the closest in the conversation: `a91d3b7`" in fix[1]["content"]

    worse = bad.replace("## 8. A felhasználó kérései erre a feladatra\n—\n", "")
    answers2 = iter([bad, worse])
    fl.reply = lambda body: next(answers2)
    await _seed(db, "c_2")
    hid2 = (await svc.request("c_2", depth="thorough", by="pixel"))["id"]
    await _drain(svc)
    h2 = await _row(db, hid2)
    assert h2.text == bad.strip() and (h2.work or {})["fixed"]["kept"] is False
    assert h2.check is not None and h2.check["kinds"] == {"identifier": 1}

    fl.reply = lambda body: GOOD  # nothing to fix: no fix call
    calls = len(fl.chats)
    await _seed(db, "c_3")
    hid3 = (await svc.request("c_3", depth="thorough", by="pixel"))["id"]
    await _drain(svc)
    h3 = await _row(db, hid3)
    assert h3.status == "done" and h3.step == h3.steps == 2 and len(fl.chats) == calls + 1


@pg
async def test_it_waits_for_the_chat_and_for_llama(
    db: async_sessionmaker[AsyncSession], hs: dict[str, Any], fl: FakeLlama
) -> None:
    svc: HandoffService = hs["svc"]
    await _seed(db)
    async with db() as s:
        s.add(Run(run_id="run_open", conversation_id="c_1", idempotency_key=uuid.uuid4(),
                  status="running", input="x"))  # fmt: skip
        await s.commit()
    hid = (await svc.request("c_1", by="pixel"))["id"]
    assert await svc.work() is False  # the chat's run first
    async with db() as s:
        r = await s.get(Run, "run_open")
        assert r is not None
        r.status = "completed"
        s.add(Message(conversation_id="c_1", run_id="run_open", role="assistant",
                      content="A VÉGSŐ VÁLASZ", created_at=NOW))  # fmt: skip
        s.add(Message(conversation_id="c_1", role="user", content="KÉSŐI KÉRDÉS",
                      created_at=NOW))  # fmt: skip
        await s.commit()
    fl.set(task=2, processing=True, tokens=10)
    assert await svc.work() is False  # somebody else is on llama
    fl.set(task=2, processing=False, tokens=10)
    assert await _drain(svc) == 2
    assert (await _row(db, hid)).status == "done"
    user = fl.chats[-1]["messages"][1]["content"]
    assert "A VÉGSŐ VÁLASZ" in user and "KÉSŐI KÉRDÉS" not in user


@pg
async def test_failed_calls_back_off_and_fail_the_third_time(
    db: async_sessionmaker[AsyncSession], hs: dict[str, Any], fl: FakeLlama
) -> None:
    svc: HandoffService = hs["svc"]
    mono: Clock = hs["mono"]
    await _seed(db)
    hid = (await svc.request("c_1", by="pixel"))["id"]
    assert await svc.work() is True  # prepare: no model call
    fl.chat_status = 503
    assert await svc.work() is False
    assert await svc.work() is False  # backing off: not even tried
    assert len(fl.chats) == 1
    for _ in range(2):
        mono.t += 31
        assert await svc.work() is False
    h = await _row(db, hid)
    assert h.status == "failed" and h.failures == 3 and "503" in (h.error or "")
    mono.t += 31
    assert await svc.work() is False  # nothing open


@pg
async def test_cancel(db: async_sessionmaker[AsyncSession], hs: dict[str, Any]) -> None:
    svc: HandoffService = hs["svc"]
    await _seed(db)
    hid = (await svc.request("c_1", by="pixel"))["id"]
    out = await svc.cancel(uuid.UUID(hid), by="pixel")
    assert out["status"] == "cancelled"
    assert await svc.work() is False
    with pytest.raises(HandoffError) as e:
        await svc.cancel(uuid.UUID(hid), by="pixel")
    assert e.value.code == "not_open"
    again = await svc.request("c_1", by="pixel")  # a new one may be asked for
    assert again["status"] == "queued"
    listed = await svc.handoffs(conversation_id="c_1")
    assert sorted(x["status"] for x in listed["data"]) == ["cancelled", "queued"]


# --- the API --------------------------------------------------------------------------------


@pg
def test_api(client: TestClient, token: str, fake: FakeHermes, llama: FakeLlama) -> None:
    llama.down = True  # the app's worker must not write it while the test reads
    fake.enqueue("protocol/e1")
    with client.websocket_connect("/api/v1/ws") as ws:
        hello(ws, token)
        frames = chat(ws, "one")
    cid = next(f for f in frames if f["type"] == "ack")["data"]["conversation_id"]
    base = f"/api/v1/conversations/{cid}/handoff"
    r = client.post(base, headers=auth(token), json={"depth": "thorough"})
    assert r.status_code == 202, r.text
    out = r.json()
    assert out["status"] == "queued" and out["depth"] == "thorough"
    r = client.post(base, headers=auth(token))
    assert r.status_code == 409 and r.json()["detail"]["code"] == "handoff_running"
    assert client.post(base, headers=auth(token), json={"depth": "huge"}).status_code == 422
    r = client.get(f"/api/v1/handoffs?conversation_id={cid}", headers=auth(token))
    assert r.status_code == 200 and [x["id"] for x in r.json()["data"]] == [out["id"]]
    r = client.get(f"/api/v1/handoffs/{out['id']}", headers=auth(token))
    assert r.status_code == 200 and r.json()["handoff"]["id"] == out["id"]
    assert r.json()["text"] is None
    r = client.post(f"/api/v1/handoffs/{out['id']}/cancel", headers=auth(token))
    assert r.status_code == 200 and r.json()["status"] == "cancelled"
    assert client.get(f"/api/v1/handoffs/{uuid.uuid4()}", headers=auth(token)).status_code == 404
    assert client.post("/api/v1/conversations/c_9/handoff", headers=auth(token)).status_code == 404
    assert client.get("/api/v1/handoffs").status_code == 401


def test_contract_has_the_handoffs() -> None:
    doc = json.loads((Path(__file__).resolve().parents[1] / "docs" / "contract.json").read_text())
    assert doc["api_revision"] >= 39
    assert "handoff_id" in doc["shapes"]["conversation"]
    assert {"restored", "previous_id", "continued_in"} <= set(doc["shapes"]["handoff"])
    assert "superseded" in doc["shapes"]["project_file"]
    assert "handoffs.updated" in doc["ws"]["server_events"]
    assert {"handoff", "handoff_detail", "handoffs", "handoff_in"} <= set(doc["shapes"])


# --- going on (AT1b-2) -----------------------------------------------------------------------

# the chat went on: the push is done, a new question came up; N7 is not mentioned at all
NEXT = (
    GOOD.replace("6. döntés (felhasználó): a push vár.",
                 "6. döntés (felhasználó): a push vár.\n7. döntés (felhasználó): 30 nap megőrzés.")
    .replace("N7. `offset_c = -0.8` – javaslat (asszisztens), nincs válasz.",
             "N8. A riasztás csatornája – nincs válasz.")
    + "## 10. Lezárt\n- a push (6. lépés): kész, `a91d3b7`.\n"
)  # fmt: skip


def test_open_items_of_a_handoff() -> None:
    text = GOOD.replace(
        "N7. `offset_c = -0.8` – javaslat (asszisztens), nincs válasz.",
        "- **N7** – `offset_c = -0.8`: javaslat,\n  nincs válasz.\n- N9: retention?\n\n"
        "Megjegyzés, nem tétel.\n1. N12 a Grafana-token",
    )
    assert tx.open_items(text) == {
        7: "- **N7** – `offset_c = -0.8`: javaslat,\n  nincs válasz.",
        9: "- N9: retention?",
        12: "1. N12 a Grafana-token",
    }
    assert tx.open_items(GOOD.replace("N7. ", "A(z) N7 tétel: ")) == {}  # not at the line's start
    assert tx.numbers_used(NEXT) == (7, 8)
    assert tx.numbers_used(NEXT + "- N11: megválaszolva.\n") == (7, 11)


def test_no_open_item_is_lost() -> None:
    source = "a91d3b7 thermo-logger.service interval_s = 30 cd ~/src/pi-thermo && git push"
    check = tx.post_check(NEXT, source, previous=GOOD)
    assert check["kinds"] == {"open_lost": 1}, check  # `offset_c`, `28-…`: the previous has them
    lost = check["issues"][0]
    assert lost["value"] == "N7" and lost["closest"].startswith("N7. `offset_c = -0.8`")
    assert tx.fix_wanted(check) and "open item N7 of the previous handoff" in tx.problems_text(
        check
    )
    text, back = tx.restore_open(NEXT, GOOD)
    assert back == [7]
    assert (
        "N8. A riasztás csatornája – nincs válasz.\n"
        "- N7. `offset_c = -0.8` – javaslat (asszisztens), nincs válasz. "
        "*(az előző átadóból, gépi átvétel)*\n## 6. Következő lépések" in text
    )
    after = tx.restored_check(check, back)
    assert after["kinds"] == {"open_restored": 1} and not tx.fix_wanted(after)
    assert tx.restore_open(text, GOOD) == (text, [])  # once
    closed = NEXT + "- N7: az offset marad 0, a felhasználó döntött.\n"
    assert tx.post_check(closed, source, previous=GOOD)["count"] == 0
    assert tx.restore_open(closed, GOOD)[1] == []
    # an empty section 5 is filled, a missing one comes back before the sixth
    empty = NEXT.replace("N8. A riasztás csatornája – nincs válasz.", "—")
    assert "kockázatok\n- N7. `offset_c" in tx.restore_open(empty, GOOD)[0]
    gone = empty.replace("## 5. Nyitott kérdések és kockázatok\n—\n", "")
    again = tx.restore_open(gone, GOOD)[0]
    assert "—\n## 5. Nyitott kérdések és kockázatok\n- N7. `offset_c" in again
    assert again.index("## 5.") < again.index("## 6.")
    # without section 10 a consolidated handoff misses a section
    kinds = tx.post_check(GOOD, source, previous=GOOD)["kinds"]
    assert kinds == {"section_missing": 1}


def test_the_consolidated_prompt() -> None:
    sp = tx.fold(tx.system_prompt("detailed", "Hungarian", mode="consolidated",
                                  decision_from=7, open_from=8))  # fmt: skip
    assert "Write ONE updated, self-contained handoff that replaces it" in sp
    assert "an item you keep keeps its number" in sp and "## 10. Lezárt" in sp
    assert "Number the decisions - the new ones from 7. on (7., 8., ...)" in sp
    assert "the open items - the new ones from N8 on" in sp
    up = tx.user_prompt("f", "conversation", "t", "<project/>\n\n", GOOD)
    assert up.startswith("<project/>\n\n<previous_handoff>\n## 1. Cél")
    assert "</previous_handoff>\n\n<facts>\nf\n</facts>" in up
    assert "<previous_handoff>" not in tx.user_prompt("f", "conversation", "t")
    assert "open item of the previous handoff that is missing" in tx.fix_prompt("Hungarian")


def test_the_block_a_chat_starts_from() -> None:
    block = tx.start_block(GOOD, title="Pi-thermo", written="2026-12-20 22:00",
                           where='the project file "Átadó.md"')  # fmt: skip
    assert block.startswith(
        '### Handoff this chat continues from (written 2026-12-20 22:00 from the chat "Pi-thermo")'
    )
    assert "\n\n#### 1. Cél\nA `thermo-logger.service` javítása." in block
    assert "\n## " not in block and "cut here" not in block
    assert tx.start_block(GOOD, title="t", written="w", where="x", top=True).startswith("## H")
    long = GOOD + "\n".join(f"sor {i} " + "z" * 80 for i in range(400))
    cut = tx.start_block(long, title="t", written="w", where='the project file "Átadó.md"')
    assert len(cut) < tx.START_CHARS + 400
    assert cut.endswith('z\n(… cut here; the whole handoff: the project file "Átadó.md")')


async def _project_chat(db: async_sessionmaker[AsyncSession], hs: dict[str, Any]) -> None:
    await hs["projects"].create({"name": "Kert"}, by="pixel", project_id=P1)
    async with db() as s:
        p = await s.get(Project, P1)
        assert p is not None
        p.next_decision_no, p.next_open_no = 5, 7
        await s.commit()
    await _seed(db, project_id=P1)


@pg
async def test_the_next_handoff_of_a_chat_replaces_the_first_and_loses_nothing(
    db: async_sessionmaker[AsyncSession], hs: dict[str, Any], fl: FakeLlama
) -> None:
    svc: HandoffService = hs["svc"]
    projects: ProjectService = hs["projects"]
    await _project_chat(db, hs)
    with pytest.raises(HandoffError) as exc:
        await svc.request("c_1", mode="consolidated", by="pixel")
    assert exc.value.code == "no_previous" and exc.value.status == 409
    first = await svc.request("c_1", by="pixel")
    assert first["mode"] == "new" and first["previous_id"] is None
    await _drain(svc)
    one = await _row(db, first["id"])
    assert one.status == "done" and one.file_id is not None

    fl.reply = lambda body: NEXT
    second = await svc.request("c_1", by="pixel")
    assert second["mode"] == "consolidated" and second["previous_id"] == first["id"]
    await _drain(svc)
    two = await _row(db, second["id"])
    assert two.status == "done" and two.previous_id == one.id
    system, user = (m["content"] for m in fl.chats[-1]["messages"])
    assert "that replaces it" in system and "## 10. Lezárt" in system
    assert "the new ones from 7. on" in system and "the new ones from N8 on" in system
    assert "<previous_handoff>\n## 1. Cél" in user
    assert two.text is not None and "- N7. `offset_c = -0.8`" in two.text
    assert "*(az előző átadóból, gépi átvétel)*" in two.text
    assert two.check is not None and two.check["kinds"] == {"open_restored": 1}
    out = (await svc.get(two.id))["handoff"]
    assert out["restored"] == 1 and out["check"]["count"] == 1
    assert (two.decision_from, two.decision_to, two.open_from, two.open_to) == (7, 7, 8, 8)
    async with db() as s:
        p = await s.get(Project, P1)
        old = await s.get(ProjectFile, one.file_id)
        new = await s.get(ProjectFile, two.file_id)
    assert p is not None and (p.next_decision_no, p.next_open_no) == (8, 9)
    assert old is not None and old.superseded and new is not None and not new.superseded
    block, _ = await projects.pin(P1)
    assert new.name in block and "(+1 older handoffs that newer ones replaced" in block
    assert block.count("- Átadó – Pi-thermo") == 1
    doc = (await projects.locate(P1, two.file_id))[1].read_text()
    assert "· detailed · összevont · prompt v2.3*" in doc and "open_restored: N7" in doc

    third = await svc.request("c_1", mode="new", by="pixel")  # from the chat alone
    assert third["mode"] == "new" and third["previous_id"] is None
    await _drain(svc)
    assert "<previous_handoff>" not in fl.chats[-1]["messages"][1]["content"]
    async with db() as s:
        still = await s.get(ProjectFile, two.file_id)
    assert still is not None and not still.superseded


@pg
async def test_thorough_asks_the_model_to_put_a_lost_item_back(
    db: async_sessionmaker[AsyncSession], hs: dict[str, Any], fl: FakeLlama
) -> None:
    svc: HandoffService = hs["svc"]
    await _seed(db)
    await svc.request("c_1", by="pixel")
    await _drain(svc)
    closed = NEXT + "- N7: az offset marad 0 – a felhasználó döntött.\n"
    answers = iter([NEXT, closed])
    fl.reply = lambda body: next(answers)
    hid = (await svc.request("c_1", depth="thorough", by="pixel"))["id"]
    await _drain(svc)
    h = await _row(db, hid)
    assert h.status == "done" and h.text == closed.strip()
    assert (h.work or {})["fixed"] == {"kept": True, "before": 1, "after": 0}
    assert "restored" not in (h.work or {}) and h.check is not None and h.check["count"] == 0
    fix = fl.chats[-1]["messages"][1]["content"]
    assert "open item N7 of the previous handoff is missing; it stood as: N7. `offset_c" in fix
    assert "<previous_handoff>\n## 1. Cél" in fix
    system = fl.chats[-2]["messages"][0]["content"]  # without a project: on after the kept
    assert "the new ones from 7. on" in system and "the new ones from N8 on" in system


@pytest.fixture
async def hh(db: async_sessionmaker[AsyncSession], hs: dict[str, Any]) -> AsyncIterator[Harness]:
    async def persona() -> str:
        return "## About the user\n- Ákos"

    async with make_harness(db, persona=persona) as h:
        h.mgr.projects = hs["projects"]
        h.mgr.handoffs = hs["svc"]
        await h.mgr.start()
        yield h


@pg
async def test_a_new_chat_goes_on_from_a_handoff(
    db: async_sessionmaker[AsyncSession], hs: dict[str, Any], hh: Harness
) -> None:
    svc: HandoffService = hs["svc"]
    projects: ProjectService = hs["projects"]
    h = hh
    await _project_chat(db, hs)
    await _seed(db, "c_2")  # a chat without a project
    in_project = (await svc.request("c_1", by="pixel"))["id"]
    await _drain(svc)
    queued = (await svc.request("c_2", by="pixel"))["id"]
    with pytest.raises(Exception, match="not written yet"):
        await h.send("folytassuk", handoff_id=uuid.UUID(queued))
    with pytest.raises(Exception, match="starts a new conversation"):
        await h.send("folytassuk", handoff_id=uuid.UUID(in_project), conversation_id="c_1")
    with pytest.raises(LookupError):
        await h.send("folytassuk", handoff_id=uuid.uuid4())
    await _drain(svc)
    plain = queued

    for name in ("a", "e1", "e2", "think"):
        h.fake.enqueue(f"protocol/{name}")
    # in the same project: the handoff inside the project's block, before the memory
    conv, _ = await h.send("A push vár; nézd meg a tokent.", project_id=P1,
                           handoff_id=uuid.UUID(in_project))  # fmt: skip
    await h.settle()
    async with db() as s:
        row = await s.get(Conversation, conv)
    assert row is not None and row.handoff_id == uuid.UUID(in_project)
    first = run_bodies(h.fake)[0]
    block = row.project_block or ""
    assert first["instructions"] == f"## About the user\n- Ákos\n\n{block}"
    assert first["input"] == "A push vár; nézd meg a tokent."
    start = block.index("### Handoff this chat continues from (written 2026-12-20 23:00")
    assert block.index("### Project files") < start < block.index("### Project memory")
    assert 'from the chat "Pi-thermo")' in block and "#### 9. Indító üzenet" in block
    assert "Melléklet: Gépi adatok" not in block
    assert (await _row(db, in_project)).continued_in == conv
    async with db() as s:
        files = list((await s.execute(select(ProjectFile))).scalars())
    assert len(files) == 1  # the same project: no second copy

    await h.send("és most?", conversation_id=conv)  # pinned: the same head again
    await h.settle()
    assert run_bodies(h.fake)[1]["instructions"] == first["instructions"]

    # without a project: a block of its own after the profile
    conv2, _ = await h.send("Folytassuk.", handoff_id=uuid.UUID(plain))
    await h.settle()
    third = run_bodies(h.fake)[2]["instructions"]
    assert third.startswith(
        "## About the user\n- Ákos\n\n## Handoff this chat continues from (written"
    )
    assert "### 1. Cél" in third and "## Project:" not in third
    async with db() as s:
        row2 = await s.get(Conversation, conv2)
    assert row2 is not None and row2.project_block == third.split("\n\n", 1)[1]

    # into another project: the document goes among its files too
    other = uuid.UUID("018f0000-0000-7000-8000-00000000e002")
    await projects.create({"name": "Ház"}, by="pixel", project_id=other)
    conv3, _ = await h.send("Itt folytatom.", project_id=other, handoff_id=uuid.UUID(plain))
    await h.settle()
    async with db() as s:
        copies = list(
            (await s.execute(select(ProjectFile).where(ProjectFile.project_id == other))).scalars()
        )
    assert [f.name.startswith("Átadó – Pi-thermo – ") for f in copies] == [True]
    assert (await _row(db, plain)).continued_in == conv3
    fourth = run_bodies(h.fake)[3]["instructions"]
    assert "## Project: Ház" in fourth and "### Handoff this chat continues from" in fourth

    # the chat's first handoff replaces the one it started from
    out = await svc.request(conv, by="pixel")
    assert out["mode"] == "consolidated" and out["previous_id"] == in_project


@pg
async def test_a_llama_with_the_short_slots_form_does_not_hold_a_handoff(
    db: async_sessionmaker[AsyncSession], hs: dict[str, Any], fl: FakeLlama
) -> None:
    """A llama-server whose `/slots` has no task id and no token counts, beside Prometheus
    `/metrics` (the 192K speculative build): `slot` cannot read it, `busy` can."""
    svc: HandoffService = hs["svc"]
    llama: LlamaClient = hs["llama"]
    fl.slot = {"id": 0, "n_ctx": 196608, "speculative": True, "is_processing": True}
    with pytest.raises(LlamaUnavailable):
        await llama.slot()
    assert await llama.busy() is True
    await _seed(db)
    hid = (await svc.request("c_1", by="pixel"))["id"]
    assert await svc.work() is False and (await _row(db, hid)).status == "queued"
    fl.slot = {**fl.slot, "is_processing": False}
    assert await llama.busy() is False
    await _drain(svc)
    assert (await _row(db, hid)).status == "done"
    fl.slot = {"id": 0}  # nothing to tell from
    with pytest.raises(LlamaUnavailable):
        await llama.busy()


# --- the memory, the plan, the template (AT1c) -------------------------------------------------

RICH = (
    GOOD.replace("6. döntés (felhasználó): a push vár.",
                 "6. A push vár (döntés (felhasználó) – este tolja fel).\n"
                 "7. javaslat (asszisztens): 30 nap megőrzés – nincs válasz.")
    .replace("```bash\ncd ~/src/pi-thermo && git push\n```",
             "1. Push:\n```bash\ncd ~/src/pi-thermo && git push\n```\n"
             "2. A Grafana-tokent a felhasználó hozza.")
    .replace("## 8. A felhasználó kérései erre a feladatra\n—",
             "## 8. A felhasználó kérései erre a feladatra\n- Rövid válaszok.")
)  # fmt: skip


def test_what_a_handoff_proposes_for_the_memory() -> None:
    assert tx.memory_items(GOOD) == [
        {"kind": "decision", "text": "4 °C a határ."},
        {"kind": "decision", "text": "a push vár."},
        {"kind": "open", "text": "N7. `offset_c = -0.8` – javaslat (asszisztens), nincs válasz."},
    ]
    rich = tx.memory_items(RICH)
    assert [(i["kind"], i["text"]) for i in rich] == [
        ("decision", "4 °C a határ."),
        ("decision", "A push vár – este tolja fel."),  # the assistant's proposal is not taken
        ("open", "N7. `offset_c = -0.8` – javaslat (asszisztens), nincs válasz."),
        ("todo", "Push:\n```bash\ncd ~/src/pi-thermo && git push\n```"),
        ("todo", "A Grafana-tokent a felhasználó hozza."),
        ("preference", "Rövid válaszok."),
    ]
    # a consolidated one: only what is new, and the closing of what it closed
    closed = NEXT + "- N7: az offset marad 0 – a felhasználó döntött.\n- a push: kész.\n"
    assert tx.memory_items(closed, GOOD) == [
        {"kind": "decision", "text": "30 nap megőrzés."},
        {"kind": "open", "text": "N8. A riasztás csatornája – nincs válasz."},
        {"kind": "open", "text": "N7: az offset marad 0 – a felhasználó döntött.",
         "closes_open": 7},
    ]  # fmt: skip
    back, _ = tx.restore_open(NEXT, GOOD)  # an item put back is the previous one's
    assert [i["text"][:2] for i in tx.memory_items(back, GOOD) if i["kind"] == "open"] == ["N8"]
    assert tx.items_of("Próza.\n\n—\n- egy\n  folytatás\n\nmég próza\n2) kettő") == [
        "egy\nfolytatás", "kettő",
    ]  # fmt: skip


@pg
async def test_a_project_chats_handoff_proposes_for_the_memory(
    db: async_sessionmaker[AsyncSession], hs: dict[str, Any], fl: FakeLlama
) -> None:
    svc: HandoffService = hs["svc"]
    projects: ProjectService = hs["projects"]
    told: list[uuid.UUID] = []
    svc._notify = told.append
    await _project_chat(db, hs)
    fl.reply = lambda body: RICH
    first = await svc.request("c_1", by="pixel")
    await _drain(svc)
    out = (await svc.get(uuid.UUID(first["id"])))["handoff"]
    assert out["status"] == "done"
    assert out["proposals"] == {"proposed": 6, "accepted": 0, "skipped": 0}
    assert told == [uuid.UUID(first["id"])]
    rows = await projects.memory(P1)
    assert {(r["kind"], r["state"], r["source"], r["conversation_id"]) for r in rows} == {
        (k, "proposed", "handoff", "c_1") for k in ("decision", "open", "todo", "preference")
    }
    n7 = next(r for r in rows if r["text"].startswith("N7."))
    await projects.update_memory(P1, uuid.UUID(n7["id"]), {"state": "accepted"}, by="pixel")

    # the next one: what is new, and the closing of the open entry it closed
    closed = NEXT + "- N7: az offset marad 0 – a felhasználó döntött.\n"
    fl.reply = lambda body: closed
    second = await svc.request("c_1", by="pixel")
    await _drain(svc)
    out2 = (await svc.get(uuid.UUID(second["id"])))["handoff"]
    assert out2["mode"] == "consolidated"
    # 30 nap, N8, the closing of N7 - and "a push vár.", which the model worded anew
    assert out2["proposals"] == {"proposed": 4, "accepted": 0, "skipped": 0}
    rows = await projects.memory(P1)
    closing = next(r for r in rows if r["text"].startswith("N7: az offset marad"))
    assert closing["closes_id"] == n7["id"] and closing["state"] == "proposed"
    assert sum(r["text"] == "4 °C a határ." for r in rows) == 1  # kept: not proposed again

    # the same closing again is skipped; without memory nothing is proposed
    hs["now"][0] = NOW + timedelta(minutes=1)
    third = await svc.request("c_1", mode="new", by="pixel")
    await _drain(svc)
    out3 = (await svc.get(uuid.UUID(third["id"])))["handoff"]
    assert out3["proposals"] == {"proposed": 0, "accepted": 0, "skipped": 4}
    hs["now"][0] = NOW + timedelta(minutes=2)
    fourth = await svc.request("c_1", mode="new", memory=False, by="pixel")
    await _drain(svc)
    assert (await svc.get(uuid.UUID(fourth["id"])))["handoff"]["proposals"] is None
    assert len(told) == 4

    # a project that accepts its handoffs' proposals: the closing closes the entry at once
    await projects.update(P1, {"auto_accept_handoffs": True}, by="pixel")
    again = closed + "- N8: megválaszolva – ntfy.\n"
    fl.reply = lambda body: again
    await projects.update_memory(
        P1, uuid.UUID(next(r["id"] for r in rows if r["text"].startswith("N8."))),
        {"state": "accepted"}, by="pixel",
    )  # fmt: skip
    hs["now"][0] = NOW + timedelta(minutes=5)  # after the others: it replaces the newest
    fifth = await svc.request("c_1", by="pixel")
    await _drain(svc)
    out5 = (await svc.get(uuid.UUID(fifth["id"])))["handoff"]
    assert out5["proposals"]["accepted"] == 1, out5["proposals"]
    rows = await projects.memory(P1)
    assert next(r for r in rows if r["text"].startswith("N8."))["state"] == "closed"

    await _seed(db, "c_2")  # no project: nothing to propose to
    plain = await svc.request("c_2", by="pixel")
    await _drain(svc)
    assert (await svc.get(uuid.UUID(plain["id"])))["handoff"]["proposals"] is None


def test_about_how_long_a_handoff_takes() -> None:
    assert tx.estimate_s(60_000, 1, "detailed", 600.0) == (155, 155)
    assert tx.estimate_s(60_000, 1, "thorough", 600.0) == (155, 310)
    one, _ = tx.estimate_s(240_000, 1, "detailed", 600.0)
    eight, _ = tx.estimate_s(240_000, 8, "detailed", 600.0)
    assert eight > one  # parts do not make it faster (the PR0 finding)
    assert tx.speed_of("flashnext-strata-128k") == 1500.0 and tx.speed_of("qwen4-x") == 600.0
    rates = tx.writer_rates(
        [
            {"step": "write", "preset": "a", "s": 10.0, "prompt_tokens": 5000,
             "completion_tokens": 50},
            {"step": "write", "preset": "a", "s": 0, "prompt_tokens": 9},
            {"step": "write", "preset": None, "s": 3.0, "prompt_tokens": 9},
        ]
    )  # fmt: skip
    assert rates == {"a": 600.0}


@pg
async def test_the_plan_of_a_handoff(
    db: async_sessionmaker[AsyncSession], hub: EventHub, hs: dict[str, Any], fl: FakeLlama
) -> None:
    @dataclass
    class Active:
        preset: str | None

    loaded = Active("ornith15-35b-a3b-apex-256k")

    async def active() -> Active:
        return loaded

    async def presets() -> dict[str, Any]:
        return {
            "active": loaded.preset,
            "models": [
                {"name": "qwen4-35b-a3b-q6-256k", "model": "Qwen4", "ctx": 262144, "usable": True},
                {"name": "ornith15-35b-a3b-apex-256k", "model": "Ornith", "ctx": 262144,
                 "usable": True},
                {"name": "flashnext-strata-128k", "model": "Flash-Next", "ctx": 131072,
                 "usable": True},
                {"name": "deepseek-maya-128k", "model": "DeepSeek", "ctx": 131072,
                 "usable": False},
            ],
        }  # fmt: skip

    svc = HandoffService(
        db, hub, hs["llama"], notes=hs["notes"], projects=hs["projects"], context=65_536,
        active_model=active, presets=presets, avoid=["ornith", " DeepSeek "],
        clock=lambda: NOW, mono=hs["mono"],
    )  # fmt: skip
    with pytest.raises(HandoffError) as exc:
        await svc.plan("c_9")
    assert exc.value.status == 404
    await _seed(db, paste=3000)
    plan = await svc.plan("c_1")
    assert (plan["mode"], plan["previous_id"], plan["running"]) == ("new", None, None)
    assert plan["loaded"] == "ornith15-35b-a3b-apex-256k" and plan["tokens"] > 80_000
    by = {w["preset"]: w for w in plan["writers"]}
    assert [w["recommended"] for w in plan["writers"]] == [True, False, True, False]
    assert by["ornith15-35b-a3b-apex-256k"]["active"] and not by["qwen4-35b-a3b-q6-256k"]["active"]
    assert by["qwen4-35b-a3b-q6-256k"]["parts"] == 1 and by["flashnext-strata-128k"]["parts"] > 1
    assert by["flashnext-strata-128k"]["est_s"] < by["qwen4-35b-a3b-q6-256k"]["est_s"]
    assert not any(w["measured"] for w in plan["writers"])
    assert plan["suggest"] == "flashnext-strata-128k"  # the fastest recommended one
    thorough = await svc.plan("c_1", depth="thorough")
    w = thorough["writers"][0]
    assert w["est_max_s"] > w["est_s"] == by["qwen4-35b-a3b-q6-256k"]["est_s"]

    loaded.preset = "qwen4-35b-a3b-q6-256k"

    def slow(body: dict[str, Any]) -> str:
        hs["mono"].t += 12.0  # a call takes its time: the preset's speed is known after
        return GOOD

    fl.reply = slow
    first = await svc.request("c_1", by="pixel")
    assert (await svc.plan("c_1"))["running"] == first["id"]
    await _drain(svc)
    plan = await svc.plan("c_1")
    assert (plan["mode"], plan["previous_id"], plan["suggest"]) == (
        "consolidated", first["id"], None,
    )  # fmt: skip
    assert {w["preset"]: w["measured"] for w in plan["writers"]}["qwen4-35b-a3b-q6-256k"]


def test_the_template_for_a_client_that_writes_one_itself(client: TestClient, token: str) -> None:
    t = tx.template("brief", "Hungarian", mode="consolidated", decision_from=7, open_from=3)
    assert t["version"] == tx.PROMPT_VERSION and t["sections"][-1] == "10. Lezárt"
    assert "the new ones from 7. on" in t["system"] and "{i}" in t["map"]
    assert "{language}" not in t["map"] and t["max_tokens"] == 3000
    assert t["user"].format(project="", previous="", facts="f", tag="conversation", source="x")
    r = client.get("/api/v1/handoff/template?mode=consolidated&project=true", headers=auth(token))
    assert r.status_code == 200 and "## 10. Lezárt" in r.json()["system"]
    assert "is the project's memory" in tx.fold(r.json()["system"])
    assert client.get("/api/v1/handoff/template?depth=huge", headers=auth(token)).status_code == 422
    r = client.get("/api/v1/conversations/c_9/handoff/plan", headers=auth(token))
    assert r.status_code == 404
