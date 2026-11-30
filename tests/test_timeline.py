"""The timeline (C2, API 27): what a row says (pure), what the other services tell it,
what it reads through the fake helper, the list and its pages, the routes."""

from __future__ import annotations

import copy
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve import cli, protocol
from delve.app import create_app
from delve.config import Settings
from delve.db.models import Conversation, Run, SystemState, TimelineEvent
from delve.events import EventHub
from delve.machine import MachineService, units_out
from delve.system import HelperClient
from delve.timeline import (
    CATEGORIES,
    DOWN_CONFIRM,
    KINDS,
    LLAMA_QUIET,
    Entry,
    TimelineError,
    TimelineService,
    boot_entry,
    incident_entry,
    llama_entry,
    missed_entry,
    packages_entry,
    run_entry,
    unit_entry,
)

from .fake_helper import FakeHelper
from .fake_hermes import FakeHermes, StreamingASGITransport, load_json
from .fake_llama import FakeLlama
from .harness import FAST
from .test_api import auth

pg = pytest.mark.pg

R = load_json("system/helper-responses.json")
UNITS = R["units.status/ok"]
TXS = R["pacman.log/ok"]["transactions"]
NOW = datetime(2026, 11, 30, 9, 0, tzinfo=UTC)


class Clock:
    def __init__(self) -> None:
        self.now = NOW

    def __call__(self) -> datetime:
        return self.now

    def tick(self, **kw: Any) -> None:
        self.now += timedelta(**kw)


# --- what a row says ----------------------------------------------------------------------


def test_every_kind_has_a_category() -> None:
    assert set(KINDS.values()) == set(CATEGORIES)


def test_boot() -> None:
    e = boot_entry(R["host.status/ok"])
    assert e is not None
    assert (e.kind, e.ref) == ("boot", "8ea7721c-4790-4a12-a981-b52a87f45566")
    assert e.at == datetime.fromtimestamp(1792443359, UTC)
    assert boot_entry({"boot_id": "x"}) is None and boot_entry({"booted_at": 5}) is None


def test_llama_rows() -> None:
    stop = llama_entry("llama_stop", NOW, by="Pixel")
    assert (stop.title, stop.subtitle, stop.severity) == (
        "llama-server stopped",
        "by Pixel",
        "info",
    )
    assert llama_entry("llama_start", NOW).subtitle is None
    sw = llama_entry("llama_switch", NOW, by="Pixel", model="Qwen3.8 · Q6", previous="MoE")
    assert (sw.title, sw.subtitle) == ("Model switched to Qwen3.8 · Q6", "from MoE · by Pixel")
    back = llama_entry("llama_switch_failed", NOW, by="Pixel", model="Big", previous="MoE",
                       error="timeout", elapsed_s=180)  # fmt: skip
    assert (back.title, back.subtitle, back.severity) == (
        "Big did not load", "back on MoE · by Pixel", "warn"
    )  # fmt: skip
    down = llama_entry("llama_switch_failed", NOW, model="Big", error="exited", down=True)
    assert (down.subtitle, down.severity, down.detail["error"]) == (
        "llama-server is down", "alert", "exited"
    )  # fmt: skip


def test_unit_rows() -> None:
    row = {"unit": "sshd.service", "active": "failed", "sub": "failed", "result": "exit-code"}
    down = unit_entry("unit_down", NOW, "system", row)
    assert (down.title, down.subtitle, down.severity) == (
        "sshd.service is down", "System · failed", "alert"
    )  # fmt: skip
    up = unit_entry("unit_up", NOW, "operator", {"unit": "llama-server.service"}, down_s=95)
    assert (up.title, up.subtitle, up.detail["down_s"]) == (
        "llama-server.service is running again", "Desktop user", 95
    )  # fmt: skip
    failed = unit_entry(
        "unit_failed", NOW, "agent",
        {"unit": "x.service", "description": "[systemd-run] /usr/bin/false"},
    )  # fmt: skip
    assert (failed.title, failed.subtitle, failed.severity) == (
        "x.service failed", "Agent · [systemd-run] /usr/bin/false", "warn"
    )  # fmt: skip
    assert down.ref != unit_entry("unit_down", NOW + timedelta(seconds=1), "system", row).ref


def test_package_rows() -> None:
    up, rm, failed, cut, open_ = (packages_entry(t) for t in TXS)
    assert up is not None and rm is not None and failed is not None
    assert cut is not None and open_ is not None
    assert (up.title, up.subtitle, up.severity) == (
        "3 upgraded, 1 installed",
        "pacman -Syu",
        "info",
    )
    assert up.at == datetime.fromtimestamp(TXS[0]["ended_at"], UTC)
    assert up.ref == str(TXS[0]["started_at"])
    assert (up.detail["pacnew"], up.detail["warnings"], len(up.detail["packages"])) == (1, 2, 4)
    assert up.detail["packages_truncated"] is False
    assert rm.title == "1 removed"
    assert (failed.title, failed.severity) == ("A transaction failed", "warn")
    assert cut.title == "A transaction was interrupted (1 reinstalled, 1 downgraded)"
    assert (open_.title, open_.at) == (
        "A transaction did not finish (1 installed)",
        datetime.fromtimestamp(TXS[4]["started_at"], UTC),
    )
    # what is not a transaction is not a row; a package the helper did not name is said
    assert packages_entry({"started_at": 5, "result": "odd"}) is None
    assert packages_entry({"result": "completed"}) is None
    short = packages_entry(
        {"started_at": 5, "result": "completed", "upgraded": 400,
         "packages": [{"action": "upgraded", "name": "a"}, {"action": "x"}]}
    )  # fmt: skip
    assert short is not None
    assert (len(short.detail["packages"]), short.detail["packages_truncated"]) == (1, True)


def test_run_schedule_and_incident_rows() -> None:
    run = run_entry(NOW, "run_1", "c1", "hermes_unavailable", conversation="Water level")
    assert (run.title, run.subtitle, run.ref) == (
        "A run failed", "Water level · hermes_unavailable", "run_1"
    )  # fmt: skip
    missed = missed_entry({"id": "s1", "name": "Morning brief", "kind": "brief"}, NOW)
    assert (missed.title, missed.at, missed.severity) == ("Morning brief was missed", NOW, "warn")
    inc = R["agent.incidents/detected"]["incidents"][0]
    opened = incident_entry(NOW, inc, "detected")
    assert (opened.kind, opened.title, opened.severity) == (
        "incident_opened", "98de85fe6a1f is failing", "warn"
    )  # fmt: skip
    assert incident_entry(NOW, inc, "resolved").title == "98de85fe6a1f works again"
    closed = incident_entry(NOW, inc, "closed")
    assert (closed.kind, closed.severity) == ("incident_closed", "info")


# --- the service --------------------------------------------------------------------------


@pytest.fixture
def helper() -> Iterator[FakeHelper]:
    fake = FakeHelper().start()
    try:
        yield fake
    finally:
        fake.stop()


def service(
    db: async_sessionmaker[AsyncSession], helper: FakeHelper, **kw: Any
) -> tuple[TimelineService, Clock, EventHub]:
    clock, hub = Clock(), EventHub(validate=True)
    return TimelineService(db, hub, HelperClient(helper.path), clock=clock, **kw), clock, hub


async def rows(db: async_sessionmaker[AsyncSession]) -> list[TimelineEvent]:
    async with db() as s:
        q = select(TimelineEvent).order_by(TimelineEvent.at, TimelineEvent.id)
        return list((await s.execute(q)).scalars())


def updates(hub: EventHub) -> list[dict[str, Any]]:
    return [e.data for e in hub.since(0) or [] if e.type == "timeline.updated"]


@pg
async def test_the_start_and_the_boot_once(
    db: async_sessionmaker[AsyncSession], helper: FakeHelper
) -> None:
    svc, clock, hub = service(db, helper)
    await svc.started()
    got = await rows(db)
    assert [r.kind for r in got] == ["boot", "backend_start"]
    assert (got[0].category, got[0].title) == ("system", "The machine booted")
    assert len(updates(hub)) == 1 and updates(hub)[0]["latest_id"] == got[1].id
    assert protocol.check_event("timeline.updated", updates(hub)[0]) is None
    # the backend restarts within the same boot: one more start, the boot stays one
    clock.tick(minutes=5)
    await svc.started()
    assert [r.kind for r in await rows(db)] == ["boot", "backend_start", "backend_start"]
    # the helper does not answer: the start is still written
    helper.fail["host.status"] = ("failed", "no")
    clock.tick(minutes=5)
    await svc.started()
    assert [r.kind for r in await rows(db)].count("backend_start") == 3


@pg
async def test_packages_are_read_from_where_the_last_look_ended(
    db: async_sessionmaker[AsyncSession], helper: FakeHelper
) -> None:
    svc, clock, hub = service(db, helper, backfill_days=30)
    first = TXS[0]["started_at"]
    clock.now = datetime.fromtimestamp(first, UTC) + timedelta(days=20)
    assert await svc.packages() == 5
    assert helper.calls == [f"pacman.log {first + 20 * 86400 - 30 * 86400}"]
    got = [r for r in await rows(db) if r.kind == "packages"]
    assert [r.title for r in got][:2] == ["3 upgraded, 1 installed", "1 removed"]
    assert [r.severity for r in got] == ["info", "info", "warn", "warn", "warn"]
    assert len(updates(hub)) == 1  # one event for the batch
    # nothing new: asked from the newest one on, nothing written, nothing said
    assert await svc.packages() == 0
    assert helper.calls[-1] == f"pacman.log {TXS[-1]['started_at']}"
    assert len(updates(hub)) == 1
    # a new transaction; a restarted backend goes on from the stored place
    helper.transactions.append({**copy.deepcopy(TXS[1]), "started_at": TXS[-1]["started_at"] + 60,
                                "ended_at": TXS[-1]["started_at"] + 62})  # fmt: skip
    again, _, _ = service(db, helper)
    assert await again.packages() == 1
    assert helper.calls[-1] == f"pacman.log {TXS[-1]['started_at']}"
    assert len([r for r in await rows(db) if r.kind == "packages"]) == 6
    async with db() as s:
        state = await s.get(SystemState, "timeline")
    assert state is not None and state.value["pacman_since"] == TXS[-1]["started_at"] + 60


@pg
async def test_backfill_window_and_an_older_helper(
    db: async_sessionmaker[AsyncSession], helper: FakeHelper
) -> None:
    svc, clock, _ = service(db, helper, backfill_days=2)
    clock.now = datetime.fromtimestamp(TXS[3]["started_at"], UTC) + timedelta(days=1)
    assert await svc.packages() == 3  # the three that started in the last two days
    helper.pacman_verb = False
    old, _, _ = service(db, helper)
    assert await old.packages() == 0
    helper.fail["pacman.log"] = ("failed", "pacman.log: Permission denied")
    assert await old.packages() == 0


@pg
async def test_incidents_start_where_they_are_and_tell_what_changes(
    db: async_sessionmaker[AsyncSession], helper: FakeHelper
) -> None:
    svc, clock, _ = service(db, helper)
    helper.incidents = "closed"
    assert await svc.incidents() == 0  # the first look
    assert await svc.incidents() == 0
    helper.incidents = "detected"
    clock.tick(minutes=15)
    assert await svc.incidents() == 1
    assert await svc.incidents() == 0
    helper.incidents = "closed"
    clock.tick(minutes=15)
    assert await svc.incidents() == 1
    got = [r for r in await rows(db) if r.category == "incidents"]
    assert [(r.kind, r.title) for r in got] == [
        ("incident_opened", "98de85fe6a1f is failing"),
        ("incident_closed", "The incident of 98de85fe6a1f was closed"),
    ]
    assert got[0].detail["error"].startswith("Script exited with code 2")
    # open, then gone from the list altogether; and a restart remembers
    helper.incidents = "detected"
    clock.tick(minutes=15)
    assert await svc.incidents() == 1
    helper.incidents = "none"
    clock.tick(minutes=15)
    again, _, _ = service(db, helper)
    again._clock = clock
    assert await again.incidents() == 1
    last = (await rows(db))[-1]
    assert (last.kind, last.detail["job"]) == ("incident_closed", "98de85fe6a1f")
    # an open incident at the very first look is not news
    async with db() as s:
        await s.execute(SystemState.__table__.delete())
        await s.commit()
    helper.incidents = "detected"
    fresh, _, _ = service(db, helper)
    assert await fresh.incidents() == 0


def picture(change: dict[str, dict[str, Any]] | None = None, failed: Any = None) -> dict[str, Any]:
    raw = copy.deepcopy(UNITS)
    for scope in raw["scopes"]:
        for w in scope["watched"]:
            if change and w["unit"] in change:
                w.update(change[w["unit"]])
        if failed is not None and scope["scope"] == "system":
            scope["failed"] = failed
    return units_out(raw, None, 1.0)


DOWN = {"active": "failed", "sub": "failed", "result": "exit-code"}


@pg
async def test_unit_changes(db: async_sessionmaker[AsyncSession], helper: FakeHelper) -> None:
    svc, clock, _ = service(db, helper)
    svc.units(picture())  # where it starts
    await svc.drain()
    assert await rows(db) == []
    # down in one picture, up in the next: a restart, not told
    svc.units(picture({"sshd.service": DOWN}))
    clock.tick(seconds=60)
    svc.units(picture())
    # down in two pictures: told once, with the time it was first seen
    clock.tick(seconds=60)
    first = clock.now
    svc.units(picture({"sshd.service": DOWN}))
    clock.tick(seconds=5)
    svc.units(picture({"sshd.service": DOWN}))  # a forced read right after: too soon
    await svc.drain()
    assert await rows(db) == []
    clock.tick(seconds=DOWN_CONFIRM.total_seconds())
    svc.units(picture({"sshd.service": DOWN}))
    clock.tick(seconds=60)
    svc.units(picture({"sshd.service": DOWN}))
    await svc.drain()
    (down,) = await rows(db)
    assert (down.kind, down.title, down.at, down.severity) == (
        "unit_down", "sshd.service is down", first, "alert"
    )  # fmt: skip
    assert down.detail == {"scope": "system", "unit": "sshd.service", "active": "failed",
                           "sub": "failed", "result": "exit-code", "description": None,
                           "down_s": None}  # fmt: skip
    clock.tick(seconds=60)
    svc.units(picture())
    await svc.drain()
    up = (await rows(db))[-1]
    assert (up.kind, up.title) == ("unit_up", "sshd.service is running again")
    assert up.detail["down_s"] == int((clock.now - first).total_seconds())


@pg
async def test_failed_units_and_a_scope_that_does_not_answer(
    db: async_sessionmaker[AsyncSession], helper: FakeHelper
) -> None:
    svc, clock, _ = service(db, helper)
    unit = {"unit": "delve-failtest.service", "sub": "failed",
            "description": "[systemd-run] /usr/bin/false"}  # fmt: skip
    svc.units(picture(failed=[]))
    svc.units(picture(failed=[unit]))
    svc.units(picture(failed=[unit]))
    # a watched unit in the failed list is its own row's business
    svc.units(picture(failed=[unit, {"unit": "sshd.service", "sub": "failed"}]))
    svc.units(picture(failed=[]))
    clock.tick(minutes=1)
    svc.units(picture(failed=[unit]))  # failed again: told again
    await svc.drain()
    got = await rows(db)
    assert [(r.kind, r.title) for r in got] == [
        ("unit_failed", "delve-failtest.service failed")
    ] * 2
    # a manager that does not answer changes nothing, and is no news when it is back
    broken = picture()
    for scope in broken["scopes"]:
        scope.update(error="Failed to connect to bus", watched=[], failed=[])
    svc.units(broken)
    svc.units(picture(failed=[unit]))
    # a unit that was already down or failed at the first picture is not told
    late, _, _ = service(db, helper)
    late.units(picture({"sshd.service": DOWN}, failed=[unit]))
    late.units(picture({"sshd.service": DOWN}, failed=[unit]))
    await svc.drain()
    await late.drain()
    assert len(await rows(db)) == 2
    late.units(picture(failed=[unit]))  # but its return is
    await late.drain()
    assert [r.title for r in await rows(db) if r.kind == "unit_up"] == [
        "sshd.service is running again"
    ]


@pg
async def test_what_an_app_did_to_llama_is_told_once(
    db: async_sessionmaker[AsyncSession], helper: FakeHelper
) -> None:
    svc, clock, _ = service(db, helper)
    svc.units(picture())
    svc.llama("llama_stop", by="Pixel")
    clock.tick(seconds=60)
    svc.units(picture({"llama-server.service": {"active": "inactive", "sub": "dead"}}))
    clock.tick(hours=3)
    svc.llama("llama_start", by="Pixel")
    clock.tick(seconds=60)
    svc.units(picture())
    await svc.drain()
    assert [r.kind for r in await rows(db)] == ["llama_stop", "llama_start"]
    # long after: it stops by itself - that is the unit's news
    clock.tick(seconds=LLAMA_QUIET.total_seconds() + 1)
    svc.units(picture({"llama-server.service": DOWN}))
    clock.tick(seconds=60)
    svc.units(picture({"llama-server.service": DOWN}))
    await svc.drain()
    last = (await rows(db))[-1]
    assert (last.kind, last.subtitle) == ("unit_down", "Desktop user · failed")


@pg
async def test_the_machine_service_tells_the_units(
    db: async_sessionmaker[AsyncSession], helper: FakeHelper
) -> None:
    svc, _clock, _ = service(db, helper)
    machine = MachineService(None, HelperClient(helper.path))
    machine.on_units = svc.units
    await machine.refresh(force=True)
    helper.units["scopes"][0]["failed"] = [{"unit": "delve-failtest.service", "sub": "failed",
                                            "description": "d"}]  # fmt: skip
    await machine.refresh(force=True)
    helper.fail["units.status"] = ("failed", "no")
    await machine.refresh(force=True)  # an answer that failed is not a picture
    await svc.drain()
    assert [r.kind for r in await rows(db)] == ["unit_failed"]


@pg
async def test_failed_runs_and_missed_schedules(
    db: async_sessionmaker[AsyncSession], helper: FakeHelper
) -> None:
    svc, _clock, hub = service(db, helper)
    hub.add_listener(svc.listener)
    async with db() as s:
        s.add(Conversation(id="c1", title="Water level"))
        await s.flush()
        s.add(Run(run_id="run_1", conversation_id="c1", idempotency_key=uuid.uuid4(),
                  status="failed", input="x", origin="schedule"))  # fmt: skip
        await s.commit()
    done = {"run_id": "run_1", "conversation_id": "c1", "usage": None}
    hub.publish("run.finished", {**done, "status": "completed", "error": None})
    hub.publish("run.finished", {**done, "status": "cancelled", "error": None})
    hub.publish("run.finished", {**done, "status": "failed", "error": "hermes_unavailable"})
    hub.publish("run.finished", {**done, "status": "failed", "error": "hermes_unavailable"})
    await svc.drain()
    (run,) = await rows(db)
    assert (run.kind, run.subtitle) == ("run_failed", "Water level · hermes_unavailable")
    assert run.detail == {"run_id": "run_1", "conversation_id": "c1",
                          "error": "hermes_unavailable", "origin": "schedule"}  # fmt: skip
    due = NOW - timedelta(hours=2)
    svc.missed({"id": "s1", "name": "Morning brief", "kind": "brief", "next_run_at": "x"}, due)
    svc.missed({"id": "s1", "name": "Morning brief", "kind": "brief", "next_run_at": "y"}, due)
    await svc.drain()
    got = await rows(db)
    assert [r.kind for r in got] == ["schedule_missed", "run_failed"]  # by when it happened
    assert got[0].at == due


@pg
async def test_list_pages_filter_and_cleanup(
    db: async_sessionmaker[AsyncSession], helper: FakeHelper
) -> None:
    svc, _clock, _ = service(db, helper, retention_days=90)
    entries = [
        Entry("backend_start", NOW - timedelta(minutes=n), f"s{n}", f"start {n}") for n in range(5)
    ]
    entries += [e for e in map(packages_entry, TXS) if e is not None]
    entries.append(Entry("boot", NOW - timedelta(days=100), "old", "old boot"))
    # two rows of the same moment keep one order
    entries.append(llama_entry("llama_stop", NOW - timedelta(minutes=2), by="a"))
    assert await svc.write(entries) == len(entries)
    assert await svc.write(entries) == 0  # the same rows again
    page = await svc.list(limit=4)
    assert [r["title"] for r in page["data"]] == [
        "start 0", "start 1", "llama-server stopped", "start 2"
    ]  # fmt: skip
    assert page["more"] is True
    assert set(page["data"][0]) == {"id", "at", "kind", "category", "severity", "title",
                                    "subtitle", "detail"}  # fmt: skip
    seen = [r["id"] for r in page["data"]]
    while page["more"]:
        page = await svc.list(limit=4, before=page["data"][-1]["id"])
        seen += [r["id"] for r in page["data"]]
    assert len(seen) == len(set(seen)) == len(entries)
    packages = await svc.list(category="packages")
    assert len(packages["data"]) == 5 and packages["more"] is False
    assert all("packages" not in r["detail"] for r in packages["data"])
    assert packages["data"][-1]["detail"]["upgraded"] == 3
    whole = await svc.get(packages["data"][-1]["id"])
    assert [p["name"] for p in whole["detail"]["packages"]][:2] == ["linux", "nvidia-open"]
    with pytest.raises(TimelineError) as exc:
        await svc.get(10_000)
    assert (exc.value.status, exc.value.code) == (404, "event_not_found")
    with pytest.raises(TimelineError):
        await svc.list(before=10_000)
    await svc.cleanup()
    assert "old boot" not in [r.title for r in await rows(db)]
    assert len(await rows(db)) == len(entries) - 1


@pg
async def test_poll_goes_on_when_a_step_fails(
    db: async_sessionmaker[AsyncSession], helper: FakeHelper
) -> None:
    svc, _clock, _ = service(db, helper)
    helper.fail["pacman.log"] = ("failed", "no")
    await svc.poll()
    await svc.poll()
    assert svc.passes == 2
    assert helper.calls.count("agent.incidents") == 1  # every third pass


# --- the routes ---------------------------------------------------------------------------


@pytest.fixture
def client(
    env: pytest.MonkeyPatch,
    migrated_url: str,
    db: async_sessionmaker[AsyncSession],  # emptied before the app writes its start
    helper: FakeHelper,
) -> Iterator[tuple[TestClient, FakeHelper]]:
    fl = FakeLlama()
    env.setenv("DELVE_DATABASE_URL", migrated_url)
    env.setenv("HERMES_API_KEY", "fake-key")
    env.setenv("DELVE_HELPER_SOCKET", str(helper.path))
    env.setenv("DELVE_TIMELINE_POLL_S", "3600")
    env.setenv("DELVE_TIMELINE_BACKFILL_DAYS", "3650")  # the samples have fixed dates
    env.setenv("DELVE_MACHINE_POLL_S", "3600")
    app = create_app(
        Settings(),  # type: ignore[call-arg]
        hermes_transport=StreamingASGITransport(FakeHermes().app),
        llama_transport=StreamingASGITransport(fl.app),
        timing=FAST,
    )
    with TestClient(app) as c:
        yield c, helper


def wait_for(c: TestClient, token: str, kinds: set[str]) -> list[dict[str, Any]]:
    import time

    deadline = time.monotonic() + 10
    while True:
        data: list[dict[str, Any]] = c.get(
            "/api/v1/timeline", params={"limit": 200}, headers=auth(token)
        ).json()["data"]
        if kinds <= {r["kind"] for r in data} or time.monotonic() > deadline:
            return data
        time.sleep(0.05)


@pg
def test_api_timeline(client: tuple[TestClient, FakeHelper], token: str) -> None:
    c, _ = client
    assert c.get("/api/v1/timeline").status_code == 401
    data = wait_for(c, token, {"boot", "backend_start", "packages"})
    kinds = [r["kind"] for r in data]
    assert kinds.count("boot") == 1 and kinds.count("backend_start") == 1
    assert kinds.count("packages") == 5
    r = c.get("/api/v1/timeline", params={"category": "packages", "limit": 2}, headers=auth(token))
    body = r.json()
    assert (len(body["data"]), body["more"]) == (2, True)
    last = body["data"][-1]["id"]
    r = c.get("/api/v1/timeline", params={"category": "packages", "before": last},
              headers=auth(token))  # fmt: skip
    assert len(r.json()["data"]) == 3
    one = c.get(f"/api/v1/timeline/{last}", headers=auth(token))
    assert one.status_code == 200 and "packages" in one.json()["detail"]
    for path, params in (("/api/v1/timeline/999999", {}), ("/api/v1/timeline", {"before": 999999})):
        r = c.get(path, params=params, headers=auth(token))
        assert (r.status_code, r.json()["detail"]["code"]) == (404, "event_not_found")
    for params in ({"limit": 0}, {"limit": 201}, {"category": "other"}, {"before": 0}):
        assert c.get("/api/v1/timeline", params=params, headers=auth(token)).status_code == 422
    assert c.get("/api/v1/timeline/x", headers=auth(token)).status_code == 422
    # an app stops and starts llama-server: who did it is in the list
    r = c.post("/api/v1/system/llama", json={"action": "stop"}, headers=auth(token))
    assert r.status_code == 200, r.text
    data = wait_for(c, token, {"llama_stop"})
    stop = next(r for r in data if r["kind"] == "llama_stop")
    assert (stop["category"], stop["subtitle"], stop["detail"]["by"]) == (
        "llama",
        "by pixel",
        "pixel",
    )


def test_the_cli_knows_the_verb() -> None:
    assert "pacman.log" in cli.HELPER_VERBS and "pacman.log" in cli.ARG_VERBS
