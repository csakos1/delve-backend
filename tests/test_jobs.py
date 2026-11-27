"""Running commands (T6, API 25): the list in memory, what the apps see and when, the push
at the end, the two tokens' roles, and the routes through the real app."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve.auth import ROLE_DESK, create_device
from delve.events import EventHub
from delve.jobs import ENDED_KEEP_S, JOBS_MAX, STALE_S, JobsError, JobsService, check_settings

from .test_api import auth

T0 = 1_800_000_000.0


class Clock:
    def __init__(self) -> None:
        self.now = T0

    def __call__(self) -> float:
        return self.now


class Rig:
    def __init__(self) -> None:
        self.clock = Clock()
        self.hub = EventHub(validate=True)
        self.pushed: list[dict[str, Any]] = []
        self.jobs = JobsService(None, self.hub, push=self.pushed.append, clock=self.clock)
        self._seq = 0

    def events(self) -> list[dict[str, Any]]:
        """The `jobs.updated` events since the last call."""
        new = [e.data for e in self.hub.since(self._seq) or [] if e.type == "jobs.updated"]
        self._seq = self.hub.seq
        return new

    async def shown(self) -> list[dict[str, Any]]:
        return (await self.jobs.view())["data"]  # type: ignore[no-any-return]


def running(job: str = "4242-1", *, started: float = T0, **fields: Any) -> dict[str, Any]:
    return {
        "event": "running",
        "id": job,
        "command": "flutter test",
        "session": "delve-1",
        "window": "0",
        "terminal": "tmux",
        "tty": "pts/3",
        "cwd": "~/delve-app",
        "started_at": started,
        **fields,
    }


def done(job: str = "4242-1", *, started: float = T0, code: int = 0, took: float = 134.0,
         **fields: Any) -> dict[str, Any]:  # fmt: skip
    return {**running(job, started=started, **fields), "event": "done", "exit_code": code,
            "duration_s": took}  # fmt: skip


@pytest.fixture
def rig() -> Rig:
    return Rig()


# --- the list (no database) --------------------------------------------------------------


async def test_a_command_is_shown_once_it_ran_long_enough(rig: Rig) -> None:
    rig.clock.now = T0 + 10  # the hook reports after its floor of 10 seconds
    await rig.jobs.report(running())
    assert await rig.shown() == [] and rig.events() == []
    rig.clock.now = T0 + 15
    assert rig.jobs._sync() is not None  # what the ticker does
    (job,) = await rig.shown()
    assert job == {
        "id": "4242-1", "command": "flutter test", "session": "delve-1", "window": "0",
        "terminal": "tmux", "tty": "pts/3", "cwd": "~/delve-app",
        "started_at": "2027-01-15T08:00:00+00:00", "done": None, "total": None, "note": None,
        "progress_at": None, "eta_at": None,
    }  # fmt: skip
    assert rig.events() == [{"running": 1, "updated_at": "2027-01-15T08:00:15+00:00"}]
    # a heartbeat changes nothing the apps see
    rig.clock.now = T0 + 70
    await rig.jobs.report(running())
    assert rig.events() == []


async def test_the_end_is_pushed_and_the_command_leaves_the_list(rig: Rig) -> None:
    rig.clock.now = T0 + 30
    await rig.jobs.report(running())
    assert len(await rig.shown()) == 1 and rig.events()[-1]["running"] == 1
    rig.clock.now = T0 + 134
    await rig.jobs.report(done(code=1))
    assert await rig.shown() == [] and rig.events() == [
        {"running": 0, "updated_at": "2027-01-15T08:02:14+00:00"}
    ]
    assert rig.pushed == [
        {"id": "4242-1", "exit_code": 1, "duration_s": 134, "command": "flutter test",
         "session": "delve-1", "window": "0", "terminal": "tmux", "tty": "pts/3",
         "cwd": "~/delve-app", "note": None, "ended_at": "2027-01-15T08:02:14+00:00"}
    ]  # fmt: skip
    # a heartbeat that was on its way, and the end sent twice: nothing comes back
    await rig.jobs.report(running())
    await rig.jobs.report(done(code=1))
    assert await rig.shown() == [] and len(rig.pushed) == 1 and rig.events() == []
    rig.clock.now += ENDED_KEEP_S + 1
    await rig.jobs.report(running("4242-2", started=rig.clock.now - 20))
    assert [j["id"] for j in await rig.shown()] == ["4242-2"]


async def test_a_short_command_is_not_pushed_and_the_thresholds_are_settings(rig: Rig) -> None:
    rig.clock.now = T0 + 12
    await rig.jobs.report(done(took=12.0))  # the end may come without a `running` before it
    assert rig.pushed == [] and rig.events() == []
    await rig.jobs.update_settings({"notify_after_s": 10, "show_after_s": 30})
    await rig.jobs.report(done("4242-2", took=12.0, command="  make   -j8\n all "))
    assert [p["command"] for p in rig.pushed] == ["make -j8 all"]
    # shown later now
    await rig.jobs.report(running("4242-3", started=rig.clock.now - 20))
    assert await rig.shown() == []
    rig.clock.now += 10
    assert [j["id"] for j in await rig.shown()] == ["4242-3"]
    # and at once when the threshold comes down
    await rig.jobs.report(running("4242-4", started=rig.clock.now - 12))
    assert len(await rig.shown()) == 1
    rig.events()
    await rig.jobs.update_settings({"show_after_s": 10})
    assert len(await rig.shown()) == 2 and rig.events()[-1]["running"] == 2


async def test_a_command_ended_at_the_keyboard_is_not_pushed(rig: Rig) -> None:
    rig.clock.now = T0 + 60
    for i, code in enumerate((130, 148)):  # Ctrl+C, Ctrl+Z
        await rig.jobs.report(running(f"5-{i}"))
        await rig.jobs.report(done(f"5-{i}", took=60.0, code=code))
    assert rig.pushed == [] and await rig.shown() == []
    await rig.jobs.report(done("5-9", took=60.0, code=137))  # killed from elsewhere
    assert [p["exit_code"] for p in rig.pushed] == [137]


async def test_the_command_can_stay_out_of_the_push(rig: Rig) -> None:
    await rig.jobs.update_settings({"command_in_push": False})
    rig.clock.now = T0 + 60
    await rig.jobs.report(running())
    assert (await rig.shown())[0]["command"] == "flutter test"  # the apps still see it
    await rig.jobs.report(done(took=60.0))
    assert rig.pushed[0]["command"] is None and rig.pushed[0]["session"] == "delve-1"
    # typed with a leading space: the hook sends no text, outside tmux no session
    await rig.jobs.update_settings({"command_in_push": True})
    await rig.jobs.report(
        done("77-1", took=60.0, command=None, session=None, window=None, terminal="kitty")
    )
    assert rig.pushed[1]["command"] is None and rig.pushed[1]["session"] is None
    assert rig.pushed[1]["terminal"] == "kitty"


async def test_progress_and_the_time_left(rig: Rig) -> None:
    # the command reports before the hook did: kept, and joined when it is known
    rig.clock.now = T0 + 5
    await rig.jobs.report({"event": "progress", "id": "4242-1", "done": 10, "total": 120})
    assert await rig.shown() == []
    rig.clock.now = T0 + 20
    await rig.jobs.report(running())
    (job,) = await rig.shown()
    assert (job["done"], job["total"], job["note"]) == (10.0, 120.0, None)
    assert job["progress_at"] == "2027-01-15T08:00:05+00:00"
    # one reading: the pace since the start - 10 in 5 s, 110 to go
    assert job["eta_at"] == "2027-01-15T08:01:00+00:00"
    rig.events()
    # later readings: the pace since the first one - 30 in 60 s, 80 to go
    rig.clock.now = T0 + 65
    await rig.jobs.report(
        {"event": "progress", "id": "4242-1", "done": 40, "total": 120, "note": "qwen38  q6"}
    )
    (job,) = await rig.shown()
    assert (job["done"], job["note"]) == (40.0, "qwen38 q6")
    assert job["eta_at"] == "2027-01-15T08:03:45+00:00"
    assert rig.events() == [{"running": 1, "updated_at": "2027-01-15T08:01:05+00:00"}]
    # a note alone keeps the count; finished: nothing left to estimate
    await rig.jobs.report({"event": "progress", "id": "4242-1", "note": "writing the report"})
    (job,) = await rig.shown()
    assert (job["done"], job["note"]) == (40.0, "writing the report")
    rig.clock.now = T0 + 200
    await rig.jobs.report(running())  # the hook's heartbeat keeps it
    rig.clock.now = T0 + 300
    await rig.jobs.report({"event": "progress", "id": "4242-1", "done": 120, "total": 120})
    assert (await rig.shown())[0]["eta_at"] is None
    await rig.jobs.report(done(took=300.0))
    assert rig.pushed[0]["note"] == "writing the report"


async def test_progress_in_quick_succession_is_one_event_a_second(rig: Rig) -> None:
    rig.clock.now = T0 + 20
    await rig.jobs.report(running())
    rig.events()
    for i in range(1, 6):
        rig.clock.now += 0.1
        await rig.jobs.report({"event": "progress", "id": "4242-1", "done": i, "total": 100})
    assert len(rig.events()) <= 1
    rig.clock.now += 1.0
    assert rig.jobs._sync() is not None
    assert len(rig.events()) == 1 and (await rig.shown())[0]["done"] == 5.0


async def test_a_command_whose_shell_went_away_is_dropped(rig: Rig) -> None:
    rig.clock.now = T0 + 20
    await rig.jobs.report(running())
    await rig.jobs.report(running("4242-9", started=T0 + 1))
    rig.clock.now += 60
    await rig.jobs.report(running())  # only this one goes on
    rig.events()
    rig.clock.now += STALE_S - 30
    rig.jobs._sync()
    assert [j["id"] for j in await rig.shown()] == ["4242-1"]
    assert rig.events() == [{"running": 1, "updated_at": "2027-01-15T08:03:50+00:00"}]
    assert rig.pushed == []
    # never more than JOBS_MAX: the one heard of longest ago gives way
    for i in range(JOBS_MAX + 3):
        rig.clock.now += 0.01
        await rig.jobs.report(running(f"9-{i}", started=T0))
    assert len(await rig.shown()) == JOBS_MAX


def test_settings_are_checked() -> None:
    assert check_settings({"show_after_s": 10, "notify_after_s": 600}) == {
        "show_after_s": 10, "notify_after_s": 600,
    }  # fmt: skip
    for bad in ({"show_after_s": 9}, {"notify_after_s": 601}, {"show_after_s": 15.0},
                {"show_after_s": True}, {"command_in_push": 1}, {"other": 1}, []):  # fmt: skip
        with pytest.raises(JobsError):
            check_settings(bad)


# --- through the app ---------------------------------------------------------------------

pg = pytest.mark.pg


@pytest.fixture
async def desk_token(db: async_sessionmaker[AsyncSession]) -> AsyncIterator[str]:
    async with db() as s:
        _, tok = await create_device(s, "desk", role=ROLE_DESK)
        await s.commit()
    yield tok


@pg
def test_roles_and_the_round_trip(client: TestClient, token: str, desk_token: str) -> None:
    import time

    # the hook's route takes the agent's token only, the apps' routes an app's only
    assert client.post("/api/v1/desk/jobs", headers=auth(token), json=running()).status_code == 401
    assert client.post("/api/v1/desk/jobs", json=running()).status_code == 401
    for path in ("/api/v1/jobs", "/api/v1/jobs/settings"):
        assert client.get(path, headers=auth(desk_token)).status_code == 401, path
    r = client.patch("/api/v1/jobs/settings", headers=auth(desk_token), json={})
    assert r.status_code == 401

    assert client.get("/api/v1/jobs/settings", headers=auth(token)).json() == {
        "show_after_s": 15, "notify_after_s": 20, "command_in_push": True,
    }  # fmt: skip
    r = client.patch("/api/v1/jobs/settings", headers=auth(token), json={"notify_after_s": 45})
    assert r.status_code == 200 and r.json()["notify_after_s"] == 45
    assert client.get("/api/v1/jobs/settings", headers=auth(token)).json() == r.json()
    r = client.patch("/api/v1/jobs/settings", headers=auth(token), json={"notify_after_s": 5})
    assert r.status_code == 422 and r.json()["detail"]["code"] == "invalid_value"

    with client.websocket_connect("/api/v1/ws") as ws:
        ws.send_json({"type": "hello", "data": {"device_token": token}})
        assert ws.receive_json()["type"] == "hello.ok"
        started = time.time() - 60
        r = client.post(
            "/api/v1/desk/jobs", headers=auth(desk_token), json=running(started=started)
        )
        assert r.status_code == 200 and r.json() == {"ok": True}
        frame = ws.receive_json()
        assert frame["type"] == "jobs.updated" and frame["data"]["running"] == 1
        view = client.get("/api/v1/jobs", headers=auth(token)).json()
        assert [j["command"] for j in view["data"]] == ["flutter test"]
        assert view["updated_at"] == frame["data"]["updated_at"]
        r = client.post(
            "/api/v1/desk/jobs",
            headers=auth(desk_token),
            json={"event": "progress", "id": "4242-1", "done": 3, "total": 4, "note": "x"},
        )
        assert r.status_code == 200
        assert ws.receive_json()["type"] == "jobs.updated"
        (job,) = client.get("/api/v1/jobs", headers=auth(token)).json()["data"]
        assert (job["done"], job["total"], job["note"]) == (3.0, 4.0, "x")
        r = client.post(
            "/api/v1/desk/jobs", headers=auth(desk_token), json=done(started=started, took=60.0)
        )
        assert r.status_code == 200
        assert ws.receive_json()["data"]["running"] == 0
    assert client.get("/api/v1/jobs", headers=auth(token)).json()["data"] == []


@pg
def test_what_the_hook_may_send(client: TestClient, desk_token: str) -> None:
    def send(body: dict[str, Any]) -> int:
        return client.post("/api/v1/desk/jobs", headers=auth(desk_token), json=body).status_code

    assert send({"event": "running", "id": "4242-1", "started_at": T0}) == 200
    assert send({"event": "progress", "id": "4242-1", "note": "x"}) == 200
    for bad in (
        {"event": "running", "id": "4242-1"},  # no start
        {"event": "done", "id": "4242-1", "started_at": T0, "exit_code": 0},  # no duration
        {"event": "done", "id": "4242-1", "started_at": T0, "duration_s": 1},  # no exit code
        {"event": "progress", "id": "4242-1"},  # nothing to say
        {"event": "progress", "id": "4242-1", "total": 5},  # a total without a count
        {"event": "progress", "id": "4242-1", "done": 1, "total": 0},
        {"event": "running", "id": "a b", "started_at": T0},
        {"event": "running", "id": "4242-1", "started_at": T0, "other": 1},
        {"event": "stopped", "id": "4242-1", "started_at": T0},
        {"event": "running", "id": "4242-1", "started_at": T0, "command": "x" * 4001},
    ):
        assert send(bad) == 422, bad
