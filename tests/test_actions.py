"""The quick actions and the report after a boot (C4, API 32): what a row says (pure), the
service through the fake helper (refusals, the queue, the timeline, the SMART wait), the
report once per boot, the routes. W2 (API 34): the power-off and the waker's follow-ups,
the reboot and the power-off refusing each other, the boot after a wake, telling a
power-off apart while the backend stops."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve import cli, protocol
from delve.actions import (
    BOOT_KEY,
    NAMES,
    STATE_KEY,
    TZ,
    ActionError,
    ActionService,
    BootReport,
    action_entry,
    boot_report_entry,
    duration_text,
    powering_off,
    size_text,
)
from delve.app import create_app
from delve.config import Settings
from delve.db.models import SystemState, TimelineEvent
from delve.llama import LlamaClient
from delve.machine import MachineService
from delve.system import HelperClient
from delve.timeline import KINDS, TimelineService
from delve.waker import WakerClient

from .fake_helper import FakeHelper
from .fake_hermes import FakeHermes, StreamingASGITransport
from .fake_llama import FakeLlama
from .harness import FAST, Harness
from .test_api import auth
from .test_waker import TOKEN, FakeWaker

pg = pytest.mark.pg

T = datetime(2026, 12, 8, 17, 0, tzinfo=UTC)
BOOT = "8ea7721c-4790-4a12-a981-b52a87f45566"


# --- what a row says ----------------------------------------------------------------------


def test_texts() -> None:
    assert [size_text(n) for n in (0, 900, 18 * 1024, 2265595166, 150 * 2**20)] == [
        "0 B", "900 B", "18.0 KiB", "2.1 GiB", "150 MiB",
    ]  # fmt: skip
    assert [duration_text(s) for s in (0, 42.4, 60, 102, 3600)] == [
        "0 s", "42 s", "1 min", "1 min 42 s", "60 min",
    ]  # fmt: skip


def test_action_rows() -> None:
    assert KINDS["action"] == KINDS["boot_report"] == "system"
    e = action_entry("pacman_cache", T, "pixel", "ok",
                     detail={"removed": 143, "bytes": 2265595166, "left": 0})  # fmt: skip
    assert (e.kind, e.title, e.subtitle, e.severity) == (
        "action", "Package cache cleaned", "143 packages · 2.1 GiB freed · by pixel", "info",
    )  # fmt: skip
    assert e.detail == {"action": "pacman_cache", "by": "pixel", "result": "ok", "error": None,
                        "removed": 143, "bytes": 2265595166, "left": 0}  # fmt: skip
    assert e.ref == f"pacman_cache:{T.isoformat()}"
    nothing = action_entry("pacman_cache", T, None, "ok", detail={"removed": 0})
    assert (nothing.title, nothing.subtitle) == ("Package cache: nothing to remove", None)
    reboot = action_entry("reboot", T, "pixel", "ok", detail={"in_s": 10})
    assert (reboot.title, reboot.subtitle) == ("Reboot asked", "in 10 s · by pixel")
    again = action_entry("reboot", T, "pixel", "ok", detail={"in_s": None, "already": True})
    assert again.subtitle == "already on its way · by pixel"
    off = action_entry("poweroff", T, "pixel", "ok",
                       detail={"in_s": 10, "wake_cancel": "ok", "cancelled": 2})  # fmt: skip
    assert (off.title, off.subtitle, off.severity) == (
        "Power off asked", "in 10 s · by pixel", "info",
    )  # fmt: skip
    assert off.detail["wake_cancel"] == "ok" and off.detail["cancelled"] == 2
    unsure = action_entry("poweroff", T, "pixel", "ok",
                          detail={"in_s": 10, "wake_cancel": "failed"})  # fmt: skip
    assert (unsure.subtitle, unsure.severity) == (
        "in 10 s · the waker did not answer · by pixel", "warn",
    )  # fmt: skip
    failed = action_entry("hermes_restart", T, "pixel", "failed", error="Failed to connect")
    assert (failed.title, failed.subtitle, failed.severity) == (
        "Hermes restart failed", "Failed to connect · by pixel", "warn",
    )  # fmt: skip
    for name, title in (("hermes_restart", "Hermes restarted"),
                        ("smart_refresh", "SMART check started"),
                        ("updates_check", "Update check started"),
                        ("water_level", "Water level check started")):  # fmt: skip
        assert action_entry(name, T, None, "ok").title == title


def test_boot_report_rows() -> None:
    booted = T - timedelta(minutes=3)
    asked = booted - timedelta(seconds=40)
    ok = boot_report_entry(T, BOOT, booted, llama_s=72.0, llama_wanted=True, hermes_s=102.4,
                           failed=[], asked_by="pixel", asked_at=asked)  # fmt: skip
    assert (ok.kind, ok.ref, ok.severity) == ("boot_report", BOOT, "info")
    assert ok.title == "The machine is back · ready in 1 min 42 s"
    assert ok.subtitle == "llama-server 1 min 12 s · Hermes 1 min 42 s · asked by pixel"
    assert ok.detail["llama_s"] == 72 and ok.detail["hermes_s"] == 102
    failed = boot_report_entry(T, BOOT, booted, llama_s=60.0, llama_wanted=True, hermes_s=80.0,
                               failed=["lcd-screen.service", "x.service"])  # fmt: skip
    assert (failed.title, failed.severity) == ("The machine is back · 2 failed units", "warn")
    down = boot_report_entry(T, BOOT, booted, llama_s=None, llama_wanted=True, hermes_s=None,
                             failed=[])  # fmt: skip
    assert down.title == "The machine is back · llama-server and Hermes not up"
    stopped = boot_report_entry(T, BOOT, booted, llama_s=None, llama_wanted=False, hermes_s=40.0,
                                failed=[])  # fmt: skip
    assert (stopped.title, stopped.subtitle) == (
        "The machine is back · ready in 40 s", "llama-server stopped · Hermes 40 s",
    )  # fmt: skip
    # W2: woken by the waker 20 s before the boot (16:56:40 UTC; Budapest is UTC+1 here)
    woken = boot_report_entry(T, BOOT, booted, llama_s=72.0, llama_wanted=True, hermes_s=102.4,
                              failed=[], woken_at=booted - timedelta(seconds=20),
                              woken_by="akos@github")  # fmt: skip
    assert woken.subtitle == "llama-server 1 min 12 s · Hermes 1 min 42 s · woken remotely at 17:56"
    assert woken.detail["woken_at"] == "2026-12-08T16:56:40+00:00"
    assert woken.detail["woken_by"] == "akos@github"
    assert ok.detail["woken_at"] is None and ok.detail["woken_by"] is None


def test_the_cli_knows_the_verbs() -> None:
    for verb in ("hermes.restart", "smart.refresh", "pacman.cache_status",
                 "pacman.cache_clean", "host.reboot", "host.poweroff"):  # fmt: skip
        assert verb in cli.HELPER_VERBS and verb not in cli.ARG_VERBS


def test_the_event() -> None:
    assert protocol.check_event("actions.updated", {"name": "reboot", "updated_at": "t"}) is None


# --- the service ---------------------------------------------------------------------------


@pytest.fixture
def helper() -> Iterator[FakeHelper]:
    fake = FakeHelper().start()
    try:
        yield fake
    finally:
        fake.stop()


class Env:
    def __init__(self, h: Harness, helper: FakeHelper, **kw: Any) -> None:
        self.h, self.helper = h, helper
        hc = HelperClient(helper.path)
        self.timeline = TimelineService(h.db, h.hub, hc, poll_s=0)
        self.machine = MachineService(h.hub, hc, units_s=0, disks_s=0, errors_s=0)
        self.svc = ActionService(
            h.db, h.hub, hc, h.mgr, h.hermes, machine=self.machine,
            write=self.timeline.write, smart_poll_s=0.05, hermes_back_s=0.2,
            reboot_give_up_s=0.3, **kw,
        )  # fmt: skip

    async def rows(self) -> list[TimelineEvent]:
        async with self.h.db() as s:
            q = select(TimelineEvent).where(TimelineEvent.kind == "action")
            return list((await s.execute(q.order_by(TimelineEvent.id))).scalars())

    def updates(self) -> list[str]:
        return [e.data["name"] for e in self.h.hub.since(0) or [] if e.type == "actions.updated"]


@pytest.fixture
async def env_(h: Harness, helper: FakeHelper) -> Any:
    e = Env(h, helper)
    try:
        yield e
    finally:
        await e.svc.close()


async def active_run(h: Harness) -> str:
    h.fake.enqueue("protocol/f", pause_before_seq=1)
    await h.mgr.start()
    await h.send("sleep 60")
    async with asyncio.timeout(5):
        while not (h.mgr.active_run_id or "").startswith("run_"):  # noqa: ASYNC110
            await asyncio.sleep(0.01)
    return str(h.mgr.active_run_id)


@pg
async def test_list_and_last(env_: Env) -> None:
    out = await env_.svc.list()
    assert [a["name"] for a in out["data"]] == list(NAMES)
    assert all(a["last"] is None and a["running"] is False for a in out["data"])
    assert out["runs"] == {"active": 0, "queued": 0} and out["jobs"] == 0
    row = await env_.svc.run("pacman_cache", by="pixel")
    assert row["last"]["result"] == "ok" and row["last"]["by"] == "pixel"
    assert row["last"]["detail"] == {"removed": 143, "bytes": 2265595166, "left": 0}
    assert env_.updates() == ["pacman_cache", "pacman_cache"]  # running, then done
    # kept: a new service (a restart) reads it back
    again = ActionService(env_.h.db, env_.h.hub, HelperClient(env_.helper.path), env_.h.mgr,
                          env_.h.hermes)  # fmt: skip
    last = {a["name"]: a["last"] for a in (await again.list())["data"]}
    assert last["pacman_cache"]["result"] == "ok" and last["reboot"] is None
    rows = await env_.rows()
    assert [(r.title, r.subtitle) for r in rows] == [
        ("Package cache cleaned", "143 packages · 2.1 GiB freed · by pixel"),
    ]


@pg
async def test_preview(env_: Env) -> None:
    one = await env_.svc.get("pacman_cache")
    assert one["preview"] == {"packages": 143, "bytes": 2265595166, "keep": 2, "busy": False}
    assert (await env_.svc.get("reboot"))["preview"] is None
    env_.helper.fail["pacman.cache_status"] = ("failed", "paccache: unexpected output")
    assert (await env_.svc.get("pacman_cache"))["preview"] is None
    with pytest.raises(ActionError) as exc:
        await env_.svc.get("rm -rf")
    assert (exc.value.status, exc.value.code) == (404, "action_not_found")


@pg
async def test_refusals(env_: Env) -> None:
    async def code(name: str, **kw: Any) -> tuple[int, str]:
        with pytest.raises(ActionError) as exc:
            await env_.svc.run(name, by="pixel", **kw)
        return exc.value.status, exc.value.code

    env_.helper.pacman_busy = True
    assert await code("pacman_cache") == (409, "busy")
    assert await code("reboot") == (409, "busy")
    assert await code("poweroff") == (409, "busy")
    assert not env_.h.mgr.held  # given back when the reboot was refused
    env_.helper.pacman_busy = False
    assert await code("updates_check") == (409, "job_missing")
    env_.helper.fail["hermes.restart"] = ("unknown_verb", "unknown verb")
    assert await code("hermes_restart") == (501, "not_supported")
    env_.helper.fail["smart.refresh"] = ("unit_not_found", "delve-smart.service is not installed")
    assert await code("smart_refresh") == (409, "not_installed")
    assert await env_.rows() == []  # nothing happened, nothing written
    env_.helper.fail["hermes.restart"] = ("failed", "Failed to connect to bus")
    assert await code("hermes_restart") == (502, "helper_failed")
    rows = await env_.rows()
    assert [(r.title, r.severity) for r in rows] == [("Hermes restart failed", "warn")]
    last = {a["name"]: a["last"] for a in (await env_.svc.list())["data"]}
    assert (last["hermes_restart"]["result"], last["hermes_restart"]["error"]) == (
        "failed", "Failed to connect to bus",
    )  # fmt: skip
    assert await code("other") == (404, "action_not_found")


@pg
async def test_one_at_a_time(env_: Env) -> None:
    env_.helper.silent.add("pacman.cache_clean")  # it does not answer for a while
    first = asyncio.create_task(env_.svc.run("pacman_cache", by="pixel"))
    async with asyncio.timeout(5):
        while not (await env_.svc.list())["data"][2]["running"]:  # noqa: ASYNC110
            await asyncio.sleep(0.01)
    with pytest.raises(ActionError) as exc:
        await env_.svc.run("pacman_cache", by="pixel")
    assert exc.value.code == "in_progress"
    first.cancel()
    with pytest.raises((asyncio.CancelledError, ActionError)):
        await first


@pg
async def test_cron_jobs(env_: Env) -> None:
    env_.helper.jobs = [{"id": "5a1f0c2e9b44", "name": "arch-updates"},
                        {"id": "c4d09b7e1cd7", "name": "balaton-water"}]  # fmt: skip
    row = await env_.svc.run("water_level", by="pixel")
    assert (row["last"]["result"], row["last"]["detail"]) == ("started", {"job": "balaton-water"})
    await env_.svc.run("updates_check", by="pixel")
    assert [c for c in env_.helper.calls if c.startswith("agent.cron.run")] == [
        "agent.cron.run c4d09b7e1cd7", "agent.cron.run 5a1f0c2e9b44",
    ]  # fmt: skip
    assert [r.title for r in await env_.rows()] == [
        "Water level check started", "Update check started",
    ]  # fmt: skip


@pg
async def test_smart_until_its_summary_is_new(env_: Env) -> None:
    row = await env_.svc.run("smart_refresh", by="pixel")
    assert row["last"]["result"] == "started"
    async with asyncio.timeout(5):
        while (await env_.svc.list())["data"][1]["last"]["result"] == "started":  # noqa: ASYNC110
            await asyncio.sleep(0.02)
    last = (await env_.svc.list())["data"][1]["last"]
    assert last["result"] == "ok" and last["detail"]["smart_at"].startswith("2026-")
    assert env_.machine.view()["disks"]["smart_at"] == last["detail"]["smart_at"]
    assert [r.title for r in await env_.rows()] == ["SMART check started"]  # one row


@pg
async def test_hermes_restart_and_the_queue(env_: Env) -> None:
    run = await active_run(env_.h)
    with pytest.raises(ActionError) as exc:
        await env_.svc.run("hermes_restart", by="pixel")
    assert exc.value.code == "run_active" and env_.h.mgr.active_run_id == run
    assert "hermes.restart" not in env_.helper.calls
    row = await env_.svc.run("hermes_restart", by="pixel", force=True)
    assert row["last"]["detail"] == {"stopped_run": run}
    assert env_.h.mgr.held  # until the gateway answers again
    async with asyncio.timeout(5):
        while env_.h.mgr.held:  # noqa: ASYNC110
            await asyncio.sleep(0.02)


@pg
async def test_reboot(env_: Env) -> None:
    row = await env_.svc.run("reboot", by="pixel")
    assert row["last"]["detail"] == {"in_s": 10, "already": False, "boot_id": BOOT,
                                     "stopped_run": None}  # fmt: skip
    assert env_.h.mgr.held  # nothing new starts before the machine goes down
    assert env_.helper.calls[-2:] == ["host.status", "host.reboot"]
    again = await env_.svc.run("reboot", by="pixel")
    assert again["last"]["detail"]["already"] is True
    assert [(r.title, r.subtitle) for r in await env_.rows()] == [
        ("Reboot asked", "in 10 s · by pixel"),
        ("Reboot asked", "already on its way · by pixel"),
    ]
    # the machine never went down: the queue goes on after a while - asked twice, the
    # second wait gives back what the queue was before the first (W2: not held for good)
    async with asyncio.timeout(5):
        while env_.h.mgr.held:  # noqa: ASYNC110
            await asyncio.sleep(0.02)


@pg
async def test_poweroff(h: Harness, helper: FakeHelper) -> None:
    fw, pushed = FakeWaker(), Pushed()
    waker = fw.client()
    e = Env(h, helper, waker=waker, power=pushed)
    try:
        assert "poweroff" in [a["name"] for a in (await e.svc.list())["data"]]
        row = await e.svc.run("poweroff", by="pixel")
        assert row["last"]["detail"] == {
            "in_s": 10, "already": False, "boot_id": BOOT, "stopped_run": None,
            "wake_cancel": "ok", "cancelled": 2,
        }  # fmt: skip
        assert helper.calls[-2:] == ["host.status", "host.poweroff"]
        (req,) = fw.requests  # the follow-ups stop first
        assert (req.method, req.url.path) == ("POST", "/api/v1/wake/cancel")
        assert req.headers["authorization"] == f"Bearer {TOKEN}"
        assert [c["in_s"] for c in pushed.calls] == [10] and "at" in pushed.calls[0]
        assert e.svc.told_down and h.mgr.held
        # the reboot is refused while the power-off waits; the queue stays held
        with pytest.raises(ActionError) as exc:
            await e.svc.run("reboot", by="pixel")
        assert (exc.value.status, exc.value.code, exc.value.message) == (
            409, "going_down", "a power-off is on its way",
        )  # fmt: skip
        assert h.mgr.held
        again = await e.svc.run("poweroff", by="pixel")
        assert again["last"]["detail"]["already"] is True
        assert [(r.title, r.subtitle, r.severity) for r in await e.rows()] == [
            ("Power off asked", "in 10 s · by pixel", "info"),
            ("Power off asked", "already on its way · by pixel", "info"),
        ]
        async with asyncio.timeout(5):  # it never went down: the queue goes on
            while h.mgr.held:  # noqa: ASYNC110
                await asyncio.sleep(0.02)
    finally:
        await e.svc.close()
        await waker.aclose()


@pg
async def test_poweroff_without_the_waker(h: Harness, helper: FakeHelper) -> None:
    fw, pushed = FakeWaker(), Pushed()
    fw.status = 502  # tailscale serve answers, the waker behind it does not
    waker = fw.client()
    e = Env(h, helper, waker=waker, power=pushed)
    try:
        run = await active_run(h)
        with pytest.raises(ActionError) as exc:
            await e.svc.run("poweroff", by="pixel")
        assert exc.value.code == "run_active" and fw.requests == []  # nothing done yet
        row = await e.svc.run("poweroff", by="pixel", force=True)
        detail = row["last"]["detail"]
        assert (detail["wake_cancel"], detail["cancelled"], detail["stopped_run"]) == (
            "failed", None, run,
        )  # fmt: skip
        assert "host.poweroff" in helper.calls and len(pushed.calls) == 1  # all the same
        (r,) = await e.rows()
        assert (r.subtitle, r.severity) == ("in 10 s · the waker did not answer · by pixel",
                                            "warn")  # fmt: skip
    finally:
        await e.svc.close()
        await waker.aclose()
    # no waker set up, no push: the power-off alone
    helper.poweroffs = 0
    async with asyncio.timeout(5):  # the stopped run has ended
        while h.mgr.active_run_id is not None:  # noqa: ASYNC110
            await asyncio.sleep(0.02)
    plain = Env(h, helper)
    try:
        row = await plain.svc.run("poweroff", by="pixel")
        assert (row["last"]["detail"]["wake_cancel"], row["last"]["detail"]["cancelled"]) == (
            None, None,
        )  # fmt: skip
        assert not plain.svc.told_down
    finally:
        await plain.svc.close()


@pg
async def test_a_refused_power_off_leaves_the_reboots_hold(env_: Env) -> None:
    await env_.svc.run("reboot", by="pixel")
    with pytest.raises(ActionError) as exc:
        await env_.svc.run("poweroff", by="pixel")
    assert (exc.value.code, exc.value.message) == ("going_down", "a reboot is on its way")
    assert env_.h.mgr.held  # still the reboot's
    assert [r.title for r in await env_.rows()] == ["Reboot asked"]  # a refusal is no row
    async with asyncio.timeout(5):
        while env_.h.mgr.held:  # noqa: ASYNC110
            await asyncio.sleep(0.02)


def _systemctl(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, script: str) -> None:
    exe = tmp_path / "systemctl"
    exe.write_text(f"#!/bin/sh\n{script}\n")
    exe.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:/usr/bin:/bin")


async def test_powering_off(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    jobs = tmp_path / "jobs"
    _systemctl(tmp_path, monkeypatch, f'[ "$1 $2 $3" = "list-jobs --no-legend --no-pager" ] '
                                      f'&& cat "{jobs}"')  # fmt: skip
    for listing, answer in (
        ("1203 poweroff.target start waiting\n1250 delve-backend.service stop running\n", True),
        ("88 halt.target start waiting\n", True),
        ("1203 reboot.target start waiting\n1250 delve-backend.service stop running\n", False),
        ("9 kexec.target start waiting\n10 poweroff.target start waiting\n", False),
        ("", False),  # the backend restarting
    ):
        jobs.write_text(listing)
        assert await powering_off() is answer, listing
    _systemctl(tmp_path, monkeypatch, "sleep 5")
    assert await powering_off(timeout_s=0.2) is False
    monkeypatch.setenv("PATH", str(tmp_path / "nothing"))  # no systemctl at all
    assert await powering_off() is False


# --- after a boot ------------------------------------------------------------------------------


class Pushed:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def __call__(self, **kw: Any) -> None:
        self.calls.append(kw)


def report(h: Harness, helper: FakeHelper, llama: FakeLlama, now: datetime, *,
           wanted: bool = True, wait_s: float = 2.0,
           waker: WakerClient | None = None) -> tuple[BootReport, Pushed]:  # fmt: skip
    pushed = Pushed()
    timeline = TimelineService(h.db, h.hub, HelperClient(helper.path), poll_s=0)
    br = BootReport(
        h.db, HelperClient(helper.path),
        LlamaClient("http://llama", transport=StreamingASGITransport(llama.app)), h.hermes,
        llama_wanted=lambda: wanted, write=timeline.write, notify=pushed, waker=waker,
        wait_s=wait_s, poll_s=0.05, clock=lambda: now,
    )  # fmt: skip
    return br, pushed


async def state(db: async_sessionmaker[AsyncSession], key: str) -> dict[str, Any] | None:
    async with db() as s:
        row = await s.get(SystemState, key)
    return dict(row.value) if row is not None else None


@pg
async def test_boot_report_once_per_boot(h: Harness, helper: FakeHelper) -> None:
    booted = datetime.fromtimestamp(helper.host["booted_at"], UTC)
    now = booted + timedelta(minutes=2)
    fl = FakeLlama()
    # a reboot this phone asked for in the boot before
    async with h.db() as s:
        s.add(SystemState(key=STATE_KEY, value={"reboot": {
            "at": (booted - timedelta(seconds=30)).isoformat(), "by": "pixel", "result": "ok",
            "error": None, "detail": {"boot_id": "the-boot-before", "in_s": 10},
        }}))  # fmt: skip
        await s.commit()
    fw = FakeWaker()
    fw.last_wake_at = _z(booted - timedelta(seconds=10))
    waker = fw.client()
    br, pushed = report(h, helper, fl, now, waker=waker)
    entry = await br.report()
    await waker.aclose()
    assert entry is not None and entry.kind == "boot_report" and entry.ref == BOOT
    assert entry.detail["asked_by"] == "pixel"
    assert fw.requests == [] and entry.detail["woken_at"] is None  # the reboot explains it
    assert entry.detail["llama_s"] == entry.detail["hermes_s"] == 120  # seen at once
    assert entry.title.startswith("The machine is back")
    assert len(pushed.calls) == 1 and pushed.calls[0]["title"] == entry.title
    assert isinstance(pushed.calls[0]["event_id"], int)
    assert (await state(h.db, BOOT_KEY) or {}).get("boot_id") == BOOT
    # the backend starts again in the same boot: nothing more
    br2, pushed2 = report(h, helper, fl, now + timedelta(minutes=1))
    assert await br2.report() is None and pushed2.calls == []


@pg
async def test_boot_report_waits_and_tells_what_is_not_up(h: Harness, helper: FakeHelper) -> None:
    booted = datetime.fromtimestamp(helper.host["booted_at"], UTC)
    fl = FakeLlama()
    fl.health = "loading"  # the model never finishes loading here
    br, _ = report(h, helper, fl, booted + timedelta(minutes=1), wait_s=0.3)
    entry = await br.report()
    assert entry is not None and entry.detail["llama_s"] is None
    assert entry.title == "The machine is back · llama-server not up"
    assert entry.severity == "warn" and entry.detail["asked_by"] is None
    # stopped on purpose: not waited for, not missing
    helper.host["boot_id"] = "another-boot-0000-0000-000000000000"
    br2, _ = report(h, helper, fl, booted + timedelta(minutes=1), wanted=False, wait_s=5)
    stopped = await br2.report()
    assert stopped is not None and stopped.subtitle is not None
    assert stopped.subtitle.startswith("llama-server stopped")


def _z(ts: datetime) -> str:
    """As the waker writes its times."""
    return ts.astimezone(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


@pg
async def test_boot_report_after_a_wake(h: Harness, helper: FakeHelper) -> None:
    booted = datetime.fromtimestamp(helper.host["booted_at"], UTC)
    now = booted + timedelta(minutes=2)
    fw = FakeWaker()
    waker = fw.client()
    try:
        woke = booted - timedelta(seconds=12)
        fw.last_wake_at = _z(woke)
        br, pushed = report(h, helper, FakeLlama(), now, waker=waker)
        entry = await br.report()
        assert entry is not None and entry.subtitle is not None
        assert (entry.detail["woken_at"], entry.detail["woken_by"]) == (
            woke.isoformat(), "akos@github",
        )  # fmt: skip
        assert entry.subtitle.endswith(f"woken remotely at {woke.astimezone(TZ):%H:%M}")
        assert pushed.calls[0]["body"] == entry.subtitle
        # a wake an hour before, one long after the boot, or no waker: not woken
        for i, (last, status) in enumerate((
            (_z(booted - timedelta(hours=1)), 200),
            (_z(booted + timedelta(minutes=1)), 200),
            (None, 200),
            (_z(woke), 503),
        )):  # fmt: skip
            helper.host["boot_id"] = f"another-boot-{i:04d}-0000-0000-000000000000"
            fw.last_wake_at, fw.status = last, status
            br, _ = report(h, helper, FakeLlama(), now, waker=waker)
            other = await br.report()
            assert other is not None and other.detail["woken_at"] is None, (last, status)
    finally:
        await waker.aclose()


@pg
async def test_an_old_boot_is_not_told(h: Harness, helper: FakeHelper) -> None:
    booted = datetime.fromtimestamp(helper.host["booted_at"], UTC)
    br, pushed = report(h, helper, FakeLlama(), booted + timedelta(hours=5))
    assert await br.report() is None and pushed.calls == []
    assert (await state(h.db, BOOT_KEY) or {}) == {"boot_id": BOOT, "told": False}


# --- the routes ----------------------------------------------------------------------------


@pytest.fixture
def client(
    env: pytest.MonkeyPatch,
    migrated_url: str,
    db: async_sessionmaker[AsyncSession],
    helper: FakeHelper,
) -> Iterator[tuple[TestClient, FakeHelper]]:
    env.setenv("DELVE_DATABASE_URL", migrated_url)
    env.setenv("HERMES_API_KEY", "fake-key")
    env.setenv("DELVE_HELPER_SOCKET", str(helper.path))
    app = create_app(
        Settings(),  # type: ignore[call-arg]
        hermes_transport=StreamingASGITransport(FakeHermes().app),
        llama_transport=StreamingASGITransport(FakeLlama().app),
        timing=FAST,
    )
    with TestClient(app) as c:
        yield c, helper


@pg
def test_api_actions(client: tuple[TestClient, FakeHelper], token: str) -> None:
    c, helper = client
    assert c.get("/api/v1/actions").status_code == 401
    body = c.get("/api/v1/actions", headers=auth(token)).json()
    assert [a["name"] for a in body["data"]] == list(NAMES)
    assert set(body) == {"data", "runs", "jobs", "updated_at"}
    one = c.get("/api/v1/actions/pacman_cache", headers=auth(token)).json()
    assert one["preview"]["packages"] == 143
    r = c.post("/api/v1/actions/pacman_cache", headers=auth(token))
    assert r.status_code == 200, r.text
    assert r.json()["last"]["detail"]["removed"] == 143 and r.json()["last"]["by"] == "pixel"
    r = c.post("/api/v1/actions/reboot", json={"force": False}, headers=auth(token))
    assert r.status_code == 200 and r.json()["last"]["detail"]["in_s"] == 10
    helper.pacman_busy = True
    r = c.post("/api/v1/actions/pacman_cache", json={}, headers=auth(token))
    assert (r.status_code, r.json()["detail"]["code"]) == (409, "busy")
    for path, status in (("/api/v1/actions/nope", 404), ("/api/v1/actions/x/y", 404)):
        assert c.post(path, headers=auth(token)).status_code == status
    assert c.post("/api/v1/actions/reboot", json={"force": "yes"},
                  headers=auth(token)).status_code == 422  # fmt: skip
    assert c.post("/api/v1/actions/reboot", json={"now": True},
                  headers=auth(token)).status_code == 422  # fmt: skip
    helper.host["cpu_temp_c"] = 54.9
    deadline = time.monotonic() + 5  # a view of up to 2 s ago may come first
    while (cpu := c.get("/api/v1/system", headers=auth(token)).json()["cpu"]) != {
        "temp_c": 54.9
    } and time.monotonic() < deadline:
        time.sleep(0.1)
    assert cpu == {"temp_c": 54.9}
