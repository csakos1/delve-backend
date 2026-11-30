"""Alerts (C3, API 28): the rules (pure), firing / escalating / resolving with their
durations and hysteresis, the first start, a restart, acknowledging, what is gathered from
the database, the pushes, the brief, the routes."""

from __future__ import annotations

import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve import protocol
from delve.alerts import (
    RULE_NAMES,
    RULES,
    STARTUP_GRACE,
    TARGETS,
    AlertError,
    AlertService,
    Facts,
    PushTrouble,
    Thresholds,
    disk_health,
    disk_space,
    duration,
    fs_health,
    gpu_hot,
    hermes_down,
    incident_open,
    level,
    llama_down,
    push_failing,
    runs_failing,
    unit_down,
    unit_failed,
)
from delve.app import create_app
from delve.brief import brief_payload, brief_severity
from delve.config import Settings
from delve.db.models import Alert, Conversation, PushLog, Run, SystemState
from delve.events import EventHub
from delve.machine import disks_out, errors_out, machine_out, units_out
from delve.push import Presence, PushService
from delve.timeline import Entry, TimelineService

from .fake_helper import FakeHelper
from .fake_hermes import FakeHermes, StreamingASGITransport, load_json
from .fake_llama import FakeLlama
from .harness import FAST
from .test_api import auth
from .test_push import FakeGoogle, _device, client_for

pg = pytest.mark.pg

R = load_json("system/helper-responses.json")
NOW = datetime(2026, 11, 30, 21, 0, tzinfo=UTC)
TH = Thresholds()


class Clock:
    def __init__(self) -> None:
        self.now = NOW

    def __call__(self) -> datetime:
        return self.now

    def tick(self, **kw: Any) -> None:
        self.now += timedelta(**kw)


def fs(mount: str, pct: float, *reasons: str, errors: int | None = None) -> dict[str, Any]:
    return {"mount": mount, "source": "/dev/nvme2n1p2", "used_pct": pct, "avail_bytes": 2.1e9,
            "reasons": list(reasons), "btrfs": {"errors": errors}}  # fmt: skip


def scope(name: str, watched: list[tuple[str, str]], failed: tuple[str, ...] = (), *,
          error: str | None = None) -> dict[str, Any]:  # fmt: skip
    return {
        "scope": name,
        "error": error,
        "watched": [
            {"unit": u, "state": st, "active": "failed", "sub": "failed"} for u, st in watched
        ],
        "failed": [{"unit": u, "description": f"{u} job"} for u in failed],
    }


def machine(
    filesystems: list[dict[str, Any]] | None = None,
    disks: list[dict[str, Any]] | None = None,
    scopes: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "units": {"error": None, "checked_at": "t", "scopes": scopes or []},
        "disks": {
            "error": None,
            "checked_at": "t",
            "filesystems": filesystems or [],
            "disks": disks or [],
        },
    }


def system(status: str = "running", *, intent: str | None = None,
           switch: str | None = None, hermes: str = "ok",
           gpus: list[tuple[int, float]] | None = None) -> dict[str, Any]:  # fmt: skip
    return {
        "llama": {
            "status": status,
            "intent": intent,
            "preset": "p",
            "switch": {"state": switch} if switch else None,
        },
        "hermes": {"status": hermes},
        "gpus": [{"index": i, "name": f"RTX {i}", "temp_c": t} for i, t in gpus or []],
    }


def keys(seen: Any) -> list[tuple[str, str]]:
    assert seen is not None
    return [(f.key, f.severity) for f in seen[0]]


# --- pure ---------------------------------------------------------------------------------


def test_rules_are_named_once_and_open_somewhere() -> None:
    assert len(set(RULE_NAMES)) == len(RULES) == 11
    assert {r.target for r in RULES} <= set(TARGETS)


def test_level_keeps_its_severity_a_margin_below() -> None:
    assert level(89.9, 90, 97, 2, None) is None
    assert level(90, 90, 97, 2, None) == "warn"
    assert level(88.5, 90, 97, 2, "warn") == "warn"
    assert level(87.9, 90, 97, 2, "warn") is None
    assert level(97, 90, 97, 2, "warn") == "alert"
    assert level(95.5, 90, 97, 2, "alert") == "alert"
    assert level(94.9, 90, 97, 2, "alert") == "warn"
    assert [duration(s) for s in (5, 600, 3600, 7500, 90_000, 172_800)] == [
        "1 min", "10 min", "1 h", "2 h 5 min", "1 d 1 h", "2 d",
    ]  # fmt: skip


def test_disk_rules() -> None:
    m = machine([fs("/", 93.94), fs("/boot", 23.6), fs("/data", 97.5)])
    seen = disk_space(Facts(machine=m), TH, {})
    assert keys(seen) == [("/", "warn"), ("/data", "alert")]
    assert seen is not None
    root = seen[0][0]
    assert (root.title, root.subtitle) == ("/ is 93.9 % full", "2.1 GB free · /dev/nvme2n1p2")
    assert root.resolved == "/ has room again" and root.detail["used_pct"] == 93.94
    assert keys(disk_space(Facts(machine=machine([fs("/", 89)])), TH, {"/": "warn"})) == [
        ("/", "warn")
    ]
    m = machine([fs("/", 50, "btrfs_errors", errors=4), fs("/home", 50, "metadata_low")])
    seen = fs_health(Facts(machine=m), TH, {})
    assert keys(seen) == [("/:btrfs_errors", "alert"), ("/home:metadata_low", "warn")]
    assert seen is not None and seen[0][0].title == "/: btrfs counted 4 errors"
    shelf = {"name": "sda", "mounted": False, "state": "alert", "reasons": ["pending_sectors"]}
    hot = {"name": "nvme0n1", "model": "990 PRO", "mounted": True, "state": "warn",
           "reasons": ["hot", "no_smart"]}  # fmt: skip
    seen = disk_health(Facts(machine=machine(disks=[shelf, hot])), TH, {})
    assert keys(seen) == [("nvme0n1", "warn")]
    assert seen is not None and seen[0][0].subtitle == "990 PRO · hot"
    # nothing read, or the helper failed: no verdict either way
    blank = {"disks": {"error": "helper_unavailable", "checked_at": "t"}}
    for rule in (disk_space, fs_health, disk_health):
        assert rule(Facts(), TH, {}) is None
        assert rule(Facts(machine=blank), TH, {}) is None


def test_the_real_machine_view_alerts_on_nothing() -> None:
    """The fixture: two broken disks on the shelf, everything else fine."""
    view = machine_out(
        units_out(R["units.status/ok"], None, 1.0),
        disks_out(R["disk.status/ok"], None, 1.0),
        errors_out(None, None, 1.0),
    )
    facts = Facts(machine=view)
    for rule in (disk_space, fs_health, disk_health, unit_down, unit_failed):
        assert keys(rule(facts, TH, {})) == []


def test_unit_rules() -> None:
    m = machine(scopes=[
        scope("system", [("sshd.service", "alert"), ("postgresql.service", "ok")], ("x.service",)),
        scope("operator", [("llama-server.service", "alert"), ("delve-desk.service", "alert")]),
        scope("agent", [("hermes-gateway.service", "alert")], ("hermes-gateway.service",)),
        scope("agent", [], error="timeout"),
    ])  # fmt: skip
    seen = unit_down(Facts(machine=m), TH, {})
    assert keys(seen) == [
        ("system:sshd.service", "alert"),
        ("operator:delve-desk.service", "alert"),
    ]
    assert seen is not None and seen[1] == frozenset({"agent:"})
    assert seen[0][0].subtitle == "System · failed"
    seen = unit_failed(Facts(machine=m), TH, {})
    assert keys(seen) == [("system:x.service", "warn")]
    assert seen is not None and seen[0][0].subtitle == "System · x.service job"
    bad = {"units": {"error": "helper_unavailable", "checked_at": "t"}}
    assert unit_down(Facts(machine=bad), TH, {}) is None
    assert unit_failed(Facts(), TH, {}) is None


def test_llama_and_hermes() -> None:
    def ll(**kw: Any) -> list[tuple[str, str]]:
        return keys(llama_down(Facts(system=system(**kw)), TH, {}))

    assert ll() == [] and ll(status="loading") == [] and ll(status="starting") == []
    assert ll(status="failed") == [("llama", "alert")]
    assert ll(status="stopped") == [("llama", "alert")]
    assert ll(status="stopped", intent="stopped") == []  # an app stopped it
    assert ll(status="stopped", switch="switching") == []
    assert ll(status="stopped", switch="down") == []  # the switch's push said it
    assert ll(status="down", switch="failed") == [("llama", "alert")]
    assert llama_down(Facts(), TH, {}) is None
    assert keys(hermes_down(Facts(system=system(hermes="down")), TH, {})) == [("hermes", "alert")]
    assert keys(hermes_down(Facts(system=system(hermes="degraded")), TH, {})) == []
    assert hermes_down(Facts(system=system(hermes="unknown")), TH, {}) is None


def test_gpu_hot() -> None:
    f = Facts(system=system(gpus=[(0, 60), (1, 86), (2, 91), (3, 81)]))
    seen = gpu_hot(f, TH, {"3": "warn"})
    assert keys(seen) == [("1", "warn"), ("2", "alert"), ("3", "warn")]
    assert seen is not None and (seen[0][0].title, seen[0][0].subtitle) == (
        "GPU 1 is at 86 °C", "RTX 1"
    )  # fmt: skip
    assert keys(gpu_hot(f, Thresholds(gpu_warn_c=95, gpu_alert_c=99), {})) == []
    nothing = system()
    nothing["gpus"] = None
    assert gpu_hot(Facts(system=nothing), TH, {}) is None


def test_incidents_runs_and_pushes() -> None:
    inc = {"a": {"state": "detected", "job": "balaton-water", "error": "URLError reset"},
           "b": {"state": "resolved", "job": "news"}}  # fmt: skip
    seen = incident_open(Facts(incidents=inc), TH, {})
    assert keys(seen) == [("a", "warn")]
    assert seen is not None and (seen[0][0].title, seen[0][0].subtitle) == (
        "balaton-water is failing", "URLError reset"
    )  # fmt: skip
    assert incident_open(Facts(), TH, {}) is None
    three = [("failed", "hermes_unavailable"), ("failed", None), ("failed", None)]
    seen = runs_failing(Facts(runs=three), TH, {})
    assert keys(seen) == [("runs", "warn")]
    assert seen is not None and seen[0][0].subtitle == "hermes_unavailable"
    assert keys(runs_failing(Facts(runs=three[:2]), TH, {})) == []
    assert keys(runs_failing(Facts(runs=[("completed", None), *three[:2]]), TH, {})) == []
    assert runs_failing(Facts(), TH, {}) is None
    trouble = PushTrouble("d1", "pixel", 4, NOW, "UNAVAILABLE")
    seen = push_failing(Facts(pushes=[trouble]), TH, {})
    assert keys(seen) == [("d1", "warn")]
    assert seen is not None and seen[0][0].subtitle == "4 failed · UNAVAILABLE"
    assert push_failing(Facts(), TH, {}) is None


def test_brief_severity_follows_the_alerts() -> None:
    base: dict[str, Any] = {"llama_state": "running", "hermes_state": "ok", "missing": [],
                            "machine": {"state": "warn"}, "open_incidents": 3}  # fmt: skip
    assert brief_severity({**base, "alerts": None}) == "warn"  # before C3
    assert brief_severity({**base, "alerts": {"firing": 0, "items": []}}) == "info"
    one = {"firing": 1, "items": [{"rule": "disk_space", "severity": "warn", "title": "t"}]}
    assert brief_severity({**base, "alerts": one}) == "warn"
    two = {"firing": 2, "items": [*one["items"], {"rule": "x", "severity": "alert", "title": "u"}]}
    assert brief_severity({**base, "alerts": two}) == "alert"
    assert brief_severity({**base, "alerts": {"firing": 0, "items": []},
                           "missing": ["water"]}) == "warn"  # fmt: skip
    assert brief_severity({**base, "alerts": {"firing": 0, "items": []},
                           "llama_state": "failed"}) == "alert"  # fmt: skip
    p = brief_payload(now=NOW, host=None, incidents=None, updates=None, water=None, system=None,
                      alerts=one)  # fmt: skip
    assert p["alerts"] == one


# --- the service --------------------------------------------------------------------------


class Rig:
    def __init__(self, db: async_sessionmaker[AsyncSession], **kw: Any) -> None:
        self.clock = Clock()
        self.hub = EventHub(validate=True)
        self.told: list[tuple[int, str]] = []
        self.rows: list[Entry] = []
        self.svc = AlertService(db, self.hub, notify=lambda i, c: self.told.append((i, c)),
                                record=self.rows.append, clock=self.clock, **kw)  # fmt: skip

    def updates(self) -> list[dict[str, Any]]:
        return [e.data for e in self.hub.since(0) or [] if e.type == "alerts.updated"]

    def changes(self) -> list[str]:
        return [c for _, c in self.told]


async def seen_before(db: async_sessionmaker[AsyncSession]) -> None:
    """Alerts ran on this database already: not the first start."""
    async with db() as s:
        s.add(SystemState(key="alerts", value={"since": "x"}))
        await s.commit()


async def alerts(db: async_sessionmaker[AsyncSession]) -> list[Alert]:
    async with db() as s:
        return list((await s.execute(select(Alert).order_by(Alert.id))).scalars())


@pg
async def test_fire_follow_escalate_and_resolve(db: async_sessionmaker[AsyncSession]) -> None:
    await seen_before(db)
    r = Rig(db)
    assert await r.svc.evaluate(Facts(machine=machine([fs("/", 93.94)]))) == 1
    (a,) = await alerts(db)
    assert (a.rule, a.key, a.severity, a.state, a.target) == (
        "disk_space", "/", "warn", "firing", "machine"
    )  # fmt: skip
    assert a.title == "/ is 93.9 % full" and a.notified_at == NOW and a.started_at == NOW
    assert r.told == [(a.id, "fired")]
    assert [(e.kind, e.ref, e.severity) for e in r.rows] == [
        ("alert_firing", f"{a.id}:warn", "warn")
    ]
    (u,) = r.updates()
    assert (u["firing"], u["unacked"], u["severity"]) == (1, 1, "warn")
    assert protocol.check_event("alerts.updated", u) is None
    # the same again: nothing; a new value: the title follows, nothing is said
    r.clock.tick(minutes=1)
    assert await r.svc.evaluate(Facts(machine=machine([fs("/", 93.94)]))) == 0
    assert len(r.updates()) == 1
    assert await r.svc.evaluate(Facts(machine=machine([fs("/", 94.2)]))) == 0
    assert (await alerts(db))[0].title == "/ is 94.2 % full" and len(r.told) == 1
    # worse: pushed again, a timeline row; back a little: still an alert; then a warning
    assert await r.svc.evaluate(Facts(machine=machine([fs("/", 97.1)]))) == 1
    assert r.changes() == ["fired", "escalated"] and r.rows[-1].ref == f"{a.id}:alert"
    await r.svc.evaluate(Facts(machine=machine([fs("/", 95.5)])))
    assert (await alerts(db))[0].severity == "alert"
    await r.svc.evaluate(Facts(machine=machine([fs("/", 93)])))
    assert (await alerts(db))[0].severity == "warn" and len(r.told) == 2
    # not read this time: it stays
    await r.svc.evaluate(Facts())
    assert (await alerts(db))[0].state == "firing"
    await r.svc.evaluate(Facts(machine=machine([fs("/", 88.5)])))
    assert (await alerts(db))[0].state == "firing"
    r.clock.tick(minutes=90)
    assert await r.svc.evaluate(Facts(machine=machine([fs("/", 80)]))) == 1
    (a,) = await alerts(db)
    assert (a.state, a.resolved_at) == ("resolved", r.clock.now)
    assert r.changes() == ["fired", "escalated", "resolved"]
    last = r.rows[-1]
    assert (last.kind, last.title, last.subtitle, last.severity) == (
        "alert_resolved", "/ has room again", "after 1 h 31 min", "info"
    )  # fmt: skip
    assert last.detail["duration_s"] == 91 * 60
    assert r.updates()[-1]["firing"] == 0 and r.updates()[-1]["severity"] == "ok"
    # it comes back: a new row
    await r.svc.evaluate(Facts(machine=machine([fs("/", 91)])))
    assert [x.state for x in await alerts(db)] == ["resolved", "firing"]


@pg
async def test_durations_grace_and_blind_scopes(db: async_sessionmaker[AsyncSession]) -> None:
    await seen_before(db)
    r = Rig(db)
    down = Facts(
        machine=machine(scopes=[scope("system", [("sshd.service", "alert")])]),
        system=system("failed"),
    )
    await r.svc.evaluate(down)
    r.clock.tick(minutes=3)
    assert await r.svc.evaluate(down) == 0  # down long enough, but the start is too near
    r.clock.tick(seconds=STARTUP_GRACE.total_seconds())
    assert await r.svc.evaluate(down) == 2
    got = await alerts(db)
    assert {(a.rule, a.key) for a in got} == {("unit_down", "system:sshd.service"),
                                               ("llama_down", "llama")}  # fmt: skip
    assert all(a.started_at == NOW for a in got)  # since they were first seen
    assert [e.detail["rule"] for e in r.rows] == ["llama_down"]  # the unit's row is C2's
    # the scope cannot be read: the unit's alert stays; llama-server runs: over after 1 min
    blind = Facts(machine=machine(scopes=[scope("system", [], error="timeout")]),
                  system=system())  # fmt: skip
    assert await r.svc.evaluate(blind) == 0
    r.clock.tick(seconds=61)
    assert await r.svc.evaluate(blind) == 1
    states = {a.rule: a.state for a in await alerts(db)}
    assert states == {"unit_down": "firing", "llama_down": "resolved"}
    # up, a dip, up again: the minute starts again after the dip
    up = Facts(machine=machine(scopes=[scope("system", [("sshd.service", "ok")])]))
    dip = Facts(machine=machine(scopes=[scope("system", [("sshd.service", "alert")])]))
    await r.svc.evaluate(up)
    r.clock.tick(seconds=30)
    await r.svc.evaluate(dip)
    r.clock.tick(seconds=31)
    assert await r.svc.evaluate(up) == 0
    r.clock.tick(seconds=61)
    assert await r.svc.evaluate(up) == 1
    assert r.changes().count("resolved") == 2


@pg
async def test_gpu_warns_then_alerts_and_an_ack_holds_until_it_is_worse(
    db: async_sessionmaker[AsyncSession],
) -> None:
    await seen_before(db)
    r = Rig(db)

    def hot(t: float) -> Facts:
        return Facts(system=system(gpus=[(1, t)]))

    await r.svc.evaluate(hot(86))
    r.clock.tick(minutes=4)
    assert await r.svc.evaluate(hot(87)) == 0
    r.clock.tick(minutes=1)
    assert await r.svc.evaluate(hot(87)) == 1
    (a,) = await alerts(db)
    assert (a.rule, a.severity, a.target) == ("gpu_hot", "warn", "system")
    acked = await r.svc.ack(a.id, by="pixel")
    assert (acked["acked_by"], acked["state"]) == ("pixel", "firing")
    assert r.changes() == ["fired", "acked"]
    assert r.updates()[-1]["unacked"] == 0
    assert (await r.svc.ack(a.id, by="other"))["acked_by"] == "pixel"  # as it is
    await r.svc.evaluate(hot(91))
    r.clock.tick(minutes=1)
    assert await r.svc.evaluate(hot(92)) == 0  # two minutes at 90 before it is an alert
    r.clock.tick(minutes=1)
    assert await r.svc.evaluate(hot(92)) == 1
    (a,) = await alerts(db)
    assert (a.severity, a.acked_at) == ("alert", None)
    assert r.changes() == ["fired", "acked", "escalated"]
    # cooling: below 85 - 5 for two minutes
    await r.svc.evaluate(hot(81))
    assert (await alerts(db))[0].severity == "warn"
    await r.svc.evaluate(hot(79))
    r.clock.tick(minutes=2)
    assert await r.svc.evaluate(hot(79)) == 1
    assert r.rows[-1].title == "GPU 1 cooled down"
    with pytest.raises(AlertError) as exc:
        await r.svc.ack(999_999, by="pixel")
    assert exc.value.code == "alert_not_found"
    assert (await r.svc.ack(a.id, by="pixel"))["state"] == "resolved"


@pg
async def test_the_first_start_lists_what_is_wrong_without_pushing(
    db: async_sessionmaker[AsyncSession],
) -> None:
    r = Rig(db)
    open_ = {"i1": {"state": "detected", "job": "balaton-water"}}
    wrong = Facts(machine=machine([fs("/", 93.9)]), incidents=open_)
    assert await r.svc.evaluate(wrong) == 2
    got = await alerts(db)
    assert {a.rule for a in got} == {"disk_space", "incident_open"}
    assert all(a.notified_at is None for a in got) and r.told == []
    assert [e.detail["rule"] for e in r.rows] == ["disk_space"]  # listed on the timeline
    async with db() as s:
        assert await s.get(SystemState, "alerts") is not None
    # a restart within the first ten minutes: still the first start's silence
    r.clock.tick(minutes=5)
    again = Rig(db)
    again.clock.now = r.clock.now
    await again.svc.evaluate(Facts(machine=machine([fs("/", 93.9)]), incidents={}))
    assert again.told == []  # the incident is over: resolved without a push
    # later a new one is pushed; the old one resolves without a push (it never was)
    again.clock.tick(minutes=6)
    third = Rig(db)
    third.clock.now = again.clock.now
    assert await third.svc.evaluate(Facts(machine=machine([fs("/", 50), fs("/home", 91)]))) == 2
    assert third.changes() == ["fired"]


@pg
async def test_a_restart_keeps_what_fires(db: async_sessionmaker[AsyncSession]) -> None:
    await seen_before(db)
    r = Rig(db)
    await r.svc.evaluate(Facts(machine=machine([fs("/", 93.9)])))
    again = Rig(db)
    again.clock.now = r.clock.now
    assert await again.svc.evaluate(Facts(machine=machine([fs("/", 93.9)]))) == 0
    assert again.told == [] and len(await alerts(db)) == 1
    assert (await again.svc.list())["firing"] == 1
    assert await again.svc.evaluate(Facts(machine=machine([fs("/", 70)]))) == 1
    assert again.changes() == ["resolved"]


@pg
async def test_list_order_summary_and_cleanup(db: async_sessionmaker[AsyncSession]) -> None:
    await seen_before(db)
    r = Rig(db, retention_days=90)
    await r.svc.evaluate(Facts(machine=machine([fs("/", 93.9)])))
    r.clock.tick(minutes=1)
    await r.svc.evaluate(Facts(machine=machine([fs("/", 93.9), fs("/data", 98)]),
                               runs=[("failed", "x")] * 3))  # fmt: skip
    listed = await r.svc.list()
    assert [a["key"] for a in listed["data"]] == ["/data", "runs", "/"]
    assert (listed["firing"], listed["unacked"], listed["severity"]) == (3, 3, "alert")
    assert "resolved_title" not in listed["data"][0]["detail"]
    summary = await r.svc.summary()
    assert summary["firing"] == 3 and summary["items"][0] == {
        "rule": "disk_space", "severity": "alert", "title": "/data is 98.0 % full"
    }  # fmt: skip
    one = await r.svc.get(listed["data"][0]["id"])
    assert one["state"] == "firing" and one["resolved_at"] is None
    await r.svc.evaluate(Facts(machine=machine([]), runs=[]))
    r.clock.tick(days=91)
    await r.svc.cleanup()
    assert await alerts(db) == []


@pg
async def test_runs_and_pushes_are_read_from_the_database(
    db: async_sessionmaker[AsyncSession],
) -> None:
    r = Rig(db, thresholds=Thresholds(push_failing_s=1800))
    async with db() as s:
        s.add(Conversation(id="c1", title="t"))
        await s.flush()
        for i, (status, ended) in enumerate(
            [("failed", 3), ("failed", 2), ("cancelled", 1), ("failed", 1), ("completed", -5)]
        ):
            s.add(Run(run_id=f"run_{i}", conversation_id="c1", idempotency_key=uuid.uuid4(),
                      status=status, input="x", error="boom" if status == "failed" else None,
                      ended_at=NOW - timedelta(minutes=10 - ended)))  # fmt: skip
        await s.commit()
    assert await r.svc._runs() == [("failed", "boom"), ("failed", "boom"), ("failed", "boom")]
    pixel = await _device(db, "pixel", "fcm-pixel")
    tablet = await _device(db, "tablet", "fcm-tablet")
    await _device(db, "desk", None)
    async with db() as s:
        s.add(PushLog(device_id=pixel, kind="card", ref_id="1", ok=True,
                      sent_at=NOW - timedelta(hours=2)))  # fmt: skip
        for m in (40, 20, 5):
            s.add(PushLog(device_id=pixel, kind="card", ref_id="2", ok=False, error="UNAVAILABLE",
                          sent_at=NOW - timedelta(minutes=m)))  # fmt: skip
            s.add(PushLog(device_id=tablet, kind="card", ref_id="2", ok=False, error="x",
                          sent_at=NOW - timedelta(minutes=m / 4)))  # fmt: skip
        await s.commit()
    (trouble,) = await r.svc._pushes(NOW)
    assert (trouble.device_id, trouble.name, trouble.failures, trouble.error) == (
        str(pixel), "pixel", 3, "UNAVAILABLE"
    )  # fmt: skip
    facts = await r.svc.gather()  # no machine, system or incidents: those stay unread
    assert facts.machine is None and facts.system is None and facts.incidents is None
    assert facts.runs is not None and len(facts.runs) == 3 and facts.pushes is not None


@pg
async def test_pushes_of_an_alert(db: async_sessionmaker[AsyncSession]) -> None:
    google = FakeGoogle()
    push = PushService(db, client_for(google), Presence(), run_done_min_s=0)
    await push.start()
    try:
        pixel = await _device(db, "pixel", "fcm-pixel")
        await _device(db, "quiet", "fcm-quiet", alerts=False)
        await seen_before(db)
        r = Rig(db)
        r.svc._notify = push.alert
        await r.svc.evaluate(Facts(machine=machine([fs("/", 93.9)])))
        await push.drain()
        (msg,) = google.sends
        a = (await alerts(db))[0]
        assert msg["token"] == "fcm-pixel" and msg["android"]["collapse_key"] == f"alert:{a.id}"
        assert {k: msg["data"][k] for k in ("kind", "id", "rule", "key", "severity", "change",
                                             "target", "title")} == {
            "kind": "alert", "id": str(a.id), "rule": "disk_space", "key": "/",
            "severity": "warn", "change": "fired", "target": "machine",
            "title": "/ is 93.9 % full",
        }  # fmt: skip
        await r.svc.ack(a.id, by="pixel")
        await push.drain()
        assert google.sends[-1]["data"] == {"kind": "alert_resolved", "id": str(a.id),
                                            "status": "acked"}  # fmt: skip
        await r.svc.evaluate(Facts(machine=machine([])))
        await push.drain()
        assert google.sends[-1]["data"]["status"] == "resolved"
        # pushes to a device fail: told to the others, never to itself
        trouble = PushTrouble(str(pixel), "pixel", 3, NOW, "UNAVAILABLE")
        n = len(google.sends)
        await r.svc.evaluate(Facts(pushes=[trouble]))
        await push.drain()
        assert len(google.sends) == n  # pixel is the only one that wants alerts
        # an alert that was never pushed gets no alert_resolved
        await r.svc.evaluate(Facts(pushes=[]))
        await push.drain()
        assert len(google.sends) == n
        assert google.kinds() == ["alert", "alert_resolved", "alert_resolved"]
    finally:
        await push.close()


@pg
async def test_timeline_tells_the_incidents_it_read(
    db: async_sessionmaker[AsyncSession],
) -> None:
    fake = FakeHelper().start()
    try:
        from delve.system import HelperClient

        tl = TimelineService(db, EventHub(), HelperClient(fake.path))
        assert tl.incident_states() is None
        fake.incidents = "detected"
        await tl.incidents()
        states = tl.incident_states()
        assert states is not None and len(states) == 1
        (one,) = states.values()
        assert one["state"] in ("detected", "alerted") and one["error"]
    finally:
        fake.stop()


# --- the routes ---------------------------------------------------------------------------


@pytest.fixture
def client(
    env: pytest.MonkeyPatch,
    migrated_url: str,
    db: async_sessionmaker[AsyncSession],
) -> Iterator[TestClient]:
    env.setenv("DELVE_DATABASE_URL", migrated_url)
    env.setenv("HERMES_API_KEY", "fake-key")
    env.setenv("DELVE_ALERTS_EVAL_S", "3600")
    app = create_app(
        Settings(),  # type: ignore[call-arg]
        hermes_transport=StreamingASGITransport(FakeHermes().app),
        llama_transport=StreamingASGITransport(FakeLlama().app),
        timing=FAST,
    )
    with TestClient(app) as c:
        yield c


@pg
def test_api_alerts(client: TestClient, token: str) -> None:
    c = client
    assert c.get("/api/v1/alerts").status_code == 401
    svc: AlertService = c.app.state.alerts  # type: ignore[attr-defined]
    assert c.portal is not None
    c.portal.call(svc.evaluate, Facts(machine=machine([fs("/", 93.9)])))
    body = c.get("/api/v1/alerts", headers=auth(token)).json()
    assert (body["firing"], body["unacked"], body["severity"]) == (1, 1, "warn")
    (a,) = body["data"]
    assert (a["rule"], a["target"], a["acked_at"]) == ("disk_space", "machine", None)
    assert c.get(f"/api/v1/alerts/{a['id']}", headers=auth(token)).json()["id"] == a["id"]
    r = c.post(f"/api/v1/alerts/{a['id']}/ack", headers=auth(token))
    assert r.status_code == 200 and r.json()["acked_by"] == "pixel"
    assert c.get("/api/v1/alerts", headers=auth(token)).json()["unacked"] == 0
    for path in ("/api/v1/alerts/999999", "/api/v1/alerts/0"):
        r = c.get(path, headers=auth(token))
        assert (r.status_code, r.json()["detail"]["code"]) == (404, "alert_not_found")
    r = c.post("/api/v1/alerts/999999/ack", headers=auth(token))
    assert r.status_code == 404
    assert c.get("/api/v1/alerts/x", headers=auth(token)).status_code == 422
    # the timeline keeps the alert's row, under its own category (written in the background)
    deadline = time.monotonic() + 10
    while True:
        rows = c.get("/api/v1/timeline", params={"category": "alerts"}, headers=auth(token)).json()
        if rows["data"] or time.monotonic() > deadline:
            break
        time.sleep(0.05)
    assert [x["kind"] for x in rows["data"]] == ["alert_firing"]
    assert rows["data"][0]["detail"]["alert_id"] == a["id"]
