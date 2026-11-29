"""The machine's state (C1, API 26): the verdicts (pure), the service against the fake
helper, the brief's share of it, and the routes through the real app."""

from __future__ import annotations

import copy
import json
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import pytest
from fastapi.testclient import TestClient

from delve import cli, protocol
from delve.app import create_app
from delve.brief import brief_payload, brief_severity
from delve.config import Settings
from delve.events import EventHub
from delve.machine import (
    MachineError,
    MachineService,
    brief_machine,
    disk_out,
    disk_reasons,
    disks_out,
    errors_out,
    filesystem_out,
    machine_out,
    scope_out,
    units_out,
    worst,
)
from delve.system import HelperClient

from .fake_helper import FakeHelper
from .fake_hermes import FakeHermes, StreamingASGITransport, load_json
from .fake_llama import FakeLlama
from .harness import FAST
from .test_api import auth

pg = pytest.mark.pg

R = load_json("system/helper-responses.json")
UNITS, DISKS, ERRORS = R["units.status/ok"], R["disk.status/ok"], R["journal.errors/ok"]
T0 = 1_796_000_000.0


def view(units: Any = UNITS, disks: Any = DISKS, errors: Any = ERRORS) -> dict[str, Any]:
    return machine_out(
        units_out(units, None, T0), disks_out(disks, None, T0), errors_out(errors, None, T0)
    )


def disk(name: str, data: Any = DISKS) -> dict[str, Any]:
    return next(d for d in data["disks"] if d["name"] == name)


# --- verdicts (pure) -----------------------------------------------------------------------


def test_worst() -> None:
    assert worst([]) == "ok"
    assert worst(["ok", "unknown"]) == "unknown"
    assert worst(["warn", "unknown", "ok"]) == "warn"
    assert worst(["warn", "alert", "ok"]) == "alert"


def test_units_all_up() -> None:
    u = units_out(UNITS, None, T0)
    assert (u["state"], u["failed"], u["down"], u["error"]) == ("ok", 0, 0, None)
    assert [s["scope"] for s in u["scopes"]] == ["system", "operator", "agent"]
    backend = u["scopes"][0]["watched"][0]
    assert backend == {
        "unit": "delve-backend.service", "load": "loaded", "active": "active",
        "sub": "running", "result": "success", "restarts": 0, "state": "ok",
        "since": datetime.fromtimestamp(1795819072, UTC).isoformat(),
    }  # fmt: skip
    assert u["checked_at"] == datetime.fromtimestamp(T0, UTC).isoformat()


def test_a_watched_unit_down_is_an_alert_and_a_stray_failed_one_a_warning() -> None:
    units = copy.deepcopy(UNITS)
    llama = units["scopes"][1]["watched"][0]
    llama.update(active="failed", sub="failed", result="exit-code", inactive_since=1795990180)
    units["scopes"][1]["failed"] = [
        {"unit": "llama-server.service", "sub": "failed", "description": "llama"}
    ]
    u = units_out(units, None, T0)
    assert (u["state"], u["down"], u["failed"]) == ("alert", 1, 1)
    row = u["scopes"][1]["watched"][0]
    assert (row["state"], row["since"]) == (
        "alert", datetime.fromtimestamp(1795990180, UTC).isoformat()
    )  # fmt: skip
    assert u["scopes"][0]["state"] == "ok"

    units = copy.deepcopy(UNITS)
    units["scopes"][0]["failed"] = [
        {"unit": "delve-c1-failtest.service", "sub": "failed", "description": "x"}
    ]
    u = units_out(units, None, T0)
    assert (u["state"], u["down"], u["failed"]) == ("warn", 0, 1)


def test_units_unknown_cases() -> None:
    units = copy.deepcopy(UNITS)
    units["scopes"][0]["watched"].append({"unit": "gone.service", "load": "not-found"})
    # the agent's manager does not answer: that scope is unknown, the others still count
    units["scopes"][2] = {"scope": "agent", "error": "Failed to connect to bus", "failed": [],
                          "watched": []}  # fmt: skip
    u = units_out(units, None, T0)
    assert u["scopes"][0]["watched"][-1]["state"] == "unknown"
    assert (u["scopes"][0]["state"], u["scopes"][2]["state"]) == ("unknown", "unknown")
    assert u["state"] == "unknown"
    assert units_out(None, "helper_unavailable", T0)["state"] == "unknown"
    assert scope_out({"scope": "nobody"})["scope"] == "system"


@pytest.mark.parametrize(
    ("pct", "state", "reasons"),
    [
        (73.6, "ok", []),
        (90.0, "warn", ["space_low"]),
        (93.7, "warn", ["space_low"]),
        (97.0, "alert", ["space_critical"]),
        (None, "unknown", []),
    ],
)
def test_filesystem_space(pct: float | None, state: str, reasons: list[str]) -> None:
    raw = {**DISKS["filesystems"][0], "used_pct": pct}
    f = filesystem_out(raw, DISKS["btrfs"])
    assert (f["state"], f["reasons"]) == (state, reasons)
    assert f["btrfs"]["errors"] == 0 and f["mounts"] == ["/", "/home", "/var/log"]
    assert filesystem_out(DISKS["filesystems"][1], DISKS["btrfs"])["btrfs"] is None


def test_btrfs_errors_and_metadata() -> None:
    bt = copy.deepcopy(DISKS["btrfs"])
    bt[0]["errors"]["corruption_errs"] = 2
    f = filesystem_out(DISKS["filesystems"][0], bt)
    assert (f["state"], f["reasons"], f["btrfs"]["errors"]) == ("alert", ["btrfs_errors"], 2)
    bt = copy.deepcopy(DISKS["btrfs"])
    bt[0]["metadata"] = {"used_bytes": 5_000_000_000, "total_bytes": 5_368_709_120}
    bt[0]["unallocated_bytes"] = 500_000_000
    f = filesystem_out(DISKS["filesystems"][0], bt)
    assert (f["state"], f["reasons"]) == ("warn", ["metadata_low"])
    bt[0]["unallocated_bytes"] = 20_000_000_000  # room to grow: not a problem
    assert filesystem_out(DISKS["filesystems"][0], bt)["reasons"] == []


def test_disks_from_the_recording() -> None:
    out = {d["name"]: d for d in disks_out(DISKS, None, T0)["disks"]}
    # the controller the kernel gave up on
    assert (out["nvme1n1"]["state"], out["nvme1n1"]["reasons"]) == ("alert", ["dead"])
    assert "Resource temporarily unavailable" in out["nvme1n1"]["smart"]["error"]
    assert (out["nvme2n1"]["state"], out["nvme2n1"]["reasons"]) == ("ok", [])
    assert (out["nvme2n1"]["temp_c"], out["nvme2n1"]["mounted"]) == (45.9, True)
    # SMART "passed" with pending sectors is not a pass
    sda = out["sda"]
    assert sda["smart"]["passed"] is True and sda["state"] == "alert"
    assert sda["reasons"] == ["pending_sectors", "uncorrectable", "reallocated", "read_errors"]
    assert (sda["model"], sda["temp_c"]) == ("ST4000VN006-3CW104", 36)  # SMART's, not sysfs'
    assert (out["sdb"]["state"], out["sdb"]["smart"]["percent_used"]) == ("ok", 4)
    assert "model" not in sda["smart"] and "exit_status" not in sda["smart"]


@pytest.mark.parametrize(
    ("smart", "extra", "reasons", "state"),
    [
        ({"passed": False}, {}, ["smart_failed"], "alert"),
        ({"critical_warning": 4}, {}, ["critical_warning"], "alert"),
        ({"spare_pct": 9, "spare_threshold_pct": 10}, {}, ["spare_low"], "alert"),
        ({"percent_used": 100}, {}, ["worn_out"], "alert"),
        ({"percent_used": 92}, {}, ["wear_high"], "warn"),
        ({"reallocated": 8}, {}, ["reallocated"], "warn"),
        ({"media_errors": 1}, {}, ["read_errors"], "warn"),
        ({"temp_c": 71}, {}, ["hot"], "warn"),
        ({"temp_c": 56}, {"rotational": True}, ["hot"], "warn"),
        ({"temp_c": 56}, {"rotational": False}, [], "ok"),
        ({"temp_c": 30}, {"temp_c": 75.0}, ["hot"], "warn"),
        ({"error": "no SMART data"}, {}, ["unreadable"], "warn"),
        ({"crc_errors": 12, "unsafe_shutdowns": 104}, {}, [], "ok"),
        ({"standby": True}, {}, [], "ok"),
    ],
)
def test_disk_reasons(
    smart: dict[str, Any], extra: dict[str, Any], reasons: list[str], state: str
) -> None:
    raw = {"name": "x", "transport": "sata", "mounted": True, "smart": smart, **extra}
    assert disk_reasons(raw) == reasons
    assert disk_out(raw)["state"] == state


def test_disk_without_smart() -> None:
    d = disk_out({"name": "sdc", "transport": "usb", "model": "Stick", "size_bytes": 5})
    assert (d["state"], d["reasons"], d["smart"], d["model"]) == (
        "unknown",
        ["no_smart"],
        None,
        "Stick",
    )
    live = disk_out({"name": "nvme0n1", "transport": "nvme", "state": "live", "smart": {}})
    assert (live["state"], live["reasons"]) == ("ok", [])


def test_a_disk_on_the_shelf_does_not_turn_the_machine_red() -> None:
    d = disks_out(DISKS, None, T0)
    # two unmounted disks need attention (the dead NVMe, the HDD); the mounted one is fine
    assert (d["state"], d["unused_attention"]) == ("ok", 2)
    assert view()["state"] == "ok"
    disks = copy.deepcopy(DISKS)
    disk("sda", disks)["mounted"] = True
    assert disks_out(disks, None, T0)["state"] == "alert"
    assert disks_out(disks, None, T0)["unused_attention"] == 1
    assert view(disks=disks)["state"] == "alert"
    full = copy.deepcopy(DISKS)
    full["filesystems"][0]["used_pct"] = 93.7
    assert view(disks=full)["state"] == "warn"
    assert disks_out(None, "helper_unavailable", T0)["state"] == "unknown"


def test_errors_never_change_the_verdict() -> None:
    noisy = {**ERRORS, "entries": 20000, "truncated": True}
    v = view(errors=noisy)
    assert (v["state"], v["errors"]["entries"], v["errors"]["truncated"]) == ("ok", 20000, True)
    assert v["errors"]["top"] == [
        {"scope": "system", "source": "bluetooth.service", "count": 5},
        {"scope": "operator", "source": "pipewire-pulse.service", "count": 2},
        {"scope": "agent", "source": "hermes-gateway.service", "count": 1},
    ]
    full = errors_out(ERRORS, None, T0, groups=True)
    assert "top" not in full and len(full["data"]) == 3
    assert full["data"][0]["last_at"] == datetime.fromtimestamp(1795986812, UTC).isoformat()
    assert full["data"][0]["last_message"].startswith("src/profile.c")


# --- the brief ---------------------------------------------------------------------------


def test_brief_names_and_counts_only() -> None:
    units = copy.deepcopy(UNITS)
    units["scopes"][1]["watched"][0].update(active="failed", sub="failed")
    units["scopes"][0]["failed"] = [{"unit": "stray.service", "sub": "failed", "description": "x"}]
    b = brief_machine(view(units=units))
    assert b["state"] == "alert"
    assert (b["units_down"], b["units_failed"]) == (["llama-server.service"], ["stray.service"])
    assert (b["root_used_pct"], b["errors_24h"]) == (73.6, 8)
    assert [d["name"] for d in b["disks"]] == ["nvme1n1", "sda"]
    assert b["disks"][1] == {
        "name": "sda", "model": "ST4000VN006-3CW104", "state": "alert", "mounted": False,
        "reasons": ["pending_sectors", "uncorrectable", "reallocated", "read_errors"],
    }  # fmt: skip
    assert b["error_sources"] == [
        "bluetooth.service",
        "pipewire-pulse.service",
        "hermes-gateway.service",
    ]
    assert "Unable to get io data" not in json.dumps(b)  # no journal text in a pushed card


def _brief(machine: dict[str, Any] | None) -> dict[str, Any]:
    return brief_payload(
        now=datetime(2026, 11, 30, 6, 30, tzinfo=UTC), host={"uptime_s": 5, "booted_at": 5},
        incidents=[], updates=None, water=None,
        system={"llama": {"status": "running"}, "hermes": {"status": "ok"}}, machine=machine,
    )  # fmt: skip


def test_brief_severity_follows_the_machine() -> None:
    p = _brief(view())
    assert p["machine"]["state"] == "ok" and "machine" not in p["missing"]
    full = copy.deepcopy(DISKS)
    full["filesystems"][0]["used_pct"] = 93.7
    p = _brief(view(disks=full))
    p["missing"] = []
    assert (p["machine"]["root_used_pct"], brief_severity(p)) == (93.7, "warn")
    units = copy.deepcopy(UNITS)
    units["scopes"][2]["watched"][0]["active"] = "inactive"
    p = _brief(view(units=units))
    p["missing"] = []
    assert brief_severity(p) == "alert"
    p = _brief(None)
    assert p["machine"] is None and "machine" not in p["missing"]  # no such service
    p = brief_payload(
        now=datetime(2026, 11, 30, tzinfo=UTC), host=None, incidents=None, updates=None,
        water=None, system=None, expect_machine=True,
    )  # fmt: skip
    assert p["missing"][-1] == "machine"
    half = machine_out(units_out(UNITS, None, T0), disks_out(None, "unknown_verb", T0),
                       errors_out(None, None, None))  # fmt: skip
    assert "machine" in _brief(half)["missing"]


# --- the service -------------------------------------------------------------------------


class Clock:
    def __init__(self) -> None:
        self.now = T0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def helper() -> Iterator[FakeHelper]:
    fake = FakeHelper().start()
    try:
        yield fake
    finally:
        fake.stop()


def service(
    helper: FakeHelper, hub: EventHub | None = None, **kw: Any
) -> tuple[MachineService, Clock]:
    clock = Clock()
    svc = MachineService(hub, HelperClient(helper.path), clock=clock, **kw)
    return svc, clock


async def test_service_reads_each_part_when_it_is_due(helper: FakeHelper) -> None:
    hub = EventHub(validate=True)
    svc, clock = service(helper, hub, units_s=60, disks_s=300, errors_s=300)
    v = await svc.snapshot()
    assert (v["state"], v["units"]["state"], v["disks"]["state"]) == ("ok", "ok", "ok")
    assert sorted(helper.calls) == ["disk.status", "journal.errors", "units.status"]
    events = [e for e in hub.since(0) or [] if e.type == "machine.updated"]
    assert len(events) == 1 and events[0].data["state"] == "ok"
    assert protocol.check_event("machine.updated", events[0].data) is None

    helper.calls.clear()
    await svc.refresh()  # nothing is due
    assert helper.calls == [] and await svc.snapshot() == v
    clock.now += 61
    await svc.refresh()
    assert helper.calls == ["units.status"]
    clock.now += 300
    helper.calls.clear()
    await svc.refresh()
    assert sorted(helper.calls) == ["disk.status", "journal.errors", "units.status"]
    # the same picture: said once
    assert len([e for e in hub.since(0) or [] if e.type == "machine.updated"]) == 1


async def test_service_says_when_the_picture_changes(helper: FakeHelper) -> None:
    hub = EventHub(validate=True)
    svc, clock = service(helper, hub, units_s=60, disks_s=300, errors_s=300)
    await svc.snapshot()
    helper.units["scopes"][1]["watched"][0].update(active="failed", sub="failed")
    clock.now += 60
    await svc.refresh()
    events = [e.data for e in hub.since(0) or [] if e.type == "machine.updated"]
    assert [e["state"] for e in events] == ["ok", "alert"]
    v = svc.view()
    assert (v["units"]["down"], v["state"]) == (1, "alert")
    helper.disks["filesystems"][0]["used_pct"] = 91.2
    v = await svc.snapshot(fresh=True)
    assert v["disks"]["filesystems"][0]["reasons"] == ["space_low"]
    assert len([e for e in hub.since(0) or [] if e.type == "machine.updated"]) == 3


async def test_service_with_an_older_or_missing_helper(helper: FakeHelper) -> None:
    helper.machine_verbs = False
    svc, _ = service(helper)
    v = await svc.snapshot()
    assert v["state"] == "unknown"
    assert [v[p]["error"] for p in ("units", "disks", "errors")] == ["unknown_verb"] * 3
    helper.machine_verbs = True
    helper.fail["disk.status"] = ("failed", "/proc/self/mounts: Permission denied")
    v = await svc.snapshot(fresh=True)
    assert v["units"]["state"] == "ok"
    assert v["disks"]["error"] == "disk.status: /proc/self/mounts: Permission denied"
    assert v["state"] == "unknown"
    gone = MachineService(None, HelperClient(helper.dir / "missing.sock"))
    assert (await gone.snapshot())["units"]["error"] == "helper_unavailable"


async def test_errors_and_logs(helper: FakeHelper) -> None:
    svc, _ = service(helper, units_s=0, disks_s=0, errors_s=0)
    e = await svc.errors()
    assert (e["entries"], e["sources"], len(e["data"])) == (8, 3, 3)
    helper.calls.clear()
    await svc.errors()
    assert helper.calls == []  # from the last read
    helper.errors["entries"] = 9
    assert (await svc.errors(fresh=True))["entries"] == 9

    log = await svc.logs("system", "delve-backend.service")
    assert (log["scope"], log["unit"], len(log["lines"])) == ("system", "delve-backend.service", 2)
    assert log["lines"][0] == {
        "at": datetime.fromtimestamp(1795993551, UTC).isoformat(), "priority": 6,
        "message": '{"level": "INFO", "msg": "startup"}',
    }  # fmt: skip
    assert helper.calls[-1] == "journal.tail system:delve-backend.service"
    with pytest.raises(MachineError) as exc:
        await svc.logs("system", "sshd.service")
    assert (exc.value.code, exc.value.status) == ("unit_not_found", 404)
    helper.fail["journal.tail"] = ("failed", "journalctl: exit 1")
    with pytest.raises(MachineError) as exc:
        await svc.logs("system", "delve-backend.service")
    assert (exc.value.code, exc.value.status) == ("helper_failed", 502)


# --- the routes ---------------------------------------------------------------------------


@pytest.fixture
def client(
    env: pytest.MonkeyPatch, migrated_url: str, helper: FakeHelper
) -> Iterator[tuple[TestClient, FakeHelper]]:
    fl = FakeLlama()
    env.setenv("DELVE_DATABASE_URL", migrated_url)
    env.setenv("HERMES_API_KEY", "fake-key")
    env.setenv("DELVE_HELPER_SOCKET", str(helper.path))
    app = create_app(
        Settings(),  # type: ignore[call-arg]
        hermes_transport=StreamingASGITransport(FakeHermes().app),
        llama_transport=StreamingASGITransport(fl.app),
        timing=FAST,
    )
    with TestClient(app) as c:
        yield c, helper


@pg
def test_api_machine(client: tuple[TestClient, FakeHelper], token: str) -> None:
    c, helper = client
    assert c.get("/api/v1/machine").status_code == 401
    r = c.get("/api/v1/machine", headers=auth(token))
    assert r.status_code == 200, r.text
    body = r.json()
    assert (body["state"], body["units"]["state"], body["disks"]["unused_attention"]) == (
        "ok",
        "ok",
        2,
    )
    assert [d["name"] for d in body["disks"]["disks"]] == ["nvme1n1", "nvme2n1", "sda", "sdb"]

    helper.disks["filesystems"][0]["used_pct"] = 98.0
    assert c.get("/api/v1/machine", headers=auth(token)).json()["state"] == "ok"  # the last read
    r = c.get("/api/v1/machine", params={"fresh": True}, headers=auth(token))
    assert r.json()["state"] == "alert"

    r = c.get("/api/v1/machine/errors", headers=auth(token))
    assert r.status_code == 200 and r.json()["data"][0]["source"] == "bluetooth.service"

    q = {"scope": "system", "unit": "delve-backend.service"}
    r = c.get("/api/v1/machine/logs", params=q, headers=auth(token))
    assert r.status_code == 200 and len(r.json()["lines"]) == 2
    r = c.get("/api/v1/machine/logs", params={**q, "unit": "sshd.service"}, headers=auth(token))
    assert (r.status_code, r.json()["detail"]["code"]) == (404, "unit_not_found")
    for bad in ({**q, "scope": "root"}, {**q, "unit": "-u"}, {**q, "unit": "a b.service"},
                {"scope": "system"}):  # fmt: skip
        assert c.get("/api/v1/machine/logs", params=bad, headers=auth(token)).status_code == 422
    assert c.get("/api/v1/machine/logs", params=q).status_code == 401
    assert c.get("/api/v1/meta").json()["api_revision"] >= 26


def test_cli_helper_knows_the_new_verbs(
    helper: FakeHelper, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("DELVE_HELPER_SOCKET", str(helper.path))
    assert cli.main(["helper", "units.status"]) == 0
    assert json.loads(capsys.readouterr().out)["scopes"][0]["scope"] == "system"
    assert cli.main(["helper", "llama.models"]) == 0
    capsys.readouterr()
    assert cli.main(["helper", "journal.tail", "system:delve-backend.service"]) == 0
    assert len(json.loads(capsys.readouterr().out)["lines"]) == 2
    assert cli.main(["helper", "journal.tail"]) == 2
    assert cli.main(["helper", "disk.status", "x"]) == 2
