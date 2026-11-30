"""Alerts (C3, API 28): something wrong on the machine, said once, until it is over.

Every `eval_s` seconds the rules below look at what the other services already know - the
machine's state (C1), the system view (llama-server, Hermes, the GPUs), the agent's cron
incidents as the timeline last read them (C2), the last runs and the push log - and each
finds the keys that are wrong now, with a severity (`warn` or `alert`):

    disk_space     a mounted file system from WARN_PCT % (warn) / ALERT_PCT % (alert) -
                   the machine's own thresholds; over again only below them by MARGIN_PCT
    fs_health      btrfs error counters above zero (alert), metadata nearly full (warn)
    disk_health    a disk holding a mounted file system the machine judges warn / alert
                   (a disk on the shelf never alerts: C1)
    unit_down      a watched unit not active for `down_after_s` (alert)
    unit_failed    a unit nobody watches failed (warn)
    llama_down     llama-server not running for `down_after_s`, unless an app stopped it
                   or a model switch is in progress or already said it is down (alert)
    hermes_down    Hermes not answering for `down_after_s` (alert)
    gpu_hot        a GPU from `gpu_warn_c` for five minutes (warn), from `gpu_alert_c` for
                   two (alert); over below `gpu_warn_c` - GPU_MARGIN_C for two minutes
    incident_open  one of the agent's cron incidents is open (warn)
    runs_failing   the last `runs_failed` runs that ended all failed (warn)
    push_failing   every push to a device failed for `push_failing_s` (warn; not pushed
                   to that device)

llama-server's and Hermes' own units are left to llama_down and hermes_down, which know
when a stop was meant. A rule whose source cannot be read this time changes nothing: a
firing alert is not resolved because the helper did not answer.

A key found wrong long enough fires: one row in `alerts`, a push (`alert`, to devices
with `notify.alerts`), a timeline row (`alert_firing`; not for the rules whose cause the
timeline already tells - unit_down, unit_failed, incident_open). While it fires its title
follows the value; a warning that becomes an alert is pushed again (and is no longer
acknowledged). A key no longer found resolves it: `alert_resolved` removes the pushed
notification, the timeline says it is over. An app may acknowledge a firing alert: it
leaves the Dashboard's list and its notification goes away on every device, and it is
not said again unless it gets worse.

On the very first start with alerts (no `system_state['alerts']`) what fires during the
first BASELINE is what was already wrong: it is listed, not pushed.

Nothing here reaches the model; titles carry names and numbers, never journal text.
`alerts.updated` says that the list of firing alerts changed.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from sqlalchemy import delete, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve.db.models import Alert, Device, PushLog, Run, SystemState
from delve.events import EventHub
from delve.machine import ALERT_PCT, WARN_PCT
from delve.timeline import Entry

log = logging.getLogger("delve.alerts")

SEVERITIES = ("warn", "alert")
TARGETS = ("machine", "system", "timeline", "settings")
STATE_KEY = "alerts"
MARGIN_PCT = 2.0
GPU_MARGIN_C = 5.0
GPU_WARN_FOR = timedelta(minutes=5)
GPU_ALERT_FOR = timedelta(minutes=2)
GPU_CLEAR_FOR = timedelta(minutes=2)
UP_CLEAR_FOR = timedelta(minutes=1)
STARTUP_GRACE = timedelta(minutes=5)  # after a start: llama-server and the units come up
BASELINE = timedelta(minutes=10)
CLEANUP_EVERY = timedelta(hours=24)
MIN_PUSH_FAILURES = 3
BRIEF_ITEMS = 5
TITLE_MAX, SUBTITLE_MAX = 160, 240
DOWN_LLAMA = ("stopped", "failed", "down")
OPEN_INCIDENT = ("detected", "alerted")
DISK_REASONS = {
    "dead": "the controller is gone",
    "smart_failed": "SMART check failed",
    "critical_warning": "critical warning",
    "spare_low": "spare below threshold",
    "worn_out": "worn out",
    "wear_high": "wear above 90 %",
    "pending_sectors": "pending sectors",
    "uncorrectable": "uncorrectable sectors",
    "reallocated": "reallocated sectors",
    "read_errors": "read errors",
    "hot": "hot",
    "unreadable": "SMART unreadable",
}
SCOPE_NAMES = {"system": "System", "operator": "Desktop user", "agent": "Agent"}


@dataclass(frozen=True, slots=True)
class Thresholds:
    gpu_warn_c: float = 85.0
    gpu_alert_c: float = 90.0
    down_after_s: float = 120.0
    runs_failed: int = 3
    push_failing_s: float = 1800.0
    llama_unit: str = "llama-server.service"
    hermes_unit: str = "hermes-gateway.service"


@dataclass(frozen=True, slots=True)
class Finding:
    """A key a rule finds wrong now. `resolved` is the title said when it is over."""

    key: str
    severity: str
    title: str
    subtitle: str | None = None
    resolved: str | None = None
    detail: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class PushTrouble:
    """A device every push to which failed since `since` (`failures` of them)."""

    device_id: str
    name: str
    failures: int
    since: datetime
    error: str | None


@dataclass(slots=True)
class Facts:
    """What the rules look at; None: that source could not be read this time."""

    machine: dict[str, Any] | None = None
    system: dict[str, Any] | None = None
    incidents: Mapping[str, Mapping[str, Any]] | None = None
    runs: Sequence[tuple[str, str | None]] | None = None  # newest first: (status, error)
    pushes: Sequence[PushTrouble] | None = None


# a rule: the keys wrong now and the key prefixes it could not see (their firing alerts
# stay as they are), or None when its source was not read at all
Seen = tuple[list[Finding], frozenset[str]] | None
Firing = Mapping[str, str]  # key -> severity, the rule's alerts firing now


def _clip(v: Any, limit: int) -> str | None:
    if not isinstance(v, str) or not v.strip():
        return None
    flat = " ".join(v.split())
    return flat if len(flat) <= limit else flat[: limit - 1] + "…"


def _num(v: Any) -> float | None:
    return float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else None


def _join(*parts: str | None) -> str | None:
    return " · ".join(p for p in parts if p) or None


def level(value: float, warn: float, alert: float, margin: float, now: str | None) -> str | None:
    """`value`'s severity with hysteresis: a firing alert stays one `margin` below where
    it started, and so does a firing warning."""
    if value >= alert or (now == "alert" and value >= alert - margin):
        return "alert"
    if value >= warn or (now is not None and value >= warn - margin):
        return "warn"
    return None


def duration(seconds: float) -> str:
    s = max(0, int(seconds))
    if s < 3600:
        return f"{max(1, s // 60)} min"
    if s < 86_400:
        h, m = divmod(s // 60, 60)
        return f"{h} h {m} min" if m else f"{h} h"
    d, h = divmod(s // 3600, 24)
    return f"{d} d {h} h" if h else f"{d} d"


# --- the rules (pure) ------------------------------------------------------------------


def disk_space(f: Facts, th: Thresholds, firing: Firing) -> Seen:
    disks = (f.machine or {}).get("disks")
    if not disks or disks.get("error") or disks.get("checked_at") is None:
        return None
    out: list[Finding] = []
    for fs in disks.get("filesystems") or []:
        pct, mount = _num(fs.get("used_pct")), fs.get("mount") or fs.get("source")
        if pct is None or not mount:
            continue
        sev = level(pct, WARN_PCT, ALERT_PCT, MARGIN_PCT, firing.get(mount))
        if sev is None:
            continue
        avail = _num(fs.get("avail_bytes"))
        free = f"{avail / 1e9:.1f} GB free" if avail is not None else None
        out.append(Finding(
            mount, sev, f"{mount} is {pct:.1f} % full", _join(free, _clip(fs.get("source"), 80)),
            f"{mount} has room again",
            {"mount": mount, "used_pct": pct, "avail_bytes": avail},
        ))  # fmt: skip
    return out, frozenset()


def fs_health(f: Facts, th: Thresholds, firing: Firing) -> Seen:
    disks = (f.machine or {}).get("disks")
    if not disks or disks.get("error") or disks.get("checked_at") is None:
        return None
    out: list[Finding] = []
    for fs in disks.get("filesystems") or []:
        mount, reasons, bt = (
            fs.get("mount") or fs.get("source"),
            fs.get("reasons") or [],
            fs.get("btrfs"),
        )
        if not mount:
            continue
        if "btrfs_errors" in reasons:
            n = (bt or {}).get("errors")
            out.append(Finding(
                f"{mount}:btrfs_errors", "alert", f"{mount}: btrfs counted {n} errors",
                "check dmesg and btrfs device stats", f"{mount}: btrfs errors cleared",
                {"mount": mount, "reason": "btrfs_errors", "errors": n},
            ))  # fmt: skip
        if "metadata_low" in reasons:
            out.append(Finding(
                f"{mount}:metadata_low", "warn", f"{mount}: btrfs metadata is nearly full",
                "nothing left to allocate", f"{mount}: btrfs metadata has room again",
                {"mount": mount, "reason": "metadata_low"},
            ))  # fmt: skip
    return out, frozenset()


def disk_health(f: Facts, th: Thresholds, firing: Firing) -> Seen:
    disks = (f.machine or {}).get("disks")
    if not disks or disks.get("error") or disks.get("checked_at") is None:
        return None
    out: list[Finding] = []
    for d in disks.get("disks") or []:
        name, state = d.get("name"), d.get("state")
        if not name or not d.get("mounted") or state not in SEVERITIES:
            continue
        reasons = [r for r in d.get("reasons") or [] if r != "no_smart"]
        words = ", ".join(DISK_REASONS.get(r, r) for r in reasons)
        out.append(Finding(
            name, state, f"{name} needs attention", _join(_clip(d.get("model"), 80), words),
            f"{name} is fine again",
            {"disk": name, "model": d.get("model"), "reasons": reasons},
        ))  # fmt: skip
    return out, frozenset()


def _units(f: Facts) -> list[dict[str, Any]] | None:
    units = (f.machine or {}).get("units")
    if not units or units.get("error") or units.get("checked_at") is None:
        return None
    return list(units.get("scopes") or [])


def _own(scope: str, unit: str, th: Thresholds) -> bool:
    """llama-server's and Hermes' units: llama_down and hermes_down speak for them."""
    return (scope, unit) in (("operator", th.llama_unit), ("agent", th.hermes_unit))


def unit_down(f: Facts, th: Thresholds, firing: Firing) -> Seen:
    scopes = _units(f)
    if scopes is None:
        return None
    out: list[Finding] = []
    blind: set[str] = set()
    for sc in scopes:
        name = str(sc.get("scope"))
        if sc.get("error"):
            blind.add(f"{name}:")
            continue
        for w in sc.get("watched") or []:
            unit = w.get("unit")
            if not unit or w.get("state") != "alert" or _own(name, unit, th):
                continue
            out.append(Finding(
                f"{name}:{unit}", "alert", f"{unit} is down",
                _join(SCOPE_NAMES.get(name, name), _clip(w.get("sub") or w.get("active"), 24)),
                f"{unit} is running again",
                {"scope": name, "unit": unit, "active": w.get("active"), "sub": w.get("sub")},
            ))  # fmt: skip
    return out, frozenset(blind)


def unit_failed(f: Facts, th: Thresholds, firing: Firing) -> Seen:
    scopes = _units(f)
    if scopes is None:
        return None
    out: list[Finding] = []
    blind: set[str] = set()
    for sc in scopes:
        name = str(sc.get("scope"))
        if sc.get("error"):
            blind.add(f"{name}:")
            continue
        watched = {w.get("unit") for w in sc.get("watched") or []}
        for row in sc.get("failed") or []:
            unit = row.get("unit")
            if not unit or unit in watched or _own(name, unit, th):
                continue
            out.append(Finding(
                f"{name}:{unit}", "warn", f"{unit} failed",
                _join(SCOPE_NAMES.get(name, name), _clip(row.get("description"), 120)),
                f"{unit} is no longer failed",
                {"scope": name, "unit": unit, "description": row.get("description")},
            ))  # fmt: skip
    return out, frozenset(blind)


def llama_down(f: Facts, th: Thresholds, firing: Firing) -> Seen:
    llama = (f.system or {}).get("llama")
    if not llama:
        return None
    status, switch = llama.get("status"), llama.get("switch") or {}
    if (
        status not in DOWN_LLAMA
        or llama.get("intent") == "stopped"
        or switch.get("state") in ("switching", "down")
    ):
        return [], frozenset()
    return [Finding(
        "llama", "alert", "llama-server is not running",
        f"{status} · not stopped from an app", "llama-server is running again",
        {"status": status, "preset": llama.get("preset")},
    )], frozenset()  # fmt: skip


def hermes_down(f: Facts, th: Thresholds, firing: Firing) -> Seen:
    hermes = (f.system or {}).get("hermes")
    if not hermes or hermes.get("status") == "unknown":
        return None
    if hermes.get("status") != "down":
        return [], frozenset()
    return [Finding(
        "hermes", "alert", "Hermes does not answer", "the agent cannot run anything",
        "Hermes answers again", {"status": "down"},
    )], frozenset()  # fmt: skip


def gpu_hot(f: Facts, th: Thresholds, firing: Firing) -> Seen:
    gpus = (f.system or {}).get("gpus")
    if gpus is None:
        return None
    out: list[Finding] = []
    for g in gpus:
        index, temp = g.get("index"), _num(g.get("temp_c"))
        if not isinstance(index, int) or temp is None:
            continue
        key = str(index)
        sev = level(temp, th.gpu_warn_c, th.gpu_alert_c, GPU_MARGIN_C, firing.get(key))
        if sev is None:
            continue
        out.append(Finding(
            key, sev, f"GPU {index} is at {temp:.0f} °C", _clip(g.get("name"), 80),
            f"GPU {index} cooled down",
            {"index": index, "name": g.get("name"), "temp_c": temp},
        ))  # fmt: skip
    return out, frozenset()


def incident_open(f: Facts, th: Thresholds, firing: Firing) -> Seen:
    if f.incidents is None:
        return None
    out: list[Finding] = []
    for ident, inc in f.incidents.items():
        if inc.get("state") not in OPEN_INCIDENT:
            continue
        job = _clip(inc.get("job"), 120) or ident
        out.append(Finding(
            ident, "warn", f"{job} is failing", _clip(inc.get("error"), SUBTITLE_MAX),
            f"{job} works again", {"id": ident, "job": inc.get("job"), "state": inc.get("state")},
        ))  # fmt: skip
    return out, frozenset()


def runs_failing(f: Facts, th: Thresholds, firing: Firing) -> Seen:
    if f.runs is None:
        return None
    last = list(f.runs[: th.runs_failed])
    if len(last) < th.runs_failed or any(status != "failed" for status, _ in last):
        return [], frozenset()
    return [Finding(
        "runs", "warn", f"The last {len(last)} runs failed", _clip(last[0][1], 160),
        "Runs work again", {"count": len(last), "error": _clip(last[0][1], 200)},
    )], frozenset()  # fmt: skip


def push_failing(f: Facts, th: Thresholds, firing: Firing) -> Seen:
    if f.pushes is None:
        return None
    out: list[Finding] = []
    for p in f.pushes:
        detail = {"device_id": p.device_id, "device": p.name, "failures": p.failures,
                  "error": _clip(p.error, 200)}  # fmt: skip
        out.append(Finding(
            p.device_id, "warn", f"Pushes to {p.name} fail",
            _join(f"{p.failures} failed", _clip(p.error, 120)),
            f"Pushes to {p.name} work again", detail,
        ))  # fmt: skip
    return out, frozenset()


class Check(Protocol):
    def __call__(self, f: Facts, th: Thresholds, firing: Firing) -> Seen: ...


@dataclass(frozen=True, slots=True)
class Rule:
    name: str
    check: Check
    target: str
    fire_for: Callable[[Thresholds, str], timedelta] = lambda th, sev: timedelta(0)
    clear_for: timedelta = timedelta(0)
    on_timeline: bool = True  # False: the timeline already tells its cause
    after_start: bool = False  # waits STARTUP_GRACE after a start


def _down_for(th: Thresholds, sev: str) -> timedelta:
    return timedelta(seconds=th.down_after_s)


def _gpu_for(th: Thresholds, sev: str) -> timedelta:
    return GPU_ALERT_FOR if sev == "alert" else GPU_WARN_FOR


RULES: tuple[Rule, ...] = (
    Rule("disk_space", disk_space, "machine"),
    Rule("fs_health", fs_health, "machine"),
    Rule("disk_health", disk_health, "machine"),
    Rule("unit_down", unit_down, "machine", _down_for, UP_CLEAR_FOR, False, True),
    Rule("unit_failed", unit_failed, "machine", on_timeline=False),
    Rule("llama_down", llama_down, "system", _down_for, UP_CLEAR_FOR, True, True),
    Rule("hermes_down", hermes_down, "system", _down_for, UP_CLEAR_FOR, True, True),
    Rule("gpu_hot", gpu_hot, "system", _gpu_for, GPU_CLEAR_FOR),
    Rule("incident_open", incident_open, "timeline", on_timeline=False),
    Rule("runs_failing", runs_failing, "timeline"),
    Rule("push_failing", push_failing, "settings"),
)
RULE_NAMES = tuple(r.name for r in RULES)


def alert_out(row: Alert) -> dict[str, Any]:
    detail = dict(row.detail or {})
    detail.pop("resolved_title", None)
    return {
        "id": row.id,
        "rule": row.rule,
        "key": row.key,
        "severity": row.severity,
        "state": row.state,
        "target": row.target,
        "title": row.title,
        "subtitle": row.subtitle,
        "started_at": row.started_at.isoformat(),
        "resolved_at": row.resolved_at.isoformat() if row.resolved_at else None,
        "acked_at": row.acked_at.isoformat() if row.acked_at else None,
        "acked_by": row.acked_by,
        "detail": detail,
    }


def firing_entry(row: Alert, at: datetime) -> Entry:
    return Entry(
        "alert_firing", at, f"{row.id}:{row.severity}", row.title, row.subtitle, row.severity,
        {"alert_id": row.id, "rule": row.rule, "key": row.key, "target": row.target,
         "started_at": row.started_at.isoformat(), "resolved_at": None, "duration_s": None},
    )  # fmt: skip


def resolved_entry(row: Alert, at: datetime) -> Entry:
    secs = int((at - row.started_at).total_seconds())
    title = (row.detail or {}).get("resolved_title") or f"Over: {row.title}"
    return Entry(
        "alert_resolved", at, str(row.id), _clip(title, TITLE_MAX) or "Over",
        f"after {duration(secs)}", "info",
        {"alert_id": row.id, "rule": row.rule, "key": row.key, "target": row.target,
         "started_at": row.started_at.isoformat(), "resolved_at": at.isoformat(),
         "duration_s": secs},
    )  # fmt: skip


def worst(severities: Sequence[str]) -> str:
    if "alert" in severities:
        return "alert"
    return "warn" if severities else "ok"


# --- the service -----------------------------------------------------------------------


class AlertError(Exception):
    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


@dataclass(slots=True)
class _Live:
    id: int
    severity: str
    acked: bool
    shown: tuple[str, str | None]


@dataclass(slots=True)
class _Seen:
    since: datetime
    alert_since: datetime | None = None


class MachineView(Protocol):
    def view(self) -> dict[str, Any]: ...


class SystemView(Protocol):
    async def snapshot(self, *, fresh: bool = False) -> dict[str, Any]: ...


class Incidents(Protocol):
    def incident_states(self) -> Mapping[str, Mapping[str, Any]] | None: ...


class AlertService:
    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        hub: EventHub,
        *,
        machine: MachineView | None = None,
        system: SystemView | None = None,
        incidents: Incidents | None = None,
        eval_s: float = 60.0,
        thresholds: Thresholds | None = None,
        retention_days: int = 90,
        notify: Callable[[int, str], None] | None = None,
        record: Callable[[Entry], None] | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._sm = sessionmaker
        self._hub = hub
        self._machine = machine
        self._system = system
        self._incidents = incidents
        self._eval_s = eval_s
        self.th = thresholds or Thresholds()
        self._retention = timedelta(days=retention_days)
        self._notify = notify
        self._record = record
        self._clock = clock
        self._live: dict[tuple[str, str], _Live] = {}
        self._seen: dict[tuple[str, str], _Seen] = {}
        self._clearing: dict[tuple[str, str], datetime] = {}
        self._loaded = False
        self._started: datetime | None = None
        self._silent_until: datetime | None = None
        self._cleaned_at: datetime | None = None
        self._task: asyncio.Task[None] | None = None
        self._lock = asyncio.Lock()
        self.passes = 0  # completed evaluations (tests)

    # --- what the rules look at -------------------------------------------------------

    async def _runs(self) -> list[tuple[str, str | None]]:
        async with self._sm() as s:
            rows = (
                await s.execute(
                    select(Run.status, Run.error)
                    .where(Run.status.in_(("completed", "failed")), Run.ended_at.is_not(None))
                    .order_by(Run.ended_at.desc())
                    .limit(self.th.runs_failed)
                )
            ).all()
        return [(str(st), err) for st, err in rows]

    async def _pushes(self, now: datetime) -> list[PushTrouble]:
        """Devices with an FCM token whose every push failed for `push_failing_s` (at
        least MIN_PUSH_FAILURES of them); socket deliveries do not count."""
        out: list[PushTrouble] = []
        async with self._sm() as s:
            devices = (
                await s.execute(
                    select(Device.id, Device.name).where(
                        ~Device.revoked, Device.fcm_token.is_not(None)
                    )
                )
            ).all()
            for dev_id, name in devices:
                last_ok = await s.scalar(
                    select(func.max(PushLog.sent_at)).where(PushLog.device_id == dev_id, PushLog.ok)
                )
                q = select(func.count(), func.min(PushLog.sent_at)).where(
                    PushLog.device_id == dev_id, ~PushLog.ok
                )
                if last_ok is not None:
                    q = q.where(PushLog.sent_at > last_ok)
                n, first = (await s.execute(q)).one()
                if not n or first is None or n < MIN_PUSH_FAILURES:
                    continue
                if (now - first).total_seconds() < self.th.push_failing_s:
                    continue
                error = await s.scalar(
                    select(PushLog.error)
                    .where(PushLog.device_id == dev_id, ~PushLog.ok)
                    .order_by(PushLog.sent_at.desc())
                    .limit(1)
                )
                out.append(PushTrouble(str(dev_id), name, int(n), first, error))
        return out

    async def gather(self) -> Facts:
        now = self._clock()
        facts = Facts()
        if self._machine is not None:
            try:
                facts.machine = self._machine.view()
            except Exception:
                log.exception("alerts: machine view failed")
        if self._system is not None:
            try:
                facts.system = await self._system.snapshot()
            except Exception:
                log.exception("alerts: system view failed")
        if self._incidents is not None:
            facts.incidents = self._incidents.incident_states()
        for name, step in (("runs", self._runs), ("pushes", lambda: self._pushes(now))):
            try:
                setattr(facts, name, await step())
            except Exception:
                log.exception("alerts: a source failed", extra={"source": name})
        return facts

    # --- state ------------------------------------------------------------------------

    async def load(self) -> None:
        """The alerts firing before a restart, and whether this is the very first start."""
        if self._loaded:
            return
        now = self._clock()
        async with self._sm() as s:
            rows = list((await s.execute(select(Alert).where(Alert.state == "firing"))).scalars())
            state = await s.get(SystemState, STATE_KEY)
            if state is None:
                self._silent_until = now + BASELINE
                await s.execute(
                    insert(SystemState)
                    .values(key=STATE_KEY, value={"since": now.isoformat()})
                    .on_conflict_do_nothing(index_elements=[SystemState.key])
                )
                await s.commit()
        for r in rows:
            self._live[(r.rule, r.key)] = _Live(r.id, r.severity, r.acked_at is not None,
                                                (r.title, r.subtitle))  # fmt: skip
        self._started = now
        self._loaded = True
        if self._silent_until is not None:
            log.info("alerts: first start - what is wrong now is listed, not pushed")

    def firing(self, rule: str) -> dict[str, str]:
        return {k: v.severity for (r, k), v in self._live.items() if r == rule}

    # --- evaluation -------------------------------------------------------------------

    async def evaluate(self, facts: Facts | None = None) -> int:
        """One pass of every rule; the number of alerts that fired or resolved."""
        async with self._lock:
            await self.load()
            facts = facts if facts is not None else await self.gather()
            now = self._clock()
            silent = self._silent_until is not None and now < self._silent_until
            warming = self._started is not None and now - self._started < STARTUP_GRACE
            fired: list[tuple[Rule, Finding, str, datetime]] = []
            raised: list[tuple[Rule, tuple[str, str], Finding]] = []
            changed: list[tuple[tuple[str, str], Finding, str]] = []  # title or downgrade
            over: list[tuple[Rule, tuple[str, str]]] = []
            for rule in RULES:
                try:
                    seen = rule.check(facts, self.th, self.firing(rule.name))
                except Exception:
                    log.exception("alerts: rule failed", extra={"rule": rule.name})
                    seen = None
                if seen is None:
                    for k in [k for k in self._seen if k[0] == rule.name]:
                        if k not in self._live:
                            del self._seen[k]
                    continue
                findings, blind = seen
                found: set[tuple[str, str]] = set()
                for fd in findings:
                    key = (rule.name, fd.key)
                    if key in found:
                        continue
                    found.add(key)
                    self._clearing.pop(key, None)
                    s = self._seen.setdefault(key, _Seen(now))
                    if fd.severity == "alert":
                        s.alert_since = s.alert_since or now
                    else:
                        s.alert_since = None
                    alert_due = s.alert_since is not None and (
                        now - s.alert_since >= rule.fire_for(self.th, "alert")
                    )
                    warn_due = now - s.since >= rule.fire_for(self.th, "warn")
                    live = self._live.get(key)
                    if live is None:
                        if rule.after_start and warming:
                            continue
                        sev = "alert" if alert_due else "warn" if warn_due else None
                        if sev is not None:
                            fired.append((rule, fd, sev, s.since))
                    elif live.severity == "warn" and alert_due:
                        raised.append((rule, key, fd))
                    elif live.severity == "alert" and fd.severity == "warn":
                        changed.append((key, fd, "warn"))
                    elif live.shown != (fd.title, fd.subtitle):
                        changed.append((key, fd, live.severity))
                for key in [k for k in self._seen if k[0] == rule.name and k not in found]:
                    del self._seen[key]
                for key in [k for k in self._live if k[0] == rule.name and k not in found]:
                    if any(key[1].startswith(p) for p in blind):
                        continue
                    since = self._clearing.setdefault(key, now)
                    if now - since >= rule.clear_for:
                        over.append((rule, key))
            told = await self._apply(now, silent, fired, raised, changed, over)
            self.passes += 1
            return told

    async def _apply(
        self,
        now: datetime,
        silent: bool,
        fired: list[tuple[Rule, Finding, str, datetime]],
        raised: list[tuple[Rule, tuple[str, str], Finding]],
        changed: list[tuple[tuple[str, str], Finding, str]],
        over: list[tuple[Rule, tuple[str, str]]],
    ) -> int:
        if not (fired or raised or changed or over):
            return 0
        pushes: list[tuple[int, str]] = []
        entries: list[Entry] = []
        async with self._sm() as s:
            for rule, fd, sev, since in fired:
                new = Alert(
                    rule=rule.name, key=fd.key, severity=sev, state="firing", target=rule.target,
                    title=_clip(fd.title, TITLE_MAX) or rule.name,
                    subtitle=_clip(fd.subtitle, SUBTITLE_MAX),
                    detail={**fd.detail, "resolved_title": fd.resolved},
                    started_at=since, updated_at=now,
                    notified_at=None if silent else now,
                )  # fmt: skip
                s.add(new)
                await s.flush()
                self._live[(rule.name, fd.key)] = _Live(new.id, sev, False, (fd.title, fd.subtitle))
                if not silent:
                    pushes.append((new.id, "fired"))
                if rule.on_timeline:
                    entries.append(firing_entry(new, now))
                log.warning(
                    "alert firing",
                    extra={"rule": rule.name, "key": fd.key, "severity": sev, "silent": silent},
                )  # fmt: skip
            for rule, key, fd in raised:
                live = self._live[key]
                row = await s.get(Alert, live.id)
                if row is None:
                    continue
                self._show(row, fd, "alert", now)
                row.acked_at, row.acked_by = None, None
                if not silent:
                    row.notified_at = now
                    pushes.append((row.id, "escalated"))
                live.severity, live.acked, live.shown = "alert", False, (fd.title, fd.subtitle)
                if rule.on_timeline:
                    entries.append(firing_entry(row, now))
                log.warning("alert raised", extra={"rule": rule.name, "key": key[1]})
            for key, fd, sev in changed:
                live = self._live[key]
                row = await s.get(Alert, live.id)
                if row is None:
                    continue
                self._show(row, fd, sev, now)
                live.severity, live.shown = sev, (fd.title, fd.subtitle)
            for rule, key in over:
                live = self._live.pop(key)
                self._clearing.pop(key, None)
                row = await s.get(Alert, live.id)
                if row is None:
                    continue
                row.state, row.resolved_at, row.updated_at = "resolved", now, now
                if row.notified_at is not None:
                    pushes.append((row.id, "resolved"))
                if rule.on_timeline:
                    entries.append(resolved_entry(row, now))
                log.info("alert resolved", extra={"rule": rule.name, "key": key[1]})
            await s.commit()
        for entry in entries:
            if self._record is not None:
                self._record(entry)
        for alert_id, change in pushes:
            if self._notify is not None:
                self._notify(alert_id, change)
        self._announce(now)
        return len(fired) + len(raised) + len(over)

    @staticmethod
    def _show(row: Alert, fd: Finding, sev: str, now: datetime) -> None:
        row.severity = sev
        row.title = _clip(fd.title, TITLE_MAX) or row.title
        row.subtitle = _clip(fd.subtitle, SUBTITLE_MAX)
        row.detail = {**fd.detail, "resolved_title": fd.resolved}
        row.updated_at = now

    def _announce(self, now: datetime) -> None:
        lives = list(self._live.values())
        self._hub.publish(
            "alerts.updated",
            {
                "firing": len(lives),
                "unacked": sum(1 for v in lives if not v.acked),
                "severity": worst([v.severity for v in lives]),
                "updated_at": now.isoformat(),
            },
        )

    # --- what an app does -------------------------------------------------------------

    async def ack(self, alert_id: int, *, by: str) -> dict[str, Any]:
        """Acknowledged: off the Dashboard and off every device's notifications; said
        again only when it gets worse. A resolved or acknowledged one is left as it is."""
        async with self._lock:
            await self.load()
            now = self._clock()
            async with self._sm() as s:
                row = await s.get(Alert, alert_id)
                if row is None:
                    raise AlertError(404, "alert_not_found", "no such alert")
                if row.state != "firing" or row.acked_at is not None:
                    return alert_out(row)
                row.acked_at, row.acked_by, row.updated_at = now, by, now
                await s.commit()
                out = alert_out(row)
            live = self._live.get((row.rule, row.key))
            if live is not None and live.id == alert_id:
                live.acked = True
            if self._notify is not None and row.notified_at is not None:
                self._notify(alert_id, "acked")
            log.info("alert acknowledged", extra={"rule": row.rule, "key": row.key, "by": by})
            self._announce(now)
            return out

    # --- reads ------------------------------------------------------------------------

    async def list(self) -> dict[str, Any]:
        """The firing alerts: alerts before warnings, the newest first."""
        async with self._sm() as s:
            rows = list((await s.execute(select(Alert).where(Alert.state == "firing"))).scalars())
        rows.sort(key=lambda r: (r.severity != "alert", -r.started_at.timestamp(), -r.id))
        return {
            "data": [alert_out(r) for r in rows],
            "firing": len(rows),
            "unacked": sum(1 for r in rows if r.acked_at is None),
            "severity": worst([r.severity for r in rows]),
            "updated_at": self._clock().isoformat(),
        }

    async def get(self, alert_id: int) -> dict[str, Any]:
        async with self._sm() as s:
            row = await s.get(Alert, alert_id)
        if row is None:
            raise AlertError(404, "alert_not_found", "no such alert")
        return alert_out(row)

    async def summary(self) -> dict[str, Any]:
        """The brief's part: how many fire, and the first BRIEF_ITEMS of them."""
        listed = await self.list()
        items = [
            {"rule": a["rule"], "severity": a["severity"], "title": a["title"]}
            for a in listed["data"][:BRIEF_ITEMS]
        ]
        return {"firing": listed["firing"], "items": items}

    async def cleanup(self) -> None:
        now = self._clock()
        if self._cleaned_at is not None and now - self._cleaned_at < CLEANUP_EVERY:
            return
        async with self._sm() as s:
            gone = await s.execute(
                delete(Alert).where(
                    Alert.state == "resolved", Alert.resolved_at < now - self._retention
                )
            )
            await s.commit()
        self._cleaned_at = now
        if getattr(gone, "rowcount", 0):
            log.info("alerts cleanup", extra={"rows": gone.rowcount})  # type: ignore[attr-defined]

    # --- lifecycle --------------------------------------------------------------------

    async def start(self) -> None:
        if self._task is None and self._eval_s > 0:
            self._task = asyncio.create_task(self._loop(), name="alerts")

    async def close(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def _loop(self) -> None:
        while True:
            try:
                await self.evaluate()
            except Exception:
                log.exception("alerts: evaluation failed")
            try:
                await self.cleanup()
            except Exception:
                log.exception("alerts: cleanup failed")
            await asyncio.sleep(self._eval_s)
