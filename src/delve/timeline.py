"""The timeline (C2, API 27): what happened on the machine, in one list.

One row per thing that happened, written when it is noticed:

    boot                 the machine started (the helper's `host.status`: `boot_id`)
    backend_start        this process started
    unit_down, unit_up   a watched unit stopped being active / is active again (two
                         pictures of the machine's units that differ, `delve.machine`)
    unit_failed          a unit nobody watches failed
    llama_stop, llama_start, llama_switch, llama_switch_failed
                         what an app asked of llama-server, and who (`delve.system`)
    run_failed           a run ended as failed (the hub's `run.finished`)
    schedule_missed      a schedule's time passed while the machine was off
    packages             one pacman transaction (the helper's `pacman.log`, D-65)
    incident_opened, incident_closed
                         the agent's cron incidents (the helper's `agent.incidents`)
    alert_firing, alert_resolved
                         an alert fired (again, when it got worse) or is over (C3,
                         `delve.alerts`; written there)
    action               an app asked for one of the quick actions, and who (C4,
                         `delve.actions`; written there)
    boot_report          how the machine came up after a boot (C4, `delve.actions`)

Every row has a category (`system`, `llama`, `runs`, `packages`, `incidents`, `alerts`),
a severity (`info`, `warn`, `alert`), a title and a subtitle written here in English - an
app shows them as they are, so a new kind needs no new app - and `detail`, the kind's own
fields.
`(kind, ref)` is unique: a boot is its `boot_id`, a transaction its start, so reading the
same thing twice writes it once.

What is not here: journal text and a scriptlet's output (they never leave the helper for
this), and anything a model wrote. A unit's row carries its name and systemd's words for
its state. Rows are kept `retention_days`; package transactions of the last
`backfill_days` are read when the timeline is first filled, the rest starts with it.

`GET /api/v1/timeline` lists the rows newest first, without a transaction's package
names; `GET /api/v1/timeline/{id}` is one row with them. The hub event `timeline.updated`
says that rows were added.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import and_, delete, or_, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve import REVISION, __version__
from delve.db.models import Conversation, Run, SystemState, TimelineEvent
from delve.events import Envelope, EventHub
from delve.system import HelperClient, HelperFailed, HelperUnavailable

log = logging.getLogger("delve.timeline")

CATEGORIES = ("system", "llama", "runs", "packages", "incidents", "alerts")
SEVERITIES = ("info", "warn", "alert")
KINDS = {
    "boot": "system",
    "backend_start": "system",
    "unit_down": "system",
    "unit_up": "system",
    "unit_failed": "system",
    "llama_stop": "llama",
    "llama_start": "llama",
    "llama_switch": "llama",
    "llama_switch_failed": "llama",
    "run_failed": "runs",
    "schedule_missed": "runs",
    "packages": "packages",
    "incident_opened": "incidents",
    "incident_closed": "incidents",
    "alert_firing": "alerts",
    "alert_resolved": "alerts",
    "action": "system",
    "boot_report": "system",
}
SCOPE_NAMES = {"system": "System", "operator": "Desktop user", "agent": "Agent"}
PACKAGE_ACTIONS = ("upgraded", "installed", "removed", "reinstalled", "downgraded")
PACKAGE_RESULTS = ("completed", "failed", "interrupted", "unfinished")
OPEN_INCIDENT = ("detected", "alerted")
STATE_KEY = "timeline"
HOST_TIMEOUT_S = 15.0
PACMAN_TIMEOUT_S = 20.0
INCIDENTS_TIMEOUT_S = 35.0
INCIDENTS_EVERY = 3  # every third pass: `hermes cron incidents` is a program start
CLEANUP_EVERY = timedelta(hours=24)
DOWN_CONFIRM = timedelta(seconds=30)  # a unit seen down twice, not one restart in between
LLAMA_QUIET = timedelta(minutes=10)  # after an app's stop / start the unit's change is told
TITLE_MAX, SUBTITLE_MAX = 160, 240
PAGE_DEFAULT, PAGE_MAX = 50, 200


class TimelineError(Exception):
    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


@dataclass(frozen=True, slots=True)
class Entry:
    kind: str
    at: datetime
    ref: str
    title: str
    subtitle: str | None = None
    severity: str = "info"
    detail: dict[str, Any] = field(default_factory=dict)


def _clip(v: Any, limit: int) -> str | None:
    if not isinstance(v, str) or not v.strip():
        return None
    flat = " ".join(v.split())
    return flat if len(flat) <= limit else flat[: limit - 1] + "…"


def _int(v: Any) -> int | None:
    return v if isinstance(v, int) and not isinstance(v, bool) else None


def _at(ts: Any) -> datetime | None:
    if isinstance(ts, (int, float)) and not isinstance(ts, bool) and ts > 0:
        return datetime.fromtimestamp(ts, UTC)
    return None


def _iso(ts: datetime | None) -> str | None:
    return ts.isoformat() if ts is not None else None


# --- what a row says (pure) ------------------------------------------------------------


def boot_entry(host: dict[str, Any]) -> Entry | None:
    boot_id, booted = _clip(host.get("boot_id"), 64), _at(host.get("booted_at"))
    if boot_id is None or booted is None:
        return None
    return Entry("boot", booted, boot_id, "The machine booted", detail={"boot_id": boot_id})


def start_entry(now: datetime) -> Entry:
    version = f"{__version__} ({REVISION[:7]})" if REVISION else __version__
    return Entry(
        "backend_start", now, now.isoformat(), "The backend started", version,
        detail={"version": __version__, "revision": REVISION},
    )  # fmt: skip


def llama_entry(
    kind: str,
    now: datetime,
    *,
    by: str | None = None,
    model: str | None = None,
    previous: str | None = None,
    error: str | None = None,
    down: bool = False,
    elapsed_s: int | None = None,
) -> Entry:
    """`model` and `previous` are the presets' labels (or names); `by` the device."""
    who = f"by {by}" if by else None
    detail = {"by": by, "model": model, "previous": previous, "error": error, "down": down,
              "elapsed_s": elapsed_s}  # fmt: skip
    if kind == "llama_stop":
        title, subtitle, severity = "llama-server stopped", who, "info"
    elif kind == "llama_start":
        title, subtitle, severity = "llama-server started", who, "info"
    elif kind == "llama_switch":
        title, severity = f"Model switched to {model or 'another model'}", "info"
        subtitle = " · ".join(p for p in (f"from {previous}" if previous else None, who) if p)
    else:
        kind, title = "llama_switch_failed", f"{model or 'The new model'} did not load"
        severity = "alert" if down else "warn"
        after = "llama-server is down" if down else f"back on {previous or 'the model before'}"
        subtitle = " · ".join(p for p in (after, who) if p)
    return Entry(kind, now, now.isoformat(), _clip(title, TITLE_MAX) or kind,
                 _clip(subtitle, SUBTITLE_MAX), severity, detail)  # fmt: skip


def unit_entry(
    kind: str,
    at: datetime,
    scope: str,
    row: dict[str, Any],
    *,
    down_s: int | None = None,
) -> Entry:
    """`row` is the machine view's unit (`machine_unit`, or `machine_failed_unit`)."""
    unit = _clip(row.get("unit"), 128) or "?"
    where = SCOPE_NAMES.get(scope, scope)
    word = _clip(row.get("sub"), 24) or _clip(row.get("active"), 24)
    detail = {"scope": scope, "unit": unit, "active": row.get("active"), "sub": row.get("sub"),
              "result": row.get("result"), "description": row.get("description"),
              "down_s": down_s}  # fmt: skip
    if kind == "unit_down":
        title, severity = f"{unit} is down", "alert"
        subtitle = " · ".join(p for p in (where, word) if p)
    elif kind == "unit_up":
        title, severity = f"{unit} is running again", "info"
        subtitle = where
    else:
        kind, title, severity = "unit_failed", f"{unit} failed", "warn"
        subtitle = " · ".join(p for p in (where, _clip(row.get("description"), 120)) if p)
    return Entry(kind, at, f"{scope}:{unit}:{at.isoformat()}", title, subtitle, severity, detail)


def _package(raw: Any) -> dict[str, Any] | None:
    if not isinstance(raw, dict) or raw.get("action") not in PACKAGE_ACTIONS:
        return None
    name = _clip(raw.get("name"), 128)
    if name is None:
        return None
    return {"action": raw["action"], "name": name, "old": _clip(raw.get("old"), 64),
            "new": _clip(raw.get("new"), 64)}  # fmt: skip


def packages_entry(tx: dict[str, Any]) -> Entry | None:
    """One transaction of the helper's `pacman.log`; None for a row that is not one."""
    started = _at(tx.get("started_at"))
    result = tx.get("result")
    if started is None or result not in PACKAGE_RESULTS:
        return None
    ended = _at(tx.get("ended_at"))
    counts = {a: _int(tx.get(a)) or 0 for a in PACKAGE_ACTIONS}
    said = ", ".join(f"{n} {a}" for a, n in counts.items() if n)
    if result == "completed":
        title = said or "A transaction without a package"
    else:
        head = {"failed": "A transaction failed", "interrupted": "A transaction was interrupted",
                "unfinished": "A transaction did not finish"}[result]  # fmt: skip
        title = f"{head} ({said})" if said else head
    rows = tx.get("packages")
    packages = [p for p in map(_package, rows if isinstance(rows, list) else []) if p]
    detail = {
        "result": result,
        "command": _clip(tx.get("command"), 200),
        "started_at": _iso(started),
        "ended_at": _iso(ended),
        **counts,
        "warnings": _int(tx.get("warnings")) or 0,
        "pacnew": _int(tx.get("pacnew")) or 0,
        "packages": packages,
        "packages_truncated": tx.get("packages_truncated") is True
        or len(packages) < sum(counts.values()),
    }
    return Entry(
        "packages", ended or started, str(int(started.timestamp())), title, detail["command"],
        "info" if result == "completed" else "warn", detail,
    )  # fmt: skip


def run_entry(
    now: datetime, run_id: str, conversation_id: str, error: str | None, *,
    conversation: str | None = None, origin: str | None = None,
) -> Entry:  # fmt: skip
    subtitle = " · ".join(p for p in (_clip(conversation, 120), _clip(error, 100)) if p)
    return Entry(
        "run_failed", now, run_id, "A run failed", subtitle or None, "warn",
        {"run_id": run_id, "conversation_id": conversation_id, "error": _clip(error, 200),
         "origin": origin},
    )  # fmt: skip


def missed_entry(schedule: dict[str, Any], missed: datetime) -> Entry:
    """`schedule` is the schedule as the API gives it; `missed` the time that passed."""
    name = _clip(schedule.get("name"), 120) or "A schedule"
    return Entry(
        "schedule_missed", missed, f"{schedule.get('id')}:{missed.isoformat()}",
        f"{name} was missed", "the machine was not running", "warn",
        {"schedule_id": str(schedule.get("id")), "name": name, "kind": schedule.get("kind"),
         "missed_at": missed.isoformat(), "next_run_at": schedule.get("next_run_at")},
    )  # fmt: skip


def incident_entry(now: datetime, incident: dict[str, Any], state: str) -> Entry:
    """`state`: what the incident is now - detected, alerted, resolved, closed, or gone."""
    ident = str(incident.get("id"))
    job = _clip(incident.get("job"), 120) or ident
    detail = {
        "id": ident,
        "job": incident.get("job"),
        "state": state,
        "type": incident.get("type"),
        "error": _clip(incident.get("error"), 200),
        "first_seen": incident.get("first_seen"),
        "last_seen": incident.get("last_seen"),
    }
    if state in OPEN_INCIDENT:
        return Entry("incident_opened", now, f"{ident}:{now.isoformat()}", f"{job} is failing",
                     _clip(incident.get("error"), SUBTITLE_MAX), "warn", detail)  # fmt: skip
    title = f"{job} works again" if state == "resolved" else f"The incident of {job} was closed"
    return Entry("incident_closed", now, f"{ident}:{now.isoformat()}", title, None, "info", detail)


def event_out(row: TimelineEvent, *, full: bool = False) -> dict[str, Any]:
    """One row. `detail` is the kind's own object (the README lists them); the list leaves
    a transaction's `packages` out - `GET /api/v1/timeline/{id}` has them."""
    detail = dict(row.detail or {})
    if not full:
        detail.pop("packages", None)
    return {
        "id": row.id,
        "at": row.at.isoformat(),
        "kind": row.kind,
        "category": row.category,
        "severity": row.severity,
        "title": row.title,
        "subtitle": row.subtitle,
        "detail": detail,
    }


# --- the service -----------------------------------------------------------------------


@dataclass(slots=True)
class _Unit:
    up: bool
    row: dict[str, Any]
    pending: datetime | None = None  # first seen down, not told yet
    down_at: datetime | None = None


class TimelineService:
    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        hub: EventHub,
        helper: HelperClient,
        *,
        poll_s: float = 300.0,
        retention_days: int = 90,
        backfill_days: int = 30,
        llama_unit: str = "llama-server.service",
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._sm = sessionmaker
        self._hub = hub
        self._helper = helper
        self._poll_s = poll_s
        self._retention = timedelta(days=retention_days)
        self._backfill = timedelta(days=backfill_days)
        self._llama_unit = llama_unit
        self._clock = clock
        self._task: asyncio.Task[None] | None = None
        self._writes: set[asyncio.Task[None]] = set()
        self._units: dict[tuple[str, str], _Unit] = {}
        self._failed: dict[str, set[str]] = {}
        self._quiet_until: datetime | None = None
        self._state: dict[str, Any] | None = None  # system_state['timeline']
        self._cleaned_at: datetime | None = None
        self._no_verb: set[str] = set()  # verbs an older helper refused, logged once
        self._incidents_read = False
        self.passes = 0  # completed polls (tests)

    # --- writing ----------------------------------------------------------------------

    async def write(self, entries: list[Entry]) -> int:
        """Adds what is not there yet; the number of new rows."""
        if not entries:
            return 0
        latest: int | None = None
        added = 0
        async with self._sm() as s:
            for e in entries:
                new_id = (
                    await s.execute(
                        insert(TimelineEvent)
                        .values(
                            at=e.at,
                            kind=e.kind,
                            category=KINDS[e.kind],
                            severity=e.severity,
                            ref=e.ref,
                            title=e.title,
                            subtitle=e.subtitle,
                            detail=e.detail,
                        )
                        .on_conflict_do_nothing(
                            index_elements=[TimelineEvent.kind, TimelineEvent.ref]
                        )
                        .returning(TimelineEvent.id)
                    )
                ).scalar()
                if new_id is not None:
                    added += 1
                    latest = max(latest or 0, new_id)
            await s.commit()
        if latest is not None:
            self._hub.publish(
                "timeline.updated", {"latest_id": latest, "updated_at": self._clock().isoformat()}
            )
        return added

    async def _write_one(self, entry: Entry) -> None:
        try:
            await self.write([entry])
        except Exception:
            log.exception("timeline row not written", extra={"kind": entry.kind})

    def record(self, entry: Entry | None) -> None:
        """From synchronous code inside the loop: written in the background, never raises."""
        if entry is None:
            return
        try:
            task = asyncio.get_running_loop().create_task(self._write_one(entry), name="timeline")
        except RuntimeError:
            return
        self._writes.add(task)
        task.add_done_callback(self._writes.discard)

    async def drain(self) -> None:
        """Until everything recorded so far is written (tests, shutdown)."""
        while self._writes:
            await asyncio.gather(*list(self._writes), return_exceptions=True)

    # --- what the other services tell ---------------------------------------------------

    def llama(self, kind: str, **fields: Any) -> None:
        """SystemService: an app stopped, started or switched llama-server."""
        now = self._clock()
        self._quiet_until = now + LLAMA_QUIET
        self.record(llama_entry(kind, now, **fields))

    def missed(self, schedule: dict[str, Any], missed: datetime) -> None:
        """ScheduleService: a schedule's time passed unfired."""
        self.record(missed_entry(schedule, missed))

    def listener(self, env: Envelope) -> None:
        """The hub: a run that ended as failed."""
        if env.type == "run.finished" and env.data.get("status") == "failed":
            with contextlib.suppress(RuntimeError):
                task = asyncio.get_running_loop().create_task(
                    self._run_failed(dict(env.data)), name="timeline-run"
                )
                self._writes.add(task)
                task.add_done_callback(self._writes.discard)

    async def _run_failed(self, data: dict[str, Any]) -> None:
        try:
            run_id, conv_id = str(data.get("run_id")), str(data.get("conversation_id"))
            async with self._sm() as s:
                conv = await s.get(Conversation, conv_id)
                run = await s.get(Run, run_id)
            await self.write([
                run_entry(
                    self._clock(), run_id, conv_id, data.get("error"),
                    conversation=(conv.title or conv.preview) if conv is not None else None,
                    origin=run.origin if run is not None else None,
                )
            ])  # fmt: skip
        except Exception:
            log.exception("timeline: failed run not written")

    def units(self, units: dict[str, Any]) -> None:
        """MachineService: the units as just read (`machine.units`). The first picture of
        a scope is where it starts; after that a watched unit that is down in two pictures
        `DOWN_CONFIRM` apart is told, and so is its return; a failed unit nobody watches
        is told when it appears."""
        now = self._clock()
        quiet = self._quiet_until is not None and now < self._quiet_until
        for scope in units.get("scopes") or []:
            if scope.get("error"):
                continue
            name = str(scope.get("scope"))
            watched = [w for w in scope.get("watched") or [] if w.get("unit")]
            for w in watched:
                if w.get("state") == "unknown":
                    continue
                up = w.get("state") == "ok"
                key = (name, w["unit"])
                seen = self._units.get(key)
                silent = quiet and key == ("operator", self._llama_unit)
                if seen is None:
                    self._units[key] = _Unit(up, w, down_at=None if up else now)
                elif seen.up and not up:
                    first = seen.pending or now
                    if silent or now - first >= DOWN_CONFIRM:
                        seen.up, seen.pending, seen.down_at, seen.row = False, None, first, w
                        if not silent:
                            self.record(unit_entry("unit_down", first, name, w))
                    else:
                        seen.pending = first
                elif seen.up:
                    seen.pending = None  # one restart between two pictures
                elif up:
                    down_s = int((now - seen.down_at).total_seconds()) if seen.down_at else None
                    seen.up, seen.pending, seen.down_at, seen.row = True, None, None, w
                    if not silent:
                        self.record(unit_entry("unit_up", now, name, w, down_s=down_s))
            names = {w["unit"] for w in watched}
            failed = {f["unit"]: f for f in scope.get("failed") or []
                      if f.get("unit") and f["unit"] not in names}  # fmt: skip
            before = self._failed.get(name)
            if before is not None:
                for unit in failed.keys() - before:
                    self.record(unit_entry("unit_failed", now, name, failed[unit]))
            self._failed[name] = set(failed)

    # --- what is asked of the helper ----------------------------------------------------

    async def _ask(
        self, verb: str, timeout_s: float, arg: str | None = None
    ) -> dict[str, Any] | None:
        try:
            return await self._helper.call(verb, arg=arg, timeout_s=timeout_s)
        except HelperUnavailable:
            return None
        except HelperFailed as exc:
            if exc.code == "unknown_verb":
                if verb not in self._no_verb:
                    self._no_verb.add(verb)
                    log.warning("timeline: the helper has no such verb", extra={"verb": verb})
            else:
                why = (exc.message or exc.code)[:200]
                log.warning("timeline: helper failed", extra={"verb": verb, "error": why})
            return None

    async def _load_state(self) -> dict[str, Any]:
        if self._state is None:
            async with self._sm() as s:
                row = await s.get(SystemState, STATE_KEY)
            self._state = dict(row.value) if row is not None else {}
        return self._state

    async def _save_state(self) -> None:
        stmt = insert(SystemState).values(key=STATE_KEY, value=self._state or {})
        stmt = stmt.on_conflict_do_update(
            index_elements=[SystemState.key],
            set_={"value": stmt.excluded.value, "updated_at": self._clock()},
        )
        async with self._sm() as s:
            await s.execute(stmt)
            await s.commit()

    async def started(self) -> None:
        """This start, and the boot it belongs to (written once per boot)."""
        now = self._clock()
        entries = [start_entry(now)]
        host = await self._ask("host.status", HOST_TIMEOUT_S)
        boot = boot_entry(host) if host is not None else None
        if boot is not None:
            entries.insert(0, boot)
        await self.write(entries)

    async def packages(self) -> int:
        """The transactions since the last one told (the first time: `backfill_days`)."""
        state = await self._load_state()
        since = _int(state.get("pacman_since"))
        if since is None:
            since = int((self._clock() - self._backfill).timestamp())
        data = await self._ask("pacman.log", PACMAN_TIMEOUT_S, str(since))
        if data is None:
            return 0
        rows = data.get("transactions")
        entries = [e for e in map(packages_entry, rows if isinstance(rows, list) else []) if e]
        added = await self.write(entries)
        newest = max((int(e.ref) for e in entries), default=since)
        if newest != state.get("pacman_since"):
            state["pacman_since"] = newest
            await self._save_state()
        return added

    async def incidents(self) -> int:
        """The agent's cron incidents against what they were at the last look; the first
        look is where it starts."""
        data = await self._ask("agent.incidents", INCIDENTS_TIMEOUT_S)
        rows = data.get("incidents") if data is not None else None
        if not isinstance(rows, list):
            return 0
        state = await self._load_state()
        before = state.get("incidents")
        now = self._clock()
        current = {str(i.get("id")): i for i in rows if isinstance(i, dict) and i.get("id")}
        entries: list[Entry] = []
        if isinstance(before, dict):
            for ident, inc in current.items():
                was = (before.get(ident) or {}).get("state")
                is_open, was_open = inc.get("state") in OPEN_INCIDENT, was in OPEN_INCIDENT
                if is_open != was_open:
                    entries.append(incident_entry(now, inc, str(inc.get("state"))))
            for ident, old in before.items():
                if ident not in current and (old or {}).get("state") in OPEN_INCIDENT:
                    entries.append(incident_entry(now, {"id": ident, **(old or {})}, "closed"))
        after = {
            k: {"state": i.get("state"), "job": i.get("job"), "error": _clip(i.get("error"), 200)}
            for k, i in current.items()
        }
        added = await self.write(entries)
        if after != before:
            state["incidents"] = after
            await self._save_state()
        self._incidents_read = True
        return added

    def incident_states(self) -> dict[str, dict[str, Any]] | None:
        """The agent's cron incidents as the last look found them (`{id: {state, job,
        error}}`); None before the first look of this process (C3's incident_open)."""
        if not self._incidents_read or self._state is None:
            return None
        rows = self._state.get("incidents")
        return {k: dict(v) for k, v in rows.items()} if isinstance(rows, dict) else None

    async def cleanup(self) -> None:
        now = self._clock()
        if self._cleaned_at is not None and now - self._cleaned_at < CLEANUP_EVERY:
            return
        async with self._sm() as s:
            gone = await s.execute(
                delete(TimelineEvent).where(TimelineEvent.at < now - self._retention)
            )
            await s.commit()
        self._cleaned_at = now
        if getattr(gone, "rowcount", 0):
            log.info("timeline cleanup", extra={"rows": gone.rowcount})  # type: ignore[attr-defined]

    async def poll(self) -> None:
        for step in (self.packages, self.cleanup):
            try:
                await step()
            except Exception:
                log.exception("timeline poll failed", extra={"step": step.__name__})
        if self.passes % INCIDENTS_EVERY == 0:
            try:
                await self.incidents()
            except Exception:
                log.exception("timeline poll failed", extra={"step": "incidents"})
        self.passes += 1

    # --- reads --------------------------------------------------------------------------

    async def list(
        self, *, limit: int = PAGE_DEFAULT, before: int | None = None, category: str | None = None
    ) -> dict[str, Any]:
        """Newest first by when it happened; `before` is the id of the last row of the
        page before. `more` says whether older rows follow."""
        limit = max(1, min(limit, PAGE_MAX))
        q = select(TimelineEvent)
        if category is not None:
            q = q.where(TimelineEvent.category == category)
        async with self._sm() as s:
            if before is not None:
                edge = await s.get(TimelineEvent, before)
                if edge is None:
                    raise TimelineError(404, "event_not_found", "no such event")
                q = q.where(
                    or_(
                        TimelineEvent.at < edge.at,
                        and_(TimelineEvent.at == edge.at, TimelineEvent.id < edge.id),
                    )
                )
            q = q.order_by(TimelineEvent.at.desc(), TimelineEvent.id.desc()).limit(limit + 1)
            rows = list((await s.execute(q)).scalars())
        return {
            "data": [event_out(r) for r in rows[:limit]],
            "more": len(rows) > limit,
            "updated_at": self._clock().isoformat(),
        }

    async def get(self, event_id: int) -> dict[str, Any]:
        async with self._sm() as s:
            row = await s.get(TimelineEvent, event_id)
        if row is None:
            raise TimelineError(404, "event_not_found", "no such event")
        return event_out(row, full=True)

    # --- lifecycle ----------------------------------------------------------------------

    async def start(self) -> None:
        if self._task is None and self._poll_s > 0:
            self._task = asyncio.create_task(self._loop(), name="timeline")

    async def close(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        with contextlib.suppress(Exception):
            await asyncio.wait_for(self.drain(), 5)

    async def _loop(self) -> None:
        try:
            await self.started()
        except Exception:
            log.exception("timeline: the start was not written")
        while True:
            await self.poll()
            await asyncio.sleep(self._poll_s)
