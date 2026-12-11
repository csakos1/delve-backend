"""Quick actions without the model, and the report after a boot (C4, API 32; W2, API 34).

What the app may ask the machine to do, each one fixed - nothing in a request chooses what
runs (delve-infra D-68):

    hermes_restart   the agent's gateway restarts (the helper's `hermes.restart`)
    smart_refresh    the disks' SMART is read now, not at the timer's next turn
    pacman_cache     old packages leave pacman's cache (`paccache -rk2`; a dry run first)
    updates_check    the update check runs now (the agent's cron job `arch-updates`)
    water_level      the water level is read now (the cron job `balaton-water`)
    reboot           the machine restarts ten seconds later
    poweroff         the machine powers off ten seconds later (W2, API 34)

`GET /api/v1/actions` lists them with what each did last (`system_state['actions']`) and
what an action that ends things would end now (the active and queued runs, the terminal
commands running); `GET /api/v1/actions/{name}` is one, with its preview (pacman_cache:
the dry run's packages and bytes); `POST /api/v1/actions/{name}` does it. hermes_restart,
reboot and poweroff end an active run: refused (409 `run_active`) unless `force`, which
stops it first; the queue waits meanwhile. The reboot, the power-off and the cleanup are
refused while pacman runs (409 `busy`); the reboot and the power-off while the other one
is on its way (409 `going_down`). One of a name at a time (409 `in_progress`). Each one
done or failed is a timeline row (`action`, with the device that asked); the hub event
`actions.updated` names the action whose row changed.

The power-off first stops the waker's follow-ups (delve-infra D-70): a wake sends once
more 20, 60 and 120 s later, and one of those would start the machine again. Without an
answer from the waker it powers off all the same (`wake_cancel: "failed"`). Then a data
push (`system`, event `power`) tells the phones that the machine is going down - and again
when the system powers off from elsewhere (its own menu, its button), sent while the
backend stops.

After a boot `BootReport` waits until llama-server (unless it was stopped on purpose) and
Hermes answer, at most `wait_s`, then writes what it found to the timeline (`boot_report`:
how long each took after the boot, the failed units, who asked for the reboot) and pushes
it (`system`, event `boot`). Once per boot (`system_state['boot_report']`), and only for a
boot the backend saw from its start: one hours old is the backend restarting. A boot no
reboot from here explains may have been a wake: the waker says when it sent the last one.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Awaitable, Callable, Coroutine
from datetime import UTC, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve.db.models import ACTIVE_RUN_STATUSES, Run, SystemState, TimelineEvent
from delve.events import EventHub
from delve.hermes.client import HermesClient, HermesError, HermesUnavailable
from delve.llama import LlamaClient, LlamaUnavailable
from delve.machine import MachineService, units_out
from delve.runs.manager import NotFound, RunManager
from delve.system import HelperClient, HelperFailed, HelperUnavailable
from delve.timeline import SUBTITLE_MAX, TITLE_MAX, Entry, _clip
from delve.waker import WakerClient, WakerUnavailable

log = logging.getLogger("delve.actions")

NAMES = (
    "hermes_restart",
    "smart_refresh",
    "pacman_cache",
    "updates_check",
    "water_level",
    "reboot",
    "poweroff",
)
LABELS = {
    "hermes_restart": "Hermes restart",
    "smart_refresh": "SMART check",
    "pacman_cache": "Package cache cleanup",
    "updates_check": "Update check",
    "water_level": "Water level check",
    "reboot": "Reboot",
    "poweroff": "Power off",
}
CRON_JOBS = {"updates_check": "arch-updates", "water_level": "balaton-water"}
ENDS_A_RUN = frozenset({"hermes_restart", "reboot", "poweroff"})
GOES_DOWN = {"reboot": "host.reboot", "poweroff": "host.poweroff"}
RESULTS = ("ok", "started", "failed")
STATE_KEY = "actions"
BOOT_KEY = "boot_report"
STATUS_TIMEOUT_S = 15.0
CONTROL_TIMEOUT_S = 45.0  # the helper's systemctl (25 s) and the status read after it
CACHE_TIMEOUT_S = 50.0  # a dry run, the cleanup unit (25 s), a dry run
CRON_TIMEOUT_S = 35.0
SMART_WAIT_S = 240.0  # a new SMART summary is expected by then
SMART_POLL_S = 10.0
HERMES_BACK_S = 200.0  # the gateway's start waits up to 120 s for llama
# a reboot or power-off asked this long ago that did not come: the queue goes on
REBOOT_GIVE_UP_S = 180.0
REPORT_WITHIN = timedelta(minutes=15)  # a boot older than this when the backend starts
ASKED_WITHIN = timedelta(minutes=10)  # a reboot or a wake this long before the boot: its cause
WAKE_SKEW = timedelta(seconds=30)  # the waker's clock and this one's, early after a boot
TZ = ZoneInfo("Europe/Budapest")
STOPPING_TIMEOUT_S = 1.5
POWERING_OFF = frozenset({"poweroff.target", "halt.target"})
RESTARTING = frozenset({"reboot.target", "kexec.target", "soft-reboot.target"})


class ActionError(Exception):
    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


def _iso(ts: datetime | None) -> str | None:
    return ts.isoformat() if ts is not None else None


def _parse(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    with contextlib.suppress(ValueError):
        return datetime.fromisoformat(value)
    return None


def _int(v: Any) -> int | None:
    return v if isinstance(v, int) and not isinstance(v, bool) else None


def size_text(n: int) -> str:
    """Bytes as the subtitles say them: 2.1 GiB, 512 MiB, 18 KiB."""
    size, unit = float(n), "B"
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if size < 1024 or unit == "TiB":
            break
        size /= 1024
    return f"{size:.0f} {unit}" if unit == "B" or size >= 100 else f"{size:.1f} {unit}"


def duration_text(seconds: float) -> str:
    s = max(0, round(seconds))
    if s < 60:
        return f"{s} s"
    m, s = divmod(s, 60)
    return f"{m} min {s} s" if s else f"{m} min"


# --- what a row says (pure) ------------------------------------------------------------


def last_out(
    at: datetime,
    by: str | None,
    result: str,
    *,
    error: str | None = None,
    detail: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """What an action did last. result: ok (done) | started (runs on: a cron job, SMART
    until its summary is new) | failed; detail: the action's own fields."""
    return {
        "at": at.isoformat(),
        "by": by,
        "result": result,
        "error": error,
        "detail": dict(detail or {}),
    }


def action_out(name: str, last: dict[str, Any] | None, *, running: bool) -> dict[str, Any]:
    return {"name": name, "running": running, "last": dict(last) if last else None}


def action_entry(
    name: str,
    at: datetime,
    by: str | None,
    result: str,
    *,
    error: str | None = None,
    detail: dict[str, Any] | None = None,
) -> Entry:
    """The timeline row of one action done (or tried)."""
    d = dict(detail or {})
    label = LABELS.get(name, name)
    who = f"by {by}" if by else None
    severity = "info"
    what: str | None = None
    if result == "failed":
        title, severity, what = f"{label} failed", "warn", _clip(error, 120)
    elif name == "hermes_restart":
        title = "Hermes restarted"
    elif name == "smart_refresh":
        title = "SMART check started"
    elif name == "pacman_cache":
        removed, freed = _int(d.get("removed")) or 0, _int(d.get("bytes")) or 0
        if removed:
            title = "Package cache cleaned"
            what = f"{removed} packages · {size_text(freed)} freed"
        else:
            title = "Package cache: nothing to remove"
    elif name == "updates_check":
        title = "Update check started"
    elif name == "water_level":
        title = "Water level check started"
    elif name in GOES_DOWN:
        title = "Reboot asked" if name == "reboot" else "Power off asked"
        in_s = _int(d.get("in_s"))
        what = f"in {in_s} s" if in_s else ("already on its way" if d.get("already") else None)
        if d.get("wake_cancel") == "failed":
            severity = "warn"
            what = " · ".join(p for p in (what, "the waker did not answer") if p)
    else:
        title = label
    subtitle = " · ".join(p for p in (what, who) if p) or None
    detail_out = {"action": name, "by": by, "result": result, "error": _clip(error, 200), **d}
    return Entry(
        "action",
        at,
        f"{name}:{at.isoformat()}",
        _clip(title, TITLE_MAX) or name,
        _clip(subtitle, SUBTITLE_MAX),
        severity,
        detail_out,
    )


def boot_report_entry(
    at: datetime,
    boot_id: str,
    booted_at: datetime,
    *,
    llama_s: float | None,
    llama_wanted: bool,
    hermes_s: float | None,
    failed: list[str],
    asked_by: str | None = None,
    asked_at: datetime | None = None,
    woken_at: datetime | None = None,
    woken_by: str | None = None,
    waited_s: float = 0.0,
) -> Entry:
    """How the machine came up: llama-server and Hermes in how long after the boot (as the
    backend first saw them; None: not within the wait), the units failed when it looked;
    who asked for the reboot, or when the waker woke it (W2: `woken_by` is the waker's
    `Tailscale-User-Login`, the same for every device of one person, so the row says
    "woken remotely" and the time, local)."""
    llama_ok = llama_s is not None or not llama_wanted
    up = llama_ok and hermes_s is not None
    ready = max(s for s in (llama_s, hermes_s, 0.0) if s is not None)
    if up and not failed:
        title, severity = f"The machine is back · ready in {duration_text(ready)}", "info"
    elif up:
        n = len(failed)
        title, severity = f"The machine is back · {n} failed unit{'s' if n > 1 else ''}", "warn"
    else:
        missing = [
            w for w, ok in (("llama-server", llama_ok), ("Hermes", hermes_s is not None)) if not ok
        ]
        title, severity = f"The machine is back · {' and '.join(missing)} not up", "warn"
    parts = [
        f"llama-server {duration_text(llama_s)}"
        if llama_s is not None
        else ("llama-server stopped" if not llama_wanted else None),
        f"Hermes {duration_text(hermes_s)}" if hermes_s is not None else None,
        f"asked by {asked_by}" if asked_by else None,
        f"woken remotely at {woken_at.astimezone(TZ):%H:%M}" if woken_at is not None else None,
    ]
    detail = {
        "boot_id": boot_id,
        "booted_at": booted_at.isoformat(),
        "llama_s": round(llama_s) if llama_s is not None else None,
        "llama_wanted": llama_wanted,
        "hermes_s": round(hermes_s) if hermes_s is not None else None,
        "failed": failed[:20],
        "asked_by": asked_by,
        "asked_at": _iso(asked_at),
        "woken_at": _iso(woken_at),
        "woken_by": woken_by,
        "waited_s": round(waited_s),
    }
    return Entry(
        "boot_report",
        at,
        boot_id,
        _clip(title, TITLE_MAX) or "boot_report",
        _clip(" · ".join(p for p in parts if p), SUBTITLE_MAX),
        severity,
        detail,
    )


# --- shared --------------------------------------------------------------------------


async def _load(sm: async_sessionmaker[AsyncSession], key: str) -> dict[str, Any]:
    async with sm() as s:
        row = await s.get(SystemState, key)
    return dict(row.value) if row is not None and isinstance(row.value, dict) else {}


async def _save(sm: async_sessionmaker[AsyncSession], key: str, value: dict[str, Any]) -> None:
    stmt = insert(SystemState).values(key=key, value=value)
    stmt = stmt.on_conflict_do_update(
        index_elements=[SystemState.key],
        set_={"value": stmt.excluded.value, "updated_at": func.now()},
    )
    async with sm() as s:
        await s.execute(stmt)
        await s.commit()


Write = Callable[[list[Entry]], Awaitable[int]]


async def powering_off(timeout_s: float = STOPPING_TIMEOUT_S) -> bool:
    """True while the system powers off: systemd's job queue holds poweroff.target or
    halt.target, and no reboot. Read while the backend stops, to tell a power-off from the
    machine's own menu or button apart from the backend restarting (or a reboot); False
    whenever it cannot tell. `systemctl list-jobs` needs no privilege; the D-Bus broker
    stops after the backend (it is ordered before basic.target)."""
    try:
        proc = await asyncio.create_subprocess_exec(
            "systemctl", "list-jobs", "--no-legend", "--no-pager",
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )  # fmt: skip
    except OSError:
        return False
    try:
        async with asyncio.timeout(timeout_s):
            out, _ = await proc.communicate()
    except TimeoutError:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        with contextlib.suppress(Exception):
            await proc.wait()
        return False
    words = set(out.decode(errors="replace").split())
    return bool(words & POWERING_OFF) and not words & RESTARTING


# --- the actions -------------------------------------------------------------------------


class ActionService:
    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        hub: EventHub,
        helper: HelperClient,
        manager: RunManager,
        hermes: HermesClient,
        *,
        machine: MachineService | None = None,
        jobs: Callable[[], Awaitable[int]] | None = None,
        write: Write | None = None,
        waker: WakerClient | None = None,
        power: Callable[..., None] | None = None,
        smart_wait_s: float = SMART_WAIT_S,
        smart_poll_s: float = SMART_POLL_S,
        hermes_back_s: float = HERMES_BACK_S,
        reboot_give_up_s: float = REBOOT_GIVE_UP_S,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._sm = sessionmaker
        self._hub = hub
        self._reboot_give_up_s = reboot_give_up_s
        self._helper = helper
        self._mgr = manager
        self._hermes = hermes
        self._machine = machine
        self._jobs = jobs  # JobsService: how many terminal commands are running
        self._write = write  # TimelineService.write
        self._waker = waker  # the follow-ups of a recent wake stop before a power-off
        self._power = power  # PushService.power: the phones learn the machine goes down
        self._smart_wait_s = smart_wait_s
        self._smart_poll_s = smart_poll_s
        self._hermes_back_s = hermes_back_s
        self._clock = clock
        self._locks = {name: asyncio.Lock() for name in NAMES}
        self._last: dict[str, dict[str, Any]] | None = None
        self._tasks: set[asyncio.Task[None]] = set()
        # a reboot or power-off on its way: the wait that gives the queue back, and what
        # the queue was before the first one held it
        self._down: asyncio.Task[None] | None = None
        self._down_was_held = False
        self._told_down: float | None = None  # monotonic: when the power push went out

    # --- reads --------------------------------------------------------------------------

    async def _lasts(self) -> dict[str, dict[str, Any]]:
        if self._last is None:
            raw = await _load(self._sm, STATE_KEY)
            self._last = {k: dict(v) for k, v in raw.items() if k in NAMES and isinstance(v, dict)}
        return self._last

    def _row(self, name: str, lasts: dict[str, dict[str, Any]]) -> dict[str, Any]:
        return action_out(name, lasts.get(name), running=self._locks[name].locked())

    async def _runs(self) -> dict[str, int]:
        async with self._sm() as s:
            rows = (
                await s.execute(
                    select(Run.status, func.count())
                    .where(Run.status.in_((*ACTIVE_RUN_STATUSES, "queued")))
                    .group_by(Run.status)
                )
            ).all()
        counts = {status: int(n) for status, n in rows}
        queued = counts.pop("queued", 0)
        return {"active": sum(counts.values()), "queued": queued}

    async def list(self) -> dict[str, Any]:
        lasts = await self._lasts()
        jobs = 0
        if self._jobs is not None:
            with contextlib.suppress(Exception):
                jobs = await self._jobs()
        return {
            "data": [self._row(n, lasts) for n in NAMES],
            "runs": await self._runs(),
            "jobs": jobs,
            "updated_at": self._clock().isoformat(),
        }

    @property
    def told_down(self) -> bool:
        """The phones were told of a power-off asked here, recently enough that it is the
        one the system is doing now."""
        return (
            self._told_down is not None
            and time.monotonic() - self._told_down < self._reboot_give_up_s
        )

    def _going_down(self) -> bool:
        return self._down is not None and not self._down.done()

    async def get(self, name: str) -> dict[str, Any]:
        """One action; pacman_cache with the dry run's numbers (`preview`: packages, bytes,
        keep, busy - null when the helper could not say)."""
        if name not in NAMES:
            raise ActionError(404, "action_not_found", "no such action")
        out = self._row(name, await self._lasts())
        preview: dict[str, Any] | None = None
        if name == "pacman_cache":
            try:
                raw = await self._helper.call("pacman.cache_status", timeout_s=STATUS_TIMEOUT_S)
                preview = {
                    "packages": _int(raw.get("packages")) or 0,
                    "bytes": _int(raw.get("bytes")) or 0,
                    "keep": _int(raw.get("keep")),
                    "busy": raw.get("busy") is True,
                }
            except (HelperUnavailable, HelperFailed) as exc:
                log.warning("pacman cache preview", extra={"error": str(exc)[:200]})
        return {**out, "preview": preview}

    # --- doing ----------------------------------------------------------------------------

    async def run(self, name: str, *, by: str | None, force: bool = False) -> dict[str, Any]:
        if name not in NAMES:
            raise ActionError(404, "action_not_found", "no such action")
        lock = self._locks[name]
        if lock.locked():
            raise ActionError(409, "in_progress", "this action is already running")
        async with lock:
            self._announce(name)
            try:
                result, detail = await self._do(name, force=force)
            except ActionError:
                raise
            except HelperUnavailable as exc:
                await self._record(
                    name, by, "failed", error="the privileged helper is not reachable"
                )
                raise ActionError(
                    503, "helper_unavailable", "the privileged helper is not reachable"
                ) from exc
            except HelperFailed as exc:
                if exc.code == "busy" and "on its way" in (exc.message or ""):
                    # the helper: "a reboot is on its way" / "a power-off is on its way"
                    raise ActionError(409, "going_down", exc.message) from exc
                if exc.code == "busy":
                    raise ActionError(409, "busy", "pacman is running") from exc
                if exc.code == "unknown_verb":
                    raise ActionError(
                        501, "not_supported", "the helper is older than this action"
                    ) from exc
                if exc.code == "unit_not_found":
                    raise ActionError(409, "not_installed", exc.message or exc.code) from exc
                await self._record(name, by, "failed", error=exc.message or exc.code)
                raise ActionError(502, "helper_failed", exc.message or exc.code) from exc
            await self._record(name, by, result, detail=detail)
        self._announce(name)
        return self._row(name, await self._lasts())

    async def _do(self, name: str, *, force: bool) -> tuple[str, dict[str, Any]]:
        if name == "smart_refresh":
            raw = await self._helper.call("smart.refresh", timeout_s=CONTROL_TIMEOUT_S)
            prev = raw.get("smart_at")
            self._spawn(self._smart_done(prev if isinstance(prev, int) else None), "smart")
            return "started", {"smart_at": None}
        if name == "pacman_cache":
            raw = await self._helper.call("pacman.cache_clean", timeout_s=CACHE_TIMEOUT_S)
            return "ok", {k: _int(raw.get(k)) or 0 for k in ("removed", "bytes", "left")}
        if name in CRON_JOBS:
            return "started", await self._cron(CRON_JOBS[name])
        # the three that end what is running
        active = self._mgr.active_run_id
        if active is not None and not force:
            raise ActionError(409, "run_active", "a run is active; this would end it")
        # while a reboot or a power-off is on its way, the hold is that one's to give back
        going_down = self._going_down()
        was_held = self._down_was_held if going_down else self._mgr.held
        self._mgr.hold(True)  # no queued run may start meanwhile
        try:
            if active is not None:
                with contextlib.suppress(NotFound):
                    await self._mgr.stop(active)
            if name == "hermes_restart":
                await self._helper.call("hermes.restart", timeout_s=CONTROL_TIMEOUT_S)
                self._spawn(self._release_after_hermes(was_held), "hermes-back")
                return "ok", {"stopped_run": active}
            host = await self._helper.call("host.status", timeout_s=STATUS_TIMEOUT_S)
            wake = await self._cancel_wake() if name == "poweroff" else {}
            raw = await self._helper.call(GOES_DOWN[name], timeout_s=CONTROL_TIMEOUT_S)
        except BaseException:
            if not going_down:
                self._mgr.hold(was_held)
            raise
        # the queue stays held until the machine goes down - or, should it not, until
        # REBOOT_GIVE_UP has passed; a second ask waits anew, giving back the same
        if self._down is not None:
            self._down.cancel()
        self._down_was_held = was_held
        self._down = self._spawn(self._release_if_still_here(was_held), "down-wait")
        in_s = _int(raw.get("in_s"))
        if name == "poweroff" and self._power is not None:
            self._told_down = time.monotonic()
            self._power(in_s=in_s or 0, at=self._clock().isoformat())
        return "ok", {
            "in_s": in_s,
            "already": raw.get("already") is True,
            "boot_id": host.get("boot_id"),
            "stopped_run": active,
            **wake,
        }

    async def _cancel_wake(self) -> dict[str, Any]:
        """The waker's follow-ups stop (delve-infra D-70); the power-off goes on without
        an answer."""
        if self._waker is None:
            return {"wake_cancel": None, "cancelled": None}
        try:
            n = await self._waker.cancel()
        except WakerUnavailable as exc:
            log.warning("waker: the follow-ups were not stopped", extra={"error": str(exc)[:200]})
            return {"wake_cancel": "failed", "cancelled": None}
        return {"wake_cancel": "ok", "cancelled": n}

    async def _cron(self, job_name: str) -> dict[str, Any]:
        listing = await self._helper.call("agent.cron.list", timeout_s=CRON_TIMEOUT_S)
        jobs = listing.get("jobs")
        job = next(
            (
                j
                for j in (jobs if isinstance(jobs, list) else [])
                if isinstance(j, dict) and j.get("name") == job_name
            ),
            None,
        )
        if job is None or not isinstance(job.get("id"), str):
            raise ActionError(409, "job_missing", f"the agent has no cron job named {job_name}")
        await self._helper.call("agent.cron.run", arg=job["id"], timeout_s=CRON_TIMEOUT_S)
        return {"job": job_name}

    async def _record(
        self,
        name: str,
        by: str | None,
        result: str,
        *,
        error: str | None = None,
        detail: dict[str, Any] | None = None,
    ) -> None:
        now = self._clock()
        lasts = await self._lasts()
        lasts[name] = last_out(now, by, result, error=error, detail=detail)
        try:
            await _save(self._sm, STATE_KEY, lasts)
        except Exception:
            log.exception("action state not saved", extra={"action": name})
        log.info("action", extra={"action": name, "by": by, "result": result, "error": error})
        if self._write is not None:
            try:
                await self._write([action_entry(name, now, by, result, error=error, detail=detail)])
            except Exception:
                log.exception("action not written to the timeline", extra={"action": name})

    async def _finish(
        self,
        name: str,
        result: str,
        *,
        error: str | None = None,
        detail: dict[str, Any] | None = None,
    ) -> None:
        """A started action's end: its last row says so (no second timeline row)."""
        lasts = await self._lasts()
        last = lasts.get(name)
        if last is None or last.get("result") != "started":
            return
        lasts[name] = {
            **last,
            "result": result,
            "error": error,
            "detail": {**(last.get("detail") or {}), **(detail or {})},
        }
        with contextlib.suppress(Exception):
            await _save(self._sm, STATE_KEY, lasts)
        self._announce(name)

    def _announce(self, name: str) -> None:
        self._hub.publish(
            "actions.updated", {"name": name, "updated_at": self._clock().isoformat()}
        )

    def _spawn(self, coro: Coroutine[Any, Any, None], what: str) -> asyncio.Task[None]:
        task = asyncio.create_task(coro, name=f"action-{what}")
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def _smart_done(self, before: int | None) -> None:
        """Until the disks' SMART summary is newer than the one before the start; the
        machine's view is read again on the way, so the app sees it."""
        try:
            waited = 0.0
            while waited < self._smart_wait_s:
                await asyncio.sleep(self._smart_poll_s)
                waited += self._smart_poll_s
                at: str | None = None
                if self._machine is not None:
                    view = await self._machine.reread("disks")
                    at = view["disks"].get("smart_at")
                else:
                    raw = await self._helper.call("disk.status", timeout_s=STATUS_TIMEOUT_S)
                    ts = _int(raw.get("smart_at"))
                    at = datetime.fromtimestamp(ts, UTC).isoformat() if ts else None
                new = _parse(at)
                if new is not None and (before is None or new.timestamp() > before):
                    await self._finish("smart_refresh", "ok", detail={"smart_at": at})
                    return
            await self._finish("smart_refresh", "failed", error="no new SMART summary came")
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("waiting for the SMART summary")

    async def _release_if_still_here(self, was_held: bool) -> None:
        await asyncio.sleep(self._reboot_give_up_s)
        log.warning("the machine did not go down; the queue goes on")
        self._mgr.hold(was_held)

    async def _release_after_hermes(self, was_held: bool) -> None:
        """The queue goes on once the restarted gateway answers (or after the wait)."""
        try:
            await asyncio.sleep(min(3.0, self._hermes_back_s))
            deadline = time.monotonic() + self._hermes_back_s
            while time.monotonic() < deadline:
                with contextlib.suppress(HermesUnavailable, HermesError):
                    if (await self._hermes.health()).status == "ok":
                        break
                await asyncio.sleep(2.0)
            else:
                log.warning("hermes did not answer after its restart")
        finally:
            if not self._going_down():  # a reboot or power-off asked meanwhile keeps it
                self._mgr.hold(was_held)

    async def close(self) -> None:
        for t in list(self._tasks):
            t.cancel()
        for t in list(self._tasks):
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await t


# --- after a boot -------------------------------------------------------------------------


class BootReport:
    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        helper: HelperClient,
        llama: LlamaClient,
        hermes: HermesClient,
        *,
        llama_wanted: Callable[[], bool],
        write: Write,
        notify: Callable[..., None] | None = None,
        waker: WakerClient | None = None,
        wait_s: float = 180.0,
        poll_s: float = 5.0,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._sm = sessionmaker
        self._helper = helper
        self._llama = llama
        self._hermes = hermes
        self._llama_wanted = llama_wanted  # not when it was stopped on purpose
        self._write = write
        self._notify = notify  # PushService.boot
        self._waker = waker  # when it sent the last wake (W2)
        self._wait_s = wait_s
        self._poll_s = poll_s
        self._clock = clock
        self._task: asyncio.Task[None] | None = None
        self.done = asyncio.Event()  # tests

    async def start(self) -> None:
        if self._task is None and self._wait_s > 0:
            self._task = asyncio.create_task(self._run(), name="boot-report")

    async def close(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._task
            self._task = None

    async def _llama_up(self) -> bool:
        try:
            return await self._llama.health()
        except LlamaUnavailable:
            return False

    async def _hermes_up(self) -> bool:
        try:
            return (await self._hermes.health()).status == "ok"
        except (HermesUnavailable, HermesError):
            return False

    async def _run(self) -> None:
        try:
            await self.report()
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("boot report")
        finally:
            self.done.set()

    async def report(self) -> Entry | None:
        """The report of this boot, written and pushed; None when there is nothing to tell
        (told already, an old boot, no helper)."""
        started = self._clock()
        try:
            host = await self._helper.call("host.status", timeout_s=STATUS_TIMEOUT_S)
        except (HelperUnavailable, HelperFailed) as exc:
            log.warning("boot report: no host status", extra={"error": str(exc)[:200]})
            return None
        boot_id, ts = host.get("boot_id"), _int(host.get("booted_at"))
        if not isinstance(boot_id, str) or not boot_id or ts is None:
            return None
        booted = datetime.fromtimestamp(ts, UTC)
        state = await _load(self._sm, BOOT_KEY)
        if state.get("boot_id") == boot_id:
            return None
        if started - booted > REPORT_WITHIN:  # the backend restarted: this boot is old news
            await _save(self._sm, BOOT_KEY, {"boot_id": boot_id, "told": False})
            return None
        llama_at: datetime | None = None
        hermes_at: datetime | None = None
        t0 = time.monotonic()
        while True:
            now = self._clock()
            if llama_at is None and await self._llama_up():
                llama_at = now
            if hermes_at is None and await self._hermes_up():
                hermes_at = now
            wanted = self._llama_wanted()
            if ((llama_at is not None or not wanted) and hermes_at is not None) or (
                time.monotonic() - t0 >= self._wait_s
            ):
                break
            await asyncio.sleep(self._poll_s)
        failed: list[str] = []
        with contextlib.suppress(HelperUnavailable, HelperFailed):
            units = units_out(
                await self._helper.call("units.status", timeout_s=STATUS_TIMEOUT_S), None, None
            )
            for scope in units.get("scopes") or []:
                failed += [str(f.get("unit")) for f in scope.get("failed") or [] if f.get("unit")]
        asked_by, asked_at = None, None
        reboot = (await _load(self._sm, STATE_KEY)).get("reboot")
        if isinstance(reboot, dict) and reboot.get("result") == "ok":
            at = _parse(reboot.get("at"))
            prior = (reboot.get("detail") or {}).get("boot_id")
            if at is not None and prior != boot_id and timedelta(0) <= booted - at <= ASKED_WITHIN:
                asked_by, asked_at = reboot.get("by"), at
        woken_at, woken_by = None, None
        if asked_at is None and self._waker is not None:
            try:
                wake_at, by = await self._waker.last_wake()
            except WakerUnavailable as exc:
                log.warning("boot report: no waker", extra={"error": str(exc)[:200]})
                wake_at, by = None, None
            if wake_at is not None and -WAKE_SKEW <= booted - wake_at <= ASKED_WITHIN:
                woken_at, woken_by = wake_at, by

        def since_boot(at: datetime | None) -> float | None:
            return max(0.0, (at - booted).total_seconds()) if at is not None else None

        entry = boot_report_entry(
            self._clock(),
            boot_id,
            booted,
            llama_s=since_boot(llama_at),
            llama_wanted=self._llama_wanted(),
            hermes_s=since_boot(hermes_at),
            failed=failed,
            asked_by=asked_by if isinstance(asked_by, str) else None,
            asked_at=asked_at,
            woken_at=woken_at,
            woken_by=woken_by,
            waited_s=time.monotonic() - t0,
        )
        await self._write([entry])
        async with self._sm() as s:
            event_id = (
                await s.execute(
                    select(TimelineEvent.id).where(
                        TimelineEvent.kind == "boot_report", TimelineEvent.ref == boot_id
                    )
                )
            ).scalar()
        await _save(self._sm, BOOT_KEY, {"boot_id": boot_id, "told": True, "event_id": event_id})
        log.info("boot report", extra={"boot_id": boot_id, "title": entry.title})
        if self._notify is not None:
            self._notify(
                title=entry.title,
                body=entry.subtitle,
                severity=entry.severity,
                event_id=event_id,
                at=entry.at.isoformat(),
            )
        return entry
