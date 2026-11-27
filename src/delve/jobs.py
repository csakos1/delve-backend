"""Commands running in the operator's terminals, and their end (T6, API 25).

The zsh hook of delve-infra (`shell/delve-term.zsh`, with `bin/delve-term`) tells the
backend about a command that has been running for a while, and that it ended. The backend
shows the running ones to the apps and pushes the end to the phone:

* `running` - sent once the command ran `REPORT_FLOOR_S` seconds, and again every minute
  while it runs (a heartbeat: the same body, so a restarted backend learns it again);
* `progress` - from the command itself (`delve-progress 37/120 [note]`): how far it is;
* `done` - the exit code and how long it took.

The apps see a command once it ran `show_after_s` seconds (`GET /api/v1/jobs`; the hub
event `jobs.updated` says the list changed, without anything of a command in it). A
command that ended after at least `notify_after_s` seconds is pushed to the phones
(`kind: terminal`, `delve.push`) - with its text unless `command_in_push` is off; not
when the operator ended it at the keyboard (exit code 130, Ctrl+C; 148, Ctrl+Z).

Nothing of this is stored: the list lives in memory, a command whose shell went away
without a `done` (the terminal was closed) is dropped `STALE_S` seconds after its last
heartbeat, and the log lines carry counts and durations, never a command. The settings are
the one thing kept (`system_state`, key `jobs`).

A command typed with a leading space comes without its text (the hook leaves it out, as
the shell's history does); it is shown and pushed as a command without a name.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve.db.models import SystemState
from delve.events import EventHub

log = logging.getLogger("delve.jobs")

SETTINGS_KEY = "jobs"
AFTER_MIN_S, AFTER_MAX_S = 10, 600
DEFAULT_SETTINGS: dict[str, Any] = {
    # a running command appears in the apps after this many seconds
    "show_after_s": 15,
    # the end of a command that ran at least this long is pushed to the phones
    "notify_after_s": 20,
    # the push carries the command's text (off: only that one ended, where, how)
    "command_in_push": True,
}
# the hook reports nothing shorter (both thresholds start here)
REPORT_FLOOR_S = AFTER_MIN_S
HEARTBEAT_S = 60.0
STALE_S = 3 * HEARTBEAT_S
ENDED_KEEP_S = 300.0
PENDING_KEEP_S = 120.0
JOBS_MAX = 50
COMMAND_CHARS = 200
PLACE_CHARS = 64
CWD_CHARS = 120
NOTE_CHARS = 80
# ended by the operator at the keyboard - Ctrl+C (SIGINT), Ctrl+Z (SIGTSTP: the shell
# reports a suspended command as ended) - nobody needs to be told
QUIET_EXIT_CODES = frozenset({130, 148})
# the list changes at most this often for progress alone
PUBLISH_GAP_S = 1.0
TICK_MAX_S = 30.0


class JobsError(Exception):
    def __init__(self, code: str, message: str, status: int = 422) -> None:
        super().__init__(message)
        self.code, self.message, self.status = code, message, status


def settings_out(value: dict[str, Any] | None) -> dict[str, Any]:
    out = dict(DEFAULT_SETTINGS)
    for k in DEFAULT_SETTINGS:
        if value and k in value:
            out[k] = value[k]
    return out


def check_settings(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise JobsError("invalid_value", "expected an object")
    extra = set(raw) - set(DEFAULT_SETTINGS)
    if extra:
        raise JobsError("invalid_value", f"unknown field(s): {', '.join(sorted(extra))}")
    out: dict[str, Any] = {}
    for name in ("show_after_s", "notify_after_s"):
        if name in raw:
            v = raw[name]
            if not isinstance(v, int) or isinstance(v, bool) or not AFTER_MIN_S <= v <= AFTER_MAX_S:
                raise JobsError(
                    "invalid_value", f"{name}: a whole number {AFTER_MIN_S}..{AFTER_MAX_S}"
                )
            out[name] = v
    if "command_in_push" in raw:
        if not isinstance(raw["command_in_push"], bool):
            raise JobsError("invalid_value", "command_in_push: true or false")
        out["command_in_push"] = raw["command_in_push"]
    return out


def _clip(text: Any, limit: int) -> str | None:
    """One line of at most `limit` characters; None for nothing."""
    if not isinstance(text, str):
        return None
    flat = " ".join(text.split())
    if not flat:
        return None
    return flat if len(flat) <= limit else flat[: limit - 1] + "…"


@dataclass(slots=True)
class Job:
    id: str
    command: str | None
    # where it runs: the tmux session and window (None outside tmux), the terminal
    # ("kitty", "ssh", ...), its tty ("pts/8") and the directory
    session: str | None
    window: str | None
    terminal: str | None
    tty: str | None
    cwd: str | None
    started: float
    seen: float
    done: float | None = None
    total: float | None = None
    note: str | None = None
    progress_at: float | None = None
    # the first reading with a count: the pace is measured from it
    first_done: float | None = None
    first_at: float | None = None

    def eta(self) -> float | None:
        """When it would end at the pace so far; None without a total or a pace."""
        if self.done is None or self.total is None or self.progress_at is None:
            return None
        if self.done >= self.total or self.done <= 0:
            return None
        if (
            self.first_done is not None
            and self.first_at is not None
            and self.done > self.first_done
            and self.progress_at > self.first_at
        ):
            pace = (self.done - self.first_done) / (self.progress_at - self.first_at)
        elif self.progress_at > self.started:
            pace = self.done / (self.progress_at - self.started)
        else:
            return None
        return self.progress_at + (self.total - self.done) / pace


def _iso(ts: float | None) -> str | None:
    return None if ts is None else datetime.fromtimestamp(ts, UTC).isoformat()


def job_out(job: Job) -> dict[str, Any]:
    """An item of `GET /api/v1/jobs`. command: null when it was typed with a leading
    space; session, window: null outside tmux; done .. eta_at: null until the command
    reports its progress (eta_at also without a total)."""
    return {
        "id": job.id,
        "command": job.command,
        "session": job.session,
        "window": job.window,
        "terminal": job.terminal,
        "tty": job.tty,
        "cwd": job.cwd,
        "started_at": _iso(job.started),
        "done": job.done,
        "total": job.total,
        "note": job.note,
        "progress_at": _iso(job.progress_at),
        "eta_at": _iso(job.eta()),
    }


class JobsService:
    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession] | None,
        hub: EventHub,
        *,
        push: Callable[[dict[str, Any]], None] | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._sm, self._hub, self._push, self._clock = sessionmaker, hub, push, clock
        self._jobs: dict[str, Job] = {}
        self._ended: dict[str, float] = {}  # id -> forget at
        self._pending: dict[str, tuple[float, dict[str, Any]]] = {}  # progress before running
        self._settings: dict[str, Any] | None = None
        self._shown: tuple[Any, ...] = ()
        self._published = 0.0
        self._updated = clock()
        self._wake = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    # --- settings -----------------------------------------------------------------------

    async def settings(self) -> dict[str, Any]:
        if self._settings is None:
            value = None
            if self._sm is not None:
                async with self._sm() as s:
                    row = await s.get(SystemState, SETTINGS_KEY)
                    value = row.value if row else None
            self._settings = settings_out(value)
        return dict(self._settings)

    async def update_settings(self, raw: Any) -> dict[str, Any]:
        changes = check_settings(raw)
        value = await self.settings() | changes
        if self._sm is not None:
            async with self._sm() as s:
                row = await s.get(SystemState, SETTINGS_KEY, with_for_update=True)
                if row is None:
                    s.add(SystemState(key=SETTINGS_KEY, value=value))
                else:
                    row.value, row.updated_at = value, datetime.now(UTC)
                await s.commit()
        self._settings = value
        self._sync()  # another show_after_s may show or hide a command
        return dict(value)

    # --- the hook's side ----------------------------------------------------------------

    async def report(self, event: dict[str, Any]) -> None:
        settings = await self.settings()
        now = self._clock()
        self._forget(now)
        kind, job_id = event["event"], event["id"]
        if kind == "progress":
            self._progress(job_id, event, now)
        elif kind == "running":
            self._running(job_id, event, now)
        else:
            self._done(job_id, event, now, settings)
        self._sync()

    def _running(self, job_id: str, event: dict[str, Any], now: float) -> Job | None:
        if job_id in self._ended:
            return None  # a heartbeat that was on its way when the command ended
        job = self._jobs.get(job_id)
        if job is None:
            if len(self._jobs) >= JOBS_MAX:
                oldest = min(self._jobs.values(), key=lambda j: j.seen)
                del self._jobs[oldest.id]
            started = min(float(event["started_at"]), now)
            job = Job(
                id=job_id,
                command=_clip(event.get("command"), COMMAND_CHARS),
                session=_clip(event.get("session"), PLACE_CHARS),
                window=_clip(event.get("window"), PLACE_CHARS),
                terminal=_clip(event.get("terminal"), PLACE_CHARS),
                tty=_clip(event.get("tty"), PLACE_CHARS),
                cwd=_clip(event.get("cwd"), CWD_CHARS),
                started=started,
                seen=now,
            )
            self._jobs[job_id] = job
            waiting = self._pending.pop(job_id, None)
            if waiting is not None:
                self._apply(job, waiting[1], waiting[0])
            log.info("job running", extra={"jobs": len(self._jobs), "tmux": bool(job.session)})
        else:
            job.seen = now
            # the window may have been renamed or moved since
            job.session = _clip(event.get("session"), PLACE_CHARS) or job.session
            job.window = _clip(event.get("window"), PLACE_CHARS) or job.window
        return job

    def _progress(self, job_id: str, event: dict[str, Any], now: float) -> None:
        if job_id in self._ended:
            return
        job = self._jobs.get(job_id)
        if job is None:
            # the command says how far it is before the hook said that it runs
            self._pending[job_id] = (now, event)
            return
        job.seen = now
        self._apply(job, event, now)

    @staticmethod
    def _apply(job: Job, event: dict[str, Any], at: float) -> None:
        done, total = event.get("done"), event.get("total")
        if done is not None:
            job.done = float(done)
            job.total = float(total) if total is not None else None
            if job.first_done is None or job.done < job.first_done:
                job.first_done, job.first_at = job.done, at  # the first, or a new round
        if "note" in event:
            job.note = _clip(event.get("note"), NOTE_CHARS)
        job.progress_at = at

    def _done(
        self, job_id: str, event: dict[str, Any], now: float, settings: dict[str, Any]
    ) -> None:
        if job_id in self._ended:
            return  # sent twice
        job = self._jobs.pop(job_id, None) or self._running(job_id, event, now)
        self._jobs.pop(job_id, None)
        self._pending.pop(job_id, None)
        self._ended[job_id] = now + ENDED_KEEP_S
        if job is None:
            return
        duration = max(0.0, float(event["duration_s"]))
        code = int(event["exit_code"])
        pushed = (
            duration >= settings["notify_after_s"]
            and code not in QUIET_EXIT_CODES
            and self._push is not None
        )
        if pushed and self._push is not None:
            self._push(
                {
                    "id": job.id,
                    "exit_code": code,
                    "duration_s": int(duration),
                    "command": job.command if settings["command_in_push"] else None,
                    "session": job.session,
                    "window": job.window,
                    "terminal": job.terminal,
                    "tty": job.tty,
                    "cwd": job.cwd,
                    "note": job.note,
                    "ended_at": _iso(now),
                }
            )
        log.info(
            "job done",
            extra={"duration_s": int(duration), "ok": code == 0, "pushed": pushed,
                   "jobs": len(self._jobs)},
        )  # fmt: skip

    def _forget(self, now: float) -> None:
        for job_id in [k for k, until in self._ended.items() if until <= now]:
            del self._ended[job_id]
        for job_id in [k for k, (at, _) in self._pending.items() if at + PENDING_KEEP_S <= now]:
            del self._pending[job_id]
        stale = [j.id for j in self._jobs.values() if j.seen + STALE_S <= now]
        for job_id in stale:
            del self._jobs[job_id]
        if stale:
            log.info("jobs dropped without an end", extra={"dropped": len(stale)})

    # --- the apps' side -----------------------------------------------------------------

    def _visible(self, now: float) -> list[Job]:
        after = (self._settings or DEFAULT_SETTINGS)["show_after_s"]
        jobs = [j for j in self._jobs.values() if now - j.started >= after]
        return sorted(jobs, key=lambda j: (j.started, j.id))

    async def view(self) -> dict[str, Any]:
        await self.settings()
        now = self._clock()
        self._forget(now)
        return {
            "data": [job_out(j) for j in self._visible(now)],
            "updated_at": _iso(self._updated),
        }

    def _sync(self) -> float | None:
        """Publishes `jobs.updated` when what the apps see changed; returns in how many
        seconds to look again (a command reaching `show_after_s`, a stale one, a change
        held back by `PUBLISH_GAP_S`), None when nothing is due."""
        now = self._clock()
        self._forget(now)
        shown = tuple((j.id, j.done, j.total, j.note, j.session, j.window)
                      for j in self._visible(now))  # fmt: skip
        again: list[float] = []
        if shown != self._shown:
            ids_changed = [x[0] for x in shown] != [x[0] for x in self._shown]
            if ids_changed or now - self._published >= PUBLISH_GAP_S:
                self._shown, self._published, self._updated = shown, now, now
                self._hub.publish("jobs.updated", {"running": len(shown), "updated_at": _iso(now)})
            else:
                again.append(self._published + PUBLISH_GAP_S - now)
        after = (self._settings or DEFAULT_SETTINGS)["show_after_s"]
        visible = {x[0] for x in shown}
        for job in self._jobs.values():
            if job.id not in visible:
                again.append(job.started + after - now)
            again.append(job.seen + STALE_S - now)
        due = max(0.05, min(again)) if again else None
        self._wake.set()
        return due

    # --- the clock ----------------------------------------------------------------------

    async def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._ticker(), name="jobs")

    async def close(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def _ticker(self) -> None:
        while True:
            self._wake.clear()
            try:
                due = self._sync()
                self._wake.clear()  # _sync sets it for a ticker that sleeps
            except Exception:
                log.exception("jobs tick failed")
                due = TICK_MAX_S
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(min(due, TICK_MAX_S) if due else TICK_MAX_S):
                    await self._wake.wait()
