"""Push notifications over Firebase Cloud Messaging (plan 6.6, B1, decisions 260-265).

The backend sends *data* messages only; the app builds the notification itself (design
18), so it can add the Allow once / Deny / Open actions and remove a notification once the
approval is answered elsewhere.

Kinds (every value is a string, as FCM requires):

* `approval` - an approval that can be answered: `request_id, conversation_id, title,
  action_class, command` (at most 80 characters), `status` (`pending` or
  `expired_in_hermes`), `hermes_deadline, expires_at`. Sent again when the status changes.
* `approval_resolved` - `request_id, status`: the approval was answered, expired or
  cancelled; the app removes its notification. Only for approvals that were pushed.
* `run_done` - `conversation_id, run_id, title, status` (`completed` or `failed`),
  `preview` (the answer's first 120 characters). For runs of at least `PUSH_RUN_DONE_MIN_S`
  seconds (scheduled runs always). Sent whether or not the phone has a socket open: the app
  shows nothing while it is in the foreground. (Skipping devices with a live socket missed
  runs that ended right after the phone was locked: the socket's close may never arrive,
  and it looked live for up to a minute.)
* `card` - a new water-level card from the scheduled script: `card_id, type` (`water`),
  `severity, station, level_cm, lake_avg_cm, trend_cm_24h, lake_avg_trend_cm_24h,
  measured_at` (empty when unknown); or the morning brief (B4): `card_id, type` (`brief`),
  `severity, date, uptime_s, updates_count, open_incidents, llama_state, level_cm,
  lake_avg_cm`, `alerts_firing` (C3; empty without alerts). Not for cards older than an
  hour (history on first ingest). Water goes to devices with `notify.water`, the brief to
  those with `notify.brief`.
* `news` (N1b) - a must-read story: `item, title, publisher, topic, why, url, score`,
  `sources` (API 20: the story's sources, itself included). At most
  `push_max` a day, never between 22:00 and the digest time (the NewsService decides);
  to devices with `notify.news` (off until the app has its channel, N2).
* `terminal` (T6, API 25) - a command in one of the operator's terminals ended
  (`delve.jobs`): `id, exit_code, duration_s`, `command` (at most 120 characters; empty
  when it was typed with a leading space or `command_in_push` is off), `session, window`
  (tmux; empty outside it), `terminal, tty, cwd, note` (the command's last progress note),
  `ended_at`. To devices with `notify.terminal`, **phones only**: never on a socket (the
  desktop app is where the command ran).
* `system` - a model switch that did not work (M): `event` (`switch_failed`,
  `switch_down`), `to, back, at`; or how the machine came up after a boot (C4, API 32):
  `event` `boot`, `title, body` (written here, English, as the timeline row's), `severity`
  (`info`/`warn`), `event_id` (the timeline row; empty when unknown), `at`. To devices
  with `notify.system`. Or (W2, API 34) the machine is going down: `event` `power`,
  `state` (`down`), `in_s` (seconds until it powers off: 10 when asked from here, 0 when
  the system already powers off), `at`. Shows nothing - the app's widget changes - so it
  goes to every device with an FCM token, whatever its `notify`, never on a socket; TTL
  10 minutes, collapse key `power`.
* `alert` (C3, API 28) - an alert fired, or a warning became an alert (`delve.alerts`):
  `id, rule, key, severity` (`warn`/`alert`), `change` (`fired`/`escalated`), `target`
  (`machine`/`system`/`timeline`/`settings`: where the app opens), `title, subtitle,
  started_at`. To devices with `notify.alerts` (on by default); `push_failing` not to the
  device it is about.
* `alert_resolved` - `id, status` (`resolved` or `acked`): the app removes the alert's
  notification. Only for alerts that were pushed.

Priority: every kind goes as HIGH. A NORMAL message waits while the phone dozes -
screen off, lying still - until a maintenance window or until it wakes, so a 08:52 water
reading showed up when the app was opened minutes later. FCM deprioritizes HIGH messages
that show nothing; each of these shows a notification or removes one it showed
(`approval_resolved`, which must not leave a stale approval on the lock screen).

Who gets what is per device (`devices.notify`, `PATCH /api/v1/devices/me`). An
`UNREGISTERED` answer clears the device's FCM token. Every send is logged in `push_log`.

**Devices without an FCM token** (the Linux desktop app, L3; API 21) get the same data on
their open WebSocket instead, as a connection frame `{"type": "push", "data": {...}}` -
no `seq`, never replayed: a device whose app is closed gets nothing. Logged in `push_log`
as `ok` with `error = "socket"` (the channel, not a failure), so `approval_resolved`
follows an approval that only went to a socket. Devices with a token get FCM only.

Without `FCM_SERVICE_ACCOUNT_FILE` there is no FCM; the socket path still works
(`socket_push`, on in the app; the bare service in tests has neither).
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import logging
import time
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve.db.models import (
    Alert,
    Approval,
    Card,
    Conversation,
    Device,
    Handoff,
    Message,
    NewsItem,
    NewsTopic,
    PushLog,
    Run,
    Watch,
    WatchItem,
)
from delve.events import Envelope

log = logging.getLogger("delve.push")

NOTIFY_DEFAULTS: Mapping[str, bool] = {
    "approvals": True,
    "run_done": True,
    "water": False,
    "brief": False,
    "watches": True,
    "system": True,
    "news": False,
    "terminal": True,
    "alerts": True,
}
ANSWERABLE = frozenset({"pending", "expired_in_hermes"})
COMMAND_CHARS = 80  # N5: the notification shows the start of the command
PREVIEW_CHARS = 120
FCM_ENDPOINT = "https://fcm.googleapis.com"
FCM_SCOPE = "https://www.googleapis.com/auth/firebase.messaging"
MAX_TTL_S = 28 * 24 * 3600  # FCM's limit
RESOLVED_TTL_S = 24 * 3600
RUN_DONE_TTL_S = 6 * 3600
CARD_TTL_S = 12 * 3600
WATCH_TTL_S = 24 * 3600
NEWS_TTL_S = 12 * 3600
SYSTEM_TTL_S = 6 * 3600
POWER_TTL_S = 600  # later than that the widget's own check has seen it
ALERT_TTL_S = 24 * 3600
TERMINAL_TTL_S = 2 * 3600
TERMINAL_COMMAND_CHARS = 120
WATCH_TITLE_CHARS = 120
WATCH_REASON_CHARS = 240
# a card read from history (first ingest, a replaced file) is not news
CARD_PUSH_MAX_AGE_S = 3600
BRIEF_PUSH_FIELDS = (
    "date",
    "uptime_s",
    "updates_count",
    "open_incidents",
    "llama_state",
    "late_by_s",
)
WATER_PUSH_FIELDS = (
    "station",
    "level_cm",
    "lake_avg_cm",
    "trend_cm_24h",
    "lake_avg_trend_cm_24h",
    "measured_at",
)


def notify_settings(raw: Mapping[str, Any] | None) -> dict[str, bool]:
    """The device's settings with defaults for missing keys; unknown keys dropped."""
    out = dict(NOTIFY_DEFAULTS)
    for key, value in (raw or {}).items():
        if key in out and isinstance(value, bool):
            out[key] = value
    return out


def clip(text: str | None, limit: int) -> str:
    flat = " ".join((text or "").split())
    return flat if len(flat) <= limit else flat[: limit - 1] + "…"


# --- presence --------------------------------------------------------------------------


SOCKET = "socket"  # push_log.error of a delivery on the WebSocket (not a failure)
OUTBOX_SIZE = 200


@dataclass(eq=False)
class Connection:
    device_id: uuid.UUID
    last_rx: float
    # frames for this socket only (push to a desktop device); the WS session sends them
    outbox: asyncio.Queue[dict[str, Any]] = field(
        default_factory=lambda: asyncio.Queue(OUTBOX_SIZE)
    )


class Presence:
    """Live WebSocket connections per device. A connection counts while a frame arrived
    from it within `stale_s` (the app pings every 20 s): a phone that lost its network
    may leave a socket that looks open on this side for minutes.

    Only reported in the push log line (`socket`), never used to skip a push: a phone
    locked a moment ago still looks live here (see `run_done` above)."""

    def __init__(self, stale_s: float = 60.0, clock: Callable[[], float] = time.monotonic):
        self.stale_s = stale_s
        self._clock = clock
        self._conns: set[Connection] = set()

    def enter(self, device_id: uuid.UUID) -> Connection:
        conn = Connection(device_id, self._clock())
        self._conns.add(conn)
        return conn

    def touch(self, conn: Connection) -> None:
        conn.last_rx = self._clock()

    def leave(self, conn: Connection) -> None:
        self._conns.discard(conn)

    def live(self, device_id: uuid.UUID) -> bool:
        now = self._clock()
        return any(
            c.device_id == device_id and now - c.last_rx <= self.stale_s for c in self._conns
        )

    def deliver(self, device_id: uuid.UUID, frame: dict[str, Any]) -> int:
        """Queue `frame` on the device's live sockets; how many took it (a full outbox -
        a socket that stopped reading - drops it)."""
        now = self._clock()
        n = 0
        for c in list(self._conns):
            if c.device_id != device_id or now - c.last_rx > self.stale_s:
                continue
            try:
                c.outbox.put_nowait(frame)
                n += 1
            except asyncio.QueueFull:
                log.warning("socket outbox full", extra={"device": str(device_id)})
        return n


# --- FCM HTTP v1 ---------------------------------------------------------------------


class PushConfigError(Exception):
    pass


@dataclass(frozen=True, slots=True)
class ServiceAccount:
    client_email: str
    private_key: rsa.RSAPrivateKey = field(repr=False)
    private_key_id: str
    token_uri: str
    project_id: str

    @classmethod
    def from_file(cls, path: Path) -> ServiceAccount:
        try:
            raw = json.loads(path.read_text())
        except (OSError, ValueError) as exc:
            raise PushConfigError(f"cannot read {path}: {type(exc).__name__}") from exc
        return cls.from_dict(raw)

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> ServiceAccount:
        if raw.get("type") != "service_account":
            raise PushConfigError("not a service account key (type != service_account)")
        try:
            key = serialization.load_pem_private_key(raw["private_key"].encode(), password=None)
            fields = (raw["client_email"], raw["private_key_id"], raw["token_uri"])
        except (KeyError, ValueError, TypeError, AttributeError) as exc:
            raise PushConfigError(f"invalid service account key: {type(exc).__name__}") from exc
        if not isinstance(key, rsa.RSAPrivateKey):
            raise PushConfigError("the service account key is not an RSA key")
        return cls(
            client_email=fields[0],
            private_key=key,
            private_key_id=fields[1],
            token_uri=fields[2],
            project_id=str(raw.get("project_id") or ""),
        )


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def signed_assertion(sa: ServiceAccount, now: int) -> str:
    """An RS256 JWT for the OAuth 2.0 JWT bearer grant (RFC 7523)."""
    header = {"alg": "RS256", "typ": "JWT", "kid": sa.private_key_id}
    claims = {
        "iss": sa.client_email,
        "scope": FCM_SCOPE,
        "aud": sa.token_uri,
        "iat": now,
        "exp": now + 3600,
    }
    signing_input = ".".join(
        _b64(json.dumps(part, separators=(",", ":")).encode()) for part in (header, claims)
    )
    sig = sa.private_key.sign(signing_input.encode(), padding.PKCS1v15(), hashes.SHA256())
    return signing_input + "." + _b64(sig)


@dataclass(frozen=True, slots=True)
class SendResult:
    ok: bool
    error: str | None = None
    unregistered: bool = False  # the token is dead: forget it


class FcmClient:
    def __init__(
        self,
        sa: ServiceAccount,
        project_id: str | None = None,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        endpoint: str = FCM_ENDPOINT,
        attempts: int = 3,
        backoff_s: float = 1.0,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.sa = sa
        self.project_id = project_id or sa.project_id
        if not self.project_id:
            raise PushConfigError("no project id: set FCM_PROJECT_ID")
        self._http = httpx.AsyncClient(transport=transport, timeout=15.0)
        self._endpoint = endpoint.rstrip("/")
        self._attempts = attempts
        self._backoff_s = backoff_s
        self._clock = clock
        self._token: str | None = None
        self._token_until = 0.0
        self._token_lock = asyncio.Lock()

    async def aclose(self) -> None:
        await self._http.aclose()

    async def _access_token(self, *, force: bool = False) -> str:
        async with self._token_lock:
            now = self._clock()
            if self._token is not None and not force and now < self._token_until:
                return self._token
            r = await self._http.post(
                self.sa.token_uri,
                data={
                    "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
                    "assertion": signed_assertion(self.sa, int(now)),
                },
            )
            if r.status_code != 200:
                raise PushConfigError(f"token request failed: HTTP {r.status_code}")
            body = r.json()
            token = body.get("access_token")
            if not isinstance(token, str) or not token:
                raise PushConfigError("token response without access_token")
            expires_in = body.get("expires_in")
            ttl = float(expires_in) if isinstance(expires_in, int | float) else 3600.0
            self._token, self._token_until = token, now + max(60.0, ttl - 300.0)
            return token

    async def send(
        self,
        token: str,
        data: Mapping[str, str],
        *,
        high: bool,
        ttl_s: int,
        collapse_key: str | None = None,
    ) -> SendResult:
        android: dict[str, Any] = {
            "priority": "HIGH" if high else "NORMAL",
            "ttl": f"{max(0, min(ttl_s, MAX_TTL_S))}s",
        }
        if collapse_key:
            android["collapse_key"] = collapse_key
        body = {"message": {"token": token, "data": dict(data), "android": android}}
        url = f"{self._endpoint}/v1/projects/{self.project_id}/messages:send"
        refreshed = False
        error = "not sent"
        for attempt in range(self._attempts):
            try:
                access = await self._access_token()
                r = await self._http.post(
                    url, json=body, headers={"Authorization": f"Bearer {access}"}
                )
            except PushConfigError as exc:
                return SendResult(False, str(exc))
            except httpx.HTTPError as exc:
                error = f"transport: {type(exc).__name__}"
                await self._pause(attempt, None)
                continue
            if r.status_code == 200:
                return SendResult(True)
            code = _fcm_error_code(r)
            error = f"HTTP {r.status_code} {code}".rstrip()
            if code in ("UNREGISTERED", "SENDER_ID_MISMATCH") or (
                r.status_code == 404 and code == ""
            ):
                return SendResult(False, error, unregistered=True)
            if r.status_code == 401 and not refreshed:
                refreshed = True
                with contextlib.suppress(PushConfigError, httpx.HTTPError):
                    await self._access_token(force=True)
                continue
            if r.status_code == 429 or r.status_code >= 500:
                await self._pause(attempt, r.headers.get("Retry-After"))
                continue
            return SendResult(False, error)
        return SendResult(False, error)

    async def _pause(self, attempt: int, retry_after: str | None) -> None:
        if attempt + 1 >= self._attempts:
            return
        delay = self._backoff_s * 2**attempt
        if retry_after and retry_after.isdigit():
            delay = max(delay, float(retry_after))
        await asyncio.sleep(min(delay, 10.0))


def _fcm_error_code(r: httpx.Response) -> str:
    """The `FcmError.errorCode` of an error response, else the status name."""
    try:
        err = r.json().get("error") or {}
    except ValueError:
        return ""
    for detail in err.get("details") or []:
        if isinstance(detail, dict) and detail.get("errorCode"):
            return str(detail["errorCode"])
    return str(err.get("status") or "")


# --- the service -----------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class _Job:
    # "approval" | "run" | "card" | "watch" | "system" | "news" | "terminal" | "alert"
    kind: str
    ref: str
    delay_s: float = 0.0


class PushService:
    """Turns hub events into pushes. `listener` is registered on the `EventHub`; the work
    (database reads, HTTP) happens on one background task, in event order."""

    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        fcm: FcmClient | None,
        presence: Presence,
        *,
        run_done_min_s: float = 20.0,
        approval_delay_s: float = 1.0,
        socket_push: bool = False,
    ) -> None:
        self._sm = sessionmaker
        self.fcm = fcm
        self.presence = presence
        self._socket = socket_push
        self._run_done_min_s = run_done_min_s
        # a follow-up run's approval is answered automatically within milliseconds
        # (decision 153); waiting a moment avoids a notification that flashes up
        self._approval_delay_s = approval_delay_s
        self._queue: asyncio.Queue[_Job] = asyncio.Queue()
        self._task: asyncio.Task[None] | None = None
        self._pushed: dict[str, str] = {}  # request_id -> status last pushed

    @property
    def enabled(self) -> bool:
        """FCM is configured, or devices without a token get pushes on their socket."""
        return self.fcm is not None or self._socket

    def listener(self, env: Envelope) -> None:
        if not self.enabled:
            return
        if env.type == "approval.request":
            self._queue.put_nowait(
                _Job("approval", str(env.data["request_id"]), self._approval_delay_s)
            )
        elif env.type == "approval.updated":
            self._queue.put_nowait(_Job("approval", str(env.data["request_id"])))
        elif env.type == "run.finished":
            self._queue.put_nowait(_Job("run", str(env.data["run_id"])))
        elif env.type == "card.new" and _card_worth_a_push(env.data):
            self._queue.put_nowait(_Job("card", str(env.data["id"])))

    def watch(self, item_id: int, change: str) -> None:
        """A watcher's hit ("hit") or a reserved hit that is free again ("available");
        called by the WatchService after its commit."""
        if self.enabled:
            self._queue.put_nowait(_Job("watch", f"{item_id}:{change}"))

    def news(self, item_id: int) -> None:
        """A must-read story (N1b); called by the NewsService after its commit."""
        if self.enabled:
            self._queue.put_nowait(_Job("news", str(item_id)))

    def handoff(self, handoff_id: uuid.UUID) -> None:
        """A handoff is written, or failed (AT1c); called by the HandoffService."""
        if self.enabled:
            self._queue.put_nowait(_Job("handoff", str(handoff_id)))

    def model_switch(self, state: str, *, to: str, back: str | None, at: str) -> None:
        """A model switch that did not work (M): "failed" - the previous model is loaded
        again, "down" - llama-server is not running. Called by the SystemService."""
        if self.enabled:
            ref = json.dumps({"state": state, "to": to, "back": back, "at": at})
            self._queue.put_nowait(_Job("system", ref))

    def boot(self, *, title: str, body: str | None, severity: str, event_id: int | None,
             at: str) -> None:  # fmt: skip
        """How the machine came up after a boot (C4); called by the BootReport once per
        boot, the timeline row already written."""
        if self.enabled:
            ref = json.dumps({"event": "boot", "title": title, "body": body,
                              "severity": severity, "event_id": event_id, "at": at})  # fmt: skip
            self._queue.put_nowait(_Job("system", ref))

    def power(self, *, in_s: int, at: str) -> None:
        """The machine is going down (W2): a power-off asked from the app, `in_s` seconds
        from now. Called by the ActionService once the helper's timer is set."""
        if self.fcm is not None:
            ref = json.dumps({"event": "power", "state": "down", "in_s": in_s, "at": at})
            self._queue.put_nowait(_Job("system", ref))

    async def power_now(self, *, at: str, timeout_s: float = 2.0) -> bool:
        """The system powers off from elsewhere (its menu, its button) and the backend is
        stopping: sent here and now, not through the queue the close is about to end.
        Best effort; False when it was not (fully) sent in time."""
        if self.fcm is None:
            return False
        ref = json.dumps({"event": "power", "state": "down", "in_s": 0, "at": at})
        try:
            async with asyncio.timeout(timeout_s):
                await self._system(ref)
        except TimeoutError:
            return False
        except Exception:
            log.exception("push failed", extra={"kind": "system", "ref": "power"})
            return False
        return True

    def terminal(self, job: Mapping[str, Any]) -> None:
        """A command in a terminal ended (T6); called by the JobsService. The command's
        text travels in the queue only: nothing of it is stored or logged."""
        if self.fcm is not None:
            self._queue.put_nowait(_Job("terminal", json.dumps(dict(job))))

    def alert(self, alert_id: int, change: str) -> None:
        """An alert fired or got worse ("fired", "escalated"), is over ("resolved") or was
        acknowledged ("acked"); called by the AlertService after its commit (C3)."""
        if self.enabled:
            self._queue.put_nowait(_Job("alert", f"{alert_id}:{change}"))

    async def start(self) -> None:
        if self.enabled and self._task is None:
            self._task = asyncio.create_task(self._worker(), name="push")

    async def close(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        if self.fcm is not None:
            await self.fcm.aclose()

    async def drain(self) -> None:
        """Wait until every queued event is handled (tests)."""
        await self._queue.join()

    async def _worker(self) -> None:
        while True:
            job = await self._queue.get()
            try:
                if job.delay_s:
                    await asyncio.sleep(job.delay_s)
                if job.kind == "approval":
                    await self._approval(job.ref)
                elif job.kind == "card":
                    await self._card(job.ref)
                elif job.kind == "watch":
                    await self._watch(job.ref)
                elif job.kind == "system":
                    await self._system(job.ref)
                elif job.kind == "news":
                    await self._news(job.ref)
                elif job.kind == "terminal":
                    await self._terminal(job.ref)
                elif job.kind == "alert":
                    await self._alert(job.ref)
                elif job.kind == "handoff":
                    await self._handoff(job.ref)
                else:
                    await self._run_done(job.ref)
            except asyncio.CancelledError:
                raise
            except Exception:
                # a terminal job's ref is the command itself: not for the log
                ref = "" if job.kind == "terminal" else job.ref
                log.exception("push failed", extra={"kind": job.kind, "ref": ref})
            finally:
                self._queue.task_done()

    async def _approval(self, request_id: str) -> None:
        async with self._sm() as s:
            a = await s.get(Approval, request_id)
            if a is None:
                return
            title = await _title(s, a.conversation_id)
            pushed_before = request_id in self._pushed or await _was_pushed(
                s, "approval", request_id
            )
        if a.status in ANSWERABLE:
            if self._pushed.get(request_id) == a.status:
                return
            data = {
                "kind": "approval",
                "request_id": a.request_id,
                "conversation_id": a.conversation_id,
                "title": title,
                "action_class": a.action_class,
                "command": clip(a.command, COMMAND_CHARS),
                "status": a.status,
                "hermes_deadline": _iso(a.hermes_deadline),
                "expires_at": _iso(a.expires_at),
            }
            ttl = RESOLVED_TTL_S
            if a.expires_at is not None:
                ttl = int((a.expires_at - datetime.now(UTC)).total_seconds())
            if ttl <= 0:
                return
            self._pushed[request_id] = a.status
            await self._send(
                "approvals", "approval", request_id, data, high=True, ttl_s=ttl,
                collapse_key=request_id,
            )  # fmt: skip
        elif pushed_before:
            self._pushed.pop(request_id, None)
            data = {"kind": "approval_resolved", "request_id": request_id, "status": a.status}
            await self._send(
                "approvals", "approval_resolved", request_id, data, high=True,
                ttl_s=RESOLVED_TTL_S, collapse_key=request_id,
            )  # fmt: skip

    async def _run_done(self, run_id: str) -> None:
        async with self._sm() as s:
            run = await s.get(Run, run_id)
            if run is None or run.status not in ("completed", "failed"):
                return
            if run.origin != "schedule":
                if run.started_at is None or run.ended_at is None:
                    return
                secs = (run.ended_at - run.started_at).total_seconds()
                if secs < self._run_done_min_s:
                    log.info(
                        "run_done not pushed: short run",
                        extra={"ref": run_id, "secs": round(secs, 1),
                               "min_s": self._run_done_min_s},
                    )  # fmt: skip
                    return
            title = await _title(s, run.conversation_id)
            answer = (
                await s.execute(
                    select(Message.content)
                    .where(Message.run_id == run_id, Message.role == "assistant")
                    .order_by(Message.id.desc())
                    .limit(1)
                )
            ).scalar_one_or_none()
        data = {
            "kind": "run_done",
            "conversation_id": run.conversation_id,
            "run_id": run_id,
            "title": title,
            "status": run.status,
            "preview": clip(answer, PREVIEW_CHARS),
        }
        await self._send(
            "run_done", "run_done", run_id, data, high=True, ttl_s=RUN_DONE_TTL_S,
            collapse_key=None,
        )  # fmt: skip

    async def _handoff(self, ref: str) -> None:
        """Goes with the `run_done` setting: it is the end of something the user started."""
        async with self._sm() as s:
            h = await s.get(Handoff, uuid.UUID(ref))
            if h is None or h.status not in ("done", "failed"):
                return
            title = await _title(s, h.conversation_id)
        proposals = (h.work or {}).get("proposals") or {}
        data = {
            "kind": "handoff",
            "handoff_id": str(h.id),
            "conversation_id": h.conversation_id,
            "project_id": str(h.project_id) if h.project_id else "",
            "title": title,
            "status": h.status,
            "findings": str((h.check or {}).get("count", 0)),
            "proposals": str(proposals.get("proposed", 0)),
            "error": clip(h.error, PREVIEW_CHARS) if h.status == "failed" else "",
        }
        await self._send(
            "run_done", "handoff", ref, data, high=True, ttl_s=RUN_DONE_TTL_S,
            collapse_key=None,
        )  # fmt: skip

    async def _card(self, card_id: str) -> None:
        async with self._sm() as s:
            card = await s.get(Card, card_id)
        if card is None or card.type not in ("water", "brief"):
            return
        p = card.payload or {}
        data = {"kind": "card", "card_id": card.id, "type": card.type, "severity": card.severity}
        if card.type == "water":
            data.update({k: _text(p.get(k)) for k in WATER_PUSH_FIELDS})
        else:
            raw = p.get("water")
            water: dict[str, Any] = raw if isinstance(raw, dict) else {}
            alerts = p.get("alerts")
            data.update({k: _text(p.get(k)) for k in BRIEF_PUSH_FIELDS})
            firing = alerts.get("firing") if isinstance(alerts, dict) else None
            data["alerts_firing"] = _text(firing)
            data.update({k: _text(water.get(k)) for k in ("level_cm", "lake_avg_cm")})
        await self._send(
            card.type, "card", card_id, data, high=True, ttl_s=CARD_TTL_S,
            collapse_key=card.type,
        )  # fmt: skip

    async def _watch(self, ref: str) -> None:
        raw_id, _, change = ref.partition(":")
        async with self._sm() as s:
            item = await s.get(WatchItem, int(raw_id))
            w = await s.get(Watch, item.slug) if item is not None else None
        if item is None:
            return
        data = {
            "kind": "watch",
            "change": change,
            "slug": item.slug,
            "name": clip(w.name if w is not None else item.slug, 80),
            "item": str(item.id),
            "item_id": item.item_id,
            "title": clip(item.title, WATCH_TITLE_CHARS),
            "price": clip(item.price, 60),
            "reason": clip(item.reason, WATCH_REASON_CHARS),
            "url": item.url,
            "reserved": "true" if item.reserved else "false",
        }
        await self._send(
            "watches", "watch", f"{item.slug}:{item.item_id}:{change}", data, high=True,
            ttl_s=WATCH_TTL_S, collapse_key=f"watch:{item.slug}:{item.item_id}",
        )  # fmt: skip

    async def _news(self, ref: str) -> None:
        async with self._sm() as s:
            item = await s.get(NewsItem, int(ref))
            topic = await s.get(NewsTopic, item.topic_id) if item and item.topic_id else None
            # the story's other sources (merged items) and itself: "7 sources" (API 20)
            others = (
                await s.scalar(
                    select(func.count()).select_from(NewsItem).where(NewsItem.dup_of == item.id)
                )
                if item is not None
                else 0
            )
        if item is None:
            return
        data = {
            "kind": "news",
            "item": str(item.id),
            "title": clip(item.title, WATCH_TITLE_CHARS),
            "publisher": clip(item.publisher, 80),
            "topic": clip(topic.name if topic is not None else item.topic_id, 60),
            "why": clip(item.why, WATCH_REASON_CHARS),
            "url": item.url,
            "score": _text(item.score),
            "sources": str(1 + int(others or 0)),
        }
        await self._send(
            "news", "news", ref, data, high=True, ttl_s=NEWS_TTL_S, collapse_key=f"news:{ref}"
        )

    async def _system(self, ref: str) -> None:
        d = json.loads(ref)
        if d.get("event") == "power":
            power = {
                "kind": "system",
                "event": "power",
                "state": str(d.get("state") or "down"),
                "in_s": str(int(d.get("in_s") or 0)),
                "at": str(d.get("at") or ""),
            }
            await self._send(
                None, "system", f"power:{power['at']}", power, high=True, ttl_s=POWER_TTL_S,
                collapse_key="power", sockets=False,
            )  # fmt: skip
            return
        if d.get("event") == "boot":
            boot = {
                "kind": "system",
                "event": "boot",
                "title": clip(d.get("title"), 120),
                "body": clip(d.get("body"), 240),
                "severity": str(d.get("severity") or "info"),
                "event_id": "" if d.get("event_id") is None else str(d["event_id"]),
                "at": str(d.get("at") or ""),
            }
            await self._send(
                "system", "system", f"boot:{boot['at']}", boot, high=True, ttl_s=SYSTEM_TTL_S,
                collapse_key="boot",
            )  # fmt: skip
            return
        data = {
            "kind": "system",
            "event": f"switch_{d['state']}",
            "to": clip(d.get("to"), 80),
            "back": clip(d.get("back"), 80),
            "at": str(d.get("at") or ""),
        }
        await self._send(
            "system", "system", f"switch:{data['at']}", data, high=True, ttl_s=SYSTEM_TTL_S,
            collapse_key="llama-switch",
        )  # fmt: skip

    async def _terminal(self, ref: str) -> None:
        d = json.loads(ref)
        data = {
            "kind": "terminal",
            "id": str(d["id"]),
            "exit_code": str(d["exit_code"]),
            "duration_s": str(d["duration_s"]),
            "command": clip(d.get("command"), TERMINAL_COMMAND_CHARS),
            "session": clip(d.get("session"), 64),
            "window": clip(d.get("window"), 64),
            "terminal": clip(d.get("terminal"), 64),
            "tty": clip(d.get("tty"), 64),
            "cwd": clip(d.get("cwd"), 120),
            "note": clip(d.get("note"), 80),
            "ended_at": str(d.get("ended_at") or ""),
        }
        await self._send(
            "terminal", "terminal", data["id"], data, high=True, ttl_s=TERMINAL_TTL_S,
            collapse_key=None, sockets=False,
        )  # fmt: skip

    async def _alert(self, ref: str) -> None:
        raw_id, _, change = ref.partition(":")
        async with self._sm() as s:
            a = await s.get(Alert, int(raw_id))
            pushed = a is not None and await _was_pushed(s, "alert", raw_id)
        if a is None:
            return
        about = (a.detail or {}).get("device_id") if a.rule == "push_failing" else None
        if change in ("fired", "escalated"):
            if a.state != "firing":
                return
            data = {
                "kind": "alert",
                "id": raw_id,
                "rule": a.rule,
                "key": clip(a.key, 120),
                "severity": a.severity,
                "change": change,
                "target": a.target,
                "title": clip(a.title, 160),
                "subtitle": clip(a.subtitle, 240),
                "started_at": _iso(a.started_at),
            }
            await self._send(
                "alerts", "alert", raw_id, data, high=True, ttl_s=ALERT_TTL_S,
                collapse_key=f"alert:{raw_id}", exclude=about,
            )  # fmt: skip
        elif pushed:
            status = "acked" if change == "acked" else "resolved"
            data = {"kind": "alert_resolved", "id": raw_id, "status": status}
            await self._send(
                "alerts", "alert_resolved", raw_id, data, high=True, ttl_s=ALERT_TTL_S,
                collapse_key=f"alert:{raw_id}", exclude=about,
            )  # fmt: skip

    async def _send(
        self,
        setting: str | None,
        kind: str,
        ref: str,
        data: dict[str, str],
        *,
        high: bool,
        ttl_s: int,
        collapse_key: str | None,
        sockets: bool = True,
        exclude: str | None = None,
    ) -> None:
        async with self._sm() as s:
            rows = (
                await s.execute(
                    select(Device.id, Device.fcm_token, Device.notify).where(~Device.revoked)
                )
            ).all()
        targets = [
            (dev_id, tok)
            for dev_id, tok, notify in rows
            if (setting is None or notify_settings(notify)[setting]) and str(dev_id) != exclude
        ]
        for dev_id, tok in targets:
            if tok is None:
                if self._socket and sockets:
                    await self._to_socket(dev_id, kind, ref, data)
                continue
            if self.fcm is None:
                continue
            result = await self.fcm.send(
                tok, data, high=high, ttl_s=ttl_s, collapse_key=collapse_key
            )
            async with self._sm() as s:
                s.add(
                    PushLog(device_id=dev_id, kind=kind, ref_id=ref, ok=result.ok,
                            error=result.error)
                )  # fmt: skip
                if result.unregistered:
                    await s.execute(
                        update(Device)
                        .where(Device.id == dev_id, Device.fcm_token == tok)
                        .values(fcm_token=None)
                    )
                await s.commit()
            if result.ok:
                log.info(
                    "push sent",
                    extra={"kind": kind, "ref": ref, "device": str(dev_id),
                           "socket": self.presence.live(dev_id)},
                )  # fmt: skip
            else:
                log.warning(
                    "push failed",
                    extra={"kind": kind, "ref": ref, "device": str(dev_id),
                           "error": result.error, "unregistered": result.unregistered},
                )  # fmt: skip

    async def _to_socket(
        self, dev_id: uuid.UUID, kind: str, ref: str, data: dict[str, str]
    ) -> None:
        """A device without a token (the desktop app): its open sockets, if any."""
        if not self.presence.deliver(dev_id, {"type": "push", "data": dict(data)}):
            return
        async with self._sm() as s:
            s.add(PushLog(device_id=dev_id, kind=kind, ref_id=ref, ok=True, error=SOCKET))
            await s.commit()
        log.info("push sent", extra={"kind": kind, "ref": ref, "device": str(dev_id),
                                     "socket": True, "via": SOCKET})  # fmt: skip


async def _was_pushed(s: AsyncSession, kind: str, ref: str) -> bool:
    row = (
        await s.execute(
            select(PushLog.id)
            .where(PushLog.kind == kind, PushLog.ref_id == ref, PushLog.ok)
            .limit(1)
        )
    ).scalar_one_or_none()
    return row is not None


async def _title(s: AsyncSession, conversation_id: str) -> str:
    """Hermes' title, or until there is one, the conversation's first message (what the
    app's list shows); empty if neither exists."""
    conv = await s.get(Conversation, conversation_id)
    if conv is None:
        return ""
    if conv.title:
        return clip(conv.title, 80)
    first = (
        await s.execute(
            select(Message.content)
            .where(Message.conversation_id == conversation_id, Message.role == "user")
            .order_by(Message.id)
            .limit(1)
        )
    ).scalar_one_or_none()
    return clip(first, 80)


def _card_worth_a_push(card: Mapping[str, Any]) -> bool:
    """Water level after each scheduled reading (the cron script) and the morning brief
    (the backend), when it is new."""
    kind = (card.get("type"), card.get("origin"))
    if kind not in (("water", "script"), ("brief", "backend")):
        return False
    try:
        ts = datetime.fromisoformat(str(card.get("ts")))
    except ValueError:
        return False
    return (datetime.now(UTC) - ts).total_seconds() <= CARD_PUSH_MAX_AGE_S


def _text(v: Any) -> str:
    if v is None:
        return ""
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v)


def _iso(ts: datetime | None) -> str:
    return ts.isoformat() if ts else ""


def build_push(
    sessionmaker: async_sessionmaker[AsyncSession],
    presence: Presence,
    *,
    service_account_file: Path | None,
    project_id: str | None,
    run_done_min_s: float,
    transport: httpx.AsyncBaseTransport | None = None,
    socket_push: bool = True,
) -> PushService:
    """The app's push service. FCM is off (with an ERROR log when it was configured but
    could not be loaded) without a usable service account; devices without a token get
    their pushes on the socket either way (`socket_push`)."""
    fcm: FcmClient | None = None
    if service_account_file is not None:
        try:
            sa = ServiceAccount.from_file(service_account_file)
            fcm = FcmClient(sa, project_id, transport=transport)
        except PushConfigError as exc:
            log.error("push disabled", extra={"reason": str(exc)})
    return PushService(
        sessionmaker, fcm, presence, run_done_min_s=run_done_min_s, socket_push=socket_push
    )
