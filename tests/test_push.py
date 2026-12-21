"""Push notifications (push.py): the FCM client against a fake Google, presence, and the
service end to end with recorded Hermes runs and a live database."""

from __future__ import annotations

import asyncio
import base64
import json
import time
import uuid
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from fastapi.testclient import TestClient
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve.app import create_app
from delve.auth import create_device, set_fcm_token
from delve.config import Settings
from delve.db.models import Conversation, Device, Handoff, Message, NewsItem, NewsTopic, PushLog
from delve.push import (
    OUTBOX_SIZE,
    FcmClient,
    Presence,
    PushConfigError,
    PushService,
    ServiceAccount,
    build_push,
    clip,
    notify_settings,
    signed_assertion,
)
from delve.runs.approvals import ApprovalService

from .fake_hermes import FakeHermes, StreamingASGITransport, load_json
from .harness import FAST, Harness, final_output, sse_events

TOKEN_URI = "https://oauth2.example.test/token"
_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)


def sa_dict(**over: Any) -> dict[str, Any]:
    pem = _KEY.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()
    return {
        "type": "service_account",
        "project_id": "delve-test",
        "private_key_id": "kid1",
        "private_key": pem,
        "client_email": "push@delve-test.iam.example.test",
        "token_uri": TOKEN_URI,
        **over,
    }


def _unb64(part: str) -> bytes:
    return base64.urlsafe_b64decode(part + "=" * (-len(part) % 4))


@dataclass
class FakeGoogle:
    """The OAuth token endpoint and FCM `messages:send`."""

    sends: list[dict[str, Any]] = field(default_factory=list)
    tokens_issued: int = 0
    # queued answers for the next sends: (status, FcmError code or None)
    answers: list[tuple[int, str | None]] = field(default_factory=list)
    auth_headers: list[str] = field(default_factory=list)

    def handler(self, request: httpx.Request) -> httpx.Response:
        if str(request.url) == TOKEN_URI:
            form = dict(x.split("=", 1) for x in request.content.decode().split("&"))
            assert form["grant_type"] == "urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer"
            self.tokens_issued += 1
            return httpx.Response(
                200, json={"access_token": f"at{self.tokens_issued}", "expires_in": 3599}
            )
        assert request.url.path == "/v1/projects/delve-test/messages:send"
        self.auth_headers.append(request.headers["Authorization"])
        if self.answers:
            status, code = self.answers.pop(0)
            if status != 200:
                details = [{"@type": "x", "errorCode": code}] if code else []
                return httpx.Response(
                    status, json={"error": {"code": status, "status": "X", "details": details}}
                )
        self.sends.append(json.loads(request.content)["message"])
        return httpx.Response(200, json={"name": "projects/delve-test/messages/1"})

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handler)

    def kinds(self) -> list[str]:
        return [m["data"]["kind"] for m in self.sends]

    def approvals(self) -> list[dict[str, Any]]:
        return [m for m in self.sends if m["data"]["kind"].startswith("approval")]


def client_for(google: FakeGoogle, **kw: Any) -> FcmClient:
    return FcmClient(
        ServiceAccount.from_dict(sa_dict()), transport=google.transport(), backoff_s=0.001, **kw
    )


# --- units -------------------------------------------------------------------------------


def test_notify_settings_and_clip() -> None:
    assert notify_settings(None) == {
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
    got = notify_settings({"run_done": False, "water": "yes", "other": True})
    assert got == {
        "approvals": True,
        "run_done": False,
        "water": False,
        "brief": False,
        "watches": True,
        "system": True,
        "news": False,
        "terminal": True,
        "alerts": True,
    }
    assert clip("  a \n b  ", 80) == "a b"
    assert clip("x" * 100, 80) == "x" * 79 + "…"
    assert clip(None, 10) == ""


def test_service_account_errors(tmp_path: Path) -> None:
    with pytest.raises(PushConfigError, match="cannot read"):
        ServiceAccount.from_file(tmp_path / "missing.json")
    with pytest.raises(PushConfigError, match="not a service account"):
        ServiceAccount.from_dict(sa_dict(type="authorized_user"))
    with pytest.raises(PushConfigError, match="invalid service account"):
        ServiceAccount.from_dict(sa_dict(private_key="nope"))
    with pytest.raises(PushConfigError, match="project id"):
        FcmClient(ServiceAccount.from_dict(sa_dict(project_id="")))
    sa = ServiceAccount.from_dict(sa_dict())
    assert "BEGIN" not in repr(sa)  # the key never shows up in logs


def test_signed_assertion_verifies() -> None:
    sa = ServiceAccount.from_dict(sa_dict())
    jwt = signed_assertion(sa, 1_000_000)
    head, claims, sig = jwt.split(".")
    assert json.loads(_unb64(head)) == {"alg": "RS256", "typ": "JWT", "kid": "kid1"}
    assert json.loads(_unb64(claims)) == {
        "iss": "push@delve-test.iam.example.test",
        "scope": "https://www.googleapis.com/auth/firebase.messaging",
        "aud": TOKEN_URI,
        "iat": 1_000_000,
        "exp": 1_003_600,
    }
    _KEY.public_key().verify(
        _unb64(sig), f"{head}.{claims}".encode(), padding.PKCS1v15(), hashes.SHA256()
    )


async def test_fcm_send_body_and_token_cache() -> None:
    g = FakeGoogle()
    fcm = client_for(g)
    r1 = await fcm.send("t1", {"kind": "approval"}, high=True, ttl_s=90, collapse_key="a1")
    r2 = await fcm.send("t2", {"kind": "run_done"}, high=False, ttl_s=10**9)
    await fcm.aclose()
    assert r1.ok and r2.ok
    assert g.tokens_issued == 1 and g.auth_headers == ["Bearer at1", "Bearer at1"]
    assert g.sends[0] == {
        "token": "t1",
        "data": {"kind": "approval"},
        "android": {"priority": "HIGH", "ttl": "90s", "collapse_key": "a1"},
    }
    assert g.sends[1]["android"] == {"priority": "NORMAL", "ttl": f"{28 * 24 * 3600}s"}


async def test_fcm_errors() -> None:
    g = FakeGoogle()
    fcm = client_for(g)
    g.answers = [(404, "UNREGISTERED")]
    r = await fcm.send("dead", {}, high=True, ttl_s=1)
    assert (r.ok, r.unregistered) == (False, True) and r.error == "HTTP 404 UNREGISTERED"

    g.answers = [(401, None)]  # an expired access token: refresh once, then send
    assert (await fcm.send("t", {}, high=True, ttl_s=1)).ok
    assert g.tokens_issued == 2 and g.auth_headers[-1] == "Bearer at2"

    g.answers = [(503, None), (429, "QUOTA_EXCEEDED")]  # retried with backoff
    assert (await fcm.send("t", {}, high=True, ttl_s=1)).ok

    g.answers = [(500, "INTERNAL")] * 3
    r = await fcm.send("t", {}, high=True, ttl_s=1)
    assert not r.ok and not r.unregistered and r.error == "HTTP 500 INTERNAL"

    g.answers = [(400, "INVALID_ARGUMENT"), (200, None)]  # not retried
    r = await fcm.send("t", {}, high=True, ttl_s=1)
    assert not r.ok and not r.unregistered and len(g.answers) == 1
    await fcm.aclose()


def test_presence() -> None:
    now = [100.0]
    p = Presence(stale_s=60, clock=lambda: now[0])
    dev, other = uuid.uuid4(), uuid.uuid4()
    conn = p.enter(dev)
    assert p.live(dev) and not p.live(other)
    now[0] += 61
    assert not p.live(dev)  # a socket that went quiet (the phone lost its network)
    p.touch(conn)
    assert p.live(dev)
    p.leave(conn)
    assert not p.live(dev)


def test_presence_deliver() -> None:
    now = [100.0]
    p = Presence(stale_s=60, clock=lambda: now[0])
    dev, other = uuid.uuid4(), uuid.uuid4()
    a, b = p.enter(dev), p.enter(dev)
    p.enter(other)
    assert p.deliver(dev, {"type": "push", "data": {"kind": "x"}}) == 2
    assert a.outbox.get_nowait() == b.outbox.get_nowait() == {"type": "push",
                                                              "data": {"kind": "x"}}  # fmt: skip
    now[0] += 61  # quiet sockets get nothing
    assert p.deliver(dev, {"type": "push", "data": {}}) == 0
    p.touch(a)
    for _ in range(OUTBOX_SIZE):
        p.deliver(dev, {"type": "push", "data": {}})
    assert p.deliver(dev, {"type": "push", "data": {}}) == 0  # full: dropped
    assert p.deliver(uuid.uuid4(), {"type": "push", "data": {}}) == 0


def test_build_push(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    sm: Any = None
    off = build_push(sm, Presence(), service_account_file=None, project_id=None, run_done_min_s=1,
                     socket_push=False)  # fmt: skip
    assert not off.enabled
    # no FCM, but devices without a token still get theirs on the socket (L3)
    sock = build_push(sm, Presence(), service_account_file=None, project_id=None,
                      run_done_min_s=1)  # fmt: skip
    assert sock.enabled and sock.fcm is None
    bad = tmp_path / "bad.json"
    bad.write_text("{}")
    broken = build_push(sm, Presence(), service_account_file=bad, project_id=None,
                        run_done_min_s=1)  # fmt: skip
    assert broken.fcm is None and "push disabled" in caplog.text
    good = tmp_path / "fcm.json"
    good.write_text(json.dumps(sa_dict()))
    on = build_push(sm, Presence(), service_account_file=good, project_id="other",
                    run_done_min_s=1)  # fmt: skip
    assert on.enabled and on.fcm is not None and on.fcm.project_id == "other"


# --- the service with recorded runs -------------------------------------------------------

pg = pytest.mark.pg


@dataclass
class Rig:
    h: Harness
    google: FakeGoogle
    push: PushService
    devices: dict[str, uuid.UUID]

    async def drain(self) -> None:
        await self.h.settle()
        async with asyncio.timeout(5):
            await self.push.drain()

    async def device(self, name: str) -> Device:
        async with self.h.db() as s:
            row = await s.get(Device, self.devices[name])
            assert row is not None
            return row

    async def log(self) -> list[tuple[str, str | None, bool]]:
        async with self.h.db() as s:
            rows = (await s.execute(select(PushLog).order_by(PushLog.id))).scalars()
            return [(r.kind, r.ref_id, r.ok) for r in rows]


async def _device(db: async_sessionmaker[AsyncSession], name: str, fcm: str | None,
                  **notify: bool) -> uuid.UUID:  # fmt: skip
    async with db() as s:
        dev, _ = await create_device(s, name)
        if fcm is not None:
            await set_fcm_token(s, dev.id, fcm)
        if notify:
            dev.notify = {**notify_settings(None), **notify}
        await s.commit()
        return dev.id


@pytest.fixture
async def rig(h: Harness) -> AsyncIterator[Rig]:
    google = FakeGoogle()
    push = PushService(h.db, client_for(google), Presence(), run_done_min_s=0,
                       approval_delay_s=0.05)  # fmt: skip
    h.hub.add_listener(push.listener)
    devices = {
        "pixel": await _device(h.db, "pixel", "fcm-pixel"),
        "quiet": await _device(h.db, "quiet", "fcm-quiet", approvals=False, run_done=False),
        "no-fcm": await _device(h.db, "no-fcm", None),
    }
    await push.start()
    try:
        yield Rig(h, google, push, devices)
    finally:
        await push.close()


def _rid(name: str) -> str:
    return next(e for e in sse_events(name) if e["event"] == "approval.request")["request_id"]  # type: ignore[no-any-return]


@pg
async def test_approval_push_then_resolved(rig: Rig) -> None:
    h = rig.h
    rid = _rid("protocol/c")
    run_id = load_json("protocol/c.create.json")["run_id"]
    h.fake.enqueue(
        "protocol/c",
        pause_before_seq=2,
        approvals={rid: load_json(f"protocol/approval-once-{run_id}.json")},
    )
    conv_id, _ = await h.send("rm -r /tmp/x")
    await h.mgr.start()
    async with asyncio.timeout(5):
        while not rig.google.sends:  # noqa: ASYNC110
            await asyncio.sleep(0.01)
    (msg,) = rig.google.sends  # only "pixel": "quiet" opted out, "no-fcm" has no token
    assert msg["token"] == "fcm-pixel"
    assert msg["android"]["priority"] == "HIGH" and msg["android"]["collapse_key"] == rid
    data = msg["data"]
    assert all(isinstance(v, str) for v in data.values())
    assert {
        k: data[k]
        for k in (
            "kind",
            "request_id",
            "conversation_id",
            "command",
            "status",
            "action_class",
            "title",
        )
    } == {
        "kind": "approval",
        "request_id": rid,
        "conversation_id": conv_id,
        "command": "rm -r /tmp/x",
        "status": "pending",
        "action_class": "delete_kill",
        "title": "rm -r /tmp/x",  # no Hermes title yet: the preview
    }
    assert data["hermes_deadline"] and data["expires_at"]

    await ApprovalService(h.db, h.hermes, h.hub).respond(rid, "once", "pixel")
    await rig.drain()
    assert [m["data"]["kind"] for m in rig.google.approvals()] == [
        "approval",
        "approval_resolved",
    ]
    assert rig.google.approvals()[1]["data"] == {
        "kind": "approval_resolved",
        "request_id": rid,
        "status": "approved_once",
    }
    assert ("approval", rid, True) in await rig.log()


@pg
async def test_a_device_without_fcm_gets_pushes_on_its_socket(h: Harness) -> None:
    """L3: the desktop app has no FCM token; its open socket gets the same data, the
    phone still gets FCM only, a closed app or `notify` off gets nothing."""
    google = FakeGoogle()
    presence = Presence()
    push = PushService(h.db, client_for(google), presence, run_done_min_s=0,
                       approval_delay_s=0.05, socket_push=True)  # fmt: skip
    h.hub.add_listener(push.listener)
    pixel = await _device(h.db, "pixel", "fcm-pixel")
    desk = await _device(h.db, "desk", None)
    quiet = await _device(h.db, "desk-quiet", None, approvals=False, run_done=False)
    closed = await _device(h.db, "desk-closed", None)
    on_pixel, on_desk, on_quiet = presence.enter(pixel), presence.enter(desk), presence.enter(quiet)
    await push.start()
    try:
        rid = _rid("protocol/c")
        run_id = load_json("protocol/c.create.json")["run_id"]
        h.fake.enqueue(
            "protocol/c",
            pause_before_seq=2,
            approvals={rid: load_json(f"protocol/approval-once-{run_id}.json")},
        )
        conv_id, _ = await h.send("rm -r /tmp/x")
        await h.mgr.start()
        async with asyncio.timeout(5):
            while on_desk.outbox.empty():  # noqa: ASYNC110
                await asyncio.sleep(0.01)
        frame = on_desk.outbox.get_nowait()
        assert frame["type"] == "push"
        data = frame["data"]
        assert data["kind"] == "approval" and data["request_id"] == rid
        assert data["conversation_id"] == conv_id and data["command"] == "rm -r /tmp/x"
        # the same data as the phone's FCM message
        (msg,) = google.approvals()
        assert msg["token"] == "fcm-pixel" and msg["data"] == data
        assert on_pixel.outbox.empty() and on_quiet.outbox.empty()

        await ApprovalService(h.db, h.hermes, h.hub).respond(rid, "once", "pixel")
        await h.settle()
        async with asyncio.timeout(5):
            await push.drain()
        later = []
        while not on_desk.outbox.empty():
            later.append(on_desk.outbox.get_nowait()["data"])
        assert {"kind": "approval_resolved", "request_id": rid,
                "status": "approved_once"} in later  # fmt: skip
        # the run went on after the answer: its run_done may be there too
        assert {d["kind"] for d in later} <= {"approval_resolved", "run_done"}
        async with h.db() as s:
            rows = (await s.execute(select(PushLog).order_by(PushLog.id))).scalars().all()
        by_device = {(r.device_id, r.kind, r.error) for r in rows if r.kind == "approval"}
        assert (desk, "approval", "socket") in by_device
        assert (pixel, "approval", None) in by_device
        assert not any(r.device_id in (quiet, closed) for r in rows)
    finally:
        await push.close()


@pg
async def test_approval_answered_within_the_delay_is_not_pushed(rig: Rig) -> None:
    rig.h.fake.enqueue("protocol/b")  # Hermes got a deny from elsewhere right away
    await rig.h.send("rm -r /tmp/x")
    await rig.h.mgr.start()
    await rig.drain()
    assert rig.google.approvals() == []
    assert [k for k, _, _ in await rig.log()] == ["run_done"]


@pg
async def test_expired_in_hermes_is_pushed_again(rig: Rig) -> None:
    rig.h.fake.enqueue("protocol/d")  # Hermes gives up waiting: still approvable here
    await rig.h.send()
    await rig.h.mgr.start()
    await rig.drain()
    statuses = [m["data"]["status"] for m in rig.google.approvals()]
    # the first push may already see the expired state if Hermes gave up within the delay
    assert statuses[-1] == "expired_in_hermes" and set(statuses) <= {
        "pending",
        "expired_in_hermes",
    }
    assert [m["data"]["kind"] for m in rig.google.approvals()] == ["approval"] * len(statuses)


@pg
async def test_run_done(rig: Rig) -> None:
    h = rig.h
    h.fake.enqueue("protocol/e1")
    conv_id, _ = await h.send("17*23?")
    await h.mgr.start()
    await rig.drain()
    (msg,) = rig.google.sends
    # HIGH: a NORMAL message waits while the phone dozes (shown when it wakes)
    assert msg["token"] == "fcm-pixel" and msg["android"]["priority"] == "HIGH"
    run_id = load_json("protocol/e1.create.json")["run_id"]
    assert msg["data"] == {
        "kind": "run_done",
        "conversation_id": conv_id,
        "run_id": run_id,
        "title": "17*23?",
        "status": "completed",
        "preview": clip(final_output("protocol/e1"), 120),
    }


@pg
async def test_a_failed_model_switch_is_pushed(rig: Rig) -> None:
    at = "2026-11-11T19:04:21+00:00"
    rig.push.model_switch("failed", to="Broken on purpose", back="Qwen3.8-27B · IQ4_XS", at=at)
    await rig.drain()
    msg, other = rig.google.sends  # "quiet" only opted out of approvals and finished runs
    assert (msg["token"], other["token"]) == ("fcm-pixel", "fcm-quiet")
    assert msg["android"]["priority"] == "HIGH"
    assert msg["android"]["collapse_key"] == "llama-switch"
    assert msg["data"] == {
        "kind": "system", "event": "switch_failed", "to": "Broken on purpose",
        "back": "Qwen3.8-27B · IQ4_XS", "at": at,
    }  # fmt: skip
    # the device's own switch for it, and the case with no model to go back to
    async with rig.h.db() as s:
        await s.execute(
            update(Device).where(Device.id == rig.devices["pixel"]).values(notify={"system": False})
        )
        await s.commit()
    rig.push.model_switch("down", to="Broken on purpose", back=None, at=at)
    await rig.drain()
    assert [m["token"] for m in rig.google.sends[2:]] == ["fcm-quiet"]
    assert rig.google.sends[2]["data"]["event"] == "switch_down"
    assert rig.google.sends[2]["data"]["back"] == ""


@pg
async def test_the_machine_going_down_goes_to_every_phone(rig: Rig) -> None:
    """W2: a data push for the widget - whatever `notify.system` says, never on a socket."""
    async with rig.h.db() as s:
        await s.execute(
            update(Device).where(Device.id == rig.devices["pixel"]).values(notify={"system": False})
        )
        await s.commit()
    at = "2026-12-11T21:40:00+00:00"
    rig.push.power(in_s=10, at=at)
    await rig.drain()
    assert sorted(m["token"] for m in rig.google.sends) == ["fcm-pixel", "fcm-quiet"]
    msg = rig.google.sends[0]
    assert msg["data"] == {"kind": "system", "event": "power", "state": "down", "in_s": "10",
                           "at": at}  # fmt: skip
    assert msg["android"] == {"priority": "HIGH", "ttl": "600s", "collapse_key": "power"}
    # the system powering off while the backend stops: sent at once, not queued
    assert await rig.push.power_now(at="2026-12-11T21:50:00+00:00") is True
    assert [m["data"]["in_s"] for m in rig.google.sends[2:]] == ["0", "0"]
    assert (await rig.log())[-1] == ("system", "power:2026-12-11T21:50:00+00:00", True)
    late = PushService(rig.h.db, client_for(rig.google), Presence())
    try:
        assert await late.power_now(at="x", timeout_s=0.0) is False  # out of time
    finally:
        await late.close()


@pg
async def test_a_power_off_from_elsewhere_is_told_while_the_backend_stops(
    env: pytest.MonkeyPatch,
    migrated_url: str,
    fake: FakeHermes,
    db: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    key = tmp_path / "fcm.json"
    key.write_text(json.dumps(sa_dict()))
    env.setenv("DELVE_DATABASE_URL", migrated_url)
    env.setenv("FCM_SERVICE_ACCOUNT_FILE", str(key))
    asked: list[bool] = []

    async def powering_off() -> bool:
        asked.append(True)
        return True

    env.setattr("delve.app.powering_off", powering_off)
    await _device(db, "pixel", "fcm-pixel")
    google = FakeGoogle()
    app = create_app(
        Settings(),  # type: ignore[call-arg]
        hermes_transport=StreamingASGITransport(fake.app),
        timing=FAST,
        push_transport=google.transport(),
    )
    async with app.router.lifespan_context(app):
        assert google.sends == []
    assert asked == [True]
    assert [(m["token"], m["data"]["event"], m["data"]["in_s"]) for m in google.sends] == [
        ("fcm-pixel", "power", "0"),
    ]  # fmt: skip


@pg
async def test_the_end_of_a_command_goes_to_the_phones_only(h: Harness) -> None:
    """T6: FCM to the phones with `notify.terminal`; never to a socket - the desktop app
    is where the command ran - and nothing of the command in the log table."""
    google = FakeGoogle()
    presence = Presence()
    push = PushService(h.db, client_for(google), presence, run_done_min_s=0,
                       approval_delay_s=0.05, socket_push=True)  # fmt: skip
    await _device(h.db, "pixel", "fcm-pixel")
    await _device(h.db, "quiet", "fcm-quiet", terminal=False)
    desk = await _device(h.db, "desk", None)
    on_desk = presence.enter(desk)
    await push.start()
    try:
        push.terminal(
            {"id": "4242-1", "exit_code": 1, "duration_s": 134, "command": "flutter test " * 20,
             "session": "delve-1", "window": "0", "terminal": "tmux", "tty": "pts/3",
             "cwd": "~/delve-app", "note": None, "ended_at": "2026-11-27T22:00:00+00:00"}
        )  # fmt: skip
        push.terminal(
            {"id": "77-3", "exit_code": 0, "duration_s": 21, "command": None, "session": None,
             "window": None, "terminal": "kitty", "tty": "pts/8", "cwd": "~", "note": "done",
             "ended_at": "2026-11-27T22:01:00+00:00"}
        )  # fmt: skip
        async with asyncio.timeout(5):
            await push.drain()
        first, second = google.sends
        assert first["token"] == second["token"] == "fcm-pixel"
        assert first["android"]["priority"] == "HIGH" and "collapse_key" not in first["android"]
        assert first["data"] == {
            "kind": "terminal", "id": "4242-1", "exit_code": "1", "duration_s": "134",
            "command": first["data"]["command"],
            "session": "delve-1", "window": "0", "terminal": "tmux", "tty": "pts/3",
            "cwd": "~/delve-app", "note": "", "ended_at": "2026-11-27T22:00:00+00:00",
        }  # fmt: skip
        assert len(first["data"]["command"]) == 120 and first["data"]["command"].endswith("…")
        assert second["data"] == {
            "kind": "terminal", "id": "77-3", "exit_code": "0", "duration_s": "21",
            "command": "", "session": "", "window": "", "terminal": "kitty", "tty": "pts/8",
            "cwd": "~", "note": "done", "ended_at": "2026-11-27T22:01:00+00:00",
        }  # fmt: skip
        assert on_desk.outbox.empty()
        async with h.db() as s:
            rows = (await s.execute(select(PushLog).order_by(PushLog.id))).scalars().all()
        assert [(r.kind, r.ref_id, r.ok) for r in rows] == [
            ("terminal", "4242-1", True), ("terminal", "77-3", True),
        ]  # fmt: skip
    finally:
        await push.close()


@pg
async def test_a_news_story_is_pushed_to_who_asked(rig: Rig) -> None:
    async with rig.h.db() as s:
        s.add(NewsTopic(id="tech", name="Tech"))
        await s.flush()
        item = NewsItem(key="k" * 32, topic_id="tech", kind="feed", title="A big launch",
                        url="https://x.example/a", publisher="Pub", seen_at=datetime.now(UTC),
                        norm_title="a big launch", score=9, why="Nagy bejelentés.")  # fmt: skip
        s.add(item)
        await s.flush()
        s.add(NewsItem(key="d" * 32, topic_id="tech", kind="feed", title="A big launch, too",
                       url="https://y.example/a", publisher="Other", seen_at=datetime.now(UTC),
                       norm_title="a big launch too", dup_of=item.id))  # fmt: skip
        await s.commit()
        item_id = item.id
    rig.push.news(item_id)
    await rig.drain()
    assert rig.google.sends == []  # off by default until the app has its channel (N2)
    async with rig.h.db() as s:
        await s.execute(
            update(Device).where(Device.id == rig.devices["pixel"]).values(notify={"news": True})
        )
        await s.commit()
    rig.push.news(item_id)
    rig.push.news(10_000)  # gone meanwhile: nothing
    await rig.drain()
    (msg,) = rig.google.sends
    assert msg["token"] == "fcm-pixel" and msg["android"]["collapse_key"] == f"news:{item_id}"
    assert msg["data"] == {
        "kind": "news", "item": str(item_id), "title": "A big launch", "publisher": "Pub",
        "topic": "Tech", "why": "Nagy bejelentés.", "url": "https://x.example/a", "score": "9",
        "sources": "2",
    }  # fmt: skip
    assert ("news", str(item_id), True) in await rig.log()


@pg
async def test_run_done_despite_a_live_socket_but_not_for_short_runs(
    rig: Rig, caplog: pytest.LogCaptureFixture
) -> None:
    h = rig.h
    # a phone locked a moment ago: its socket still looks live here, the push must go
    # (the app itself shows nothing while it is in the foreground)
    conn = rig.push.presence.enter(rig.devices["pixel"])
    h.fake.enqueue("protocol/e1")
    await h.send()
    await h.mgr.start()
    with caplog.at_level("INFO", logger="delve.push"):
        await rig.drain()
    (msg,) = rig.google.sends
    assert msg["data"]["kind"] == "run_done"
    sent = [r for r in caplog.records if r.getMessage() == "push sent"]
    assert sent and sent[-1].socket is True  # type: ignore[attr-defined]
    rig.push.presence.leave(conn)

    rig.push._run_done_min_s = 3600
    h.fake.enqueue("protocol/e2")  # another recorded run (e1's id is taken)
    caplog.clear()
    with caplog.at_level("INFO", logger="delve.push"):
        await h.send()
        await rig.drain()
    assert len(rig.google.sends) == 1
    assert any(r.getMessage() == "run_done not pushed: short run" for r in caplog.records)


@pg
async def test_unregistered_token_is_forgotten(rig: Rig) -> None:
    rig.google.answers = [(404, "UNREGISTERED")]
    rig.h.fake.enqueue("protocol/e1")
    await rig.h.send()
    await rig.h.mgr.start()
    await rig.drain()
    assert (await rig.device("pixel")).fcm_token is None
    run_id = load_json("protocol/e1.create.json")["run_id"]
    assert await rig.log() == [("run_done", run_id, False)]


@pg
async def test_revoked_device_gets_nothing(rig: Rig) -> None:
    async with rig.h.db() as s:
        await s.execute(update(Device).where(Device.name == "pixel").values(revoked=True))
        await s.commit()
    rig.h.fake.enqueue("protocol/e1")
    await rig.h.send()
    await rig.h.mgr.start()
    await rig.drain()
    assert rig.google.sends == []


@pg
async def test_preview_follows_the_conversation(h: Harness) -> None:
    h.fake.enqueue("protocol/e1")
    conv_id, _ = await h.send("  first\n question  ")
    created = next(e.data for e in h.events() if e.type == "conversation.created")
    assert created["preview"] == "first question"
    await h.mgr.start()
    await h.settle()
    last = [e.data for e in h.events() if e.type == "conversation.updated"][-1]
    assert last["id"] == conv_id
    assert last["preview"] == " ".join(final_output("protocol/e1").split())[:200]


# --- API -----------------------------------------------------------------------------------


@pytest.fixture
def push_client(
    env: pytest.MonkeyPatch,
    migrated_url: str,
    fake: FakeHermes,
    db: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> Iterator[tuple[TestClient, FakeGoogle]]:
    key = tmp_path / "fcm.json"
    key.write_text(json.dumps(sa_dict()))
    env.setenv("DELVE_DATABASE_URL", migrated_url)
    env.setenv("FCM_SERVICE_ACCOUNT_FILE", str(key))
    google = FakeGoogle()
    app = create_app(
        Settings(),  # type: ignore[call-arg]
        hermes_transport=StreamingASGITransport(fake.app),
        timing=FAST,
        push_transport=google.transport(),
    )
    with TestClient(app) as c:
        yield c, google


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


@pg
def test_devices_me_notify(client: TestClient, token: str) -> None:
    me = client.get("/api/v1/devices/me", headers=_auth(token)).json()
    assert me["push"] is False  # no service account in the test environment
    assert me["notify"] == {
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

    r = client.patch(
        "/api/v1/devices/me", headers=_auth(token), json={"notify": {"run_done": False}}
    )
    assert r.status_code == 200
    assert r.json()["notify"] == {
        "approvals": True,
        "run_done": False,
        "water": False,
        "brief": False,
        "watches": True,
        "system": True,
        "news": False,
        "terminal": True,
        "alerts": True,
    }
    r = client.patch("/api/v1/devices/me", headers=_auth(token), json={"notify": {"water": True}})
    assert r.json()["notify"]["run_done"] is False and r.json()["notify"]["water"] is True
    assert client.get("/api/v1/devices/me", headers=_auth(token)).json() == r.json()

    for bad in ({"notify": {"other": True}}, {"name": "x"}, {"notify": {"water": "yes"}}):
        r = client.patch("/api/v1/devices/me", headers=_auth(token), json=bad)
        assert r.status_code == 422, bad
    assert client.patch("/api/v1/devices/me", json={}).status_code == 401
    r = client.patch("/api/v1/devices/me", headers=_auth(token), json={})
    assert r.status_code == 200 and r.json()["notify"]["water"] is True


@pg
def test_app_wiring_and_presence(push_client: tuple[TestClient, FakeGoogle], token: str) -> None:
    c, _ = push_client
    assert c.get("/api/v1/devices/me", headers=_auth(token)).json()["push"] is True
    app: Any = c.app
    assert app.state.push.listener in app.state.hub._listeners
    device_id = uuid.UUID(c.get("/api/v1/devices/me", headers=_auth(token)).json()["id"])
    presence: Presence = app.state.presence
    with c.websocket_connect("/api/v1/ws") as ws:
        ws.send_json({"type": "hello", "data": {"device_token": token}})
        assert ws.receive_json()["type"] == "hello.ok"
        assert presence.live(device_id)
        ws.send_json({"type": "ping", "id": 1, "data": {}})
        assert ws.receive_json()["type"] == "pong"
    for _ in range(200):  # the server notices the close
        if not presence.live(device_id):
            break
        time.sleep(0.01)
    assert not presence.live(device_id)


@pg
def test_a_push_frame_reaches_the_socket(client: TestClient, token: str) -> None:
    """L3: a frame in the connection's outbox goes out on that socket (no seq)."""
    app: Any = client.app
    device_id = uuid.UUID(client.get("/api/v1/devices/me", headers=_auth(token)).json()["id"])
    presence: Presence = app.state.presence
    assert client.get("/api/v1/devices/me", headers=_auth(token)).json()["push"] is False
    with client.websocket_connect("/api/v1/ws") as ws:
        ws.send_json({"type": "hello", "data": {"device_token": token}})
        assert ws.receive_json()["type"] == "hello.ok"
        frame = {"type": "push", "data": {"kind": "news", "item": "7", "title": "t"}}
        assert presence.deliver(device_id, frame) == 1
        assert ws.receive_json() == frame
        ws.send_json({"type": "ping", "id": 1, "data": {}})
        assert ws.receive_json()["type"] == "pong"


@pg
async def test_a_handoffs_end_is_pushed(rig: Rig) -> None:
    now = datetime.now(UTC)
    done, failed, open_ = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    async with rig.h.db() as s:
        s.add(Conversation(id="c_h", title="Pi-thermo", created_at=now, updated_at=now))
        await s.flush()
        s.add(Message(conversation_id="c_h", role="user", content="x", created_at=now))
        common = {
            "conversation_id": "c_h",
            "depth": "detailed",
            "mode": "new",
            "language": "Hungarian",
            "upto_message_id": 1,
            "step": 1,
            "steps": 1,
            "failures": 0,
            "created_by": "pixel",
            "created_at": now,
            "updated_at": now,
        }
        s.add(
            Handoff(
                id=done,
                status="done",
                text="## 1. Cél",
                check={"count": 2, "kinds": {}},
                work={"proposals": {"proposed": 3, "accepted": 0, "skipped": 1}},
                **common,
            )
        )
        s.add(Handoff(id=failed, status="failed", error="llama: timeout", **common))
        s.add(Handoff(id=open_, status="running", **common))
        await s.commit()
    rig.push.handoff(done)
    rig.push.handoff(failed)
    rig.push.handoff(open_)  # not over: nothing
    rig.push.handoff(uuid.uuid4())
    await rig.drain()
    first, second = rig.google.sends
    assert first["token"] == "fcm-pixel" and first["android"]["priority"] == "HIGH"
    assert first["data"] == {
        "kind": "handoff",
        "handoff_id": str(done),
        "conversation_id": "c_h",
        "project_id": "",
        "title": "Pi-thermo",
        "status": "done",
        "findings": "2",
        "proposals": "3",
        "error": "",
    }
    assert second["data"]["status"] == "failed" and second["data"]["error"] == "llama: timeout"
    assert [(k, r) for k, r, _ in await rig.log()] == [
        ("handoff", str(done)),
        ("handoff", str(failed)),
    ]  # the device with run_done off got none
