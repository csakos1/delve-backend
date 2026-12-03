"""Speech (V3c): the voice's socket, `POST /tts/prepare` and `/tts`, warming up and
unloading, the CLI.

The voice is a stand-in on a unix socket in tmp_path that speaks delve-tts' protocol (one
JSON line in; one line, and for `speak` the WAV, out) and records what it got.
"""

from __future__ import annotations

import asyncio
import io
import json
import logging
import socketserver
import threading
import time
import wave
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve import cli
from delve.app import create_app
from delve.config import Settings
from delve.speech_text import CODE
from delve.stt import Fixes
from delve.tts import TtsBusy, TtsClient, TtsFailed, TtsUnavailable, VoiceService

from .fake_hermes import FakeHermes, StreamingASGITransport
from .fake_llama import FakeLlama
from .harness import FAST
from .test_stt import AUDIO, FakeStt

Reply = dict[str, Any] | bytes | None | Callable[[dict[str, Any]], Any]


def tone(seconds: float = 0.5, rate: int = 24000) -> bytes:
    out = io.BytesIO()
    with wave.open(out, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(rate)
        w.writeframes(b"\x01\x00" * int(seconds * rate))
    return out.getvalue()


class FakeTts:
    """delve-tts' protocol; `reply` answers every op but speak (None: close silently);
    speak gets `wav` when it is set, else `speak`."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.requests: list[dict[str, Any]] = []
        self.reply: Reply = {"ok": True, "data": {"loaded": True}}
        self.wav: bytes | None = tone()
        self.speak: Reply = None
        self.delay_s = 0.0
        fake = self

        class Handler(socketserver.StreamRequestHandler):
            def handle(self) -> None:
                head = json.loads(self.rfile.readline())
                fake.requests.append(head)
                time.sleep(fake.delay_s)
                if head["op"] == "speak" and fake.wav is not None:
                    wav = fake.wav
                    data = {"rate": 24000, "bytes": len(wav), "ms": 321, "seconds": 0.5}
                    self.wfile.write(json.dumps({"ok": True, "data": data}).encode() + b"\n" + wav)
                    return
                reply = fake.speak if head["op"] == "speak" else fake.reply
                reply = reply(head) if callable(reply) else reply
                if reply is None:
                    return
                raw = reply if isinstance(reply, bytes) else json.dumps(reply).encode() + b"\n"
                self.wfile.write(raw)

        self.server = socketserver.ThreadingUnixStreamServer(str(path), Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def ops(self) -> list[str]:
        return [r["op"] for r in self.requests]

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def fake_tts(tmp_path: Path) -> Iterator[FakeTts]:
    fake = FakeTts(tmp_path / "tts.sock")
    yield fake
    fake.close()


def voice(fake: FakeTts, say: Path | None = None) -> VoiceService:
    return VoiceService(TtsClient(fake.path), Fixes(say, label="tts say"), read_max=1500)


# --- the voice's socket -------------------------------------------------------------------


async def test_client_round_trip(fake_tts: FakeTts) -> None:
    client = TtsClient(fake_tts.path)
    speech = await client.speak("Jó estét!")
    assert speech.wav == tone() and (speech.seconds, speech.ms) == (0.5, 321)
    assert fake_tts.requests[0] == {"op": "speak", "text": "Jó estét!"}
    assert (await client.load())["loaded"] is True
    assert (await client.health())["loaded"] is True
    assert (await client.unload())["loaded"] is True
    assert fake_tts.ops() == ["speak", "load", "health", "unload"]


async def test_client_errors(fake_tts: FakeTts, tmp_path: Path) -> None:
    client = TtsClient(fake_tts.path)
    with pytest.raises(TtsUnavailable):
        await TtsClient(tmp_path / "missing.sock").speak("x")
    fake_tts.wav = None
    fake_tts.speak = {"ok": False, "error": "busy", "message": "1700 MiB free on the card"}
    with pytest.raises(TtsBusy, match="1700 MiB"):
        await client.speak("x")
    fake_tts.speak = {"ok": False, "error": "failed", "message": "no"}
    with pytest.raises(TtsFailed) as failed:
        await client.speak("x")
    assert (failed.value.code, failed.value.message) == ("failed", "no")
    for reply in (
        None,  # closed without an answer (a crash)
        b"not json\n",
        b"[1]\n",
        {"ok": True},
        {"ok": True, "data": {"rate": 24000, "bytes": 100, "ms": 1, "seconds": 1}},  # no body
        {"ok": True, "data": {"bytes": 99 * 1024 * 1024}},  # more than a segment can be
        {"ok": True, "data": {"rate": 24000, "ms": 1}},  # no WAV
    ):
        fake_tts.speak = reply
        with pytest.raises(TtsUnavailable):
            await client.speak("x")
    fake_tts.wav = tone()
    fake_tts.delay_s = 0.5
    with pytest.raises(TtsUnavailable):
        await client.speak("x", timeout_s=0.1)


async def test_speaking_logs_no_text(fake_tts: FakeTts, caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.INFO, logger="delve.tts"):
        speech = await voice(fake_tts).speak("Siófoknál a vízállás 86 centiméter.")
    assert speech.wav == tone()
    line = next(m for m in caplog.messages if m.startswith("tts chars="))
    assert "chars=35 seconds=0.5 ms=321" in line
    assert all("Siófok" not in m and "vízállás" not in m for m in caplog.messages)


async def test_not_while_llama_server_starts(fake_tts: FakeTts) -> None:
    v = voice(fake_tts)
    v.llama_busy = lambda: True
    with pytest.raises(TtsBusy):
        await v.speak("Szia!")
    v.warm()
    await asyncio.sleep(0.05)
    assert fake_tts.requests == []


async def test_warm_up_once_at_a_time(fake_tts: FakeTts, tmp_path: Path) -> None:
    v = voice(fake_tts)
    fake_tts.delay_s = 0.2
    v.warm()
    v.warm()  # the first is still loading
    await asyncio.sleep(0.4)
    assert fake_tts.ops() == ["load"]
    fake_tts.reply = {"ok": False, "error": "busy", "message": "full"}
    v.warm()
    await asyncio.sleep(0.4)  # a busy card is only logged
    assert fake_tts.ops() == ["load", "load"]
    gone = VoiceService(TtsClient(tmp_path / "none.sock"), Fixes(None), read_max=1500)
    gone.warm()  # no socket: nothing to warm
    assert gone._warming is None
    await v.close()


async def test_unload_before_llama_server(fake_tts: FakeTts, tmp_path: Path) -> None:
    v = voice(fake_tts)
    fake_tts.delay_s = 0.3
    v.warm()
    await asyncio.sleep(0.05)
    fake_tts.delay_s = 0.0
    await v.before_llama_start()  # cancels the warm-up, then unloads
    assert fake_tts.ops()[-1] == "unload"
    fake_tts.reply = None  # a voice that dies answering: never holds llama-server
    await v.before_llama_start()
    gone = VoiceService(TtsClient(tmp_path / "none.sock"), Fixes(None), read_max=1500)
    await gone.before_llama_start()


def test_prepare_uses_the_operators_list(fake_tts: FakeTts, tmp_path: Path) -> None:
    say = tmp_path / "say.conf"
    v = voice(fake_tts, say)
    assert v.prepare("A Delve fut.").segments == ["A Delve fut."]
    say.write_text("\\bDelve\\b => Delv\n", encoding="utf-8")
    assert v.prepare("A Delve fut.").segments == ["A Delv fut."]
    assert v.available()


# --- POST /api/v1/tts/prepare, /tts, /stt?speak=1, /meta ----------------------------------


@pytest.fixture
def tts_api(
    env: pytest.MonkeyPatch,
    migrated_url: str,
    fake: FakeHermes,
    llama: FakeLlama,
    db: async_sessionmaker[AsyncSession],
    fake_tts: FakeTts,
    tmp_path: Path,
) -> Iterator[TestClient]:
    env.setenv("DELVE_DATABASE_URL", migrated_url)
    env.setenv("DELVE_TTS_SOCKET", str(fake_tts.path))
    env.setenv("DELVE_TTS_SAY", str(tmp_path / "say.conf"))
    env.setenv("DELVE_STT_SOCKET", str(tmp_path / "stt.sock"))
    app = create_app(
        Settings(),  # type: ignore[call-arg]
        hermes_transport=StreamingASGITransport(fake.app),
        llama_transport=StreamingASGITransport(llama.app),
        timing=FAST,
    )
    with TestClient(app) as c:
        yield c


@pytest.mark.pg
def test_rest_prepare(tts_api: TestClient, token: str) -> None:
    auth = {"Authorization": f"Bearer {token}"}
    answer = "## Kész\n\nA modell 2,5 GB-ot foglal.\n\n```\nls\n```\n"
    r = tts_api.post("/api/v1/tts/prepare", json={"text": answer}, headers=auth)
    assert r.status_code == 200, r.text
    assert r.json() == {
        "segments": ["Kész.", f"A modell kettő egész öt tized gigabájtot foglal. {CODE}"],
        "cut": False,
    }
    assert tts_api.post("/api/v1/tts/prepare", json={"text": "x"}).status_code == 401

    def code(body: Any) -> tuple[int, Any]:
        r = tts_api.post("/api/v1/tts/prepare", json=body, headers=auth)
        return r.status_code, r.json()["detail"]

    assert code({"text": " \n "}) == (422, {"code": "empty", "message": "no text"})
    assert code({"text": "x" * 70000})[1]["code"] == "too_long"
    assert code({"text": 5})[0] == 422
    assert code({"text": "x", "more": 1})[0] == 422
    long = "Ez egy hosszú mondat, amely sokáig tart. " * 80
    plan = tts_api.post("/api/v1/tts/prepare", json={"text": long}, headers=auth).json()
    assert plan["cut"] is True and plan["segments"][-1] == "A többit a képernyőn látod."


@pytest.mark.pg
def test_rest_speak(tts_api: TestClient, token: str, fake_tts: FakeTts) -> None:
    auth = {"Authorization": f"Bearer {token}"}
    r = tts_api.post("/api/v1/tts", json={"text": "  Jó   estét! "}, headers=auth)
    assert r.status_code == 200, r.text
    assert r.headers["content-type"] == "audio/wav"
    assert r.headers["cache-control"] == "no-store" and r.headers["x-delve-seconds"] == "0.50"
    assert r.content == tone()
    assert fake_tts.requests[-1] == {"op": "speak", "text": "Jó estét!"}
    assert tts_api.post("/api/v1/tts", json={"text": "x"}).status_code == 401

    def post(text: str = "Szia!") -> tuple[int, str]:
        r = tts_api.post("/api/v1/tts", json={"text": text}, headers=auth)
        return r.status_code, r.json()["detail"]["code"]

    seen = len(fake_tts.requests)
    assert post("") == (422, "empty")
    assert post("x" * 401) == (413, "too_long")
    assert len(fake_tts.requests) == seen  # neither reached the voice
    fake_tts.wav = None
    for reply, expected in (
        ({"ok": False, "error": "busy", "message": "m"}, (503, "tts_busy")),
        ({"ok": False, "error": "failed", "message": "m"}, (502, "tts_failed")),
        ({"ok": False, "error": "too_long", "message": "m"}, (413, "too_long")),
        ({"ok": False, "error": "bad_request", "message": "m"}, (502, "tts_failed")),
        (None, (503, "tts_unavailable")),
    ):
        fake_tts.speak = reply
        assert post() == expected, reply
    fake_tts.wav = tone()
    seen = len(fake_tts.requests)
    tts_api.app.state.system.intent = "starting"  # llama-server is loading a model
    assert post() == (503, "tts_busy")
    assert len(fake_tts.requests) == seen


@pytest.mark.pg
def test_meta_says_whether_the_voice_is_there(
    tts_api: TestClient, fake_tts: FakeTts, tmp_path: Path
) -> None:
    meta = tts_api.get("/api/v1/meta").json()
    assert meta["api_revision"] == 31 and meta["tts"] is True
    tts_api.app.state.tts.client.path = tmp_path / "none.sock"
    assert tts_api.get("/api/v1/meta").json()["tts"] is False


@pytest.mark.pg
def test_a_spoken_question_warms_the_voice_up(
    tts_api: TestClient, token: str, fake_tts: FakeTts, tmp_path: Path
) -> None:
    stt = FakeStt(tmp_path / "stt.sock")
    try:
        auth = {"Authorization": f"Bearer {token}", "Content-Type": "audio/wav"}
        assert tts_api.post("/api/v1/stt", content=AUDIO, headers=auth).status_code == 200
        time.sleep(0.2)
        assert fake_tts.ops() == []  # without speak=1 (an app that does not read aloud)
        r = tts_api.post("/api/v1/stt?speak=1", content=AUDIO, headers=auth)
        assert r.status_code == 200 and r.json()["text"] == "szia"
        for _ in range(100):
            if fake_tts.ops():
                break
            time.sleep(0.02)
        assert fake_tts.ops() == ["load"]
        stt.reply = {"ok": True, "data": {"text": "", "seconds": 0.5, "ms": 3}}
        tts_api.post("/api/v1/stt?speak=1", content=AUDIO, headers=auth)
        time.sleep(0.2)
        assert fake_tts.ops() == ["load"]  # nothing was heard: nothing will be said
    finally:
        stt.close()


# --- the CLI --------------------------------------------------------------------------------


def test_cli_tts(
    env: pytest.MonkeyPatch,
    fake_tts: FakeTts,
    tmp_path: Path,
    capsysbinary: pytest.CaptureFixture[bytes],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    env.setenv("DELVE_TTS_SOCKET", str(fake_tts.path))
    env.setenv("DELVE_TTS_SAY", str(tmp_path / "say.conf"))
    assert cli.main(["tts", "--prepare", "A 3. kártya 2,5 GB."]) == 0
    plan = json.loads(capsysbinary.readouterr().out)
    assert plan == {"segments": ["A harmadik kártya kettő egész öt tized gigabájt."], "cut": False}
    assert cli.main(["tts", "Első mondat. Második mondat, ami jön."]) == 0
    out = capsysbinary.readouterr()
    with wave.open(io.BytesIO(out.out)) as w:  # two segments, one WAV
        assert (w.getframerate(), w.getnframes()) == (24000, 24000)
    assert b"1/2 chars=12" in out.err and b"2/2" in out.err
    assert [r["text"] for r in fake_tts.requests] == ["Első mondat.", "Második mondat, ami jön."]
    assert cli.main(["tts", "--raw", "A 3. kártya"]) == 0
    assert fake_tts.requests[-1]["text"] == "A 3. kártya"
    capsysbinary.readouterr()
    fake_tts.reply = {"ok": True, "data": {"loaded": False, "voice": "d06"}}
    assert cli.main(["tts", "--health"]) == 0
    assert json.loads(capsysbinary.readouterr().out)["voice"] == "d06"
    fake_tts.wav = None
    fake_tts.speak = {"ok": False, "error": "busy", "message": "full"}
    assert cli.main(["tts", "Szia!"]) == 1
    assert b"busy: full" in capsysbinary.readouterr().err
    assert cli.main(["tts", "   "]) == 2
    env.setenv("DELVE_TTS_SOCKET", str(tmp_path / "gone.sock"))
    assert cli.main(["tts", "Szia!"]) == 2
    assert b"not reachable" in capsysbinary.readouterr().err
    assert cli.main(["tts", "--health"]) == 2
