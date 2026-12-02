"""Speech to text (V3a): the corrections, the recognizer's socket, `POST /stt`, the CLI.

The recognizer is a stand-in on a unix socket in tmp_path that speaks delve-stt's protocol
(one JSON line and the audio in, one JSON line out) and records what it got.
"""

from __future__ import annotations

import json
import logging
import os
import socketserver
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve import cli
from delve.app import create_app
from delve.config import Settings
from delve.stt import (
    MAX_AUDIO_BYTES,
    Fixes,
    SpeechService,
    SttClient,
    SttFailed,
    SttUnavailable,
    apply_fixes,
    parse_fixes,
)

from .fake_hermes import FakeHermes, StreamingASGITransport
from .fake_llama import FakeLlama
from .harness import FAST

ROOT = Path(__file__).resolve().parent.parent
EXAMPLE = ROOT / "deploy" / "stt-fixes.example.conf"
AUDIO = b"RIFF" + bytes(range(256)) * 40  # the stand-in never decodes it

# what Parakeet and Whisper made of the two sentences of the measurement (2026-12-02)
PARAKEET_LONG = (
    "Holnap reggel nyolckor emlékeztes, hogy ellenőrizzem a hajó köteleit és a vitorlát, "
    "ha közben frissítés jött a Linuxra ír meg, mely csomagok változtak, és kellene "
    "újraindítania a Lámba szervert vagy az egész gépet."
)
PARAKEET_SHORT = "Nézd meg mennyi most a Balaton vízállása siafoknál, és írd meg röviden!"
TURBO_SHORT = "Nézd meg mennyi most a palaton vízállása sífoknál és írd meg röviden."

Reply = dict[str, Any] | bytes | None | Callable[[dict[str, Any], bytes], Any]


class FakeStt:
    """delve-stt's protocol on a unix socket; `reply` is the answer (None: close silently)."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.requests: list[tuple[dict[str, Any], bytes]] = []
        self.reply: Reply = {"ok": True, "data": {"text": "szia", "seconds": 1.5, "ms": 42}}
        self.delay_s = 0.0
        fake = self

        class Handler(socketserver.StreamRequestHandler):
            def handle(self) -> None:
                head = json.loads(self.rfile.readline())
                body = self.rfile.read(head.get("bytes", 0)) if head.get("bytes") else b""
                fake.requests.append((head, body))
                time.sleep(fake.delay_s)
                reply = fake.reply(head, body) if callable(fake.reply) else fake.reply
                if reply is None:
                    return
                raw = reply if isinstance(reply, bytes) else json.dumps(reply).encode() + b"\n"
                self.wfile.write(raw)

        self.server = socketserver.ThreadingUnixStreamServer(str(path), Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def fake_stt(tmp_path: Path) -> Iterator[FakeStt]:
    fake = FakeStt(tmp_path / "stt.sock")
    yield fake
    fake.close()


# --- corrections ----------------------------------------------------------------------


def test_parse_fixes() -> None:
    rules, problems = parse_fixes(
        "# a comment\n"
        "\n"
        r"  \bfoo\b => bar  "
        "\n"
        "no arrow here\n"
        " => empty pattern\n"
        "([unclosed => x\n"
        r"(a)(b) => \3"
        "\n"
        r"(\w+)-(\w+) => \2-\1"
        "\n" + "x" * 600 + " => y\n"
    )
    assert [r.pattern.pattern for r in rules] == [r"\bfoo\b", r"(\w+)-(\w+)"]
    assert rules[0].replacement == "bar"
    assert [p.split(":")[0] for p in problems] == ["line 4", "line 5", "line 6", "line 7", "line 9"]
    assert apply_fixes(rules, "FOO food foo") == ("bar food bar", 2)
    assert apply_fixes(rules, "ab-cd") == ("cd-ab", 1)
    assert apply_fixes([], "x") == ("x", 0)


def test_too_many_rules() -> None:
    rules, problems = parse_fixes("".join(f"w{i} => v\n" for i in range(205)))
    assert len(rules) == 200 and problems == ["line 201: more than 200 rules"]


def test_the_example_fixes_what_the_measurement_heard() -> None:
    rules, problems = parse_fixes(EXAMPLE.read_text(encoding="utf-8"))
    assert problems == [] and len(rules) == 2
    long, n = apply_fixes(rules, PARAKEET_LONG)
    assert "újraindítania a llama-servert vagy" in long and n == 1
    assert apply_fixes(rules, PARAKEET_SHORT)[0] == (
        "Nézd meg mennyi most a Balaton vízállása Siófoknál, és írd meg röviden!"
    )
    assert "Siófoknál" in apply_fixes(rules, TURBO_SHORT)[0]
    for heard, meant in (
        ("láma szerver", "llama-server"),
        ("llama szervert", "llama-servert"),
        ("Lámma-szerverrel", "llama-serverrel"),
        ("Siafokig", "Siófokig"),
    ):
        assert apply_fixes(rules, heard)[0] == meant, heard
    # what is right already stays as it is
    for right in ("Siófoknál", "a siófoki strand", "siafoki", "lámpa", "Lámba"):
        assert apply_fixes(rules, right) == (right, 0), right
    assert apply_fixes(rules, "a llama-server fut")[0] == "a llama-server fut"


def test_fixes_file_is_read_again_when_it_changes(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    path = tmp_path / "fixes.conf"
    fixes = Fixes(path)
    assert fixes.rules() == []  # missing: no rules, no error
    path.write_text("a => b\n", encoding="utf-8")
    assert [r.replacement for r in fixes.rules()] == ["b"]
    path.write_text("a => c\n([ => broken\n", encoding="utf-8")
    os.utime(path, ns=(time.time_ns(), time.time_ns() + 1_000_000))
    with caplog.at_level(logging.WARNING, logger="delve.stt"):
        assert [r.replacement for r in fixes.rules()] == ["c"]
        assert [r.replacement for r in fixes.rules()] == ["c"]  # read once
    assert sum("line 2" in m for m in caplog.messages) == 1
    path.unlink()
    assert fixes.rules() == []
    assert Fixes(None).rules() == []


# --- the recognizer's socket ----------------------------------------------------------


async def test_client_round_trip(fake_stt: FakeStt) -> None:
    t = await SttClient(fake_stt.path).transcribe(AUDIO, max_s=60)
    assert (t.text, t.seconds, t.ms) == ("szia", 1.5, 42)
    head, body = fake_stt.requests[0]
    assert head == {"op": "transcribe", "bytes": len(AUDIO), "max_s": 60}
    assert body == AUDIO
    fake_stt.reply = {"ok": True, "data": {"model": "m.bin", "threads": 8}}
    assert (await SttClient(fake_stt.path).health())["threads"] == 8
    assert fake_stt.requests[1] == ({"op": "health"}, b"")


async def test_client_errors(fake_stt: FakeStt, tmp_path: Path) -> None:
    client = SttClient(fake_stt.path)
    with pytest.raises(SttUnavailable):
        await SttClient(tmp_path / "missing.sock").transcribe(AUDIO, max_s=60)
    fake_stt.reply = {"ok": False, "error": "bad_audio", "message": "could not be decoded"}
    with pytest.raises(SttFailed) as failed:
        await client.transcribe(AUDIO, max_s=60)
    assert (failed.value.code, failed.value.message) == ("bad_audio", "could not be decoded")
    for reply in (
        None,  # closed without an answer (a crash)
        b"not json\n",
        b"[1]\n",
        {"ok": True},
        {"ok": True, "data": {"text": 5, "seconds": 1, "ms": 1}},
        {"ok": True, "data": {"text": "x", "seconds": 1, "ms": True}},
    ):
        fake_stt.reply = reply
        with pytest.raises(SttUnavailable):
            await client.transcribe(AUDIO, max_s=60)
    fake_stt.reply = {"ok": True, "data": {"text": "late", "seconds": 1, "ms": 1}}
    fake_stt.delay_s = 0.5
    with pytest.raises(SttUnavailable):
        await SttClient(fake_stt.path, timeout_s=0.1).transcribe(AUDIO, max_s=60)


async def test_service_applies_fixes_and_logs_no_text(
    fake_stt: FakeStt, caplog: pytest.LogCaptureFixture
) -> None:
    fake_stt.reply = {"ok": True, "data": {"text": PARAKEET_LONG, "seconds": 13.9, "ms": 512}}
    speech = SpeechService(SttClient(fake_stt.path), Fixes(EXAMPLE), max_s=45)
    with caplog.at_level(logging.INFO, logger="delve.stt"):
        t = await speech.transcribe(AUDIO)
    assert "llama-servert" in t.text and (t.seconds, t.ms) == (13.9, 512)
    assert fake_stt.requests[0][0]["max_s"] == 45
    line = next(m for m in caplog.messages if m.startswith("stt seconds="))
    assert "seconds=13.9 ms=512" in line and "fixed=1" in line
    assert all("vitorlát" not in m and "llama" not in m for m in caplog.messages)


# --- POST /api/v1/stt -------------------------------------------------------------------


@pytest.fixture
def stt_api(
    env: pytest.MonkeyPatch,
    migrated_url: str,
    fake: FakeHermes,
    llama: FakeLlama,
    db: async_sessionmaker[AsyncSession],
    fake_stt: FakeStt,
) -> Iterator[TestClient]:
    env.setenv("DELVE_DATABASE_URL", migrated_url)
    env.setenv("DELVE_STT_SOCKET", str(fake_stt.path))
    env.setenv("DELVE_STT_FIXES", str(EXAMPLE))
    app = create_app(
        Settings(),  # type: ignore[call-arg]
        hermes_transport=StreamingASGITransport(fake.app),
        llama_transport=StreamingASGITransport(llama.app),
        timing=FAST,
    )
    with TestClient(app) as c:
        yield c


@pytest.mark.pg
def test_rest_stt(stt_api: TestClient, token: str, fake_stt: FakeStt) -> None:
    auth = {"Authorization": f"Bearer {token}", "Content-Type": "audio/wav"}
    fake_stt.reply = {"ok": True, "data": {"text": PARAKEET_SHORT, "seconds": 6.2, "ms": 310}}
    r = stt_api.post("/api/v1/stt", content=AUDIO, headers=auth)
    assert r.status_code == 200, r.text
    assert r.json() == {
        "text": "Nézd meg mennyi most a Balaton vízállása Siófoknál, és írd meg röviden!",
        "seconds": 6.2,
        "ms": 310,
    }
    head = {"op": "transcribe", "bytes": len(AUDIO), "max_s": 60.0}
    assert fake_stt.requests[-1] == (head, AUDIO)
    assert stt_api.post("/api/v1/stt", content=AUDIO).status_code == 401
    assert stt_api.get("/api/v1/meta").json()["api_revision"] == 30


@pytest.mark.pg
def test_rest_stt_errors(stt_api: TestClient, token: str, fake_stt: FakeStt) -> None:
    auth = {"Authorization": f"Bearer {token}"}

    def post(body: bytes = AUDIO) -> tuple[int, str]:
        r = stt_api.post("/api/v1/stt", content=body, headers=auth)
        return r.status_code, r.json()["detail"]["code"]

    seen = len(fake_stt.requests)
    assert post(b"") == (422, "empty")
    assert post(b"\0" * (MAX_AUDIO_BYTES + 1)) == (413, "too_large")
    assert len(fake_stt.requests) == seen  # neither reached the recognizer
    for error, expected in (
        ("bad_audio", (422, "bad_audio")),
        ("too_long", (422, "too_long")),
        ("too_large", (413, "too_large")),
        ("failed", (502, "stt_failed")),
        ("bad_request", (502, "stt_failed")),
    ):
        fake_stt.reply = {"ok": False, "error": error, "message": "m"}
        assert post() == expected, error
    fake_stt.reply = None
    assert post() == (503, "stt_unavailable")
    fake_stt.close()
    assert post() == (503, "stt_unavailable")


# --- the CLI ---------------------------------------------------------------------------


def test_cli_stt(
    env: pytest.MonkeyPatch, fake_stt: FakeStt, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    env.setenv("DELVE_STT_SOCKET", str(fake_stt.path))
    env.setenv("DELVE_STT_FIXES", str(EXAMPLE))
    sample = tmp_path / "q.wav"
    sample.write_bytes(AUDIO)
    fake_stt.reply = {"ok": True, "data": {"text": PARAKEET_SHORT, "seconds": 6.2, "ms": 310}}
    assert cli.main(["stt", str(sample)]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["text"].endswith("Siófoknál, és írd meg röviden!") and out["heard"] == PARAKEET_SHORT
    assert fake_stt.requests[-1][1] == AUDIO
    fake_stt.reply = {"ok": True, "data": {"text": "szia", "seconds": 1, "ms": 1}}
    assert cli.main(["stt", str(sample)]) == 0
    assert "heard" not in json.loads(capsys.readouterr().out)
    fake_stt.reply = {"ok": True, "data": {"model": "m.bin"}}
    assert cli.main(["stt", "--health"]) == 0
    assert json.loads(capsys.readouterr().out) == {"model": "m.bin"}
    fake_stt.reply = {"ok": False, "error": "bad_audio", "message": "no"}
    assert cli.main(["stt", str(sample)]) == 1
    assert "bad_audio" in capsys.readouterr().err
    assert cli.main(["stt", str(tmp_path / "missing.wav")]) == 2
    (tmp_path / "empty.wav").write_bytes(b"")
    assert cli.main(["stt", str(tmp_path / "empty.wav")]) == 2
    env.setenv("DELVE_STT_SOCKET", str(tmp_path / "gone.sock"))
    assert cli.main(["stt", str(sample)]) == 2
    assert "not reachable" in capsys.readouterr().err
