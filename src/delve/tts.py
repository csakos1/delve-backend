"""Speech (V3c): an answer read aloud by the voice on this machine.

The voice is `delve-tts` (delve-infra `tts/`, D-67): OmniVoice behind a unix socket systemd
holds (`/run/delve-tts.sock`, root:delve 0660). Like the recognizer it takes one JSON line
and answers one: `{"op": "speak", "text": ...}` gets a line with the WAV's length and then
the WAV (24 kHz mono PCM16); `load` loads the model now, `unload` makes it exit, `health`
says how it is. It loads the model with the first request (3-9 s) and exits after 15 idle
minutes, so:

- a spoken question warms it up (`POST /stt?speak=1`): it loads while the run works;
- before llama-server starts (Start, a model switch) the backend asks it to unload, so
  the model's memory is free for the preset; while llama-server is starting or switching
  it is not asked to speak (`tts_busy`), and the app speaks with the phone's voice.

The text is prepared here (delve.speech_text): `POST /tts/prepare` turns an answer into
segments, `POST /tts` speaks one. The text is never logged, only its length.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from delve.speech_text import Plan, prepare
from delve.stt import Fixes

log = logging.getLogger("delve.tts")

MAX_LINE = 64 * 1024
MAX_WAV = 8 * 1024 * 1024  # 400 characters are under 40 s: about 2 MB
MAX_ANSWER_CHARS = 64 * 1024


class TtsUnavailable(Exception):
    """The voice's socket is missing, refused, did not answer or closed early."""


class TtsBusy(Exception):
    """The voice cannot speak now: no room for the model on the card, or llama-server is
    starting."""


class TtsFailed(Exception):
    """The voice answered with an error: failed, bad_request, too_long."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


@dataclass(frozen=True)
class Speech:
    wav: bytes
    seconds: float  # the audio's length
    ms: int  # the voice's own time


class TtsClient:
    def __init__(self, path: Path, *, connect_timeout_s: float = 2.0) -> None:
        self.path = path
        self._connect_timeout_s = connect_timeout_s

    async def _call(
        self, head: dict[str, Any], *, timeout_s: float
    ) -> tuple[dict[str, Any], bytes]:
        try:
            async with asyncio.timeout(self._connect_timeout_s):
                reader, writer = await asyncio.open_unix_connection(str(self.path), limit=MAX_LINE)
        except (OSError, TimeoutError) as exc:
            raise TtsUnavailable(f"{self.path}: {type(exc).__name__}") from exc
        body = b""
        try:
            async with asyncio.timeout(timeout_s):
                writer.write(json.dumps(head, ensure_ascii=False).encode() + b"\n")
                await writer.drain()
                line = await reader.readline()
                try:
                    out = json.loads(line)
                except ValueError as exc:
                    raise TtsUnavailable(f"{head['op']}: no answer") from exc
                if not isinstance(out, dict):
                    raise TtsUnavailable(f"{head['op']}: unexpected answer")
                data = out.get("data")
                size = data.get("bytes") if isinstance(data, dict) else None
                if out.get("ok") is True and isinstance(size, int) and not isinstance(size, bool):
                    if not 0 < size <= MAX_WAV:
                        raise TtsUnavailable(f"{head['op']}: {size} bytes announced")
                    body = await reader.readexactly(size)
        except (OSError, TimeoutError, ValueError, asyncio.IncompleteReadError) as exc:
            raise TtsUnavailable(f"{head['op']}: {type(exc).__name__}") from exc
        finally:
            writer.close()
            with contextlib.suppress(OSError):
                await writer.wait_closed()
        if out.get("ok") is not True:
            code = str(out.get("error") or "failed")
            message = str(out.get("message") or "")
            if code == "busy":
                raise TtsBusy(message or "busy")
            raise TtsFailed(code, message)
        if not isinstance(data, dict):
            raise TtsUnavailable(f"{head['op']}: answer without data")
        return data, body

    async def speak(self, text: str, *, timeout_s: float = 60.0) -> Speech:
        """`timeout_s` covers loading the model when it is the first request (up to ~20 s)."""
        data, wav = await self._call({"op": "speak", "text": text}, timeout_s=timeout_s)
        seconds, ms = data.get("seconds"), data.get("ms")
        if (
            not wav
            or not isinstance(seconds, int | float)
            or not isinstance(ms, int)
            or isinstance(ms, bool)
        ):
            raise TtsUnavailable("speak: unexpected answer")
        return Speech(wav=wav, seconds=float(seconds), ms=ms)

    async def load(self, *, timeout_s: float = 60.0) -> dict[str, Any]:
        return (await self._call({"op": "load"}, timeout_s=timeout_s))[0]

    async def unload(self, *, timeout_s: float = 30.0) -> dict[str, Any]:
        return (await self._call({"op": "unload"}, timeout_s=timeout_s))[0]

    async def health(self, *, timeout_s: float = 10.0) -> dict[str, Any]:
        return (await self._call({"op": "health"}, timeout_s=timeout_s))[0]


class VoiceService:
    """The backend's side of speech: preparing answers, speaking segments, warming up and
    unloading around llama-server."""

    def __init__(self, client: TtsClient, say: Fixes, *, read_max: int) -> None:
        self.client = client
        self.say = say
        self.read_max = read_max
        # set by the app: True while llama-server is being started or switched
        self.llama_busy: Callable[[], bool] = lambda: False
        self._warming: asyncio.Task[None] | None = None

    def available(self) -> bool:
        """The socket is there (delve-tts.socket is installed and enabled)."""
        try:
            return self.client.path.is_socket()
        except OSError:
            return False

    def prepare(self, markdown: str) -> Plan:
        return prepare(markdown, say=self.say.rules(), read_max=self.read_max)

    async def speak(self, text: str) -> Speech:
        if self.llama_busy():
            raise TtsBusy("llama-server is starting")
        started = time.monotonic()
        speech = await self.client.speak(text)
        log.info(
            "tts chars=%d seconds=%.1f ms=%d total_ms=%d",
            len(text),
            speech.seconds,
            speech.ms,
            round((time.monotonic() - started) * 1000),
        )
        return speech

    def warm(self) -> None:
        """Load the model in the background (a spoken question: the answer will be read)."""
        if self._warming is not None and not self._warming.done():
            return
        if self.llama_busy() or not self.available():
            return
        self._warming = asyncio.get_running_loop().create_task(self._warm(), name="tts-warm")

    async def _warm(self) -> None:
        started = time.monotonic()
        try:
            data = await self.client.load()
        except TtsBusy as exc:
            log.info("tts warm-up: busy (%s)", exc)
        except (TtsUnavailable, TtsFailed) as exc:
            log.warning("tts warm-up failed: %s", exc)
        else:
            log.info(
                "tts warm-up: loaded=%s in %d ms",
                data.get("loaded"),
                round((time.monotonic() - started) * 1000),
            )

    async def before_llama_start(self) -> None:
        """llama-server is about to load a model: the voice gives the card back. Never
        fails - a voice that is away or slow does not hold llama-server."""
        if not self.available():
            return
        if self._warming is not None and not self._warming.done():
            self._warming.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._warming
        try:
            data = await self.client.unload(timeout_s=20.0)
        except (TtsUnavailable, TtsBusy, TtsFailed) as exc:
            log.warning("tts unload before llama-server: %s", exc)
        else:
            if data.get("loaded"):
                log.info("tts unloaded before llama-server starts")

    async def close(self) -> None:
        if self._warming is not None and not self._warming.done():
            self._warming.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._warming
