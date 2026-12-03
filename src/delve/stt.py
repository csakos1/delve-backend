"""Speech to text (V3a): a question the phone recorded in, its text out.

The recognizer is `delve-stt` on this machine (delve-infra `stt/`, D-66): a Parakeet model
on the CPU behind a unix socket systemd holds (`/run/delve-stt.sock`, root:delve 0660),
started by the first request and kept running. Like the helper it takes one JSON line -
`{"op": "transcribe", "bytes": N, "max_s": S}` - then the audio's N bytes, and answers one
JSON line. The audio goes through and is never written; the text is never logged (its
length is).

The model hears some words wrong every time - a name, a command like `llama-server`. The
corrections in `DELVE_STT_FIXES` (`/etc/delve/stt-fixes.conf`, read again whenever it
changes) are applied to the text before the app sees it: one rule per line,
`pattern => replacement`, a Python regular expression matched regardless of case, the
rules in order; `#` starts a comment line. A rule that does not compile is left out and
logged once.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import re
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

log = logging.getLogger("delve.stt")

MAX_AUDIO_BYTES = 4 * 1024 * 1024  # 2 minutes of 16 kHz mono WAV, with room
MAX_ANSWER = 1024 * 1024
MAX_RULES = 200
MAX_RULE_CHARS = 500


class SttUnavailable(Exception):
    """The recognizer's socket is missing, refused, did not answer or closed early."""


class SttFailed(Exception):
    """The recognizer answered with an error: bad_audio, too_long, too_large, bad_request,
    failed."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


@dataclass(frozen=True)
class Transcript:
    text: str
    seconds: float  # the audio's length
    ms: int  # the recognizer's own time: decoding and the model


def stt_out(t: Transcript) -> dict[str, Any]:
    return {"text": t.text, "seconds": t.seconds, "ms": t.ms}


class SttClient:
    def __init__(
        self, path: Path, *, connect_timeout_s: float = 2.0, timeout_s: float = 30.0
    ) -> None:
        self.path = path
        self._connect_timeout_s = connect_timeout_s
        self._timeout_s = timeout_s  # the first request also waits for the model to load

    async def _call(self, head: dict[str, Any], body: bytes = b"") -> dict[str, Any]:
        try:
            async with asyncio.timeout(self._connect_timeout_s):
                reader, writer = await asyncio.open_unix_connection(
                    str(self.path), limit=MAX_ANSWER
                )
        except (OSError, TimeoutError) as exc:
            raise SttUnavailable(f"{self.path}: {type(exc).__name__}") from exc
        try:
            async with asyncio.timeout(self._timeout_s):
                writer.write(json.dumps(head).encode() + b"\n" + body)
                await writer.drain()
                line = await reader.readline()
        except (OSError, TimeoutError, ValueError) as exc:  # ValueError: line over the limit
            raise SttUnavailable(f"{head['op']}: {type(exc).__name__}") from exc
        finally:
            writer.close()
            with contextlib.suppress(OSError):
                await writer.wait_closed()
        try:
            out = json.loads(line)
        except ValueError as exc:
            raise SttUnavailable(f"{head['op']}: no answer") from exc
        if not isinstance(out, dict):
            raise SttUnavailable(f"{head['op']}: unexpected answer")
        if out.get("ok") is not True:
            raise SttFailed(str(out.get("error") or "failed"), str(out.get("message") or ""))
        data = out.get("data")
        if not isinstance(data, dict):
            raise SttUnavailable(f"{head['op']}: answer without data")
        return data

    async def transcribe(self, audio: bytes, *, max_s: float) -> Transcript:
        data = await self._call({"op": "transcribe", "bytes": len(audio), "max_s": max_s}, audio)
        text, seconds, ms = data.get("text"), data.get("seconds"), data.get("ms")
        if (
            not isinstance(text, str)
            or not isinstance(seconds, int | float)
            or not isinstance(ms, int)
            or isinstance(ms, bool)
        ):
            raise SttUnavailable("transcribe: unexpected answer")
        return Transcript(text=text, seconds=float(seconds), ms=ms)

    async def health(self) -> dict[str, Any]:
        return await self._call({"op": "health"})


# --- corrections --------------------------------------------------------------------


@dataclass(frozen=True)
class Rule:
    pattern: re.Pattern[str]
    replacement: str


def parse_fixes(text: str) -> tuple[list[Rule], list[str]]:
    """The rules of a corrections file, and what was wrong with the lines left out."""
    rules: list[Rule] = []
    problems: list[str] = []
    for n, raw in enumerate(text.splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if len(line) > MAX_RULE_CHARS:
            problems.append(f"line {n}: longer than {MAX_RULE_CHARS} characters")
            continue
        pattern, sep, replacement = line.partition("=>")
        if not sep or not pattern.strip():
            problems.append(f"line {n}: expected 'pattern => replacement'")
            continue
        try:
            rx = re.compile(pattern.strip(), re.IGNORECASE)
            rx.sub(replacement.strip(), "")  # a bad group reference fails here, not later
        except re.error as exc:
            problems.append(f"line {n}: {exc}")
            continue
        if len(rules) == MAX_RULES:
            problems.append(f"line {n}: more than {MAX_RULES} rules")
            break
        rules.append(Rule(rx, replacement.strip()))
    return rules, problems


def apply_fixes(rules: list[Rule], text: str) -> tuple[str, int]:
    """The text with every rule applied in order, and how many replacements were made."""
    count = 0
    for rule in rules:
        text, n = rule.pattern.subn(rule.replacement, text)
        count += n
    return text, count


class Fixes:
    """The corrections file, read again when its size or time changes; missing: no rules.
    The voice's pronunciations (delve.tts, `DELVE_TTS_SAY`) are read the same way."""

    def __init__(
        self, path: Path | None, *, label: str = "stt fixes", logger: logging.Logger = log
    ) -> None:
        self.path = path
        self._label = label
        self._log = logger
        self._stamp: tuple[int, int] | None = None
        self._rules: list[Rule] = []

    def rules(self) -> list[Rule]:
        if self.path is None:
            return []
        try:
            st = self.path.stat()
            stamp = (st.st_mtime_ns, st.st_size)
            if stamp != self._stamp:
                rules, problems = parse_fixes(self.path.read_text(encoding="utf-8"))
                self._stamp, self._rules = stamp, rules
                for p in problems:
                    self._log.warning("%s %s: %s (left out)", self._label, self.path, p)
                self._log.info("%s: %d rules from %s", self._label, len(rules), self.path)
        except FileNotFoundError:
            if self._stamp != (0, 0):
                self._stamp, self._rules = (0, 0), []
        except (OSError, UnicodeDecodeError) as exc:
            self._log.warning(
                "%s %s: %s (keeping %d rules)", self._label, self.path, exc, len(self._rules)
            )
        return self._rules


class SpeechService:
    def __init__(self, client: SttClient, fixes: Fixes, *, max_s: float) -> None:
        self.client = client
        self.fixes = fixes
        self.max_s = max_s

    async def transcribe(self, audio: bytes) -> Transcript:
        started = time.monotonic()
        t = await self.client.transcribe(audio, max_s=self.max_s)
        text, fixed = apply_fixes(self.fixes.rules(), t.text)
        log.info(
            "stt seconds=%.1f ms=%d total_ms=%d chars=%d fixed=%d",
            t.seconds,
            t.ms,
            round((time.monotonic() - started) * 1000),
            len(text),
            fixed,
        )
        return Transcript(text=text, seconds=t.seconds, ms=t.ms)
