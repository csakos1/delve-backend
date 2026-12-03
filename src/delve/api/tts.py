"""REST for speech (V3c, API 31).

`POST /tts/prepare` takes an answer as written (Markdown) and answers `tts_plan`: the
segments as the voice reads them (numbers, units, abbreviations written out; a code block or
a table as one sentence), and whether it was cut. `POST /tts` speaks one segment and answers
the WAV (24 kHz mono PCM16). The app asks for the segments one after the other and plays
them in order, the next one fetched while one plays; when the voice is busy or away
(`tts_busy`, `tts_unavailable`) it speaks with the phone's own voice. Nothing is stored.
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, StrictStr

from delve.api.rest import Device
from delve.speech_text import MAX_SEGMENT, plan_out
from delve.tts import MAX_ANSWER_CHARS, TtsBusy, TtsFailed, TtsUnavailable, VoiceService

router = APIRouter(prefix="/api/v1")


class TextIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    text: StrictStr


def _error(status: int, code: str, message: str) -> HTTPException:
    return HTTPException(status, {"code": code, "message": message})


def _voice(request: Request) -> VoiceService:
    voice: VoiceService = request.app.state.tts
    return voice


@router.post("/tts/prepare")
async def prepare(body: TextIn, request: Request, _device: Device) -> dict[str, Any]:
    if not body.text.strip():
        raise _error(422, "empty", "no text")
    if len(body.text) > MAX_ANSWER_CHARS:
        raise _error(413, "too_long", f"the text may be {MAX_ANSWER_CHARS} characters")
    return plan_out(_voice(request).prepare(body.text))


@router.post("/tts")
async def speak(body: TextIn, request: Request, _device: Device) -> Response:
    text = " ".join(body.text.split())
    if not text:
        raise _error(422, "empty", "no text")
    if len(text) > MAX_SEGMENT:
        raise _error(413, "too_long", f"one segment of /tts/prepare, {MAX_SEGMENT} characters")
    try:
        speech = await _voice(request).speak(text)
    except TtsBusy as exc:
        raise _error(503, "tts_busy", "the voice cannot speak now") from exc
    except TtsUnavailable as exc:
        raise _error(503, "tts_unavailable", "the voice is not running on the computer") from exc
    except TtsFailed as exc:
        if exc.code == "too_long":
            raise _error(413, "too_long", exc.message or exc.code) from exc
        raise _error(502, "tts_failed", exc.message or exc.code) from exc
    return Response(
        content=speech.wav,
        media_type="audio/wav",
        headers={"Cache-Control": "no-store", "X-Delve-Seconds": f"{speech.seconds:.2f}"},
    )
