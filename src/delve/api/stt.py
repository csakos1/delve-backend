"""REST for speech to text (V3a, API 30).

`POST /stt` takes the recorded audio as the raw body (WAV from the app; anything the
recognizer decodes: FLAC, MP3, Ogg Vorbis too) and answers `stt_result`: the text with the
corrections applied, the audio's length and the recognizer's time. Nothing is stored.
With `speak=1` (API 31: the app will read the answer aloud) the voice starts loading in the
background, so that it is ready when the run ends.
"""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, HTTPException, Query, Request

from delve.api.rest import Device
from delve.stt import MAX_AUDIO_BYTES, SpeechService, SttFailed, SttUnavailable, stt_out

router = APIRouter(prefix="/api/v1")

# the recognizer's error codes as the app sees them
_FAILED = {
    "bad_audio": (422, "bad_audio"),
    "too_long": (422, "too_long"),
    "too_large": (413, "too_large"),
}


def _error(status: int, code: str, message: str) -> HTTPException:
    return HTTPException(status, {"code": code, "message": message})


async def _audio(request: Request) -> bytes:
    """The body, refused as soon as it passes MAX_AUDIO_BYTES."""
    too_large = _error(413, "too_large", f"the audio may be {MAX_AUDIO_BYTES} bytes")
    declared = request.headers.get("content-length")
    if declared is not None and declared.isdigit() and int(declared) > MAX_AUDIO_BYTES:
        raise too_large
    chunks, size = [], 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > MAX_AUDIO_BYTES:
            raise too_large
        chunks.append(chunk)
    return b"".join(chunks)


@router.post("/stt")
async def transcribe(
    request: Request, _device: Device, speak: Annotated[bool, Query()] = False
) -> dict[str, Any]:
    audio = await _audio(request)
    if not audio:
        raise _error(422, "empty", "no audio")
    speech: SpeechService = request.app.state.stt
    try:
        out = stt_out(await speech.transcribe(audio))
    except SttUnavailable as exc:
        raise _error(
            503, "stt_unavailable", "speech recognition is not running on the computer"
        ) from exc
    except SttFailed as exc:
        status, code = _FAILED.get(exc.code, (502, "stt_failed"))
        raise _error(status, code, exc.message or exc.code) from exc
    if speak and out["text"]:
        request.app.state.tts.warm()
    return out
