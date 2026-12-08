"""REST for waking the machine (W1, API 33): `GET /api/v1/wake` -> the device that wakes
this machine (delve-infra D-69), for the app to keep.

The backend wakes nothing - when the machine is off, so is the backend. It hands the app
the waking device's tailnet address and token while the machine is up; the app asks that
device itself when the machine no longer answers. 404 `not_configured` without
`DELVE_WAKE_URL` / `DELVE_WAKE_TOKEN` (the app then forgets what it kept)."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Request, Response

from delve.api.rest import Device
from delve.config import Settings

router = APIRouter(prefix="/api/v1")


def wake_out(url: str, token: str) -> dict[str, Any]:
    return {"url": url, "token": token}


@router.get("/wake")
async def get_wake(request: Request, response: Response, _device: Device) -> dict[str, Any]:
    settings: Settings = request.app.state.settings
    if settings.wake_url is None or settings.wake_token is None:
        raise HTTPException(
            404,
            {"code": "not_configured", "message": "no waking device is set up (DELVE_WAKE_URL)"},
        )
    response.headers["Cache-Control"] = "no-store"
    return wake_out(settings.wake_url, settings.wake_token.get_secret_value())
