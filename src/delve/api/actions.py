"""REST for the quick actions (C4, API 32; the power-off W2, API 34): `GET /actions`,
`GET /actions/{name}` (with the cache cleanup's dry run), `POST /actions/{name}` (`force`
ends an active run)."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, ConfigDict, StrictBool

from delve.actions import ActionError, ActionService
from delve.api.rest import Device

router = APIRouter(prefix="/api/v1")


class ActionBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    force: StrictBool = False


def _svc(request: Request) -> ActionService:
    svc: ActionService = request.app.state.actions
    return svc


def _error(exc: ActionError) -> HTTPException:
    return HTTPException(exc.status, {"code": exc.code, "message": exc.message})


@router.get("/actions")
async def list_actions(request: Request, _device: Device) -> dict[str, Any]:
    return await _svc(request).list()


@router.get("/actions/{name}")
async def get_action(request: Request, _device: Device, name: str) -> dict[str, Any]:
    try:
        return await _svc(request).get(name)
    except ActionError as exc:
        raise _error(exc) from exc


@router.post("/actions/{name}")
async def run_action(
    request: Request, device: Device, name: str, body: ActionBody | None = None
) -> dict[str, Any]:
    try:
        return await _svc(request).run(name, by=device.name, force=bool(body and body.force))
    except ActionError as exc:
        raise _error(exc) from exc
