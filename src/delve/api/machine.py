"""REST for the machine's state (C1, API 26): the picture, the journal's errors, the tail
of one unit's journal."""

from __future__ import annotations

from typing import Annotated, Any, Literal

from fastapi import APIRouter, HTTPException, Query, Request

from delve.api.rest import Device
from delve.machine import MachineError, MachineService

router = APIRouter(prefix="/api/v1")

Unit = Annotated[str, Query(pattern=r"^[A-Za-z0-9_][A-Za-z0-9_.@-]{0,118}\.[a-z]{4,9}$")]


def _svc(request: Request) -> MachineService:
    svc: MachineService = request.app.state.machine
    return svc


@router.get("/machine")
async def machine(request: Request, _device: Device, fresh: bool = False) -> dict[str, Any]:
    """Units, disks and the count of the journal's errors, each with its verdict; `fresh`
    reads all three now instead of answering from the last poll."""
    return await _svc(request).snapshot(fresh=fresh)


@router.get("/machine/errors")
async def machine_errors(request: Request, _device: Device, fresh: bool = False) -> dict[str, Any]:
    """The last 24 hours of the journal at priority err and worse, grouped by source."""
    return await _svc(request).errors(fresh=fresh)


@router.get("/machine/logs")
async def machine_logs(
    request: Request,
    _device: Device,
    scope: Literal["system", "operator", "agent"],
    unit: Unit,
) -> dict[str, Any]:
    """The last 50 journal lines of a watched or a failed unit; 404 for any other."""
    try:
        return await _svc(request).logs(scope, unit)
    except MachineError as exc:
        raise HTTPException(exc.status, {"code": exc.code, "message": exc.message}) from exc
