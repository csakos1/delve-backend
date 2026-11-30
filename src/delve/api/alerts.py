"""REST for alerts (C3, API 28): the firing ones, one of them, acknowledging one."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Request

from delve.alerts import AlertError, AlertService
from delve.api.rest import Device

router = APIRouter(prefix="/api/v1")


def _svc(request: Request) -> AlertService:
    svc: AlertService = request.app.state.alerts
    return svc


def _http(exc: AlertError) -> HTTPException:
    return HTTPException(exc.status, {"code": exc.code, "message": exc.message})


def _check(alert_id: int) -> None:
    if not 1 <= alert_id <= 2**62:
        raise HTTPException(404, {"code": "alert_not_found", "message": "no such alert"})


@router.get("/alerts")
async def alerts(request: Request, _device: Device) -> dict[str, Any]:
    """The alerts firing now, alerts before warnings, the newest first; acknowledged ones
    included (`acked_at`). What is over is on the timeline (`category=alerts`)."""
    return await _svc(request).list()


@router.get("/alerts/{alert_id}")
async def alert(request: Request, _device: Device, alert_id: int) -> dict[str, Any]:
    """One alert, firing or resolved."""
    _check(alert_id)
    try:
        return await _svc(request).get(alert_id)
    except AlertError as exc:
        raise _http(exc) from exc


@router.post("/alerts/{alert_id}/ack")
async def ack(request: Request, device: Device, alert_id: int) -> dict[str, Any]:
    """Acknowledge a firing alert: it leaves the Dashboard and every device's
    notifications, and is said again only when it gets worse. A resolved or already
    acknowledged one comes back as it is."""
    _check(alert_id)
    try:
        return await _svc(request).ack(alert_id, by=device.name)
    except AlertError as exc:
        raise _http(exc) from exc
