"""REST for the timeline (C2, API 27): the list, and one row with all of its detail."""

from __future__ import annotations

from typing import Annotated, Any, Literal

from fastapi import APIRouter, HTTPException, Query, Request

from delve.api.rest import Device
from delve.timeline import PAGE_DEFAULT, PAGE_MAX, TimelineError, TimelineService

router = APIRouter(prefix="/api/v1")

EventId = Annotated[int, Query(ge=1, le=2**62)]


def _svc(request: Request) -> TimelineService:
    svc: TimelineService = request.app.state.timeline
    return svc


def _http(exc: TimelineError) -> HTTPException:
    return HTTPException(exc.status, {"code": exc.code, "message": exc.message})


@router.get("/timeline")
async def timeline(
    request: Request,
    _device: Device,
    limit: Annotated[int, Query(ge=1, le=PAGE_MAX)] = PAGE_DEFAULT,
    before: EventId | None = None,
    category: Literal["system", "llama", "runs", "packages", "incidents", "alerts"] | None = None,
) -> dict[str, Any]:
    """What happened, newest first; `before` is the id of the last row already shown,
    `category` keeps one kind of rows. A package transaction comes without its package
    names here."""
    try:
        return await _svc(request).list(limit=limit, before=before, category=category)
    except TimelineError as exc:
        raise _http(exc) from exc


@router.get("/timeline/{event_id}")
async def timeline_event(request: Request, _device: Device, event_id: int) -> dict[str, Any]:
    """One row with everything in `detail` (a transaction's packages)."""
    if not 1 <= event_id <= 2**62:
        raise HTTPException(404, {"code": "event_not_found", "message": "no such event"})
    try:
        return await _svc(request).get(event_id)
    except TimelineError as exc:
        raise _http(exc) from exc
