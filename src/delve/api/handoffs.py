"""Handoffs (AT1, `delve.handoffs`): ask for one, follow it, read it, cancel it.

`POST /conversations/{id}/handoff` answers at once (202, `queued`); the handoff is written
between runs, one model call a step, and `handoffs.updated` tells the steps.
"""

from __future__ import annotations

import uuid
from typing import Annotated, Any, Literal

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict, Field

from delve.api.rest import Device
from delve.handoffs import HandoffError, HandoffService
from delve.handoffs import text as tx

router = APIRouter(prefix="/api/v1")

Depth = Literal["brief", "detailed", "thorough"]
Mode = Literal["new", "consolidated"]


def _service(request: Request) -> HandoffService:
    service: HandoffService = request.app.state.handoffs
    return service


def _refused(exc: HandoffError) -> HTTPException:
    return HTTPException(exc.status, {"code": exc.code, "message": exc.message})


class HandoffNew(BaseModel):
    model_config = ConfigDict(extra="forbid")

    depth: Depth = "detailed"
    mode: Mode | None = None
    language: Annotated[str, Field(min_length=1, max_length=40)] = "Hungarian"
    memory: bool = True


@router.post("/conversations/{conversation_id}/handoff", status_code=202)
async def request_handoff(
    request: Request, device: Device, conversation_id: str, body: HandoffNew | None = None
) -> Any:
    """A handoff of the chat as it is now: `handoff` (queued). Without `mode` it is
    `consolidated` when the chat has a previous handoff (written from it, or the one it
    started from), else `new`. 409 `handoff_running` while one of the chat is being
    written, `empty_chat` without messages, `no_previous` for a consolidated one with
    nothing to replace."""
    body = body or HandoffNew()
    try:
        return await _service(request).request(
            conversation_id, depth=body.depth, mode=body.mode, language=body.language,
            memory=body.memory, by=device.name,
        )  # fmt: skip
    except HandoffError as exc:
        raise _refused(exc) from exc


@router.get("/conversations/{conversation_id}/handoff/plan")
async def handoff_plan(
    request: Request, _device: Device, conversation_id: str, depth: Depth = "detailed"
) -> Any:
    """`handoff_plan`: what a handoff of the chat would be now - its mode, what it would
    replace, the chat's size, and per preset whether it is a recommended writer, in how
    many parts it would read the chat and about how long it would take. 404 `not_found`,
    409 `empty_chat`."""
    try:
        return await _service(request).plan(conversation_id, depth=depth)
    except HandoffError as exc:
        raise _refused(exc) from exc


@router.get("/handoff/template")
async def handoff_template(
    _device: Device,
    depth: Depth = "detailed",
    mode: Mode = "new",
    language: Annotated[str, Query(min_length=1, max_length=40)] = "Hungarian",
    project: bool = False,
    decision_from: Annotated[int | None, Query(ge=1)] = None,
    open_from: Annotated[int | None, Query(ge=1)] = None,
) -> Any:
    """`handoff_template`: the prompts for a client that writes a handoff itself (a
    General chat's, on the phone)."""
    return tx.template(
        depth, language, mode=mode, with_project=project, decision_from=decision_from,
        open_from=open_from,
    )  # fmt: skip


@router.get("/handoffs")
async def list_handoffs(
    request: Request,
    _device: Device,
    conversation_id: str | None = None,
    project_id: uuid.UUID | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> Any:
    """The newest first; a chat's or a project's."""
    return await _service(request).handoffs(
        conversation_id=conversation_id, project_id=project_id, limit=limit
    )


@router.get("/handoffs/{handoff_id}")
async def get_handoff(request: Request, _device: Device, handoff_id: uuid.UUID) -> Any:
    """`handoff_detail`: the handoff, its text (when done), the machine facts, what the
    check found and the steps' times."""
    try:
        return await _service(request).get(handoff_id)
    except HandoffError as exc:
        raise _refused(exc) from exc


@router.post("/handoffs/{handoff_id}/cancel")
async def cancel_handoff(request: Request, device: Device, handoff_id: uuid.UUID) -> Any:
    """Stops a queued or running handoff after the model call in flight (409 `not_open`)."""
    try:
        return await _service(request).cancel(handoff_id, by=device.name)
    except HandoffError as exc:
        raise _refused(exc) from exc
