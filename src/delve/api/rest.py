"""REST API, part of plan 6.8: conversations and their messages.

Every route needs `Authorization: Bearer <device token>`.
"""

from __future__ import annotations

import base64
import binascii
import json
import uuid
from datetime import datetime
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict
from sqlalchemy import and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve.api.history import messages_with_steps
from delve.auth import ROLE_APP, DeviceIdentity, authenticate
from delve.db.models import TERMINAL_RUN_STATUSES, Card, Conversation, Message, Run
from delve.projects.core import ProjectError
from delve.runs.approvals import DEFAULT_LIST_STATUSES, ApprovalError, ApprovalService
from delve.runs.manager import KEEP, Keep, NotFound, RunManager
from delve.serialize import card_out, conversation_out, run_out


def _sessionmaker(request: Request) -> async_sessionmaker[AsyncSession]:
    sm: async_sessionmaker[AsyncSession] = request.app.state.sessionmaker
    return sm


def _manager(request: Request) -> RunManager:
    mgr: RunManager = request.app.state.run_manager
    return mgr


async def bearer_identity(request: Request) -> DeviceIdentity | None:
    """The device of the request's bearer token, whatever its role."""
    header = request.headers.get("authorization", "")
    scheme, _, token = header.partition(" ")
    if scheme.lower() != "bearer" or not token:
        return None
    async with _sessionmaker(request)() as s:
        return await authenticate(s, token.strip())


async def require_device(request: Request) -> DeviceIdentity:
    device = await bearer_identity(request)
    if device is None or device.role != ROLE_APP:
        raise HTTPException(
            status_code=401,
            detail={"code": "unauthorized", "message": "missing or invalid device token"},
            headers={"WWW-Authenticate": "Bearer"},
        )
    return device


Device = Annotated[DeviceIdentity, Depends(require_device)]
router = APIRouter(prefix="/api/v1")


def _encode_cursor(updated_at: datetime, conv_id: str) -> str:
    raw = json.dumps([updated_at.isoformat(), conv_id]).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _decode_cursor(cursor: str) -> tuple[datetime, str]:
    try:
        pad = "=" * (-len(cursor) % 4)
        ts, conv_id = json.loads(base64.urlsafe_b64decode(cursor + pad))
        return datetime.fromisoformat(ts), str(conv_id)
    except (ValueError, TypeError, binascii.Error) as exc:
        raise HTTPException(400, {"code": "invalid_cursor", "message": "bad cursor"}) from exc


@router.get("/conversations")
async def list_conversations(
    request: Request,
    _device: Device,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    cursor: str | None = None,
    archived: bool = False,
    project_id: uuid.UUID | None = None,
) -> dict[str, Any]:
    """`project_id` (PR1): only that project's chats."""
    q = select(Conversation).where(Conversation.archived == archived)
    if project_id is not None:
        q = q.where(Conversation.project_id == project_id)
    if cursor:
        ts, cid = _decode_cursor(cursor)
        q = q.where(
            or_(
                Conversation.updated_at < ts,
                and_(Conversation.updated_at == ts, Conversation.id < cid),
            )
        )
    q = q.order_by(Conversation.updated_at.desc(), Conversation.id.desc()).limit(limit + 1)
    async with _sessionmaker(request)() as s:
        rows = list((await s.execute(q)).scalars())
    more = len(rows) > limit
    rows = rows[:limit]
    return {
        "data": [conversation_out(c) for c in rows],
        "next_cursor": _encode_cursor(rows[-1].updated_at, rows[-1].id) if more else None,
    }


@router.get("/conversations/{conversation_id}")
async def get_conversation(request: Request, _device: Device, conversation_id: str) -> Any:
    async with _sessionmaker(request)() as s:
        conv = await s.get(Conversation, conversation_id)
    if conv is None:
        raise _not_found("conversation")
    return conversation_out(conv)


@router.get("/conversations/{conversation_id}/usage")
async def conversation_usage(
    request: Request,
    _device: Device,
    conversation_id: str,
    limit: Annotated[int, Query(ge=1, le=500)] = 200,
) -> dict[str, Any]:
    """Totals, context fill and the newest `limit` runs (oldest first) with usage and perf;
    `last_model` is the model of the newest of them that has one (M)."""
    async with _sessionmaker(request)() as s:
        conv = await s.get(Conversation, conversation_id)
        if conv is None:
            raise _not_found("conversation")
        q = (
            select(Run)
            .where(Run.conversation_id == conversation_id)
            .order_by(Run.queued_at.desc(), Run.run_id.desc())
            .limit(limit)
        )
        runs = list((await s.execute(q)).scalars())
    runs.reverse()
    out = conversation_out(conv)
    return {
        "conversation_id": conv.id,
        "totals": out["totals"],
        "context": out["context"],
        "last_model": next((r.model for r in reversed(runs) if r.model), None),
        "runs": [run_out(r) for r in runs],
    }


@router.get("/conversations/{conversation_id}/messages")
async def list_messages(
    request: Request,
    _device: Device,
    conversation_id: str,
    before: Annotated[int | None, Query(ge=1)] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
) -> dict[str, Any]:
    """The newest `limit` messages (before message id `before`), oldest first."""
    async with _sessionmaker(request)() as s:
        if await s.get(Conversation, conversation_id) is None:
            raise _not_found("conversation")
        q = select(Message).where(Message.conversation_id == conversation_id)
        if before is not None:
            q = q.where(Message.id < before)
        rows = list((await s.execute(q.order_by(Message.id.desc()).limit(limit + 1))).scalars())
        more = len(rows) > limit
        rows = rows[:limit]
        rows.reverse()
        data = await messages_with_steps(s, rows)
    return {"data": data, "has_more": more}


class ConversationPatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    thinking: bool | None = None
    archived: bool | None = None
    # PR1: into this project; null: out of any (left out: unchanged)
    project_id: uuid.UUID | None = None
    # PR1: pin the project's block anew on the next run ("Reload project context")
    project_reload: bool | None = None


@router.patch("/conversations/{conversation_id}")
async def patch_conversation(
    request: Request, _device: Device, conversation_id: str, body: ConversationPatch
) -> Any:
    project: uuid.UUID | Keep | None = (
        body.project_id if "project_id" in body.model_fields_set else KEEP
    )
    try:
        return await _manager(request).set_conversation(
            conversation_id,
            thinking=body.thinking,
            archived=body.archived,
            project_id=project,
            project_reload=bool(body.project_reload),
        )
    except NotFound as exc:
        raise _not_found("conversation") from exc
    except ProjectError as exc:
        raise HTTPException(exc.status, {"code": exc.code, "message": exc.message}) from exc


@router.get("/runs/open")
async def open_runs(request: Request, _device: Device) -> dict[str, Any]:
    """The global queue: the active run (if any) first, then queued runs in start order.

    `position` is how many runs are ahead (0 = active, or next to start). After a resync
    this is how the app learns which conversations have a run to stop or wait for; live
    changes arrive as `run.*` events."""
    q = (
        select(Run)
        .where(Run.status.not_in(TERMINAL_RUN_STATUSES))
        .order_by((Run.status == "queued").asc(), Run.queued_at, Run.run_id)
    )
    async with _sessionmaker(request)() as s:
        rows = list((await s.execute(q)).scalars())
    return {"data": [{**run_out(r), "position": i} for i, r in enumerate(rows)]}


def _approvals(request: Request) -> ApprovalService:
    svc: ApprovalService = request.app.state.approvals
    return svc


@router.get("/approvals")
async def list_approvals(
    request: Request,
    _device: Device,
    status: str = ",".join(DEFAULT_LIST_STATUSES),
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
) -> dict[str, Any]:
    statuses = tuple(x for x in (p.strip() for p in status.split(",")) if x)
    return {"data": await _approvals(request).list(statuses, limit)}


class ApprovalAnswer(BaseModel):
    model_config = ConfigDict(extra="forbid")

    choice: str


@router.post("/approvals/{request_id}")
async def answer_approval(
    request: Request, device: Device, request_id: str, body: ApprovalAnswer
) -> Any:
    try:
        return await _approvals(request).respond(request_id, body.choice, device.name)
    except ApprovalError as exc:
        raise HTTPException(exc.http_status, {"code": exc.code, "message": exc.message}) from exc


@router.get("/cards")
async def list_cards(
    request: Request,
    _device: Device,
    type: str | None = None,  # the query parameter's name
    since: datetime | None = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
) -> dict[str, Any]:
    """Cards newest first (`ts`), optionally of one type and from `since` on."""
    if since is not None and since.tzinfo is None:
        raise HTTPException(400, {"code": "invalid_since", "message": "since needs a timezone"})
    q = select(Card)
    if type is not None:
        q = q.where(Card.type == type)
    if since is not None:
        q = q.where(Card.ts >= since)
    q = q.order_by(Card.ts.desc(), Card.id.desc()).limit(limit)
    async with _sessionmaker(request)() as s:
        rows = (await s.execute(q)).scalars().all()
    return {"data": [card_out(c) for c in rows]}


def _not_found(what: str) -> HTTPException:
    return HTTPException(404, {"code": f"{what}_not_found", "message": f"{what} not found"})
