"""Notes (J1, `delve.notes`): the clients' sync - download what changed after a cursor,
upload their own changes - one note made in one call (the assistant), and the folders
with their counts (the assistant's folder pills, the More tile)."""

from __future__ import annotations

import uuid
from typing import Annotated, Any

from fastapi import APIRouter, HTTPException, Query, Request, Response
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StrictBool

from delve.api.rest import Device
from delve.notes import (
    BODY_MAX_BYTES,
    CHANGES_MAX,
    NAME_MAX,
    TITLE_MAX,
    UPLOAD_MAX,
    FolderIn,
    NoteIn,
    NoteNew,
    NotesError,
    NotesService,
)

router = APIRouter(prefix="/api/v1")

Kind = Annotated[str, Field(pattern=r"^(notes|checklist)$")]
Position = Annotated[int, Field(ge=-1_000_000, le=1_000_000)]
# characters; the byte limit is the service's
Body = Annotated[str, Field(max_length=BODY_MAX_BYTES)]


def _service(request: Request) -> NotesService:
    service: NotesService = request.app.state.notes
    return service


def _refused(exc: NotesError) -> HTTPException:
    return HTTPException(exc.status, {"code": exc.code, "message": exc.message})


class FolderBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: uuid.UUID
    name: Annotated[str, Field(min_length=1, max_length=NAME_MAX)]
    kind: Kind = "notes"
    position: Position = 0
    updated_at: AwareDatetime
    deleted: StrictBool = False


class NoteBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: uuid.UUID
    folder_id: uuid.UUID
    title: Annotated[str, Field(max_length=TITLE_MAX)] = ""
    body: Body = ""
    done: StrictBool = False
    pinned: StrictBool = False
    position: Position = 0
    created_at: AwareDatetime
    updated_at: AwareDatetime
    trashed_at: AwareDatetime | None = None
    purged: StrictBool = False
    # the body_rev the client's body started from; null for a note the server has not seen
    base_body_rev: Annotated[int, Field(ge=1)] | None = None


class ChangesBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    folders: Annotated[list[FolderBody], Field(max_length=UPLOAD_MAX, default_factory=list)]
    notes: Annotated[list[NoteBody], Field(max_length=UPLOAD_MAX, default_factory=list)]


class NewNoteBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: uuid.UUID
    body: Body
    title: Annotated[str, Field(max_length=TITLE_MAX)] = ""
    # null or unknown: the default folder
    folder_id: uuid.UUID | None = None
    created_at: AwareDatetime | None = None


@router.get("/notes/changes")
async def get_changes(
    request: Request,
    _device: Device,
    since: Annotated[int, Query(ge=0)] = 0,
    limit: Annotated[int, Query(ge=1, le=CHANGES_MAX)] = CHANGES_MAX,
) -> dict[str, Any]:
    """What changed after `since` (0: everything live). Call again with `seq` while
    `more`; on `reset` the client drops what is not in the answer."""
    return await _service(request).changes(since, limit)


@router.post("/notes/changes")
async def post_changes(request: Request, device: Device, body: ChangesBody) -> dict[str, Any]:
    """The client's changed folders and notes; the answer has the server's rows for them,
    conflict copies included (`conflicts`)."""
    try:
        return await _service(request).upload(
            [
                FolderIn(f.id, f.name, f.kind, f.position, f.updated_at, f.deleted)
                for f in body.folders
            ],
            [
                NoteIn(
                    id=n.id,
                    folder_id=n.folder_id,
                    title=n.title,
                    body=n.body,
                    done=n.done,
                    pinned=n.pinned,
                    position=n.position,
                    created_at=n.created_at,
                    updated_at=n.updated_at,
                    trashed_at=n.trashed_at,
                    purged=n.purged,
                    base_body_rev=n.base_body_rev,
                )
                for n in body.notes
            ],
            by=device.name,
        )
    except NotesError as exc:
        raise _refused(exc) from exc


@router.post("/notes")
async def post_note(
    request: Request, response: Response, device: Device, body: NewNoteBody
) -> dict[str, Any]:
    """One note (the assistant's Send held, a quick add): 201 when made, 200 when a note of
    that id is already there (the same request again)."""
    try:
        out, made = await _service(request).create(
            NoteNew(body.id, body.body, body.title, body.folder_id, body.created_at),
            by=device.name,
        )
    except NotesError as exc:
        raise _refused(exc) from exc
    response.status_code = 201 if made else 200
    return out


@router.get("/notes/folders")
async def get_folders(request: Request, _device: Device) -> dict[str, Any]:
    """The live folders, the default one first, each with `notes` and `open`."""
    return await _service(request).folders()
