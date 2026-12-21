"""Projects (PR1, `delve.projects`): the projects, their memory and their files.

A file is uploaded as the raw body (`POST …/files?filename=&cloud=&always=`, the type in
`Content-Type`), as an attachment is; a link (`POST …/files/link`) gets its copies the
same way (`PUT …/files/{id}/content`) from the app, which can read the user's files.
"""

from __future__ import annotations

import uuid
from typing import Annotated, Any, Literal
from urllib.parse import quote

from fastapi import APIRouter, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse
from pydantic import BaseModel, ConfigDict, Field, StrictBool

from delve.api.rest import Device
from delve.projects import FILE_MAX_BYTES, MEMORY_TEXT_MAX, FileNew, MemoryNew, ProjectError
from delve.projects.core import (
    CLOSED_NOTE_MAX,
    COLOR_MAX,
    DESCRIPTION_MAX,
    ICON_MAX,
    INSTRUCTIONS_MAX,
    MODEL_MAX,
    NAME_MAX,
    PATH_MAX,
    SUMMARY_MAX,
)
from delve.projects.service import ProjectService

router = APIRouter(prefix="/api/v1")

Kind = Literal["agent", "general", "code"]
MemoryKind = Literal["fact", "decision", "open", "preference", "todo"]
MemoryState = Literal["proposed", "accepted", "rejected", "closed"]
TEXT_PAGE_MAX = 500_000


def _service(request: Request) -> ProjectService:
    service: ProjectService = request.app.state.projects
    return service


def _refused(exc: ProjectError) -> HTTPException:
    return HTTPException(exc.status, {"code": exc.code, "message": exc.message})


async def _body(request: Request, limit: int) -> bytes:
    """The request body, refused as soon as it passes `limit` bytes."""
    declared = request.headers.get("content-length")
    if declared is not None and declared.isdigit() and int(declared) > limit:
        raise _refused(ProjectError("too_large", f"a file may be {limit} bytes", 413))
    chunks, size = [], 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > limit:
            raise _refused(ProjectError("too_large", f"a file may be {limit} bytes", 413))
        chunks.append(chunk)
    return b"".join(chunks)


class ProjectFields(BaseModel):
    model_config = ConfigDict(extra="forbid")

    description: Annotated[str, Field(max_length=DESCRIPTION_MAX)] | None = None
    icon: Annotated[str, Field(max_length=ICON_MAX)] | None = None
    color: Annotated[str, Field(max_length=COLOR_MAX)] | None = None
    instructions: Annotated[str, Field(max_length=INSTRUCTIONS_MAX)] | None = None
    instructions_cloud: StrictBool | None = None
    default_kind: Kind | None = None
    default_preset: Annotated[str, Field(max_length=MODEL_MAX)] | None = None
    default_general_model: Annotated[str, Field(max_length=MODEL_MAX)] | None = None
    local_only: StrictBool | None = None
    auto_accept_handoffs: StrictBool | None = None
    notes_folder_id: uuid.UUID | None = None
    machine_path: Annotated[str, Field(max_length=PATH_MAX)] | None = None
    position: Annotated[int, Field(ge=-1_000_000, le=1_000_000)] | None = None


class ProjectNew(ProjectFields):
    # the client may make the id, so a second try is harmless
    id: uuid.UUID | None = None
    name: Annotated[str, Field(min_length=1, max_length=NAME_MAX)]


class ProjectPatch(ProjectFields):
    name: Annotated[str, Field(min_length=1, max_length=NAME_MAX)] | None = None
    archived: StrictBool | None = None


class MemoryBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: MemoryKind
    text: Annotated[str, Field(min_length=1, max_length=MEMORY_TEXT_MAX)]
    cloud: StrictBool = False
    # a client proposes (a handoff's entries) or writes the user's own (accepted)
    state: Literal["accepted", "proposed"] = "accepted"
    conversation_id: str | None = None
    closes_id: uuid.UUID | None = None


class MemoryPatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    text: Annotated[str, Field(min_length=1, max_length=MEMORY_TEXT_MAX)] | None = None
    kind: MemoryKind | None = None
    cloud: StrictBool | None = None
    state: MemoryState | None = None
    closed_note: Annotated[str, Field(max_length=CLOSED_NOTE_MAX)] | None = None


class LinkBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    path: Annotated[str, Field(min_length=1, max_length=PATH_MAX)]
    name: Annotated[str, Field(max_length=200)] | None = None
    cloud: StrictBool = False
    always: StrictBool = False


class FilePatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: Annotated[str, Field(min_length=1, max_length=200)] | None = None
    cloud: StrictBool | None = None
    always: StrictBool | None = None
    superseded: StrictBool | None = None
    summary: Annotated[str, Field(max_length=SUMMARY_MAX)] | None = None
    link_path: Annotated[str, Field(min_length=1, max_length=PATH_MAX)] | None = None


_NULLABLE = (
    "icon", "color", "default_preset", "default_general_model", "notes_folder_id",
    "machine_path",
)  # fmt: skip


def _drop_nulls(body: BaseModel, *keep: str) -> dict[str, Any]:
    """The sent fields; a null only for the fields that may be cleared (`keep`)."""
    return {
        k: getattr(body, k)
        for k in body.model_fields_set
        if getattr(body, k) is not None or k in keep
    }


# --- projects ---------------------------------------------------------------------------------


@router.get("/projects")
async def list_projects(request: Request, _device: Device, archived: bool = False) -> Any:
    """The projects in their order, each with its counts; `archived=true`: the archived."""
    return await _service(request).projects(archived=archived)


@router.post("/projects")
async def create_project(
    request: Request, response: Response, device: Device, body: ProjectNew
) -> Any:
    """201 when made, 200 when a project of that id is already there."""
    fields = _drop_nulls(body, *_NULLABLE)
    fields.pop("id", None)
    try:
        out, made = await _service(request).create(fields, by=device.name, project_id=body.id)
    except ProjectError as exc:
        raise _refused(exc) from exc
    response.status_code = 201 if made else 200
    return out


@router.get("/projects/{project_id}")
async def get_project(request: Request, _device: Device, project_id: uuid.UUID) -> Any:
    """`project_detail`: the project, its memory (every state), files and newest chats."""
    try:
        return await _service(request).get(project_id)
    except ProjectError as exc:
        raise _refused(exc) from exc


@router.patch("/projects/{project_id}")
async def patch_project(
    request: Request, device: Device, project_id: uuid.UUID, body: ProjectPatch
) -> Any:
    try:
        return await _service(request).update(
            project_id, _drop_nulls(body, *_NULLABLE), by=device.name
        )
    except ProjectError as exc:
        raise _refused(exc) from exc


@router.delete("/projects/{project_id}")
async def delete_project(request: Request, device: Device, project_id: uuid.UUID) -> Any:
    """Deletes the project, its memory and files; `{chats}`: how many chats it left,
    each now without a project (decision 2754)."""
    try:
        chats = await _service(request).delete(project_id, by=device.name)
    except ProjectError as exc:
        raise _refused(exc) from exc
    return {"deleted": True, "chats": chats}


@router.get("/projects/{project_id}/block")
async def get_block(request: Request, _device: Device, project_id: uuid.UUID) -> Any:
    """`project_block`: the block a new agent chat of the project gets, and its size (PX15)."""
    try:
        return await _service(request).block_info(project_id)
    except ProjectError as exc:
        raise _refused(exc) from exc


@router.get("/projects/{project_id}/context")
async def get_context(request: Request, _device: Device, project_id: uuid.UUID) -> Any:
    """`project_context`: what a General chat of the project may send to its cloud model -
    only what is marked Cloud; 403 `project_local_only`."""
    try:
        return await _service(request).context(project_id)
    except ProjectError as exc:
        raise _refused(exc) from exc


@router.get("/projects/{project_id}/search")
async def search(
    request: Request,
    _device: Device,
    project_id: uuid.UUID,
    q: Annotated[str, Query(min_length=1, max_length=200)],
) -> Any:
    """`project_search`: the memory entries, file texts and chat messages of the project
    that hold every word of `q` (at most 20 of each, chats newest first)."""
    try:
        return await _service(request).search(project_id, q)
    except ProjectError as exc:
        raise _refused(exc) from exc


# --- memory -----------------------------------------------------------------------------------


@router.get("/projects/{project_id}/memory")
async def list_memory(
    request: Request,
    _device: Device,
    project_id: uuid.UUID,
    state: Annotated[str | None, Query(max_length=60)] = None,
) -> Any:
    """`{data: [project_memory]}` by number; `state`: a comma-separated filter."""
    states = tuple(x for x in (p.strip() for p in (state or "").split(",")) if x) or None
    try:
        return {"data": await _service(request).memory(project_id, states)}
    except ProjectError as exc:
        raise _refused(exc) from exc


@router.post("/projects/{project_id}/memory", status_code=201)
async def add_memory(
    request: Request, device: Device, project_id: uuid.UUID, body: MemoryBody
) -> Any:
    new = MemoryNew(
        kind=body.kind, text=body.text, cloud=body.cloud, state=body.state,
        source="user" if body.state == "accepted" else "handoff",
        conversation_id=body.conversation_id, closes_id=body.closes_id,
    )  # fmt: skip
    try:
        return await _service(request).add_memory(project_id, new, by=device.name)
    except ProjectError as exc:
        raise _refused(exc) from exc


@router.patch("/projects/{project_id}/memory/{memory_id}")
async def patch_memory(
    request: Request,
    device: Device,
    project_id: uuid.UUID,
    memory_id: uuid.UUID,
    body: MemoryPatch,
) -> Any:
    try:
        return await _service(request).update_memory(
            project_id, memory_id, _drop_nulls(body, "closed_note"), by=device.name
        )
    except ProjectError as exc:
        raise _refused(exc) from exc


@router.delete("/projects/{project_id}/memory/{memory_id}", status_code=204)
async def delete_memory(
    request: Request, device: Device, project_id: uuid.UUID, memory_id: uuid.UUID
) -> Response:
    try:
        await _service(request).delete_memory(project_id, memory_id, by=device.name)
    except ProjectError as exc:
        raise _refused(exc) from exc
    return Response(status_code=204)


# --- files ------------------------------------------------------------------------------------


@router.get("/projects/{project_id}/files")
async def list_files(request: Request, _device: Device, project_id: uuid.UUID) -> Any:
    try:
        return {"data": await _service(request).files_of(project_id)}
    except ProjectError as exc:
        raise _refused(exc) from exc


@router.post("/projects/{project_id}/files", status_code=201)
async def upload_file(
    request: Request,
    device: Device,
    project_id: uuid.UUID,
    filename: Annotated[str | None, Query(max_length=1024)] = None,
    cloud: bool = False,
    always: bool = False,
) -> Any:
    data = await _body(request, FILE_MAX_BYTES)
    new = FileNew(filename, request.headers.get("content-type"), data, cloud, always)
    try:
        return await _service(request).add_file(project_id, new, by=device.name)
    except ProjectError as exc:
        raise _refused(exc) from exc


@router.post("/projects/{project_id}/files/link", status_code=201)
async def add_link(request: Request, device: Device, project_id: uuid.UUID, body: LinkBody) -> Any:
    try:
        return await _service(request).add_link(
            project_id, body.path, name=body.name, cloud=body.cloud, always=body.always,
            by=device.name,
        )  # fmt: skip
    except ProjectError as exc:
        raise _refused(exc) from exc


@router.put("/projects/{project_id}/files/{file_id}/content")
async def put_content(
    request: Request, device: Device, project_id: uuid.UUID, file_id: uuid.UUID
) -> Any:
    """A new copy: an upload's new version, a link's fresh copy (`snapshot_at`)."""
    data = await _body(request, FILE_MAX_BYTES)
    try:
        return await _service(request).put_content(
            project_id, file_id, data, request.headers.get("content-type"), by=device.name
        )
    except ProjectError as exc:
        raise _refused(exc) from exc


@router.get("/projects/{project_id}/files/{file_id}")
async def download_file(
    request: Request, _device: Device, project_id: uuid.UUID, file_id: uuid.UUID
) -> FileResponse:
    try:
        row, path = await _service(request).locate(project_id, file_id)
    except ProjectError as exc:
        raise _refused(exc) from exc
    disposition = "inline" if row.mime.startswith("image/") else "attachment"
    return FileResponse(
        path,
        media_type=row.mime,
        headers={
            "Content-Disposition": f"{disposition}; filename*=UTF-8''{quote(row.name)}",
            "Cache-Control": "private, no-cache",
            "ETag": f'"{row.sha256}"',
        },
    )


@router.get("/projects/{project_id}/files/{file_id}/text")
async def file_text(
    request: Request,
    _device: Device,
    project_id: uuid.UUID,
    file_id: uuid.UUID,
    offset: Annotated[int, Query(ge=0)] = 0,
    limit: Annotated[int, Query(ge=1, le=TEXT_PAGE_MAX)] = 100_000,
) -> Any:
    """`{text, offset, chars, more}`: `limit` characters of the extracted text from
    `offset`; 409 `no_text` while there is none."""
    try:
        _row, text = await _service(request).text_of(project_id, file_id)
    except ProjectError as exc:
        raise _refused(exc) from exc
    part = text[offset : offset + limit]
    return {
        "text": part,
        "offset": offset,
        "chars": len(text),
        "more": offset + len(part) < len(text),
    }


@router.patch("/projects/{project_id}/files/{file_id}")
async def patch_file(
    request: Request, device: Device, project_id: uuid.UUID, file_id: uuid.UUID, body: FilePatch
) -> Any:
    try:
        return await _service(request).update_file(
            project_id, file_id, _drop_nulls(body, "summary"), by=device.name
        )
    except ProjectError as exc:
        raise _refused(exc) from exc


@router.delete("/projects/{project_id}/files/{file_id}", status_code=204)
async def delete_file(
    request: Request, device: Device, project_id: uuid.UUID, file_id: uuid.UUID
) -> Response:
    try:
        await _service(request).delete_file(project_id, file_id, by=device.name)
    except ProjectError as exc:
        raise _refused(exc) from exc
    return Response(status_code=204)
