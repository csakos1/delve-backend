"""REST for the running commands (T6, API 25): the hook's reports with the desktop agent's
token, the list and its settings with an app's."""

from __future__ import annotations

from typing import Annotated, Any, Literal

from fastapi import APIRouter, Body, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field, model_validator

from delve.api.mirror import Desk
from delve.api.rest import Device
from delve.jobs import JobsError, JobsService

router = APIRouter(prefix="/api/v1")

Json = Annotated[dict[str, Any], Body()]
Place = Annotated[str | None, Field(max_length=200)]


def _svc(request: Request) -> JobsService:
    svc: JobsService = request.app.state.jobs
    return svc


class JobEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event: Literal["running", "progress", "done"]
    # the hook's name for one run of one command (the shell's pid and a counter)
    id: Annotated[str, Field(pattern=r"^[A-Za-z0-9_.:-]{4,64}$")]
    command: Annotated[str | None, Field(max_length=4000)] = None
    session: Place = None
    window: Place = None
    terminal: Place = None
    tty: Place = None
    cwd: Annotated[str | None, Field(max_length=4096)] = None
    # seconds since the epoch, by the machine's clock (the backend runs on it)
    started_at: Annotated[float | None, Field(gt=0)] = None
    exit_code: Annotated[int | None, Field(ge=0, le=255)] = None
    duration_s: Annotated[float | None, Field(ge=0)] = None
    done: Annotated[float | None, Field(ge=0)] = None
    total: Annotated[float | None, Field(gt=0)] = None
    note: Annotated[str | None, Field(max_length=400)] = None

    @model_validator(mode="after")
    def _has_what_its_event_needs(self) -> JobEvent:
        if self.event != "progress" and self.started_at is None:
            raise ValueError("started_at is needed")
        if self.event == "done" and (self.exit_code is None or self.duration_s is None):
            raise ValueError("done needs exit_code and duration_s")
        if self.event == "progress" and self.done is None and self.note is None:
            raise ValueError("progress needs done or note")
        if self.total is not None and self.done is None:
            raise ValueError("total needs done")
        return self


@router.post("/desk/jobs")
async def desk_job(request: Request, _desk: Desk, body: JobEvent) -> dict[str, Any]:
    """What the shell hook saw: a command runs, says how far it is, or ended."""
    event = body.model_dump(exclude_unset=True)
    await _svc(request).report(event)
    return {"ok": True}


@router.get("/jobs")
async def jobs(request: Request, _device: Device) -> dict[str, Any]:
    return await _svc(request).view()


@router.get("/jobs/settings")
async def jobs_settings(request: Request, _device: Device) -> dict[str, Any]:
    return await _svc(request).settings()


@router.patch("/jobs/settings")
async def update_jobs_settings(request: Request, _device: Device, body: Json) -> dict[str, Any]:
    """`{show_after_s? (10..600), notify_after_s? (10..600), command_in_push?}`."""
    try:
        return await _svc(request).update_settings(body)
    except JobsError as exc:
        raise HTTPException(exc.status, {"code": exc.code, "message": exc.message}) from exc
