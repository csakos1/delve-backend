"""The handoffs (AT1): a document a new chat can go on from, written from a chat's whole
transcript by the loaded model, between runs (`RunManager.side_work`, before the watchers
and News - decision 2766).

A request records where the chat ends now (`upto_message_id`, 2768) and waits until the
chat has no open run. Then each call of `work()` does one step and the worker looks at its
queue again before the next, so a chat message never waits for more than the one model call
in flight:

1. *prepare* (no model call): the transcript and the machine facts; a chat longer than
   `MAP_RATIO` of the window is cut into parts (their size is kept in `work`, so the parts
   stay the same if the model changes between steps);
2. *map i* (a long chat): notes of part i;
3. *write*: the handoff from the transcript, or from the notes and the last part verbatim;
   then the machine check (AX9);
4. *fix* (`thorough`, only when the check found something it can mend): one targeted round,
   kept only if it is better (2772);
5. stored: a project file in the chat's project, or a note in the Notes folder of handoffs
   (2769); the project's numbers move past the ones the handoff used (AX3).

A model call that fails backs off for `BACKOFF_S`; the third failure in a row fails the
handoff. Nothing here goes into the chat's Hermes session or its messages (2774).

**The chain (AT1b-2).** A chat's *previous* handoff is the newest finished one written from
it, or else the one the chat started from (`conversations.handoff_id`, decision 2789). With
one, the default mode is `consolidated` (2730): the new handoff replaces it (`previous_id`)
- its kept items keep their numbers, an open item of it that is under neither 5 nor 10 is
put back under 5 as it stood (`restored`, decision 2784), and its project file steps back
(`project_files.superseded`, decision 2785). A new chat goes on from a handoff with
`chat.send`'s `handoff_id`: `start_block` is what its pinned block gets, `continued` marks
the handoff and, when the chat is in another project, puts the document there too (2791).
"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import exists, func, or_, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve.api.history import messages_with_steps
from delve.db.models import (
    TERMINAL_RUN_STATUSES,
    Conversation,
    Handoff,
    Message,
    Project,
    ProjectMemory,
    Run,
    SystemState,
)
from delve.events import EventHub
from delve.handoffs import text as tx
from delve.llama import LlamaClient, LlamaUnavailable
from delve.serialize import conversation_out, iso, run_out

log = logging.getLogger("delve.handoffs")

BACKOFF_S = 30.0
MAX_FAILURES = 3
DEFAULT_CTX = 65_536
FOLDER_KEY = "handoffs.notes_folder"
FOLDER_ID = uuid.UUID("00000000-0000-0000-0000-000000000002")
FOLDER_NAME = "Átadók"
BY = "handoff"
PLAN_HISTORY = 30  # finished handoffs whose times tell a preset's speed
OPEN = ("queued", "running")
LANGUAGE_MAX = 40


class HandoffError(Exception):
    def __init__(self, code: str, message: str, status: int = 400) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status = status


def handoff_out(h: Handoff) -> dict[str, Any]:
    check = h.check or {}
    work = h.work or {}
    return {
        "id": str(h.id),
        "conversation_id": h.conversation_id,
        "project_id": str(h.project_id) if h.project_id else None,
        "status": h.status,
        "depth": h.depth,
        "mode": h.mode,
        "language": h.language,
        "step": h.step,
        "steps": h.steps,
        "parts": work.get("parts"),
        "transcript_tokens": h.transcript_tokens,
        "chars": len(h.text) if h.text else None,
        "check": {"count": check.get("count", 0), "kinds": check.get("kinds", {})}
        if h.check is not None else None,
        "fixed": work.get("fixed"),
        "redacted": work.get("redacted", 0),
        "restored": work.get("restored", 0),
        "proposals": work.get("proposals"),
        "file_id": str(h.file_id) if h.file_id else None,
        "note_id": str(h.note_id) if h.note_id else None,
        "previous_id": str(h.previous_id) if h.previous_id else None,
        "continued_in": h.continued_in,
        "decision_from": h.decision_from,
        "decision_to": h.decision_to,
        "open_from": h.open_from,
        "open_to": h.open_to,
        "presets": sorted({t["preset"] for t in h.times or [] if t.get("preset")}),
        "total_s": round(sum(float(t.get("s") or 0) for t in h.times or []), 1)
        if h.times else None,
        "error": h.error,
        "created_by": h.created_by,
        "created_at": iso(h.created_at),
        "started_at": iso(h.started_at),
        "finished_at": iso(h.finished_at),
        "updated_at": iso(h.updated_at),
    }  # fmt: skip


def handoff_detail(h: Handoff) -> dict[str, Any]:
    return {
        "handoff": handoff_out(h),
        "text": h.text,
        "facts": h.facts,
        "issues": (h.check or {}).get("issues", []),
        "times": h.times or [],
    }


@dataclass(frozen=True, slots=True)
class _Source:
    """What a step reads: the chat as the model sees it."""

    conv: Conversation
    blocks: list[str]
    transcript: str
    facts: str
    first_user: str
    project: Project | None
    previous: str | None = None  # the text of the handoff a consolidated one replaces


class HandoffService:
    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        hub: EventHub,
        llama: LlamaClient | None,
        *,
        notes: Any = None,  # NotesService (the handoffs' folder)
        projects: Any = None,  # ProjectService (the project file)
        active_model: Callable[[], Awaitable[Any]] | None = None,
        context: int | None = None,
        call_timeout_s: float = 1800.0,
        wake: Callable[[], None] | None = None,
        notify: Callable[[uuid.UUID], None] | None = None,  # the push when one ends
        presets: Callable[[], Awaitable[dict[str, Any] | None]] | None = None,
        avoid: Sequence[str] = (),  # preset names (parts of them) not to write with
        clock: Callable[[], datetime] | None = None,
        mono: Callable[[], float] = time.monotonic,
    ) -> None:
        self._sm = sessionmaker
        self._hub = hub
        self._llama = llama
        self._notes = notes
        self._projects = projects
        self._notify = notify
        self._presets = presets
        self._avoid = tuple(a.strip().casefold() for a in avoid if a.strip())
        self._active_model = active_model
        self._context = context
        self._call_timeout_s = call_timeout_s
        self._wake = wake
        self._clock = clock or (lambda: datetime.now(UTC))
        self._mono = mono
        self._retry_at = 0.0
        self._lock = asyncio.Lock()

    def _now(self) -> datetime:
        return self._clock()

    def _changed(self, h: Handoff) -> None:
        self._hub.publish(
            "handoffs.updated",
            {
                "id": str(h.id),
                "conversation_id": h.conversation_id,
                "project_id": str(h.project_id) if h.project_id else None,
                "status": h.status,
                "step": h.step,
                "steps": h.steps,
                "updated_at": iso(h.updated_at),
            },
        )

    # --- requests -------------------------------------------------------------------------

    async def request(
        self,
        conversation_id: str,
        *,
        depth: str = "detailed",
        mode: str | None = None,
        language: str = "Hungarian",
        memory: bool = True,
        by: str,
    ) -> dict[str, Any]:
        """`mode` None: `consolidated` when the chat has a previous handoff, else `new`.
        `memory` False: a project chat's handoff proposes nothing for the memory."""
        if depth not in tx.DEPTHS:
            raise HandoffError("invalid_depth", f"depth: one of {', '.join(tx.DEPTHS)}")
        if mode is not None and mode not in tx.MODES:
            raise HandoffError("invalid_mode", f"mode: one of {', '.join(tx.MODES)}")
        language = " ".join(language.split())[:LANGUAGE_MAX] or "Hungarian"
        now = self._now()
        async with self._lock, self._sm() as s:
            conv = await s.get(Conversation, conversation_id)
            if conv is None:
                raise HandoffError("not_found", "no such conversation", 404)
            upto = await s.scalar(
                select(func.max(Message.id)).where(Message.conversation_id == conversation_id)
            )
            if upto is None:
                raise HandoffError("empty_chat", "the chat has no messages yet", 409)
            busy = await s.scalar(
                select(Handoff.id).where(
                    Handoff.conversation_id == conversation_id, Handoff.status.in_(OPEN)
                )
            )
            # the chat's open runs: their answers belong in it, whenever they come (2768)
            wait_runs = list(
                (
                    await s.execute(
                        select(Run.run_id).where(
                            Run.conversation_id == conversation_id,
                            Run.status.not_in(TERMINAL_RUN_STATUSES),
                        )
                    )
                ).scalars()
            )
            if busy is not None:
                raise HandoffError(
                    "handoff_running", f"a handoff of this chat is being written: {busy}", 409
                )
            previous = await self._previous(s, conv)
            if mode == "consolidated" and previous is None:
                raise HandoffError(
                    "no_previous", "the chat has no handoff a consolidated one could replace", 409
                )
            mode = mode or ("consolidated" if previous is not None else "new")
            h = Handoff(
                id=uuid.uuid4(), conversation_id=conversation_id, project_id=conv.project_id,
                status="queued", depth=depth, mode=mode, language=language,
                upto_message_id=int(upto), step=0, steps=0, failures=0, created_by=by,
                created_at=now, updated_at=now,
                work={"wait_runs": wait_runs, **({} if memory else {"memory": False})},
                previous_id=previous.id if mode == "consolidated" and previous else None,
            )  # fmt: skip
            s.add(h)
            await s.commit()
            out = handoff_out(h)
        self._changed(h)
        log.info("handoff requested", extra={"depth": depth, "mode": mode})
        if self._wake is not None:
            self._wake()
        return out

    # --- before asking: the plan (AT1c) ----------------------------------------------------

    async def plan(self, conversation_id: str, *, depth: str = "detailed") -> dict[str, Any]:
        """What a handoff of the chat would be now, for the sheet that asks for it: the
        mode it would get and what it would replace, the transcript's size, and per
        preset whether it is a recommended writer (decisions 2750, 2778), in how many
        parts it would read the chat and about how long it would take - from the
        handoffs that preset wrote before, else from a default speed (`measured`)."""
        if depth not in tx.DEPTHS:
            raise HandoffError("invalid_depth", f"depth: one of {', '.join(tx.DEPTHS)}")
        async with self._sm() as s:
            conv = await s.get(Conversation, conversation_id)
            if conv is None:
                raise HandoffError("not_found", f"conversation {conversation_id} not found", 404)
            upto = await s.scalar(
                select(func.max(Message.id)).where(Message.conversation_id == conversation_id)
            )
            if upto is None:
                raise HandoffError("empty_chat", "the chat has no messages", 409)
            running = await s.scalar(
                select(Handoff.id).where(
                    Handoff.conversation_id == conversation_id, Handoff.status.in_(OPEN)
                )
            )
            previous = await self._previous(s, conv)
            probe = Handoff(
                id=uuid.uuid4(), conversation_id=conversation_id, project_id=conv.project_id,
                mode="consolidated" if previous else "new", upto_message_id=int(upto), work={},
                previous_id=previous.id if previous else None,
            )  # fmt: skip
            src = await self._source(s, probe)
            past = list(
                (
                    await s.execute(
                        select(Handoff.times)
                        .where(Handoff.status == "done", Handoff.times.is_not(None))
                        .order_by(Handoff.finished_at.desc())
                        .limit(PLAN_HISTORY)
                    )
                ).scalars()
            )
        loaded = await self._preset()
        listing = None
        if self._presets is not None:
            try:
                listing = await self._presets()
            except Exception:
                log.exception("presets not readable for the handoff plan")
        models = [m for m in (listing or {}).get("models") or [] if isinstance(m, dict)]
        if not models and self._llama is not None:  # no listing: what is loaded, as it is
            models = [{"name": loaded or "", "model": loaded, "usable": True,
                       "ctx": await self._ctx()}]  # fmt: skip
        rates = tx.writer_rates(t for times in past for t in times or [])
        size = len(src.transcript) + len(src.previous or "")
        writers: list[dict[str, Any]] = []
        for m in models:
            name = str(m.get("name") or "")
            raw_ctx = m.get("ctx")
            ctx: int = raw_ctx if isinstance(raw_ctx, int) and raw_ctx > 0 else DEFAULT_CTX
            parts = 1
            if tx.needs_parts(src.transcript + (src.previous or ""), ctx):
                parts = max(1, len(tx.chunks_of(src.blocks, tx.part_chars(ctx))))
            est, est_max = tx.estimate_s(
                int(size / tx.CHARS_PER_TOKEN), parts, depth, rates.get(name) or tx.speed_of(name)
            )
            writers.append({
                "preset": name,
                "model": m.get("model") or name,
                "active": name == loaded if loaded else bool(m.get("active")),
                "usable": m.get("usable") is not False,
                "recommended": not any(a in name.casefold() for a in self._avoid),
                "ctx": ctx,
                "parts": parts,
                "est_s": est,
                "est_max_s": est_max,
                "measured": name in rates,
            })  # fmt: skip
        active = next((w for w in writers if w["active"]), None)
        suggest = None
        if active is not None and not active["recommended"]:  # 2750: offer a better writer
            good = [w for w in writers if w["recommended"] and w["usable"]]
            suggest = min(good, key=lambda w: int(w["est_s"]))["preset"] if good else None
        return {
            "conversation_id": conversation_id,
            "project_id": str(conv.project_id) if conv.project_id else None,
            "depth": depth,
            "mode": probe.mode,
            "previous_id": str(previous.id) if previous else None,
            "running": str(running) if running else None,
            "tokens": tx.tokens_of(src.transcript),
            "loaded": loaded,
            "suggest": suggest,
            "writers": writers,
        }

    @staticmethod
    async def _previous(s: AsyncSession, conv: Conversation) -> Handoff | None:
        """The chat's previous handoff: the newest finished one written from it, else the
        one it started from (decision 2789)."""
        own = await s.scalar(
            select(Handoff)
            .where(Handoff.conversation_id == conv.id, Handoff.status == "done",
                   Handoff.text.is_not(None))
            .order_by(Handoff.finished_at.desc(), Handoff.created_at.desc())
            .limit(1)
        )  # fmt: skip
        if own is not None:
            return own
        if conv.handoff_id is None:
            return None
        start = await s.get(Handoff, conv.handoff_id)
        return start if start is not None and start.status == "done" and start.text else None

    async def cancel(self, handoff_id: uuid.UUID, *, by: str) -> dict[str, Any]:
        async with self._lock, self._sm() as s:
            h = await s.get(Handoff, handoff_id, with_for_update=True)
            if h is None:
                raise HandoffError("not_found", "no such handoff", 404)
            if h.status not in OPEN:
                raise HandoffError("not_open", f"the handoff is {h.status}", 409)
            h.status, h.error = "cancelled", f"cancelled by {by}"
            h.finished_at = h.updated_at = self._now()
            await s.commit()
            out = handoff_out(h)
        self._changed(h)
        return out

    async def get(self, handoff_id: uuid.UUID) -> dict[str, Any]:
        async with self._sm() as s:
            h = await s.get(Handoff, handoff_id)
            if h is None:
                raise HandoffError("not_found", "no such handoff", 404)
            return handoff_detail(h)

    async def handoffs(
        self,
        *,
        conversation_id: str | None = None,
        project_id: uuid.UUID | None = None,
        limit: int = 50,
    ) -> dict[str, Any]:
        q = select(Handoff).order_by(Handoff.created_at.desc(), Handoff.id).limit(limit)
        if conversation_id is not None:
            q = q.where(Handoff.conversation_id == conversation_id)
        if project_id is not None:
            q = q.where(Handoff.project_id == project_id)
        async with self._sm() as s:
            rows = list((await s.execute(q)).scalars())
        return {"data": [handoff_out(h) for h in rows], "updated_at": self._now().isoformat()}

    # --- the steps (RunManager.side_work) ---------------------------------------------------

    async def work(self) -> bool:
        """One step of the oldest handoff whose chat has no open run. True if something was
        done (the worker then looks at its queue before the next step)."""
        if self._llama is None or self._mono() < self._retry_at:
            return False
        async with self._sm() as s:
            hid = await s.scalar(
                select(Handoff.id)
                .where(
                    Handoff.status.in_(OPEN),
                    ~exists().where(
                        Run.conversation_id == Handoff.conversation_id,
                        Run.status.not_in(TERMINAL_RUN_STATUSES),
                    ),
                )
                .order_by(Handoff.created_at, Handoff.id)
                .limit(1)
            )
        if hid is None:
            return False
        try:
            if await self._llama.busy():
                return False  # somebody talks to llama directly (a coding session)
        except LlamaUnavailable as exc:  # down, loading or switching: it waits, and says so
            self._retry_at = self._mono() + BACKOFF_S
            log.warning("handoff waits: llama not readable", extra={"error": str(exc)[:200]})
            return False
        try:
            await self._step(hid)
        except LlamaUnavailable as exc:
            await self._call_failed(hid, str(exc))
            return False
        except HandoffError as exc:
            await self._fail(hid, f"{exc.code}: {exc.message}")
        return True

    async def _call_failed(self, hid: uuid.UUID, error: str) -> None:
        self._retry_at = self._mono() + BACKOFF_S
        async with self._sm() as s:
            h = await s.get(Handoff, hid, with_for_update=True)
            if h is None or h.status not in OPEN:
                return
            h.failures += 1
            h.error = error[:300]
            h.updated_at = self._now()
            if h.failures >= MAX_FAILURES:
                h.status, h.finished_at = "failed", h.updated_at
            await s.commit()
        log.warning("handoff step failed", extra={"error": error[:200]})
        self._changed(h)
        if h.status == "failed" and self._notify is not None:
            self._notify(h.id)

    async def _fail(self, hid: uuid.UUID, error: str) -> None:
        async with self._sm() as s:
            h = await s.get(Handoff, hid, with_for_update=True)
            if h is None or h.status not in OPEN:
                return
            h.status, h.error = "failed", error[:300]
            h.finished_at = h.updated_at = self._now()
            await s.commit()
        log.warning("handoff failed", extra={"error": error[:200]})
        self._changed(h)
        if self._notify is not None:
            self._notify(h.id)

    async def _source(self, s: AsyncSession, h: Handoff) -> _Source:
        conv = await s.get(Conversation, h.conversation_id)
        if conv is None:
            raise HandoffError("not_found", "the chat is gone", 404)
        until = Message.id <= h.upto_message_id
        wait_runs = (h.work or {}).get("wait_runs") or []
        if wait_runs:  # the answers of the runs open at the request
            until = or_(until, Message.run_id.in_(wait_runs))
        rows = list(
            (
                await s.execute(
                    select(Message)
                    .where(Message.conversation_id == h.conversation_id, until)
                    .order_by(Message.id)
                )
            ).scalars()
        )
        msgs = await messages_with_steps(s, rows)
        runs = [
            run_out(r)
            for r in (
                await s.execute(
                    select(Run)
                    .where(Run.conversation_id == h.conversation_id)
                    .order_by(Run.queued_at)
                )
            ).scalars()
        ]
        project = await s.get(Project, h.project_id) if h.project_id else None
        previous = None
        if h.mode == "consolidated" and h.previous_id is not None:
            row = await s.get(Handoff, h.previous_id)
            previous = row.text if row is not None else None  # deleted since: a new one
        deltas = {r["run_id"]: r["project_delta"] for r in runs if r.get("project_delta")}
        blocks = tx.build_transcript(msgs, deltas)
        facts = tx.build_facts(
            conversation_out(conv), msgs, runs, project.name if project else None
        )
        return _Source(
            conv=conv, blocks=blocks, transcript="\n\n".join(blocks), facts=facts,
            first_user=tx.first_user_text(msgs), project=project, previous=previous,
        )  # fmt: skip

    async def _ctx(self) -> int:
        assert self._llama is not None  # noqa: S101
        try:
            n = (await self._llama.props()).n_ctx
        except LlamaUnavailable:
            n = None
        return n or self._context or DEFAULT_CTX

    async def _preset(self) -> str | None:
        if self._active_model is None:
            return None
        try:
            return getattr(await self._active_model(), "preset", None)
        except Exception:
            return None

    async def _ask(
        self, system: str, user: str, max_tokens: int
    ) -> tuple[str, str | None, dict[str, Any]]:
        assert self._llama is not None  # noqa: S101
        body = {
            "messages": [{"role": "system", "content": system},
                         {"role": "user", "content": user}],
            "max_tokens": max_tokens,
            "temperature": 0.3,
            "stream": False,
            "chat_template_kwargs": {"enable_thinking": False},
        }  # fmt: skip
        started = self._mono()
        answer = await self._llama.chat(body, timeout_s=self._call_timeout_s)
        text, finish, tokens = tx.answer_text(answer)
        return text, finish, {"s": round(self._mono() - started, 1), **tokens}

    async def _step(self, hid: uuid.UUID) -> None:
        async with self._sm() as s:
            h = await s.get(Handoff, hid)
            if h is None or h.status not in OPEN:
                return
            src = await self._source(s, h)
            memory: list[tuple[int, str, str]] = []
            if src.project is not None:
                memory = [
                    (m.no, m.kind, m.text)
                    for m in (
                        await s.execute(
                            select(ProjectMemory)
                            .where(ProjectMemory.project_id == src.project.id,
                                   ProjectMemory.state == "accepted")
                            .order_by(ProjectMemory.no.desc())
                        )
                    ).scalars()
                ]  # fmt: skip
        work = dict(h.work or {})
        if "stage" not in work:
            await self._prepare(h, src)
            return
        stage = work.get("stage")
        parts = tx.chunks_of(src.blocks, int(work["max_chars"])) if work.get("max_chars") else []
        if stage == "map":
            i = len(work.get("notes") or []) + 1
            if i > len(parts) - 1:  # the chat changed under it (it cannot): write
                work["stage"] = "write"
            else:
                text, _, t = await self._ask(
                    tx.map_prompt(i, len(parts), h.language), f"<part>\n{parts[i - 1]}\n</part>",
                    tx.MAP_MAX_TOKENS,
                )  # fmt: skip
                work["notes"] = [*(work.get("notes") or []), text]
                if len(work["notes"]) >= len(parts) - 1:
                    work["stage"] = "write"
                await self._save(hid, work, step=f"map {i}", times=t)
                return
        if work.get("stage") == "write":
            await self._write(h, src, work, parts, memory)
            return
        if stage == "fix":
            await self._fix(h, src, work, parts)
            return
        raise HandoffError("bad_state", f"unknown stage {stage!r}")

    async def _prepare(self, h: Handoff, src: _Source) -> None:
        ctx = await self._ctx()
        work: dict[str, Any] = {**(h.work or {}), "stage": "write", "ctx": ctx}
        steps = 1
        if tx.needs_parts(src.transcript + (src.previous or ""), ctx):
            max_chars = tx.part_chars(ctx)
            n = len(tx.chunks_of(src.blocks, max_chars))
            if n > 1:
                work.update(stage="map", max_chars=max_chars, parts=n, notes=[])
                steps += n - 1
        if h.depth == "thorough":
            steps += 1
        decision_from = open_from = None
        if src.project is not None:
            decision_from, open_from = src.project.next_decision_no, src.project.next_open_no
        if src.previous:  # the new items go on after the kept ones (decision 2792)
            used_d, used_o = tx.numbers_used(src.previous)
            decision_from = max(decision_from or 1, (used_d or 0) + 1)
            open_from = max(open_from or 1, (used_o or 0) + 1)
        work.update(decision_from=decision_from, open_from=open_from)
        now = self._now()
        async with self._sm() as s:
            row = await s.get(Handoff, h.id, with_for_update=True)
            if row is None or row.status not in OPEN:
                return
            row.status, row.started_at, row.updated_at = "running", now, now
            row.work, row.steps, row.step = work, steps, 0
            row.facts = src.facts
            row.transcript_tokens = tx.tokens_of(src.transcript)
            await s.commit()
        log.info("handoff started", extra={"tokens": row.transcript_tokens, "steps": steps})
        self._changed(row)

    async def _save(
        self,
        hid: uuid.UUID,
        work: dict[str, Any],
        *,
        step: str,
        times: dict[str, Any],
        done_steps: int = 1,
    ) -> Handoff | None:
        preset = await self._preset()
        async with self._sm() as s:
            row = await s.get(Handoff, hid, with_for_update=True)
            if row is None or row.status not in OPEN:
                return None  # cancelled while the model wrote
            row.work = work
            row.step = min(row.steps, row.step + done_steps)
            row.times = [*(row.times or []), {"step": step, "preset": preset, **times}]
            row.failures, row.error = 0, None
            row.updated_at = self._now()
            await s.commit()
        self._changed(row)
        return row

    def _write_source(
        self, src: _Source, work: dict[str, Any], parts: list[str]
    ) -> tuple[str, str]:
        if parts and work.get("notes"):
            notes = "\n\n".join(
                f'<notes part="{i}">\n{n}\n</notes>' for i, n in enumerate(work["notes"], 1)
            )
            return "notes", f"{notes}\n\n<last_part_verbatim>\n{parts[-1]}\n</last_part_verbatim>"
        return "conversation", src.transcript

    async def _write(
        self,
        h: Handoff,
        src: _Source,
        work: dict[str, Any],
        parts: list[str],
        memory: Sequence[tuple[int, str, str]],
    ) -> None:
        tag, source = self._write_source(src, work, parts)
        project = tx.memory_context(src.project.name, memory) if src.project is not None else ""
        system = tx.system_prompt(
            h.depth, h.language, mode="consolidated" if src.previous else "new",
            decision_from=work.get("decision_from"), open_from=work.get("open_from"),
            with_project=src.project is not None,
        )  # fmt: skip
        raw, finish, t = await self._ask(
            system, tx.user_prompt(src.facts, tag, source, project, src.previous or ""),
            tx.WRITE_MAX_TOKENS[h.depth],
        )  # fmt: skip
        text, cut = tx.cut_preamble(raw)
        check = self._check(text, src)
        work.update(preamble_cut=cut, finish=finish)
        if h.depth == "thorough" and tx.fix_wanted(check):
            work.update(stage="fix", draft=text, check=check)
            await self._save(h.id, work, step="write", times=t)
            return
        row = await self._save(
            h.id, work, step="write", times=t, done_steps=2 if h.depth == "thorough" else 1
        )
        if row is not None:
            await self._finish(row, src, text, check)

    @staticmethod
    def _check(text: str, src: _Source) -> dict[str, Any]:
        return tx.post_check(
            text, src.facts + "\n\n" + src.transcript, src.first_user, previous=src.previous
        )

    async def _fix(self, h: Handoff, src: _Source, work: dict[str, Any], parts: list[str]) -> None:
        tag, source = self._write_source(src, work, parts)
        draft, check = str(work.get("draft") or ""), dict(work.get("check") or {})
        previous = (
            f"<previous_handoff>\n{src.previous.strip()}\n</previous_handoff>\n\n"
            if src.previous else ""
        )  # fmt: skip
        raw, _, t = await self._ask(
            tx.fix_prompt(h.language),
            f"<problems>\n{tx.problems_text(check)}\n</problems>\n\n<handoff>\n{draft}\n"
            f"</handoff>\n\n{previous}<{tag}>\n{source}\n</{tag}>",
            tx.WRITE_MAX_TOKENS[h.depth],
        )  # fmt: skip
        fixed, _ = tx.cut_preamble(raw)
        after = self._check(fixed, src)
        kept = tx.fix_kept(check, after, draft, fixed)
        work.update(fixed={"kept": kept, "before": check["count"], "after": after["count"]})
        for key in ("draft", "check"):
            work.pop(key, None)
        row = await self._save(h.id, work, step="fix", times=t)
        if row is not None:
            await self._finish(row, src, fixed if kept else draft, after if kept else check)

    async def _finish(self, h: Handoff, src: _Source, text: str, check: dict[str, Any]) -> None:
        now = self._now()
        restored: list[int] = []
        if src.previous:  # nothing is lost (AX1): what is in neither 5 nor 10 goes back
            text, restored = tx.restore_open(text, src.previous)
            check = tx.restored_check(check, restored)
        text, hidden = tx.redact(text)  # a secret the model rebuilt (the mask ran before)
        title = src.conv.title or src.conv.id
        doc = tx.document(title, self._meta(h, now), text, src.facts, check)
        used_d, used_o = tx.numbers_used(text)
        work = dict(h.work or {})
        file_id = note_id = None
        error = None
        if src.project is not None and self._projects is not None:
            file_id, error = await self._to_project(src.project.id, title, now, doc)
        if file_id is None:
            note_id, err2 = await self._to_notes(title, doc)
            error = f"{error}; {err2}" if error and err2 else (error or err2)
        async with self._sm() as s:
            row = await s.get(Handoff, h.id, with_for_update=True)
            if row is None or row.status not in OPEN:
                return
            row.status, row.text, row.check = "done", text, check
            if hidden or restored:
                row.work = {
                    **(row.work or {}),
                    **({"redacted": hidden} if hidden else {}),
                    **({"restored": len(restored)} if restored else {}),
                }
            row.file_id, row.note_id = file_id, note_id
            row.step, row.error = row.steps, error
            row.finished_at = row.updated_at = now
            d_from, o_from = work.get("decision_from"), work.get("open_from")
            if src.project is not None:
                project = await s.get(Project, src.project.id, with_for_update=True)
                if project is not None:
                    if used_d is not None and d_from is not None and used_d >= d_from:
                        row.decision_from, row.decision_to = d_from, used_d
                        project.next_decision_no = max(project.next_decision_no, used_d + 1)
                    if used_o is not None and o_from is not None and used_o >= o_from:
                        row.open_from, row.open_to = o_from, used_o
                        project.next_open_no = max(project.next_open_no, used_o + 1)
            await s.commit()
        log.info(
            "handoff written",
            extra={"chars": len(text), "findings": check.get("count", 0),
                   "restored": len(restored),
                   "stored": "project" if file_id else ("notes" if note_id else "none")},
        )  # fmt: skip
        if src.project is not None and work.get("memory", True):
            row = await self._propose(row, src, text) or row
        self._changed(row)
        if self._notify is not None:
            self._notify(row.id)
        if src.previous and row.previous_id is not None:
            await self._step_back(row.previous_id)

    async def _propose(self, h: Handoff, src: _Source, text: str) -> Handoff | None:
        """The handoff's proposals for its project's memory (2767); the handoff is done
        whatever becomes of them."""
        if self._projects is None or src.project is None:
            return None
        items = tx.memory_items(text, src.previous)
        over = max(0, len(items) - tx.PROPOSE_MAX)
        try:
            got = await self._projects.propose_from_handoff(
                src.project.id, items[: tx.PROPOSE_MAX], conversation_id=h.conversation_id, by=BY
            )
        except Exception:
            log.exception("handoff's memory proposals failed")
            return None
        got = {**got, "skipped": got["skipped"] + over}
        async with self._sm() as s:
            row = await s.get(Handoff, h.id, with_for_update=True)
            if row is None:
                return None
            row.work = {**(row.work or {}), "proposals": got}
            await s.commit()
        log.info("handoff proposed for the memory", extra=got)
        return row

    @staticmethod
    def _meta(h: Handoff, when: datetime) -> str:
        presets = sorted({t["preset"] for t in h.times or [] if t.get("preset")})
        mode = " · összevont" if h.mode == "consolidated" and h.previous_id else ""
        return (f"{when.astimezone().strftime('%Y-%m-%d %H:%M')} · {', '.join(presets) or '?'} · "
                f"{h.depth}{mode} · prompt {tx.PROMPT_VERSION}")  # fmt: skip

    async def _step_back(self, previous_id: uuid.UUID) -> None:
        """The replaced handoff's project file out of the chats' file index (2785); its
        note in Notes stays as it is."""
        async with self._sm() as s:
            prev = await s.get(Handoff, previous_id)
        if prev is None or prev.file_id is None or prev.project_id is None:
            return
        if self._projects is None:
            return
        from delve.projects import ProjectError

        try:
            await self._projects.update_file(
                prev.project_id, prev.file_id, {"superseded": True}, by=BY
            )
        except ProjectError as exc:  # the user deleted it: nothing to step back
            log.info("replaced handoff's file not marked", extra={"code": exc.code})

    # --- a chat goes on from a handoff (the run manager) -----------------------------------

    async def start_block(self, handoff_id: uuid.UUID, *, top: bool) -> str:
        """What the pinned block of a chat started from the handoff gets ("" when it is
        gone or was never finished); `top`: the chat has no project."""
        async with self._sm() as s:
            h = await s.get(Handoff, handoff_id)
            if h is None or h.status != "done" or not h.text:
                return ""
            conv = await s.get(Conversation, h.conversation_id)
            title = (conv.title if conv is not None else None) or h.conversation_id
            name = None
            if h.file_id is not None:
                from delve.db.models import ProjectFile

                file = await s.get(ProjectFile, h.file_id)
                name = file.name if file is not None else None
        where = (f'the project file "{name}"' if name
                 else f'the user\'s Notes, folder "{FOLDER_NAME}"')  # fmt: skip
        written = (h.finished_at or h.created_at).astimezone().strftime("%Y-%m-%d %H:%M")
        return tx.start_block(h.text, title=title, written=written, where=where, top=top)

    async def continued(
        self, handoff_id: uuid.UUID, conversation_id: str, project_id: uuid.UUID | None
    ) -> None:
        """A new chat went on from the handoff: `continued_in` is the newest such chat; a
        chat in another project gets the document among that project's files too (2791)."""
        async with self._sm() as s:
            h = await s.get(Handoff, handoff_id, with_for_update=True)
            if h is None:
                return
            h.continued_in = conversation_id
            h.updated_at = self._now()
            await s.commit()
            conv = await s.get(Conversation, h.conversation_id)
            title = (conv.title if conv is not None else None) or h.conversation_id
        self._changed(h)
        if project_id is None or project_id == h.project_id or self._projects is None:
            return
        if not h.text:
            return
        when = h.finished_at or h.created_at
        doc = tx.document(title, self._meta(h, when), h.text, h.facts or "", h.check or {})
        _, error = await self._to_project(project_id, title, when, doc)
        if error:
            log.warning("handoff not copied to the other project", extra={"error": error})

    async def _to_project(
        self, project_id: uuid.UUID, title: str, now: datetime, doc: str
    ) -> tuple[uuid.UUID | None, str | None]:
        from delve.projects import FileNew, ProjectError

        name = f"Átadó – {title} – {now.astimezone().strftime('%Y-%m-%d %H%M')}.md"
        try:
            out = await self._projects.add_file(
                project_id, FileNew(name=name, mime="text/markdown", data=doc.encode()), by=BY
            )
        except ProjectError as exc:
            log.warning("handoff not stored in the project", extra={"code": exc.code})
            return None, f"project: {exc.code}"
        return uuid.UUID(out["id"]), None

    async def _folder(self) -> uuid.UUID:
        async with self._sm() as s:
            row = await s.get(SystemState, FOLDER_KEY)
        stored = row.value.get("id") if row is not None else None
        fid = uuid.UUID(stored) if isinstance(stored, str) else FOLDER_ID
        if await self._notes.ensure_folder(fid, FOLDER_NAME, by=BY):
            if stored is None:
                await self._remember_folder(fid)
            return fid
        from delve.notes import uuid7  # the user deleted it: another one

        fid = uuid7()
        await self._notes.ensure_folder(fid, FOLDER_NAME, by=BY)
        await self._remember_folder(fid)
        return fid

    async def _remember_folder(self, fid: uuid.UUID) -> None:
        async with self._sm() as s:
            stmt = insert(SystemState).values(
                key=FOLDER_KEY, value={"id": str(fid)}, updated_at=self._now()
            )
            await s.execute(
                stmt.on_conflict_do_update(
                    index_elements=["key"],
                    set_={"value": stmt.excluded.value, "updated_at": stmt.excluded.updated_at},
                )
            )
            await s.commit()

    async def _to_notes(self, title: str, doc: str) -> tuple[uuid.UUID | None, str | None]:
        if self._notes is None:
            return None, "notes: not available"
        from delve.notes import BODY_MAX_BYTES, NoteNew, NotesError, uuid7

        body = doc
        while len(body.encode("utf-8")) > BODY_MAX_BYTES:  # a handoff never is; be safe
            body = body[: int(len(body) * 0.9)]
        try:
            fid = await self._folder()
            out, _ = await self._notes.create(
                NoteNew(id=uuid7(), body=body, title=f"Átadó – {title}", folder_id=fid), by=BY
            )
        except NotesError as exc:
            log.warning("handoff not stored in Notes", extra={"code": exc.code})
            return None, f"notes: {exc.code}"
        return uuid.UUID(out["id"]), None
