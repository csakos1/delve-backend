"""FastAPI application factory."""

from __future__ import annotations

import asyncio
import logging
import platform
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from delve import API_REVISION, REVISION, __version__
from delve.actions import ActionService, BootReport, powering_off
from delve.alerts import AlertService, Thresholds
from delve.api import actions as actions_api
from delve.api import alerts as alerts_api
from delve.api import attachments as attachments_api
from delve.api import devices, rest, ws
from delve.api import handoffs as handoffs_api
from delve.api import inbox as inbox_api
from delve.api import jobs as jobs_api
from delve.api import machine as machine_api
from delve.api import mirror as mirror_api
from delve.api import news as news_api
from delve.api import notes as notes_api
from delve.api import persona as persona_api
from delve.api import projects as projects_api
from delve.api import schedules as schedules_api
from delve.api import stats as stats_api
from delve.api import stt as stt_api
from delve.api import system as system_api
from delve.api import timeline as timeline_api
from delve.api import tts as tts_api
from delve.api import wake as wake_api
from delve.api import watches as watches_api
from delve.attachments import AttachmentStore
from delve.brief import BriefService
from delve.cards.ingest import CardIngester
from delve.config import Settings, get_settings
from delve.db.session import make_engine, make_sessionmaker, ping
from delve.events import EventHub
from delve.handoffs import HandoffService
from delve.hermes.client import HermesClient, ThinkingRoute
from delve.inbox import InboxService
from delve.jobs import JobsService
from delve.llama import LlamaClient
from delve.machine import MachineService
from delve.mirror import MirrorService
from delve.news import NewsService
from delve.notes import NotesService
from delve.persona import PersonaStore
from delve.projects import ProjectService
from delve.push import Presence, build_push
from delve.runs.approvals import ApprovalService
from delve.runs.manager import RunManager, Timing
from delve.schedules import ScheduleService
from delve.stats import StatsService
from delve.stt import Fixes, SpeechService, SttClient
from delve.system import HelperClient, SystemService
from delve.timeline import TimelineService
from delve.tts import TtsClient, VoiceService
from delve.waker import WakerClient
from delve.watches import WatchService

log = logging.getLogger("delve.app")


def create_app(
    settings: Settings | None = None,
    *,
    hermes_transport: httpx.AsyncBaseTransport | None = None,
    llama_transport: httpx.AsyncBaseTransport | None = None,
    run_worker: bool = True,
    timing: Timing | None = None,
    push_transport: httpx.AsyncBaseTransport | None = None,
    system_options: dict[str, float] | None = None,
    wake_transport: httpx.AsyncBaseTransport | None = None,
) -> FastAPI:
    """`hermes_transport`, `llama_transport`, `run_worker`, `timing`, `push_transport`,
    `system_options` (SystemService timings) and `wake_transport` exist for tests."""
    settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        engine = make_engine(settings.database_url, connect_timeout_s=settings.db_connect_timeout_s)
        sessionmaker = make_sessionmaker(engine)
        hermes = HermesClient(
            settings.hermes_base_url,
            settings.hermes_api_key.get_secret_value(),
            ThinkingRoute(settings.hermes_think_provider, settings.hermes_think_model),
            transport=hermes_transport,
        )
        llama = LlamaClient(settings.llama_base_url, transport=llama_transport)
        hub = EventHub(validate=True)
        attachments = AttachmentStore(
            sessionmaker,
            images_dir=settings.attachments_dir,
            inbox_dir=settings.inbox_dir,
            retention_days=settings.attachment_retention_days,
        )
        app.state.attachments = attachments
        manager = RunManager(
            sessionmaker,
            hermes,
            hub,
            timing=timing,
            approval_timeout_s=settings.hermes_approval_timeout_s,
            expected_version=settings.hermes_expected_version,
            llama=llama,
            attachments=attachments,
            agent_context=settings.agent_context,
            persona=app.state.persona.block,
        )
        app.state.engine, app.state.sessionmaker = engine, sessionmaker
        app.state.hermes, app.state.hub, app.state.run_manager = hermes, hub, manager
        app.state.approvals = ApprovalService(sessionmaker, hermes, hub, manager)
        push = build_push(
            sessionmaker,
            app.state.presence,
            service_account_file=settings.fcm_service_account_file,
            project_id=settings.fcm_project_id,
            run_done_min_s=settings.push_run_done_min_s,
            transport=push_transport,
        )
        hub.add_listener(push.listener)
        app.state.push = push
        await push.start()
        helper = HelperClient(settings.helper_socket)
        watches = WatchService(
            sessionmaker,
            hub,
            helper,
            llama,
            notify=push.watch,
            wake=manager.wake,
            reconcile_s=settings.watch_reconcile_s,
            judge_timeout_s=settings.watch_judge_timeout_s,
            hit_retention_days=settings.watch_hit_retention_days,
            reject_retention_days=settings.watch_reject_retention_days,
        )
        app.state.watches = watches
        ingester = CardIngester(
            sessionmaker,
            hub,
            settings.cards_path,
            poll_s=settings.cards_poll_s,
            processors=[watches.apply],
        )
        app.state.card_ingester = ingester
        system = SystemService(
            sessionmaker,
            manager,
            hub,
            hermes,
            llama,
            helper,
            start_wait_s=settings.llama_start_wait_s,
            switch_restarts=settings.llama_switch_restarts,
            notify_switch=push.model_switch,
            **(system_options or {}),
        )
        manager.active_model = system.active_model
        app.state.system = system
        app.state.tts.llama_busy = system.llama_busy
        system.before_start = app.state.tts.before_llama_start
        machine = MachineService(
            hub,
            helper,
            units_s=settings.machine_poll_s,
            disks_s=settings.machine_poll_s * 5,
            errors_s=settings.machine_poll_s * 5,
        )
        app.state.machine = machine
        brief = BriefService(sessionmaker, hub, helper, system, machine)
        schedules = ScheduleService(
            sessionmaker,
            manager,
            hub,
            brief,
            tick_s=settings.schedule_tick_s,
            catchup_s=settings.schedule_catchup_s,
        )
        app.state.schedules = schedules
        stats = StatsService(
            sessionmaker,
            helper,
            sample_s=settings.stats_sample_s,
            gpu_retention_days=settings.gpu_retention_days,
            push_log_retention_days=settings.push_log_retention_days,
        )
        app.state.stats = stats
        news = NewsService(
            sessionmaker,
            hub,
            news_dir=settings.news_dir,
            batch_dir=settings.news_batch_dir,
            poll_s=settings.news_poll_s,
            retention_days=settings.news_retention_days,
            llama=llama,
            notify=push.news,
            idle_s=settings.news_idle_s,
            call_timeout_s=settings.news_call_timeout_s,
            helper=helper,
        )
        app.state.news = news
        app.state.inbox = InboxService(sessionmaker, hub, switch=lambda: system.switch)
        notes = NotesService(
            sessionmaker,
            hub,
            mirror_dir=settings.notes_dir,
            events_path=settings.notes_events_path,
            poll_s=settings.notes_poll_s,
            trash_days=settings.notes_trash_days,
            keep_days=settings.notes_keep_days,
        )
        app.state.notes = notes
        projects = ProjectService(
            sessionmaker,
            hub,
            root=settings.projects_dir,
            events_path=settings.projects_events_path,
            poll_s=settings.projects_poll_s,
        )
        app.state.projects = projects
        manager.projects = projects
        handoffs = HandoffService(
            sessionmaker,
            hub,
            llama,
            notes=notes,
            projects=projects,
            active_model=system.active_model,
            context=settings.agent_context,
            call_timeout_s=settings.handoff_call_timeout_s,
            notify=push.handoff,
            presets=system.listing,
            avoid=settings.handoff_avoid.split(","),
            wake=manager.wake,
        )
        app.state.handoffs = handoffs
        manager.handoffs = handoffs
        jobs = JobsService(sessionmaker, hub, push=push.terminal)
        app.state.jobs = jobs
        timeline = TimelineService(
            sessionmaker,
            hub,
            helper,
            poll_s=settings.timeline_poll_s,
            retention_days=settings.timeline_retention_days,
            backfill_days=settings.timeline_backfill_days,
            llama_unit=settings.llama_unit,
        )
        app.state.timeline = timeline
        if settings.timeline_poll_s > 0:
            machine.on_units = timeline.units
            system.on_llama = timeline.llama
            schedules.on_missed = timeline.missed
            hub.add_listener(timeline.listener)
        alerts = AlertService(
            sessionmaker,
            hub,
            machine=machine,
            system=system,
            incidents=timeline if settings.timeline_poll_s > 0 else None,
            eval_s=settings.alerts_eval_s,
            thresholds=Thresholds(
                gpu_warn_c=settings.alert_gpu_warn_c,
                gpu_alert_c=settings.alert_gpu_alert_c,
                down_after_s=settings.alert_down_after_s,
                runs_failed=settings.alert_runs_failed,
                push_failing_s=settings.alert_push_failing_s,
                llama_unit=settings.llama_unit,
                hermes_unit=settings.hermes_unit,
            ),
            retention_days=settings.timeline_retention_days,
            notify=push.alert,
            record=timeline.record,
        )
        app.state.alerts = alerts
        if settings.alerts_eval_s > 0:
            brief.alerts = alerts

        async def running_jobs() -> int:
            return len((await jobs.view())["data"])

        waker: WakerClient | None = None
        if settings.wake_url is not None and settings.wake_token is not None:
            token = settings.wake_token.get_secret_value()
            waker = WakerClient(settings.wake_url, token, transport=wake_transport)
        app.state.actions = ActionService(
            sessionmaker, hub, helper, manager, hermes, machine=machine, jobs=running_jobs,
            write=timeline.write, waker=waker, power=push.power,
        )  # fmt: skip
        boot_report = BootReport(
            sessionmaker, helper, llama, hermes,
            llama_wanted=lambda: system.intent != "stopped", write=timeline.write,
            notify=push.boot, waker=waker, wait_s=settings.boot_report_wait_s,
        )  # fmt: skip

        async def side_work() -> bool:
            """Between runs: a step of a handoff first (the user asked for it - 2766), then a
            watcher's verdict (it may be a hit), then News."""
            return await handoffs.work() or await watches.judge_one() or await news.work()

        manager.side_work = side_work
        if run_worker:
            await system.start()  # before the worker: a held queue must not start a run
            await manager.start()
            await ingester.start()
            await schedules.start()
            await stats.start()
            await attachments.start()
            await watches.start()
            await news.start()
            await notes.start()
            await projects.start()
            await jobs.start()
            await machine.start()
            await timeline.start()
            await alerts.start()
            await boot_report.start()
        log.info(
            "startup",
            extra={"version": __version__, "bind": settings.bind, "push": push.fcm is not None},
        )
        try:
            yield
        finally:
            app.state.mirror.close()  # first: a waiting poll of the agent ends here
            # W2: the system powering off from elsewhere - the phones' widget learns now
            try:
                told = app.state.actions.told_down
                if push.fcm is not None and not told and await powering_off():
                    sent = await push.power_now(at=datetime.now(UTC).isoformat())
                    log.info("powering off: the power push", extra={"sent": sent})
            except Exception:
                log.exception("powering off: no power push")
            await boot_report.close()
            await app.state.actions.close()
            await alerts.close()
            await timeline.close()
            await machine.close()
            await jobs.close()
            await projects.close()
            await notes.close()
            await news.close()
            await watches.close()
            await attachments.close()
            await stats.close()
            await schedules.close()
            await ingester.close()
            await system.close()
            await app.state.tts.close()
            await manager.close()
            await push.close()
            await hermes.aclose()
            await llama.aclose()
            if waker is not None:
                await waker.aclose()
            await engine.dispose()
            log.info("shutdown")

    app = FastAPI(
        title="Delve backend",
        version=__version__,
        lifespan=lifespan,
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
    )
    app.state.settings = settings
    app.state.pairing_limiter = devices.FailureLimiter()
    app.state.presence = Presence()
    app.state.mirror = MirrorService()
    app.state.persona = PersonaStore(settings.persona_dir)
    app.state.stt = SpeechService(
        SttClient(settings.stt_socket), Fixes(settings.stt_fixes), max_s=settings.stt_max_s
    )
    app.state.tts = VoiceService(
        TtsClient(settings.tts_socket),
        Fixes(settings.tts_say, label="tts say", logger=logging.getLogger("delve.tts")),
        read_max=settings.tts_read_max,
    )
    app.include_router(rest.router)
    app.include_router(devices.router)
    app.include_router(system_api.router)
    app.include_router(schedules_api.router)
    app.include_router(stats_api.router)
    app.include_router(attachments_api.router)
    app.include_router(watches_api.router)
    app.include_router(mirror_api.router)
    app.include_router(persona_api.router)
    app.include_router(notes_api.router)
    app.include_router(projects_api.router)
    app.include_router(handoffs_api.router)
    app.include_router(news_api.router)
    app.include_router(inbox_api.router)
    app.include_router(jobs_api.router)
    app.include_router(machine_api.router)
    app.include_router(timeline_api.router)
    app.include_router(alerts_api.router)
    app.include_router(actions_api.router)
    app.include_router(stt_api.router)
    app.include_router(tts_api.router)
    app.include_router(wake_api.router)
    app.include_router(ws.router)

    @app.get("/api/v1/health")
    async def health(request: Request) -> JSONResponse:
        checks: dict[str, Any] = {}
        try:
            async with asyncio.timeout(settings.db_connect_timeout_s + 1):
                await ping(request.app.state.engine)
            checks["db"] = {"ok": True}
        except Exception as exc:  # report, never raise from a health probe
            checks["db"] = {"ok": False, "error": type(exc).__name__}
        ok = all(c["ok"] for c in checks.values())
        return JSONResponse(
            {"status": "ok" if ok else "degraded", "checks": checks},
            status_code=200 if ok else 503,
        )

    @app.get("/api/v1/meta")
    async def meta() -> dict[str, Any]:
        return {
            "server_version": __version__,
            "api_revision": API_REVISION,
            "revision": REVISION,
            "python": platform.python_version(),
            "hermes_expected_version": settings.hermes_expected_version,
            "approval_timeout_s": settings.hermes_approval_timeout_s,
            "stt_max_s": settings.stt_max_s,
            "tts": app.state.tts.available(),
        }

    return app


def app_factory() -> FastAPI:
    """Entry point for `uvicorn --factory delve.app:app_factory`."""
    return create_app()
