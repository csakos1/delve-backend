"""The app-facing contract as one JSON document: `docs/contract.json`.

    python -m delve.contract > docs/contract.json

A test fails when the committed file differs from what this produces, so every change a
client can see shows up as a diff of that file (and should bump `API_REVISION`). The app
repository keeps a copy and checks its models against it.
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from delve import API_REVISION, protocol
from delve.actions import action_entry, action_out, boot_report_entry, last_out
from delve.alerts import alert_out, firing_entry
from delve.api.wake import wake_out
from delve.attachments import attachment_out
from delve.brief import brief_payload
from delve.db.models import (
    Alert,
    Approval,
    Attachment,
    Card,
    Conversation,
    Message,
    NewsItem,
    NewsSource,
    NewsTopic,
    Note,
    NoteFolder,
    Project,
    ProjectFile,
    ProjectMemory,
    Run,
    Schedule,
    TimelineEvent,
    ToolStep,
    Watch,
    WatchItem,
)
from delve.inbox import item_out as inbox_item_out
from delve.jobs import Job, job_out
from delve.jobs import settings_out as jobs_settings_out
from delve.llama import Props
from delve.machine import (
    disk_out,
    disks_out,
    errors_out,
    failed_out,
    filesystem_out,
    group_out,
    log_out,
    machine_out,
    units_out,
    watched_out,
)
from delve.mirror import mirror_out
from delve.news import item_out as news_item_out
from delve.news import other_out as news_other_out
from delve.news import settings_out as news_settings_out
from delve.news import source_out as news_source_out
from delve.news import topic_out as news_topic_out
from delve.notes import DEFAULT_FOLDER_ID, folder_out, folder_stat_out, note_out
from delve.persona import Persona, Section, Topic, persona_out, section_out, topic_out
from delve.projects import file_out, memory_out, project_out
from delve.projects.block import general_context
from delve.schedules import schedule_out, schedule_run_out
from delve.screen import parse_context
from delve.serialize import (
    approval_out,
    card_out,
    conversation_out,
    message_out,
    run_out,
    step_out,
)
from delve.speech_text import Plan, plan_out
from delve.stats import GpuBucket, RunRow, stats_out
from delve.stt import Transcript, stt_out
from delve.system import Parts, gpu_out, hermes_issues, model_out, switch_out, system_out
from delve.timeline import (
    Entry,
    boot_entry,
    event_out,
    incident_entry,
    llama_entry,
    missed_entry,
    packages_entry,
    run_entry,
    start_entry,
    unit_entry,
)
from delve.watches import item_out, watch_out

_T = datetime(2026, 1, 1, tzinfo=UTC)


def _keys(value: Any) -> Any:
    """The key structure of a serializer's output: `true` for a value, nested objects
    expanded. Values may be null; the README says which."""
    if isinstance(value, dict):
        return {k: _keys(v) for k, v in sorted(value.items())}
    return True


def shapes() -> dict[str, Any]:
    conv = Conversation(
        id="c", title="t", created_at=_T, updated_at=_T, archived=False, thinking=False,
        origin="app", last_run_id=None, context_tokens=1, context_max=2,
        context_measured_at=_T, tokens_in=0, tokens_out=0, tokens_cache_read=0, preview="p",
    )  # fmt: skip
    msg = Message(id=1, conversation_id="c", run_id="r", role="user", content="", created_at=_T)
    att = Attachment(id=uuid.UUID(int=2), kind="image", mime="image/jpeg", filename="f.jpg",
                     size_bytes=1, sha256="0", message_id=1, created_at=_T)  # fmt: skip
    run = Run(run_id="r", conversation_id="c", status="queued", thinking=False, origin="app")
    appr = Approval(request_id="a", run_id="r", conversation_id="c", command="", status="pending",
                    action_class="other", created_at=_T)  # fmt: skip
    step = ToolStep(id=1, run_id="r", tool="terminal", status="running")
    screen = parse_context({"kind": "screen", "text": "t", "truncated": False, "app": "a",
                            "package": "p", "url": "https://x.example/",
                            "at": "2026-12-01T18:40:00+01:00"})  # fmt: skip
    card = Card(id="k", v=1, type="water", severity="info", ts=_T, origin="script",
                payload={}, received_at=_T)  # fmt: skip
    system = _keys(
        system_out(
            Parts(checked_at=_T, hermes_ok=True, props=Props("m", "q", 1, 1),
                  llama_unit={"active_state": "active"}, llama_healthy=True, gpus=[])
        )
    )  # fmt: skip
    system["hermes"]["issues"] = "hermes_issue[]"
    system["gpus"] = "gpu[]|null"
    system["llama"]["models"] = "llama_model[]|null"
    system["llama"]["switch"] = "llama_switch|null"
    issue = hermes_issues({"readiness": {"checks": {"disk": {"status": "degraded"}}}})[0]
    sched = Schedule(
        id=uuid.UUID(int=1), kind="prompt", name="n", cron="30 7 * * *", prompt="p",
        conversation_mode="new", thinking=False, enabled=True, created_at=_T, updated_at=_T,
    )  # fmt: skip
    brief = brief_payload(
        now=_T, host={"uptime_s": 1, "booted_at": 1},
        incidents=[{"id": "i", "state": "detected"}],
        updates=card, water=card,
        system={"llama": {"status": "running"}, "hermes": {"status": "ok"}},
        machine=_machine(),
        alerts={"firing": 1, "items": [{"rule": "r", "severity": "warn", "title": "t"}]},
    )  # fmt: skip
    watch = Watch(slug="s", name="n", source="page", url="https://x.example/", filters={},
                  stop_after_hit=False, schedule="every 4h", def_hash="0", defined_at=_T,
                  errors_in_row=0, updated_at=_T)  # fmt: skip
    witem = WatchItem(id=1, slug="s", item_id="i", card_id="k", title="t",
                      url="https://x.example/a", reserved=False, verdict="match", notify=True,
                      seen_at=_T)  # fmt: skip
    nitem = NewsItem(id=1, key="k", kind="feed", title="t", url="https://x.example/a",
                     seen_at=_T, gn=False, norm_title="t")  # fmt: skip
    ntopic = NewsTopic(id="t", name="n", description="", position=0, enabled=True)
    nsource = NewsSource(id="s", topic_id="t", url="https://x.example/rss", kind="feed",
                         window_h=48, every_min=60, enabled=True, origin="import",
                         errors_in_row=0)  # fmt: skip
    watch_keys = _keys(watch_out(watch))
    for k in ("include", "any", "exclude"):
        watch_keys[k] = "string[]"
    brief_keys = _keys(brief)
    brief_keys["water"] = {k: True for k in sorted(brief["water"])} if brief["water"] else True
    brief_keys["incidents"] = "brief_incident[]"
    brief_keys["missing"] = "string[]"
    for k in ("units_down", "units_failed", "error_sources"):
        brief_keys["machine"][k] = "string[]"
    brief_keys["machine"]["disks"] = "brief_disk[]"
    brief_keys["alerts"]["items"] = "brief_alert[]"
    return {
        "conversation": _keys(conversation_out(conv)),
        "message": {
            **_keys(message_out(msg)),
            "attachments": "attachment[]",
            "context": "message_context|null",
        },
        # V2b: chat.send's `context` as kept on the user message (kind: screen; app,
        # package, url and at only when given)
        "message_context": _keys(screen),
        # B6: POST /api/v1/attachments and each message's `attachments`
        "attachment": _keys(attachment_out(att)),
        # V3a: POST /api/v1/stt
        "stt_result": _keys(stt_out(Transcript(text="t", seconds=1.0, ms=1))),
        # V3c: POST /api/v1/tts/prepare (segments: string[], the text of POST /api/v1/tts
        # one by one; cut: the last segment says the rest is on the screen)
        "tts_plan": _keys(plan_out(Plan(segments=["s"], cut=False))),
        "run": _keys(run_out(run)),
        "open_run": _keys({**run_out(run), "position": 0}),
        "approval": _keys(approval_out(appr)),
        "tool_step": {**_keys(step_out(step)), "approval": "approval|null"},
        # payload: per type, plan 5 (water: station, level_cm, measured_at, …)
        "card": {**_keys(card_out(card)), "payload": "object"},
        # B3: GET /api/v1/system and the system.updated event
        "system": system,
        "gpu": _keys(gpu_out({})),
        # M: the model presets of llama-server (reason: no_model|model_missing|
        # mmproj_missing|no_context|context_below_64k; thinking: toggle|always|none) and
        # the switch in progress or the one that failed (state: switching|failed|down)
        "llama_model": _keys(model_out({"name": "n"}, None)),
        "llama_switch": _keys(switch_out("switching", src="a", to="b", by="d", at="t")),
        "hermes_issue": _keys(issue),
        # B4: GET /api/v1/schedules items, schedule.updated
        "schedule": _keys(schedule_out(sched)),
        # API 22: GET /api/v1/schedules/{id}/runs -> {data: [schedule_run], next_before}
        # (newest first; the brief has none; conversation_title: null without a title)
        "schedule_run": _keys(schedule_run_out(run)),
        # B4: the `payload` of a `brief` card (water: null when there was no reading)
        "brief_payload": brief_keys,
        "brief_incident": _keys(brief["incidents"][0]),
        # C1 (API 26): `machine` of the brief is null when the helper could not be asked
        # ("machine" is in `missing` then); reasons: as machine_disk
        "brief_disk": {**_keys(brief["machine"]["disks"][0]), "reasons": "string[]"},
        # C3 (API 28): `alerts` of the brief - the alerts firing when it was written (null
        # without the alert service); severity: warn | alert
        "brief_alert": _keys(brief["alerts"]["items"][0]),
        # B5: GET /api/v1/stats (points: one per bucket, v null without data)
        "stats": _stats_keys(),
        "stats_series": _keys({k: v for k, v in _stats()["generation"].items() if k != "points"})
        | {"points": "stats_point[]"},
        "stats_point": _keys(_stats()["generation"]["points"][0]),
        "stats_day": _keys(_stats()["tokens_per_day"]["days"][0]),
        # W2: GET /api/v1/watches items, watch.updated (state: active|paused|unknown|deleted)
        "watch": watch_keys,
        # W2: GET /api/v1/watches/{slug}/items, watch.item
        # (verdict: pending|match|reject|mechanical|error)
        "watch_item": _keys(item_out(witem)),
        # DA2: GET /api/v1/mirror, and beside `accepted` in POST /api/v1/mirror/phone
        "mirror": _keys(mirror_out(connected=True, seen_s=1.0)),
        # P1: GET /api/v1/persona, and the answer of its PUT and DELETE routes
        # (revision: null without a profile)
        "persona": {
            **_keys(persona_out(Persona(), Path("/p"))),
            "sections": "persona_section[]",
            "topics": "persona_topic[]",
        },
        "persona_section": _keys(section_out(Section("t", "x"))),
        "persona_topic": _keys(topic_out(Topic("n", "t", "s", "x"))),
        # N1: GET /api/v1/news/items (and each `top` of GET /api/v1/news); kind: feed|release;
        # sources: how many feeds carried the story; releases: null, or [{tag, url,
        # published_at}] for a release row; score .. summary_hu: null until scored /
        # summarised; text_state: null|queued|ok|failed (N1c, API 16); original_url: the
        # publisher's address once a Google News link is resolved, else url;
        # feedback: more|less|null; summary_basis: text|excerpt|null - excerpt: written from
        # the feed's excerpt, no article came (N4b, API 24); text_publisher: the publisher
        # of the text when it is a merged item's article, else null (N4b, API 24)
        "news_item": {**_keys(news_item_out(nitem)), "releases": "news_release[]|null"},
        "news_release": _keys({"tag": "t", "url": "u", "published_at": "p"}),
        # N1: GET /api/v1/news/items/{id}, its PATCH and POST .../text (N1c, API 16): text
        # the extracted article (paragraphs split by blank lines) when text_state is ok;
        # text_error the collector's reason when failed (robots, no_text, unresolved,
        # http_403, timeout, ...)
        "news_story": {
            **_keys(news_item_out(nitem)),
            "releases": "news_release[]|null",
            "others": "news_other[]",
            "text": "string|null",
            "text_at": "string|null",
            "text_now": True,
            "text_error": "string|null",
        },
        "news_other": _keys(news_other_out(nitem)),
        # N2 (API 17): GET /api/v1/news/sections -> {data: [news_section]}: of the topic's
        # stories scored 5 or more count = last day, week = last 7 days (API 18), new =
        # unread of the last day (API 18), must = scored 9 of the last day (API 32); top =
        # the best 3 of the last day
        "news_section": {
            **_keys({"topic": "t", "name": "n", "count": 0, "week": 0, "new": 0, "must": 0}),
            "top": "news_item[]",
        },
        # N1: GET /api/v1/news (state: empty|ok)
        "news_digest": {
            "top": "news_item[]",
            "new": True,
            "updated_at": True,
            "state": True,
            "sources": True,
            "failing": True,
            "weekly": "{count}|null",
        },
        "news_topic": _keys(news_topic_out(ntopic)),
        # last_status: ok|not_modified|skipped|error|null; origin: import|app|agent
        "news_source": _keys(news_source_out(nsource)),
        "news_settings": _keys(news_settings_out(None)),
        # I0 (API 23): GET /api/v1/inbox and the answer of POST /api/v1/inbox/done and
        # .../undo -> {data: [inbox_item], done: [inbox_item + done_at], open, approvals,
        # updated_at}. kind: approval|late_approval|watch_hit|must_read|feed_failing|
        # switch_failed|schedule_failed; id: "<kind>:<ref>"; the thing itself is under its
        # own key (approval, hit: watch_item, story: news_item, feed: news_source, switch:
        # llama_switch, schedule), the others are null; source: null when unknown
        "inbox_item": {
            **_keys(inbox_item_out("approval", "a", _T, title="t", source="s")),
            "approval": "approval|null",
            "hit": "watch_item|null",
            "story": "news_item|null",
            "feed": "news_source|null",
            "switch": "llama_switch|null",
            "schedule": "schedule|null",
        },
        "inbox": {
            "data": "inbox_item[]",
            "done": "inbox_item[]",
            "open": True,
            "approvals": True,
            "updated_at": True,
        },
        # T6 (API 25): GET /api/v1/jobs -> {data: [job], updated_at}: the commands running
        # in the operator's terminals for at least show_after_s seconds. command: null when
        # typed with a leading space; session, window: null outside tmux; done, total,
        # note, progress_at: null until the command says how far it is (delve-progress);
        # eta_at: null without a total or a pace
        "job": _keys(job_out(Job("i", "c", "s", "w", "t", "y", "d", started=1.0, seen=1.0))),
        # GET and PATCH /api/v1/jobs/settings (seconds: 10..600)
        "jobs_settings": _keys(jobs_settings_out(None)),
        **_machine_shapes(),
        **_timeline_shapes(),
        **_action_shapes(),
        # W1 (API 33): GET /api/v1/wake -> the device that wakes this machine (delve-infra
        # D-69): url (https://<its tailnet name>) and its bearer token, for the app to keep
        # and use when the machine does not answer; 404 not_configured without one
        "wake": _keys(wake_out("https://w.example", "t")),
        **_alert_shapes(),
        **_notes_shapes(),
        **_projects_shapes(),
        **_handoffs_shapes(),
        "stats_gpu": {
            **_keys({"index": 0, "name": "n"}),
            "power": "stats_series",
            "temp": "stats_series",
        },
    }


_BTRFS = {"devices": ["sda1"], "data": {}, "metadata": {}, "errors": {"read_errs": 0}}
_DISK = {"name": "sda", "transport": "sata", "mounted": True, "smart": {"pending": 1}}


def _machine() -> dict[str, Any]:
    units = units_out({"scopes": [{"scope": "system"}]}, None, 1.0)
    disks = disks_out(
        {"filesystems": [{"source": "/dev/sda1", "mount": "/"}], "btrfs": [_BTRFS],
         "disks": [_DISK]}, None, 1.0,
    )  # fmt: skip
    return machine_out(units, disks, errors_out({"groups": [{"source": "s"}]}, None, 1.0))


def _machine_shapes() -> dict[str, Any]:
    """C1 (API 26). state: ok | warn | alert | unknown everywhere. GET /api/v1/machine ->
    machine; `machine.state` is the worse of units and disks - the journal's errors and
    a disk without a mounted file system (counted in disks.unused_attention) never
    change it. error: null, or why the helper did not answer for that part
    ("unknown_verb": a helper older than this API)."""
    view = _keys(_machine())
    view["units"]["scopes"] = "machine_scope[]"
    view["disks"]["filesystems"] = "machine_filesystem[]"
    view["disks"]["disks"] = "machine_disk[]"
    view["errors"]["top"] = "machine_error_top[]"
    scope = _keys(_machine()["units"]["scopes"][0])
    scope.update(failed="machine_failed_unit[]", watched="machine_unit[]")
    fs = _keys(filesystem_out({"source": "/dev/sda1", "mount": "/"}, [_BTRFS]))
    # mounts: every mount point of the device (btrfs subvolumes); btrfs: null for another
    # file system; reasons: space_low | space_critical | btrfs_errors | metadata_low
    fs.update(mounts="string[]", reasons="string[]")
    disk = _keys(disk_out(_DISK))
    # reasons: dead | no_smart | unreadable | smart_failed | critical_warning | spare_low |
    # worn_out | wear_high | pending_sectors | uncorrectable | reallocated | read_errors |
    # hot; smart: null until delve-smart.service ran
    disk["reasons"] = "string[]"
    errors = _keys(errors_out({}, None, 1.0, groups=True))
    errors["data"] = "machine_error[]"
    log = _keys(log_out({"scope": "system", "unit": "u", "lines": [{"at": 1}]}))
    log["lines"] = "machine_log_line[]"
    return {
        "machine": view,
        # scope: system | operator (the llama user's units) | agent
        "machine_scope": scope,
        # a watched unit; since: active since, or inactive since when it is not up
        "machine_unit": _keys(watched_out({"unit": "u"})),
        "machine_failed_unit": _keys(failed_out({"unit": "u"})),
        "machine_filesystem": fs,
        "machine_disk": disk,
        "machine_error_top": _keys(_machine()["errors"]["top"][0]),
        # GET /api/v1/machine/errors -> the same counts with `data` instead of `top`
        "machine_errors": errors,
        "machine_error": _keys(group_out({})),
        # GET /api/v1/machine/logs?scope=&unit= (a watched or failed unit; else 404)
        "machine_log": log,
        "machine_log_line": _keys(log_out({"lines": [{"at": 1}]})["lines"][0]),
    }


def _timeline_shapes() -> dict[str, Any]:
    """C2 (API 27). GET /api/v1/timeline?limit=&before=&category= -> timeline: the rows
    newest first by `at`; `before`: the id of the last row shown; `more`: older rows
    follow. GET /api/v1/timeline/{id} -> timeline_event with the whole `detail`.
    category: system | llama | runs | packages | incidents | alerts (API 28); severity:
    info | warn | alert;
    title and subtitle are English text written by the backend (subtitle may be null).
    `detail` is the object of the row's kind: boot -> timeline_boot; backend_start ->
    timeline_backend_start; unit_down | unit_up | unit_failed -> timeline_unit; llama_stop
    | llama_start | llama_switch | llama_switch_failed -> timeline_llama; run_failed ->
    timeline_run; schedule_missed -> timeline_schedule; packages -> timeline_packages
    (`packages` only in the single row); incident_opened | incident_closed ->
    timeline_incident; alert_firing | alert_resolved (API 28) -> timeline_alert; action
    (API 32) -> timeline_action; boot_report (API 32) -> timeline_boot_report. A kind an
    app does not know is shown by its title."""

    def detail(entry: Entry | None) -> Any:
        return _keys(entry.detail if entry is not None else {})

    tx = {"started_at": 1, "result": "completed", "upgraded": 1,
          "packages": [{"action": "upgraded", "name": "n"}]}  # fmt: skip
    event = _keys(event_out(TimelineEvent(
        id=1, at=_T, kind="boot", category="system", severity="info", ref="r", title="t",
        detail={},
    )))  # fmt: skip
    event["detail"] = "object"
    packages = detail(packages_entry(tx))
    packages["packages"] = "timeline_package[]"
    return {
        "timeline": {"data": "timeline_event[]", "more": True, "updated_at": True},
        "timeline_event": event,
        "timeline_boot": detail(boot_entry({"boot_id": "b", "booted_at": 1})),
        "timeline_backend_start": detail(start_entry(_T)),
        # scope: system | operator | agent; active, sub, result: systemd's words (null for
        # a failed unit nobody watches, which has `description`); down_s: unit_up only
        "timeline_unit": detail(unit_entry("unit_down", _T, "system", {"unit": "u"})),
        # by: the device's name; model, previous: the presets as shown; error (exited |
        # timeout), down, elapsed_s: llama_switch_failed
        "timeline_llama": detail(llama_entry("llama_stop", _T, by="d")),
        # origin: app | late_approval | schedule | system
        "timeline_run": detail(run_entry(_T, "r", "c", "e")),
        "timeline_schedule": detail(missed_entry({"id": "s", "name": "n"}, _T)),
        # result: completed | failed | interrupted | unfinished; the five counts are whole
        # even where packages_truncated says that not every package is named
        "timeline_packages": packages,
        # action: upgraded | installed | removed | reinstalled | downgraded
        "timeline_package": _keys({"action": "a", "name": "n", "old": None, "new": None}),
        # state: detected | alerted | resolved | closed
        "timeline_incident": detail(incident_entry(_T, {"id": "i"}, "detected")),
        # C4 (API 32): action: one of action.name; by: the device; result: ok | started |
        # failed; error: null unless failed; then the action's own fields as in
        # action_last.detail (pacman_cache: removed, bytes, left; reboot: in_s, already,
        # boot_id, stopped_run; hermes_restart: stopped_run; updates_check, water_level: job;
        # W2, API 34 - poweroff: those of reboot and wake_cancel: ok | failed | null (no
        # waker set up), cancelled: the waker's follow-ups stopped, null unless ok; failed
        # makes the row warn: a wake of the last 2 minutes may start the machine again)
        "timeline_action": detail(action_entry("hermes_restart", _T, "d", "ok")),
        # C4 (API 32): llama_s, hermes_s: seconds from the boot until the backend saw each
        # answer (null: not within waited_s); llama_wanted: false when it was stopped on
        # purpose; failed: the units failed when it looked; asked_by, asked_at: the device
        # that asked for the reboot and when (null for a boot nobody asked for here);
        # W2 (API 34): woken_at, woken_by: when the waker sent the wake this boot followed
        # and the Tailscale login that asked (null: not woken, or a reboot from here)
        "timeline_boot_report": {
            **detail(
                boot_report_entry(
                    _T, "b", _T, llama_s=1.0, llama_wanted=True, hermes_s=1.0, failed=[]
                )
            ),
            "failed": "string[]",
        },
    }


def _action_shapes() -> dict[str, Any]:
    """C4 (API 32). GET /api/v1/actions -> actions: every quick action in a fixed order
    (name: hermes_restart | smart_refresh | pacman_cache | updates_check | water_level |
    reboot | poweroff (W2, API 34)), runs: the active and queued runs (what hermes_restart,
    reboot and poweroff end), jobs: the terminal commands running now (what reboot and
    poweroff end). GET /api/v1/actions/{name} -> action_one (preview: pacman_cache's dry
    run, else null; null too when the helper could not say). POST /api/v1/actions/{name}
    {force?} -> action; 409 run_active | busy (pacman) | going_down (API 34: the other of
    reboot and poweroff is on its way) | in_progress. running: one is under way; last: null
    until it was done once."""
    last = {**_keys(last_out(_T, "d", "ok")), "detail": "object"}
    action = {**_keys(action_out("n", None, running=False)), "last": "action_last|null"}
    return {
        "actions": {
            "data": "action[]",
            "runs": {"active": True, "queued": True},
            "jobs": True,
            "updated_at": True,
        },
        "action": action,
        # result: ok | started (a cron job runs on; SMART until its summary is new) |
        # failed; error: the helper's message when failed; by: the device
        "action_last": last,
        "action_one": {**action, "preview": "action_preview|null"},
        # pacman_cache: what paccache -rk2 would remove now; keep: versions kept per
        # package; busy: pacman runs (the cleanup would be refused)
        "action_preview": _keys({"packages": 0, "bytes": 0, "keep": 2, "busy": False}),
    }


_NOTE_IN = (
    "id", "folder_id", "title", "body", "done", "pinned", "position", "created_at",
    "updated_at", "trashed_at", "purged", "base_body_rev",
)  # fmt: skip


def _notes_shapes() -> dict[str, Any]:
    """J1 (API 35). GET /api/v1/notes/changes?since=&limit= -> notes_changes: the folders
    and notes changed after `since` (a seq; 0: everything live), in their order; seq: the
    cursor for the next call; more: call again at once; reset: the cursor was too old,
    this is everything again (drop what is not in it). POST /api/v1/notes/changes
    {folders: [note_folder_in], notes: [note_in]} (at most 200 each) -> notes_upload: the
    server's rows for them, conflict copies included (conflicts: their ids); 413
    note_too_large (100 KB), 400 invalid_kind | invalid_name | too_many. POST /api/v1/notes
    note_new -> note (201 made, 200 already there: idempotent by id). GET
    /api/v1/notes/folders -> notes_folders: the live folders, the default one first.
    kind: notes | checklist; by: the device's name, "agent" or "cleanup"; a body is a
    Markdown subset (`- [ ] ` / `- [x] ` lines are items); a note's fields follow its
    updated_at (the last write wins), its body its body_rev (base_body_rev: the body_rev
    the client's body started from; another one leaves a conflict copy); trashed_at: in
    the Trash; purged: gone for good (title and body empty); deleted: a folder's
    tombstone. The default folder's id is 00000000-0000-0000-0000-000000000001."""
    folder = NoteFolder(
        id=DEFAULT_FOLDER_ID, name="n", kind="notes", position=0, is_default=True, rev=1,
        seq=1, updated_at=_T, updated_by="d",
    )  # fmt: skip
    note = Note(
        id=uuid.UUID(int=3), folder_id=DEFAULT_FOLDER_ID, title="t", body="b", done=False,
        pinned=False, position=0, rev=1, body_rev=1, seq=1, created_at=_T, updated_at=_T,
        updated_by="d", purged=False,
    )  # fmt: skip
    return {
        "notes_changes": {
            "folders": "note_folder[]",
            "notes": "note[]",
            "seq": True,
            "more": True,
            "reset": True,
        },
        "notes_upload": {
            "folders": "note_folder[]",
            "notes": "note[]",
            "conflicts": "string[]",
            "seq": True,
        },
        "notes_folders": {"data": "note_folder_stat[]", "seq": True, "updated_at": True},
        "note_folder": _keys(folder_out(folder)),
        # open: a checklist folder's tasks not done, a notes folder's unchecked items
        "note_folder_stat": _keys(folder_stat_out(folder, 0, 0)),
        "note": _keys(note_out(note)),
        "note_folder_in": _keys(
            {"id": 1, "name": 1, "kind": 1, "position": 1, "updated_at": 1, "deleted": 1}
        ),
        "note_in": _keys(dict.fromkeys(_NOTE_IN, 1)),
        "note_new": _keys({"id": 1, "body": 1, "title": 1, "folder_id": 1, "created_at": 1}),
    }


def _projects_shapes() -> dict[str, Any]:
    """PR1 (API 36). GET /api/v1/projects?archived= -> projects (in their order; counts:
    chats, memory = accepted entries, proposals, files, bytes, last_active_at = the newest
    chat's updated_at or null). POST /api/v1/projects project_in (name required; id: the
    client's, so a retry is harmless: 201 made, 200 there) -> project; GET
    /api/v1/projects/{id} -> project_detail (memory in every state by number, files, the
    200 newest chats); PATCH -> project (archived: true hides it, false restores it; null
    clears icon, color, default_preset, default_general_model, notes_folder_id,
    machine_path); DELETE -> project_deleted (its memory and files go; chats: how many chats
    are now without a project). default_kind: agent | general | code; machine_path, a
    link's path: absolute or ~/... (400 invalid_path).
    Memory: GET .../memory?state=a,b -> {data: [project_memory]}; POST .../memory
    project_memory_in -> 201 project_memory (state accepted: the user's own; proposed: a
    proposal, source handoff - accepted at once when the project's auto_accept_handoffs;
    closes_id: a proposal to close that accepted entry); PATCH .../memory/{id}
    project_memory_patch (state: proposed -> accepted | rejected, rejected -> accepted,
    accepted -> closed with closed_note, closed -> accepted; else 409 invalid_transition;
    accepting a proposal with closes_id closes that entry, its text the note); DELETE ->
    204. kind: fact | decision | open | preference | todo; state: proposed | accepted |
    rejected | closed; source: user | agent | handoff | digest; no: the entry's number in
    the project (#1, #2, ...); by: the device's name or "agent".
    Files: GET .../files -> {data: [project_file]}; POST .../files?filename=&cloud=&always=
    (the raw body, type in Content-Type; 20 MB, a project 1 GB: 413 too_large |
    project_full; 503 projects_no_store) -> 201 project_file; POST .../files/link
    project_link_in -> 201 project_file (available false until a copy comes); PUT
    .../files/{id}/content (raw body) -> project_file (a link's snapshot_at); GET
    .../files/{id} -> the bytes (404 file_no_copy); GET .../files/{id}/text?offset=&limit=
    -> project_file_text (409 no_text unless text_state is ok); PATCH .../files/{id}
    project_file_patch (always: 409 too_large_for_always over 8000 characters, no_text;
    superseded - API 38 - true takes it out of the chats' file index and ends always)
    -> project_file; DELETE -> 204. source: upload | link; text_state: none | pending |
    ok | failed | unsupported (text from text files, PDF, DOCX).
    PR1a-2: GET .../block -> project_block (the block a new agent chat gets: chars, tokens
    as chars / 2.4, memory_in / memory_more: entries in it and left to memory.md, warn:
    over 8000 tokens or memory left out; project_detail.block: the same without the text);
    GET .../context -> project_context (what a General chat may send: only Cloud-marked
    parts; text: the system text to send, revision: its hash; files: kind text | image |
    other, inline: its text is in `text`; 403 project_local_only); GET .../search?q= ->
    project_search (every word of q; memory and files accents and case aside)."""
    from delve.api.projects import FilePatch, LinkBody, MemoryBody, MemoryPatch, ProjectNew
    from delve.api.projects import ProjectPatch as Patch

    pid = uuid.UUID(int=10)
    project = Project(
        id=pid, name="n", description="", instructions="", instructions_cloud=False,
        default_kind="agent", local_only=False, auto_accept_handoffs=False, position=0,
        memory_no=0, created_at=_T, updated_at=_T,
    )  # fmt: skip
    entry = ProjectMemory(
        id=uuid.UUID(int=11), project_id=pid, no=1, kind="fact", text="t", state="accepted",
        cloud=False, source="user", created_by="d", created_at=_T, updated_at=_T,
    )  # fmt: skip
    file = ProjectFile(
        id=uuid.UUID(int=12), project_id=pid, name="f", source="upload", disk_name="f",
        mime="text/plain", size_bytes=1, text_state="ok", cloud=False, always=False,
        superseded=False, created_by="d", created_at=_T, updated_at=_T,
    )  # fmt: skip

    block = _keys(
        dict.fromkeys(
            ("block", "chars", "tokens", "memory_in", "memory_more", "memory_budget_chars",
             "always_chars", "warn"), 1,
        )
    )  # fmt: skip
    context = _keys(general_context(project, [], [], {}))

    def fields(*models: type[Any]) -> dict[str, Any]:
        keys: dict[str, Any] = _keys(dict.fromkeys({k for m in models for k in m.model_fields}, 1))
        return keys

    return {
        "projects": {"data": "project[]", "updated_at": True},
        "project": _keys(project_out(project)),
        "project_detail": {
            "project": "project",
            "memory": "project_memory[]",
            "files": "project_file[]",
            "chats": "conversation[]",
            "block": "project_block_size",
        },
        "project_block": block,
        "project_block_size": {k: v for k, v in block.items() if k != "block"},
        "project_context": {
            **_keys(context),
            "memory": "project_context_memory[]",
            "files": "project_context_file[]",
        },
        "project_context_memory": _keys({"no": 1, "kind": 1, "text": 1}),
        "project_context_file": _keys(
            dict.fromkeys(("id", "name", "mime", "kind", "available", "summary", "inline"), 1)
        ),
        "project_search": {
            "query": True,
            "memory": "project_memory[]",
            "files": "project_search_file[]",
            "chats": "project_search_chat[]",
        },
        "project_search_file": _keys({"file_id": 1, "name": 1, "line": 1}),
        "project_search_chat": _keys(
            dict.fromkeys(
                ("conversation_id", "title", "message_id", "role", "created_at", "line"), 1
            )
        ),
        "project_deleted": {"deleted": True, "chats": True},
        "project_memory": _keys(memory_out(entry)),
        "project_file": _keys(file_out(file)),
        "project_file_text": _keys({"text": 1, "offset": 1, "chars": 1, "more": 1}),
        "project_in": fields(ProjectNew, Patch),
        "project_memory_in": fields(MemoryBody),
        "project_memory_patch": fields(MemoryPatch),
        "project_link_in": fields(LinkBody),
        "project_file_patch": fields(FilePatch),
    }


def _handoffs_shapes() -> dict[str, Any]:
    """AT1 (API 37, 38). POST /api/v1/conversations/{id}/handoff handoff_in (all optional:
    depth brief | detailed | thorough, default detailed; mode new | consolidated - API 38,
    default consolidated when the chat has a previous handoff, the newest one written from
    it or else the one it started from, and new without one; language, default Hungarian)
    -> 202 handoff (queued; 404 not_found, 409 handoff_running | empty_chat | no_previous).
    A consolidated handoff replaces the previous one (previous_id): its kept items keep
    their numbers, it has a section "10. Lezárt", every open item of the previous one must
    be under 5 or 10 (the finding open_lost, with the item in closest; thorough's fix round
    takes it) and what is still in neither is put back under 5 as it stood (restored: how
    many; the finding becomes open_restored), and the previous one's project file steps
    back (project_file.superseded). A new chat goes on from a done handoff with chat.send's
    handoff_id (conversation.handoff_id; the handoff's continued_in is the newest such
    chat): the handoff's text is a part of the chat's pinned block. It is
    written between runs, one model call a step (handoffs.updated: step of steps): the
    transcript up to the newest message at the request, in parts when it is long (parts:
    how many, null for one), then the handoff, then the machine check (check: count, kinds -
    identifier | foreign_script | english | section_missing | fence_no_bash |
    start_copies_first, and path_unverified - a path put together from a directory and a
    name the chat has: a warning, no fix round for it); thorough adds one fix round from
    the findings (fixed: kept, before, after); redacted: random-looking strings the final
    pass hid (the transcript is masked before the model reads it).
    Done, it is stored: file_id (a file of the chat's project) or note_id
    (a note in the Notes folder "Átadók"); decision_from..decision_to and
    open_from..open_to: the numbers it gave in its project (the project's next ones move
    past them). GET /api/v1/handoffs?conversation_id=&project_id=&limit= -> handoffs (the
    newest first); GET /api/v1/handoffs/{id} -> handoff_detail (text: the model's
    Markdown, null until done; facts: the machine facts the document ends with; issues:
    the check's findings - kind, value, closest; times: one per step - step, preset, s,
    prompt_tokens, completion_tokens); POST /api/v1/handoffs/{id}/cancel -> handoff (409
    not_open). status: queued | running | done | failed | cancelled; error: why it failed,
    or where it could not be stored.
    AT1c (API 39). A project chat's handoff proposes for the project's memory, unless
    handoff_in.memory is false: the user's decisions of section 3 (decision), the open
    items of 5 (open), the next steps of 6 (todo), the user's requests of 8 (preference),
    and for a consolidated one's closed N-items the closing of the memory's open entry
    that starts with that N; what the replaced handoff had is not proposed again, nor a
    text the memory has in any state. proposals: proposed, accepted (the project's
    auto_accept_handoffs), skipped - null without a project or with memory false.
    A push tells its end (kind handoff, the run_done setting).
    GET /api/v1/conversations/{id}/handoff/plan?depth= -> handoff_plan (404 not_found, 409
    empty_chat): the mode a request without one would get, previous_id, running (an open
    handoff of the chat), tokens (the transcript's, chars / 2.4), loaded (the preset),
    writers - per preset recommended (not one of DELVE_HANDOFF_AVOID), ctx, parts, est_s
    (about, seconds) and est_max_s (with thorough's fix round), measured (from that
    preset's past handoffs, else a default speed) -, suggest: a recommended preset when
    the loaded one is not. GET /api/v1/handoff/template?depth=&mode=&language=&project=
    &decision_from=&open_from= -> handoff_template: the prompts for a client that writes a
    handoff itself (user: the user message's layout with {project}, {previous}, {facts},
    {tag}, {source}; map: the notes prompt with {i} and {n})."""
    from delve.api.handoffs import HandoffNew
    from delve.db.models import Handoff
    from delve.handoffs import handoff_out
    from delve.handoffs.text import template

    row = Handoff(
        id=uuid.UUID(int=20), conversation_id="c", status="queued", depth="detailed",
        mode="new", language="Hungarian", upto_message_id=1, step=0, steps=0, failures=0,
        created_by="d", created_at=_T, updated_at=_T, check={"count": 0, "kinds": {}},
        work={"parts": 2, "fixed": {"kept": True, "before": 1, "after": 0},
              "proposals": {"proposed": 1, "accepted": 0, "skipped": 0}},
    )  # fmt: skip
    handoff = _keys(handoff_out(row))
    handoff["check"]["kinds"] = "object"
    return {
        "handoffs": {"data": "handoff[]", "updated_at": True},
        "handoff": handoff,
        "handoff_detail": {
            "handoff": "handoff",
            "text": True,
            "facts": True,
            "issues": "handoff_issue[]",
            "times": "handoff_time[]",
        },
        "handoff_issue": _keys({"kind": 1, "value": 1, "closest": 1}),
        "handoff_time": _keys(
            dict.fromkeys(("step", "preset", "s", "prompt_tokens", "completion_tokens"), 1)
        ),
        "handoff_in": _keys(dict.fromkeys(HandoffNew.model_fields, 1)),
        "handoff_plan": {
            **_keys(
                dict.fromkeys(
                    (
                        "conversation_id",
                        "project_id",
                        "depth",
                        "mode",
                        "previous_id",
                        "running",
                        "tokens",
                        "loaded",
                        "suggest",
                    ),
                    1,
                )
            ),
            "writers": "handoff_writer[]",
        },
        "handoff_writer": _keys(
            dict.fromkeys(
                (
                    "preset",
                    "model",
                    "active",
                    "usable",
                    "recommended",
                    "ctx",
                    "parts",
                    "est_s",
                    "est_max_s",
                    "measured",
                ),
                1,
            )
        ),
        "handoff_template": {**_keys(template("detailed", "Hungarian")), "sections": "string[]"},
    }


def _alert_shapes() -> dict[str, Any]:
    """C3 (API 28). GET /api/v1/alerts -> alerts: the firing ones (alerts before warnings,
    the newest first), acknowledged ones included; firing, unacked: counts; severity: the
    worst firing one (ok | warn | alert). GET /api/v1/alerts/{id} and POST
    /api/v1/alerts/{id}/ack -> alert. rule: disk_space | fs_health | disk_health |
    unit_down | unit_failed | llama_down | hermes_down | gpu_hot | incident_open |
    runs_failing | push_failing; severity: warn | alert; state: firing | resolved; target:
    machine | system | timeline | settings (where an app opens it); title and subtitle are
    English text written by the backend, kept current while it fires; detail: the rule's
    own fields (the README lists them). An unknown rule or target is shown by its title."""
    row = Alert(
        id=1, rule="disk_space", key="/", severity="warn", state="firing", target="machine",
        title="t", subtitle=None, detail={}, started_at=_T,
    )  # fmt: skip
    alert = _keys(alert_out(row))
    alert["detail"] = "object"
    return {
        "alerts": {
            "data": "alert[]",
            "firing": True,
            "unacked": True,
            "severity": True,
            "updated_at": True,
        },
        "alert": alert,
        # the `detail` of alert_firing | alert_resolved timeline rows; resolved_at and
        # duration_s: null while it fires
        "timeline_alert": _keys(firing_entry(row, _T).detail),
    }


def _stats() -> dict[str, Any]:
    run = RunRow(status="completed", queued_at=_T, started_at=_T, ended_at=_T, usage={},
                 perf={})  # fmt: skip
    gpu = GpuBucket(index=0, name="n", temp=[None], power=[None], last_temp=None,
                    last_power=None)  # fmt: skip
    return stats_out(
        range_key="24h", now=_T, runs=[run], latencies=[], queued_now=0, gpus=[gpu],
        gpu_edges=[_T, _T], sampling={"interval_s": 60, "ok": True, "error": None,
                                      "last_at": None},
    )  # fmt: skip


def _stats_keys() -> dict[str, Any]:
    out: dict[str, Any] = _keys(_stats())
    for name in ("generation", "prefill", "queue", "approval_latency", "cache_hit"):
        out[name] = "stats_series"
    out["tokens_per_day"] = {"days": "stats_day[]", "value": True}
    out["gpus"] = "stats_gpu[]"
    return out


def rest() -> list[dict[str, Any]]:
    from delve.app import create_app  # late: the app pulls in settings-dependent modules

    app = create_app(_settings_for_schema(), run_worker=False)
    out = []
    for path, ops in sorted(app.openapi()["paths"].items()):
        for method, op in sorted(ops.items()):
            params = sorted(p["name"] for p in op.get("parameters", []) if p["in"] == "query")
            out.append({"method": method.upper(), "path": path, "query": params})
    out.append({"method": "WS", "path": "/api/v1/ws", "query": []})
    return out


def _settings_for_schema() -> Any:
    from pydantic import SecretStr

    from delve.config import Settings

    return Settings.model_construct(hermes_api_key=SecretStr("x"))


def contract() -> dict[str, Any]:
    return {
        "api_revision": API_REVISION,
        "rest": rest(),
        "shapes": shapes(),
        "ws": {
            "client_frames": {
                k: {"required": sorted(r), "optional": sorted(o)}
                for k, (r, o) in sorted(protocol.CLIENT_FRAMES.items())
            },
            "server_events": {k: sorted(v) for k, v in sorted(protocol.SERVER_EVENTS.items())},
            "connection_frames": sorted(protocol.CONNECTION_FRAMES),
        },
    }


def render() -> str:
    return json.dumps(contract(), indent=2, ensure_ascii=False) + "\n"


def main() -> None:
    print(render(), end="")


if __name__ == "__main__":
    main()
