"""The WebSocket protocol as data: frame types and the keys of every server event.

The app's models are written against this (and `docs/contract.json`, generated from it).
`EventHub` checks each published event against `SERVER_EVENTS`; a mismatch is logged, and
raised while `STRICT` is set (the test suite sets it), so the declaration cannot drift
from what the code sends.
"""

from __future__ import annotations

from collections.abc import Mapping

STRICT = False

_CONVERSATION = frozenset(
    {"id", "title", "preview", "created_at", "updated_at", "archived", "thinking", "origin",
     "last_run_id", "project_id", "handoff_id", "context", "totals"}
)  # fmt: skip
_APPROVAL = frozenset(
    {"request_id", "run_id", "conversation_id", "command", "description", "pattern_keys",
     "action_class", "status", "choice", "choices", "decided_by", "created_at",
     "hermes_deadline", "expires_at", "responded_at"}
)  # fmt: skip

_CARD = frozenset(
    {"id", "type", "severity", "ts", "origin", "session_id", "payload", "received_at"}
)

# B3: the system view, also the body of GET /api/v1/system (nested keys in the contract)
_SYSTEM = frozenset({"checked_at", "helper", "hermes", "llama", "queue", "gpus", "cpu", "host"})

# B4: a schedule, also the items of GET /api/v1/schedules
_SCHEDULE = frozenset(
    {"id", "kind", "name", "cron", "description", "prompt", "conversation_mode",
     "conversation_id", "conversation_title", "thinking", "enabled", "next_run_at",
     "last_run_at", "last_status", "last_error", "last_run_id", "created_at", "updated_at"}
)  # fmt: skip

# W2: a watcher (also GET /api/v1/watches items) and one item it reported
_WATCH = frozenset(
    {"slug", "name", "source", "url", "criteria", "include", "any", "exclude", "min_price",
     "max_price", "fetch_details", "stop_after_hit", "schedule", "state", "job_id",
     "next_run_at", "last_check_at", "last_status", "last_error_code", "last_error",
     "last_items", "last_matched", "errors_in_row", "hits", "hits_24h", "pending", "rejected",
     "last_hit_at", "stopped_at", "defined_at", "updated_at"}
)  # fmt: skip
_WATCH_ITEM = frozenset(
    {"id", "slug", "item_id", "title", "url", "price", "price_value", "location", "posted",
     "excerpt", "reserved", "verdict", "reason", "seen_at", "judged_at", "notified_at",
     "available_at"}
)  # fmt: skip

_CONTEXT = frozenset(
    {"conversation_id", "run_id", "tokens", "max", "pct", "warn", "source", "measured_at",
     "final"}
)  # fmt: skip

# Events from the hub: `{"type", "seq", "data"}`; the value is the exact key set of `data`.
SERVER_EVENTS: Mapping[str, frozenset[str]] = {
    "conversation.created": _CONVERSATION,
    "conversation.updated": _CONVERSATION,
    "message.created": frozenset({"conversation_id", "message"}),
    "message.updated": frozenset({"conversation_id", "message"}),
    "message.delta": frozenset({"conversation_id", "run_id", "message_id", "delta"}),
    "message.interim": frozenset({"conversation_id", "run_id", "message_id", "text"}),
    "run.queued": frozenset({"conversation_id", "run_id", "position", "thinking", "origin"}),
    "run.started": frozenset({"conversation_id", "run_id", "queued_id", "thinking"}),
    "run.updated": frozenset({"conversation_id", "run_id", "status"}),
    "run.finished": frozenset({"conversation_id", "run_id", "status", "usage", "error"}),
    "tool.started": frozenset({"conversation_id", "run_id", "step"}),
    "tool.completed": frozenset({"conversation_id", "run_id", "step"}),
    "approval.request": _APPROVAL | {"step_id"},
    "approval.updated": _APPROVAL,
    "reasoning.final": frozenset({"conversation_id", "run_id", "message_id", "text"}),
    "context.updated": _CONTEXT,
    "health.status": frozenset({"hermes", "hermes_version"}),
    "card.new": _CARD,
    "system.updated": _SYSTEM,
    "schedule.updated": _SCHEDULE,
    "schedule.deleted": frozenset({"id"}),
    "watch.updated": _WATCH,
    "watch.item": _WATCH_ITEM,
    # N1: a collector batch brought new stories (the app re-reads GET /api/v1/news);
    # texts (N1c, API 16): how many article texts arrived
    "news.updated": frozenset({"new", "texts", "updated_at"}),
    # I0 (API 23): an item was cleared or brought back (the app re-reads GET /api/v1/inbox;
    # what enters or leaves by itself comes with its own event: approval.*, watch.item,
    # news.updated, system.updated, schedule.updated)
    "inbox.updated": frozenset({"open", "updated_at"}),
    # T6 (API 25): the commands running in the operator's terminals changed (the app
    # re-reads GET /api/v1/jobs; nothing of a command is in the event)
    "jobs.updated": frozenset({"running", "updated_at"}),
    # C1 (API 26): the machine's picture changed (units, disks, the journal's error count;
    # the app re-reads GET /api/v1/machine; state: ok | warn | alert | unknown)
    "machine.updated": frozenset({"state", "updated_at"}),
    # C2 (API 27): rows were added to the timeline (the app re-reads GET /api/v1/timeline;
    # latest_id: the newest of them)
    "timeline.updated": frozenset({"latest_id", "updated_at"}),
    # C3 (API 28): the firing alerts changed (the app re-reads GET /api/v1/alerts;
    # severity: the worst firing one - ok | warn | alert)
    "alerts.updated": frozenset({"firing", "unacked", "severity", "updated_at"}),
    # C4 (API 32): one quick action started, ended or changed its last row (the app
    # re-reads GET /api/v1/actions; name: the action)
    "actions.updated": frozenset({"name", "updated_at"}),
    # J1 (API 35): notes or folders changed (the app downloads GET
    # /api/v1/notes/changes?since=<its cursor>; seq: the newest change; by: the device's
    # name, "agent" or "cleanup")
    "notes.updated": frozenset({"seq", "by", "updated_at"}),
    # PR1 (API 36): a project, its memory or its files changed, or it was deleted (the app
    # re-reads GET /api/v1/projects/{id}; what: project | memory | files | deleted; by: the
    # device's name, "agent" or "extract"; project_id null: more than one)
    "projects.updated": frozenset({"project_id", "what", "by", "updated_at"}),
    # AT1 (API 37): a handoff was asked for, moved a step, ended or was cancelled (the app
    # re-reads GET /api/v1/handoffs/{id}; status: queued | running | done | failed |
    # cancelled; step of steps: the model calls done of those planned)
    "handoffs.updated": frozenset(
        {"id", "conversation_id", "project_id", "status", "step", "steps", "updated_at"}
    ),
    "error": frozenset({"code", "message", "ref_id"}),
}

# Frames sent directly on one socket (no `seq`, never replayed). `push` (API 21): the push
# data of `delve.push` for a device without an FCM token (the desktop app).
CONNECTION_FRAMES = ("hello.ok", "ack", "error", "pong", "keepalive", "push")

# Client frames and the keys of their `data` (required, optional).
CLIENT_FRAMES: Mapping[str, tuple[frozenset[str], frozenset[str]]] = {
    "hello": (frozenset({"device_token"}), frozenset({"last_seq", "epoch"})),
    "chat.send": (
        frozenset({"text", "client_msg_id"}),
        frozenset(
            {"conversation_id", "thinking", "attachment_ids", "context", "project_id", "handoff_id"}
        ),
    ),
    "conversation.set": (frozenset({"conversation_id"}), frozenset({"thinking", "archived"})),
    "run.stop": (frozenset({"run_id"}), frozenset()),
    "approval.respond": (frozenset({"request_id", "choice"}), frozenset()),
    "sync": (frozenset({"conversation_id"}), frozenset({"after_message_id"})),
    "ping": (frozenset(), frozenset()),
}


class ProtocolViolation(AssertionError):
    pass


def check_event(type_: str, data: Mapping[str, object]) -> str | None:
    """None if `data` matches the declaration of `type_`, else what is wrong."""
    want = SERVER_EVENTS.get(type_)
    if want is None:
        return f"undeclared event type {type_!r}"
    got = frozenset(data)
    if got != want:
        missing, extra = sorted(want - got), sorted(got - want)
        return f"{type_}: missing {missing}, unexpected {extra}"
    return None
