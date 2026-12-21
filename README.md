# delve-backend

[![ci](https://github.com/csakos1/delve-backend/actions/workflows/ci.yml/badge.svg)](https://github.com/csakos1/delve-backend/actions/workflows/ci.yml)

Backend for **Delve**, a personal Android client for a self-hosted AI agent. It runs on the
same machine as the agent and is the only component the phone talks to.

- Client of the [Hermes Agent](https://github.com/NousResearch/hermes-agent) API server
  (pinned version, contract in [`delve-infra/docs/protocol.md`](https://github.com/csakos1/delve-infra/blob/main/docs/protocol.md)).
  Hermes is never imported or patched.
- Durable state in PostgreSQL: conversations, runs and their events, tool steps,
  approvals (including late approval after the Hermes timeout), cards, schedules.
- A single FIFO run queue (the model server runs one generation at a time).
- Per-conversation *thinking*: thinking conversations send a per-run `provider`/`model`
  route; the reasoning text is synced from the session messages after the run.
- Reachable only over Tailscale (`tailscale serve` → `127.0.0.1:8700`).

Infrastructure (model server unit, Hermes configuration fragments, sudoers helpers, protocol
fixtures) lives in [`delve-infra`](https://github.com/csakos1/delve-infra).

## Status

| Step | Content | State |
|---|---|---|
| 1 | Repository skeleton, config, logging, database schema (Alembic) | done |
| 2 | SSE parser, Hermes client, fake Hermes for tests | done |
| 3 | Run queue, state machine, minimal REST + WebSocket, device tokens | done |
| 4 | Tool steps, durable approvals, approval answers over WebSocket and REST | done |
| 5 | Approval expiry, late approval, reconciliation after a gateway restart | done |
| 6 | Token totals, context fill, per-run throughput | done |
| 7 | Pairing with a one-time code, FCM token, status for the app | done |
| 8 | Push notifications (FCM), per-device notification settings, list preview | done |
| 9 | Card ingest from the agent's `events.jsonl`, `GET /cards`, `card.new`, water-level push | done |
| 10 | System view (Hermes, llama-server, GPUs, queue), llama-server stop/start with a held queue | done |
| 11 | Schedules (cron, catch-up, run now) and the morning brief card; brief push | done |
| 12 | Observability: run, approval and token series, GPU sampling, retention cleanup | done |
| 13 | Attachments: image and file uploads, images into the run, files through the agent's inbox | done |
| 14 | Watchers: the agent's watch cards, the judge between runs, hit pushes with the link, cron jobs through the helper; the missed morning brief written late | done |
| 15 | Notification mirroring, phone to desktop: the phone's events in, the desktop agent's long poll out, nothing stored; device roles (`app`, `desk`); the posting app's icon | done |
| 16 | Personal profile: a core in every agent run's instructions and topic files the agent reads on demand, kept per conversation; read and edited by the app; the part marked for the General chats | done |
| 17 | News (N1a): the agent's collector batches in, the feed list out; topics, feeds, duplicates by title, a day of releases in one row; the Dashboard block, the lists, read / saved / feedback; import / export | done |
| 18 | News (N1b): scoring, grouping and the Hungarian "why" between runs when llama is idle; push of the must-reads; the weekly | done |
| 19 | News (N1c): article texts the agent's collector fetches (Google News links through its browser, robots.txt), Hungarian summaries, "Fetch text" | done |
| 20 | News for the app (N2, API 17-20): the News page's sections by topic, a score floor for the lists; the Dashboard block shows only stories scored 5 or more; a feed's newest story and a pushed story's number of sources for News settings and the notification (API 20) | done |
| 21 | Pushes on the WebSocket for devices without an FCM token (the Linux desktop app, L3): the connection frame `push` with the same data | done |
| 22 | News texts for more stories (N4b, API 24): every story of the last day scored 6 or more; a failed article tried from the story's merged items; a summary from the feed's excerpt when no article came (`summary_basis`, `text_publisher`) | done |
| 23 | Running commands (T6, API 25): the shell hook's reports with the desktop agent's token, the list for the apps (`GET /api/v1/jobs`, `jobs.updated`), progress and the time left, the push `terminal` at a command's end (phones only), `notify.terminal`, the thresholds as settings; nothing of a command is stored | done |
| 24 | The machine's state (C1, API 26): units, disks and the journal's errors through the helper's read-only verbs, a verdict each (`GET /api/v1/machine`, `machine.updated`), the errors grouped and the tail of a watched or failed unit's journal for the apps, the brief's `machine`; nothing stored, no journal text in a push or for the model | done |
| 25 | The timeline (C2, API 27): one row per thing that happened - a boot, a start of the backend, a watched unit down or back, a failed unit, what an app asked of llama-server, a failed run, a missed schedule, a pacman transaction, a cron incident (`GET /api/v1/timeline`, `timeline.updated`); kept 90 days, migration 0020 | done |
| 26 | Alerts (C3, API 28): rules over the machine's state, the system view, the cron incidents, the runs and the push log, evaluated every minute with durations and hysteresis; a firing alert pushed once (`alert`, `notify.alerts`), again when it gets worse, removed when it is over or acknowledged (`alert_resolved`); on the timeline (`alerts`); the brief's severity from them (`GET /api/v1/alerts`, `POST /alerts/{id}/ack`, `alerts.updated`); migration 0021 | done |
| 27 | The phone screen with a question (V2b, API 29): `chat.send`'s `context` (kind `screen`: the app, the page, the text on the screen) kept on the user message (`context`) and put into the run's input before the question, framed as content and not as instructions; migration 0022 | done |
| 28 | Speech to text (V3a, API 30): `POST /api/v1/stt` takes a recording and answers its text through `delve-stt` on the machine (delve-infra, D-66: Parakeet on the CPU over a unix socket), with the corrections of `/etc/delve/stt-fixes.conf` applied; nothing stored, no text in the log; `delve-backend stt` | done |
| 29 | Speech (V3c, API 31): `POST /api/v1/tts/prepare` turns an answer (Markdown) into the segments the voice reads (numbers, units, abbreviations, dates written out; code and tables as one sentence; cut after ~1500 characters), `POST /api/v1/tts` speaks one through `delve-tts` on the machine (delve-infra, D-67: OmniVoice) as WAV; `POST /stt?speak=1` warms the voice up, llama-server's start unloads it; `/meta` `tts`; `/etc/delve/tts-say.conf`; `delve-backend tts` | done |
| 30 | Quick actions and the report after a boot (C4, API 32): `GET /api/v1/actions`, `POST /api/v1/actions/{name}` - Hermes restart, SMART now, the package cache cleanup with its dry run, the update check and the water level now, the reboot (`force` ends an active run, the queue waits; refused while pacman runs) - through the helper's fixed verbs (delve-infra D-68), each one a timeline row (`action`); after a boot a `boot_report` row and the push `system` `boot`; the CPU's temperature in `/system`; `must` in the News sections | done |
| 31 | Waking the machine (W1, API 33): `GET /api/v1/wake` hands the app the waking device's tailnet address and token (`DELVE_WAKE_URL`, `DELVE_WAKE_TOKEN`; delve-infra D-69), for when the machine and the backend are off | done |
| 32 | The machine on and off (W2, API 34): the action `poweroff` - the helper's `host.poweroff` (delve-infra D-70), the waker's follow-ups stopped first, refused while a reboot is on its way and the other way round (409 `going_down`); the data push `system` `power` to the phones, also when the system powers off from elsewhere; the boot report says when the machine was woken (N1071) | done |
| 33 | Notes (J1, API 35): folders (notes \| checklist, one default "Notes") and notes the phone, the desktop app and the agent share - the clients' sync (`GET/POST /api/v1/notes/changes`, one sequence for both tables, `notes.updated`), the fields by the last write, the body by its revision with a conflict copy, the Trash purged after 30 days; one note in one call for the assistant (`POST /api/v1/notes`), the folders with their counts; the live notes mirrored for the agent (`/var/lib/delve-notes`), the agent's notes tool's `notes.jsonl` applied (create, append, check, move); `/system` `host.booted_at`; migration 0023 | done |
| 34 | Projects (PR1a-1, API 36): projects - chats that belong together, with a shared memory, shared files and an instruction (`/api/v1/projects`, `projects.updated`); the memory's entries numbered per project, proposed → accepted \| rejected, accepted → closed, a proposal that closes an entry; files uploaded or linked (the app keeps a link's copy fresh), 20 MB each, 1 GB a project, their text read from text files, PDF (`pdftotext`) and DOCX; a chat in one project or none (`project_id` on the conversation, `chat.send`, `PATCH`, the list filter); deleting a project leaves its chats without one; `runs.preset`; migration 0024 | done |
| 35 | Projects (PR1a-2, API 36): what a project's chat is told - the project's block pinned at its first run after the personal profile (from the stable to the changing, the memory last within ~3K tokens), the changes since then before a later run's input (`runs.project_delta`); the mirror the agent reads (`/var/lib/delve-projects`: `index.json`, each project's `project.json`, `index.md`, `memory.md`, its chats' text); the agent's proposals from `projects.jsonl`; search in a project's memory, files and chats; what a General chat may send (`/context`, only the Cloud-marked parts); the block's size (`/block`) | done |
| 36 | Handoffs (AT1a, API 37): a document a new chat can go on from, written from a chat's whole transcript by the loaded model between runs, a model call a step (`side_work`, before the watchers and News); a long chat in parts (notes, then the last part verbatim), the machine check after writing and, `thorough`, one fix round; stored as a project file or a note in the Notes folder "Átadók"; the project's decision and open-item numbers (`/api/v1/handoffs`, `handoffs.updated`); migration 0025 | done |
| 37 | Handoffs go on (AT1b-2, API 38): a new chat starts from a handoff (`chat.send`'s `handoff_id`, `conversation.handoff_id`, `continued_in`) with the handoff's text in its pinned block (in a project before the memory, else a block of its own); a chat with a previous handoff gets a `consolidated` one that replaces it - kept numbers, "10. Lezárt", no open item lost (`open_lost` → put back, `restored`), the replaced one's project file `superseded` (out of the chats' file index); migration 0026 | done |
| 38 | Handoffs and the memory (AT1c, API 39): a project chat's handoff proposes for the project's memory - the user's decisions, the open items, the next steps, the user's requests, and the closing of an open entry a consolidated one closed (`proposals`; `handoff_in.memory`); a push when one ends (`handoff`); what a handoff would be before asking - mode, size, recommended writers, about how long (`GET /conversations/{id}/handoff/plan`, `DELVE_HANDOFF_AVOID`); the prompts for a client that writes one itself (`GET /handoff/template`); prompt v2.3 | done |

## Development

Python ≥ 3.12.

```sh
python -m venv .venv && . .venv/bin/activate
pip install -e '.[dev]'
git config core.hooksPath .githooks     # secret / identifier guard, see below

ruff check . && ruff format --check .
mypy
pytest                                  # PostgreSQL tests are skipped without a database
```

### Database tests

Tests marked `pg` run against a real PostgreSQL ≥ 16 when `DELVE_TEST_DATABASE_URL` points
to an **empty, disposable** database (they create and drop the whole schema):

```sh
DELVE_TEST_DATABASE_URL=postgresql+asyncpg://delve_test:delve_test@127.0.0.1/delve_test pytest
```

### Migrations

```sh
alembic upgrade head            # uses DELVE_DATABASE_URL
alembic check                   # models and migrations must not drift (CI enforces this)
```

## Configuration

All settings come from the environment; in production from `/etc/delve/env`
(see [`deploy/delve.env.example`](deploy/delve.env.example)). The database uses peer
authentication over the unix socket, so there is no database password.

## Running

```sh
alembic upgrade head
delve-backend                               # or: delve-backend serve
delve-backend pair                          # one-time code for the app, e.g. 4821-0937
```

`delve-backend pair [--name NAME] [--ttl MINUTES]` prints an 8-digit code, valid once for
10 minutes by default; a new code replaces any unused one. The app sends it to
`POST /api/v1/devices/register` and gets its device token. Without the app,
`delve-backend token create --name pixel` prints a token directly. `delve-backend token
list` and `delve-backend token revoke <device-id>` manage devices (revoking also drops the
FCM token). Only SHA-256 hashes of codes and tokens are stored. These commands need only
`DELVE_DATABASE_URL`.

`delve-backend token create --name desk --role desk` creates the desktop agent's token
(delve-infra `bin/delve-desk`, see "Notification mirroring"). A device's role says what
its token opens: `app` (every paired phone) the whole API below, `desk` only the two
routes under `/api/v1/desk/`. `token list` shows the role.

The installed service listens on `127.0.0.1:8700`; a development backend next to it
needs another port, e.g. `DELVE_BIND=127.0.0.1:8701` in its environment.

## Deployment

Production runs as the `delve` system user from `/opt/delve/current`, as a hardened system
unit (unit file, user and env helper in
[`delve-infra`](https://github.com/csakos1/delve-infra), installation steps 11–13).

```sh
sudo deploy/install.sh [REV]     # build /opt/delve/releases/<sha>, migrate, switch, restart
sudo delve pair                  # the CLI as `delve` with /etc/delve/env (deploy/delve)
```

A release is a venv built from `git archive REV` plus its migrations; the newest three are
kept besides the current one, and installing an older sha switches back to it (without
downgrading the schema).

## API

Every endpoint except `/api/v1/health`, `/api/v1/meta` and `/api/v1/devices/register`
needs `Authorization: Bearer <device token>` - an app's token; the routes under `/api/v1/desk/` take
the desktop agent's instead.

| Method | Path | |
|---|---|---|
| `POST` | `/api/v1/devices/register` | `{code, name?, app_version?}` → 201 `{device_id, name, token}`; 400 `invalid_code`, 429 after 10 failures a minute |
| `GET` | `/api/v1/devices/me` | `{id, name, created_at, last_seen_at, fcm, push, notify}`; `push`: the server can send pushes |
| `PATCH` | `/api/v1/devices/me` | `{notify: {approvals?, run_done?, water?, brief?, watches?, system?, news?, terminal?, alerts?}}` (booleans; left-out keys keep their value) → the device |
| `PUT` | `/api/v1/devices/me/fcm` | `{token}` (`null` clears) → 204 |
| `DELETE` | `/api/v1/devices/me` | unpair: revokes the calling token (and its FCM token) → 204 |
| `GET` | `/api/v1/status` | `{server_version, api_revision, revision, hermes, hermes_version, thinking_route}` |
| `GET` | `/api/v1/conversations?limit=&cursor=&archived=&project_id=` | newest first, keyset cursor; `project_id`: only that project's chats (API 36) |
| `GET` | `/api/v1/conversations/{id}` | one conversation |
| `GET` | `/api/v1/conversations/{id}/messages?before=&limit=` | oldest first |
| `GET` | `/api/v1/conversations/{id}/usage?limit=` | totals, context, runs with `usage`/`perf`/`model`; `last_model`: the model that answered last; each run's `preset` (API 36: the preset selected when it started - a chat's model is its last run's) and `project_delta` (the project's changes sent before its input, or `null`) |
| `PATCH` | `/api/v1/conversations/{id}` | `{thinking?, archived?, project_id?, project_reload?}`: `project_id` (API 36) puts the chat into a project (`null`: out of any; 404 `project_not_found`, 409 `project_archived`); a chat whose project block was pinned gets it pinned anew on its next run, after a move and on `project_reload: true` - see "Projects" |
| `GET` | `/api/v1/approvals?status=pending,expired_in_hermes` | approval inbox |
| `POST` | `/api/v1/approvals/{request_id}` | `{choice: once\|session\|deny}` |
| `GET` | `/api/v1/cards?type=&since=&limit=` | cards newest first (`ts`); `since` with a timezone |
| `GET` | `/api/v1/runs/open` | the queue: active run first, then queued ones; each with `position` (runs ahead) |
| `GET` | `/api/v1/system` | the `system` view (below); one answer is reused for 2 s |
| `POST` | `/api/v1/system/llama` | `{action: start\|stop\|switch\|dismiss, force?, model?}` → the `system` view; `switch` takes `model` (a preset name from `llama.models`), `dismiss` forgets a failed switch; 409 `run_active` (stop or switch without `force` while a run is active), `already_active`, `model_not_usable`, `switch_in_progress`; 404 `unknown_model`; 503 `helper_unavailable`, 502 `helper_failed` |
| `GET` | `/api/v1/schedules` | `{data: [schedule]}`, the morning brief first |
| `POST` | `/api/v1/schedules` | `{name, cron, prompt, conversation_mode?: new\|fixed, conversation_id?, thinking?, enabled?}` → 201 `schedule`; 422 `invalid_cron`, `too_frequent`, `invalid_name`, `invalid_prompt`, `conversation_required`, `conversation_not_found`; 409 `too_many` (50) |
| `PATCH` | `/api/v1/schedules/{id}` | any of the fields above → `schedule`; the brief takes only `cron` and `enabled` (422 `brief_fields`) |
| `DELETE` | `/api/v1/schedules/{id}` | → 204; the brief: 409 `brief_fixed` |
| `POST` | `/api/v1/schedules/{id}/run` | fire once now (timing unchanged) → `{schedule, run_id, card_id}` |
| `GET` | `/api/v1/schedules/{id}/runs?before=&limit=` | API 22: the schedule's runs, newest first → `{data: [schedule_run], next_before}` (`run` + `conversation_title`; `limit` 1–50, default 20; `before` the `queued_at` a page ends at; the brief writes cards, so its list is empty); 404 `schedule_not_found` |
| `GET` | `/api/v1/stats?range=24h\|7d\|30d` | the Observability view (below); 422 for another range |
| `POST` | `/api/v1/attachments?kind=image\|file&filename=` | the raw bytes as the body, the type in `Content-Type` → 201 `attachment`; 413 `too_large`, 415 `unsupported_image`, 422 `empty` |
| `POST` | `/api/v1/stt` | API 30: the recording as the raw body (WAV; FLAC, MP3, Ogg too) → `stt_result` `{text, seconds, ms}`; 413 `too_large` (4 MiB), 422 `empty`, `bad_audio`, `too_long` (`DELVE_STT_MAX_S`, 60 s), 503 `stt_unavailable`, 502 `stt_failed`; `speak=1` (API 31): the answer will be read aloud, the voice starts loading; see "Speech recognition" |
| `POST` | `/api/v1/tts/prepare` | API 31: `{text}` (an answer as written, Markdown, at most 64 KiB) → `tts_plan` `{segments, cut}`: the text of the `POST /tts` requests in order; `cut`: the last one says the rest is on the screen; 422 `empty`, 413 `too_long`; see "Speech" |
| `POST` | `/api/v1/tts` | API 31: `{text}` (one segment, at most 400 characters) → `audio/wav` (24 kHz mono PCM16; `X-Delve-Seconds`); 422 `empty`, 413 `too_long`, 503 `tts_busy` (no room on the card, or llama-server is starting), 503 `tts_unavailable`, 502 `tts_failed` |
| `GET` | `/api/v1/attachments/{id}` | the bytes (images `inline`, files `attachment`); 404 `attachment_not_found`, 410 `attachment_gone` |
| `POST` | `/api/v1/attachments/{id}/copy` | a new, unsent upload with the same content ("send again") → 201 `attachment`; 410 `attachment_gone` |
| `GET` | `/api/v1/watches` | `{data: [watch]}` (not deleted ones), by name |
| `GET` | `/api/v1/watches/{slug}` | `watch`; 404 `watch_not_found` |
| `GET` | `/api/v1/watches/{slug}/items?verdict=&before=&limit=` | `{data: [watch_item], next_before}`, newest first; `verdict`: comma list of `pending`, `match`, `reject`, `mechanical`, `error`, or `hits` (= `match,mechanical`); 422 `invalid_verdict` |
| `POST` | `/api/v1/watches/{slug}/pause\|resume\|run` | the watcher's cron job through the helper → `watch`; 409 `watch_job_missing`, 503 `helper_unavailable`, 502 `helper_failed` |
| `GET` | `/api/v1/inbox` | API 23: the `inbox` view (below): what needs the reader, newest first |
| `POST` | `/api/v1/inbox/done` | `{id}` clears an open item → the `inbox` view; 404 `inbox_item_not_found`, 409 `not_doneable` (an approval) |
| `POST` | `/api/v1/inbox/undo` | `{id}` takes a clearing back → the `inbox` view; 404 `inbox_item_not_found` |
| `POST` | `/api/v1/mirror/phone` | `{events: [{op: post\|remove, key, app?, title?, text?, category?, hidden?, icon?}]}` (1-32 events, in order) → `{accepted, desk: {connected, last_seen_s}}`; see "Notification mirroring" |
| `GET` | `/api/v1/mirror` | `{desk: {connected, last_seen_s}}`: is the desktop agent fetching |
| `GET` | `/api/v1/desk/next?wait=` | the desktop agent's token: `{commands: [...]}`, waits up to `wait` seconds (0-30, default 25) for the first one |
| `GET` | `/api/v1/desk/icon/{icon}` | the desktop agent's token: an app's icon (`image/png`) by the name a `notify.show` carries; 404 `icon_not_found` once it is no longer kept |
| `POST` | `/api/v1/desk/jobs` | the desktop agent's token: `{event: running\|progress\|done, id, …}` from the shell hook → `{ok}`; see "Running commands" |
| `GET` | `/api/v1/jobs` | `{data: [job], updated_at}`: the commands running in the operator's terminals for at least `show_after_s` seconds, the oldest first |
| `GET` | `/api/v1/jobs/settings` | `jobs_settings`: `{show_after_s, notify_after_s, command_in_push}` |
| `PATCH` | `/api/v1/jobs/settings` | any of them (seconds: 10-600) → `jobs_settings`; 422 `invalid_value` |
| `GET` | `/api/v1/machine` | `machine`: units, disks and the journal's error count, each with its `state` (`ok`, `warn`, `alert`, `unknown`); `?fresh=true` reads all three now; see "The machine's state" |
| `GET` | `/api/v1/machine/errors` | `machine_errors`: the last 24 hours of the journal at priority err and worse, grouped by source (`data`: `machine_error[]`, the newest first); `?fresh=true` |
| `GET` | `/api/v1/machine/logs?scope=&unit=` | `machine_log`: the last 50 journal lines of a watched or failed unit (`scope`: `system`, `operator`, `agent`); 404 `unit_not_found` for any other, 503 `helper_unavailable`, 502 `helper_failed` |
| `GET` | `/api/v1/timeline?limit=&before=&category=` | `timeline`: what happened, newest first (`limit` 1-200, default 50; `before`: the id of the last row shown; `category`: `system`, `llama`, `runs`, `packages`, `incidents`, `alerts`); a transaction without its package names; 404 `event_not_found` for an unknown `before`; see "The timeline" |
| `GET` | `/api/v1/timeline/{id}` | `timeline_event` with the whole `detail`; 404 `event_not_found` |
| `GET` | `/api/v1/actions` | `actions`: the quick actions in a fixed order (`hermes_restart`, `smart_refresh`, `pacman_cache`, `updates_check`, `water_level`, `reboot`) with `running` and `last` (null until done once), `runs` `{active, queued}` and `jobs` (the terminal commands running) - what the restart and the reboot would end; see "Quick actions" (API 32) |
| `GET` | `/api/v1/actions/{name}` | `action_one`: one, with `preview` (`pacman_cache`: the dry run's `packages`, `bytes`, `keep`, `busy`; null for the others and when the helper cannot say); 404 `action_not_found` |
| `POST` | `/api/v1/actions/{name}` | `{force?}` → `action` with its new `last`; 409 `run_active` (hermes_restart, reboot without `force`), `busy` (pacman runs), `in_progress`, `job_missing`, `not_installed`; 501 `not_supported` (an older helper), 503 `helper_unavailable`, 502 `helper_failed` |
| `GET` | `/api/v1/wake` | `wake` `{url, token}`: the device that wakes this machine (delve-infra D-69), for the app to keep; `Cache-Control: no-store`; 404 `not_configured`; see "Waking the machine" (API 33) |
| `GET` | `/api/v1/alerts` | `alerts`: the alerts firing now (alerts before warnings, the newest first; acknowledged ones with `acked_at`), `firing`, `unacked`, `severity` (`ok`, `warn`, `alert`); see "Alerts" |
| `GET` | `/api/v1/alerts/{id}` | `alert`, firing or resolved; 404 `alert_not_found` |
| `POST` | `/api/v1/alerts/{id}/ack` | acknowledge a firing alert → `alert` (`acked_at`, `acked_by`: the device's name); a resolved or already acknowledged one comes back as it is; 404 `alert_not_found` |
| `GET` | `/api/v1/persona` | `persona`: the personal profile as it is now; see "Personal profile" |
| `PUT` | `/api/v1/persona/profile` | `{sections: [{title, text, general?}]}` (at most 12, a text of at most 4000 characters) replaces the core → `persona`; 503 `persona_no_store`, `persona_not_writable` |
| `PUT` | `/api/v1/persona/topics/{name}` | `{title, summary?, text, general?}` creates or replaces a topic file (`name`: lowercase letters, digits, `-`) → `persona`; 409 `too_many_topics` |
| `DELETE` | `/api/v1/persona/topics/{name}` | → `persona`; 404 `topic_not_found` |
| `GET` | `/api/v1/notes/changes?since=&limit=` | API 35: `notes_changes` `{folders, notes, seq, more, reset}`: what changed after the cursor `since`, in its order (pages of `limit`, 1-500); `since` 0 or a cursor older than the newest deleted row (`reset`): every live row at once; see "Notes" |
| `POST` | `/api/v1/notes/changes` | API 35: `{folders: [note_folder_in], notes: [note_in]}` (at most 200 each) → `notes_upload` `{folders, notes, conflicts, seq}`: the server's rows for them and the conflict copies' ids; 413 `note_too_large` (100 KB), 400 `invalid_kind`, `invalid_name`, `too_many` |
| `POST` | `/api/v1/notes` | API 35: `{id, body, title?, folder_id?, created_at?}` → 201 `note` (made), 200 (a note of that id is there: the same request again); no or an unknown folder: the default one |
| `GET` | `/api/v1/notes/folders` | API 35: `notes_folders` `{data: [note_folder_stat], seq, updated_at}`: the live folders, the default one first, each with `notes` and `open` |
| `GET` | `/api/v1/projects?archived=` | API 36: `projects` `{data: [project], updated_at}`: in their order, with their counts; `archived=true`: the archived ones; see "Projects" |
| `POST` | `/api/v1/projects` | `project_in` (`name` required; `id` the client's, so a retry is harmless) → 201 `project` (200: one of that id is there) |
| `GET` | `/api/v1/projects/{id}` | `project_detail` `{project, memory, files, chats}`: the memory in every state by number, the files, the 200 newest chats; 404 `project_not_found` |
| `PATCH` | `/api/v1/projects/{id}` | any of `project_in` and `archived` → `project`; `null` clears `icon`, `color`, `default_preset`, `default_general_model`, `notes_folder_id`, `machine_path`; 400 `invalid_path`, `invalid_notes_folder` |
| `DELETE` | `/api/v1/projects/{id}` | `{deleted, chats}`: the memory and the files go, the chats stay without a project (`chats`: how many) |
| `GET` | `/api/v1/projects/{id}/block` | `project_block` `{block, chars, tokens, memory_in, memory_more, memory_budget_chars, always_chars, warn}`: the block a new agent chat of the project gets; `warn`: over 8000 tokens or memory left out (`project_detail.block`: the same without the text) |
| `GET` | `/api/v1/projects/{id}/context` | `project_context` `{project_id, name, instructions, memory, files, text, chars, revision}`: what a General chat of the project may send to its cloud model - only the Cloud-marked parts; `text` the system text to send; 403 `project_local_only` |
| `GET` | `/api/v1/projects/{id}/search?q=` | `project_search` `{query, memory, files, chats}`: what holds every word of `q` (at most 20 of each; memory and files accents and case aside, chats case aside, newest first) |
| `GET` | `/api/v1/projects/{id}/memory?state=` | `{data: [project_memory]}` by number; `state`: e.g. `proposed` or `accepted,closed` |
| `POST` | `/api/v1/projects/{id}/memory` | `{kind, text, cloud?, state?, conversation_id?, closes_id?}` → 201 `project_memory`; `state: proposed` is a proposal (a handoff's), `closes_id` proposes closing that entry; 409 `memory_not_open` |
| `PATCH` | `/api/v1/projects/{id}/memory/{mid}` | `{text?, kind?, cloud?, state?, closed_note?}` → `project_memory`; 409 `invalid_transition` |
| `DELETE` | `/api/v1/projects/{id}/memory/{mid}` | 204 |
| `GET` | `/api/v1/projects/{id}/files` | `{data: [project_file]}` |
| `POST` | `/api/v1/projects/{id}/files?filename=&cloud=&always=` | the raw bytes, the type in `Content-Type` → 201 `project_file`; 413 `too_large` (20 MB), `project_full` (1 GB), 422 `empty`, 503 `projects_no_store`, `projects_not_writable` |
| `POST` | `/api/v1/projects/{id}/files/link` | `{path, name?, cloud?, always?}` (`path`: absolute or `~/…`) → 201 `project_file` (`available: false` until the app puts a copy) |
| `PUT` | `/api/v1/projects/{id}/files/{fid}/content` | the raw bytes: a new copy (an upload's new version, a link's fresh copy, `snapshot_at`) → `project_file` |
| `GET` | `/api/v1/projects/{id}/files/{fid}` | the copy's bytes; 404 `file_no_copy` (a link not fetched yet) |
| `GET` | `/api/v1/projects/{id}/files/{fid}/text?offset=&limit=` | `{text, offset, chars, more}`: the extracted text; 409 `no_text` unless `text_state` is `ok` |
| `PATCH` | `/api/v1/projects/{id}/files/{fid}` | `{name?, cloud?, always?, summary?, link_path?}` → `project_file`; 409 `too_large_for_always` (over 8000 characters), `no_text` |
| `DELETE` | `/api/v1/projects/{id}/files/{fid}` | 204 |
| `POST` | `/api/v1/conversations/{id}/handoff` | API 37: `handoff_in` `{depth?, mode?, language?, memory?}` (all optional; `memory` (API 39) `false`: no proposals for the project's memory; `depth` `brief` \| `detailed` \| `thorough`, default `detailed`; `mode` `new` \| `consolidated` (API 38; default: `consolidated` when the chat has a previous handoff, else `new`); `language` default `Hungarian`) → 202 `handoff` (`queued`); 404 `not_found`, 409 `handoff_running` (one of the chat is being written), `empty_chat`, `no_previous` (a consolidated one with nothing to replace); see "Handoffs" |
| `GET` | `/api/v1/conversations/{id}/handoff/plan?depth=` | API 39: `handoff_plan` `{conversation_id, project_id, depth, mode, previous_id, running, tokens, loaded, suggest, writers}` - what a handoff of the chat would be now; `writers`: per preset `{preset, model, active, usable, recommended, ctx, parts, est_s, est_max_s, measured}`; 404 `not_found`, 409 `empty_chat`; see "Handoffs" |
| `GET` | `/api/v1/handoff/template?depth=&mode=&language=&project=&decision_from=&open_from=` | API 39: `handoff_template` `{version, depth, mode, language, system, user, map, fix, sections, max_tokens, map_max_tokens, part_tokens, chars_per_token, restored_mark}` - the prompts for a client that writes a handoff itself |
| `GET` | `/api/v1/handoffs?conversation_id=&project_id=&limit=` | `handoffs` `{data: [handoff], updated_at}`, the newest first |
| `GET` | `/api/v1/handoffs/{id}` | `handoff_detail` `{handoff, text, facts, issues, times}`: `text` the model's Markdown (`null` until done), `facts` the machine facts, `issues` what the check found, `times` one per model call; 404 `not_found` |
| `POST` | `/api/v1/handoffs/{id}/cancel` | → `handoff` (`cancelled`, after the model call in flight); 409 `not_open` |
| `GET` | `/api/v1/news` | `news_digest`: the Dashboard's News block; see "News" |
| `GET` | `/api/v1/news/items?topic=&saved=&weekly=&min_score=&before=&limit=` | `{data: [news_item], next_before}`: the lead stories, newest first; `saved=true`: the saved ones; `weekly=true`: the best unopened ones of the last 7 days (one page, best first); `min_score` (0-9): only the stories scored that much (unscored ones are left out; the app asks for 5) |
| `GET` | `/api/v1/news/sections` | `{data: [news_section]}` (API 17): the News page's All view - each enabled topic in its order (`topic`, `name`), of its stories scored 5 or more `count` (last 24 hours), `week` (last 7 days), `new` (unread, last 24 hours; API 18), `must` (scored 9, last 24 hours; API 32) and `top` (the best 3 of the last 24 hours, read ones too) |
| `GET` | `/api/v1/news/items/{id}` | `news_story`: a story with its other sources (a duplicate's id opens its story); 404 `news_item_not_found` |
| `PATCH` | `/api/v1/news/items/{id}` | `{read?, saved?, feedback?: more\|less\|null}` → `news_story` |
| `GET` | `/api/v1/news/topics` | `{data: [news_topic]}` by position |
| `POST` | `/api/v1/news/topics` | `{id, name, description?, position?, enabled?}` → 201 `news_topic`; 409 `news_topic_exists`, `too_many_topics` |
| `PATCH` | `/api/v1/news/topics/{id}` | `{name?, description?, position?, enabled?}` → `news_topic` |
| `DELETE` | `/api/v1/news/topics/{id}` | 204; its feeds go too, its stories stay without a topic |
| `GET` | `/api/v1/news/sources` | `{data: [news_source]}`: the feeds and what each answered last; `last_item_at` (API 20): when its newest story arrived |
| `POST` | `/api/v1/news/sources` | `{url, topic, id?, kind?, window_h?, every_min?, enabled?}` → 201 `news_source`; 409 `news_source_exists`, `too_many_sources` |
| `PATCH` | `/api/v1/news/sources/{id}` | `{enabled?, topic?, window_h?, every_min?}` → `news_source` ("Hide this source": `enabled: false`) |
| `DELETE` | `/api/v1/news/sources/{id}` | 204 |
| `GET` | `/api/v1/news/settings` | `news_settings`: `{setup, digest_at, push, push_max}` |
| `PATCH` | `/api/v1/news/settings` | any of them → `news_settings` |
| `GET` | `/api/v1/meta` | no auth: `{server_version, api_revision, revision, python, …, stt_max_s, tts}` (`stt_max_s`: the longest recording `POST /stt` takes, API 30; `tts`: the voice's socket is there, API 31) |
| `WS` | `/api/v1/ws` | see below |

### WebSocket

Frames are `{"type", "id"?, "data"}`. The first frame must be
`hello {device_token, last_seq?, epoch?}`; the answer is
`hello.ok {server_version, api_revision, revision, hermes, hermes_version, thinking_route,
epoch, seq, resync_required}`, followed by any
events after `last_seq`. Server events carry a global `seq`; the ring buffer keeps 10 000
events for up to an hour, and a new `epoch` after a restart means: reload over REST.

`hermes` is `ok`, `down` or `null` (not polled yet); `thinking_route` is `{ok, run_id, at}`
from the last thinking run (whether Hermes used the thinking provider), or `null`.

| Client frame | Reply |
|---|---|
| `chat.send {text, client_msg_id, conversation_id?, thinking?, attachment_ids?, context?, project_id?, handoff_id?}` | `ack {conversation_id, message_id, run_id, replayed}`; with attachments or a `context` `text` may be empty; `project_id` (API 36) puts a new chat into that project (an existing one keeps its own); `handoff_id` (API 38) starts a new chat from that finished handoff (`not_found`; `invalid_request` with a `conversation_id` or for a handoff not written yet) - see "Handoffs" |
| `conversation.set {conversation_id, thinking?, archived?}` | `ack {conversation}` |
| `run.stop {run_id}` (queue id or Hermes id) | `ack {status}` |
| `approval.respond {request_id, choice}` | `ack {approval}` |
| `sync {conversation_id, after_message_id?}` | `ack {conversation, messages, has_more}` |
| `ping` | `pong` |

Server events: `conversation.created`, `conversation.updated`, `message.created`,
`message.delta`, `message.interim`, `message.updated`, `run.queued`, `run.started`,
`run.updated`, `run.finished`, `tool.started`, `tool.completed` (both `{step}`),
`approval.request`, `approval.updated`, `reasoning.final`, `context.updated`,
`health.status`, `card.new`, `system.updated`, `schedule.updated`, `schedule.deleted` (`{id}`),
`watch.updated`, `watch.item`, `news.updated` (`{new, texts, updated_at}`),
`inbox.updated` (`{open, updated_at}`), `jobs.updated` (`{running, updated_at}`, API 25),
`machine.updated` (`{state, updated_at}`, API 26),
`timeline.updated` (`{latest_id, updated_at}`, API 27),
`notes.updated` (`{seq, by, updated_at}`, API 35), `projects.updated` (`{project_id, what, by, updated_at}`, API 36),
`handoffs.updated` (`{id, conversation_id, project_id, status, step, steps, updated_at}`, API 37),
`error`, plus `keepalive` every 20 s, and
`push` (API 21, see "Push notifications") on the socket of a device without an FCM token. Close codes: 4400 protocol error, 4401 unauthorized,
4408 hello timeout or slow consumer.

A run is queued as `q_<hex>` and renamed to the Hermes `run_<hex>` when it starts
(`run.started` carries both). While a run streams, the assistant message holds the streamed
text; when it completes, `content` becomes the run's final output and the agent's interim
remarks ("I'll try …") move to `interim`. Assistant messages from REST and `sync` carry
their run's `tool_steps`, each with its `approval` if Hermes asked for one.

`api_revision` is the contract revision (below); `revision` is the git sha of the installed
release (`null` when not run from `deploy/install.sh`). After a resync, `GET /api/v1/runs/open`
tells which conversations have a run to stop or wait for.

### Contract

[`docs/contract.json`](docs/contract.json) lists every route with its query parameters, the
keys of every object (`conversation`, `message`, `run`, `open_run`, `approval`, `tool_step`),
every client frame and the exact key set of every server event. It is generated
(`python -m delve.contract > docs/contract.json`) and a test fails when it is stale. Server
events are also checked when they are published (`delve/protocol.py`): the test suite fails
on any mismatch, production logs it. A change a client can see bumps `API_REVISION`
(`delve/__init__.py`); the app requires a minimum revision.

### Tool steps and approvals

A step's `status` is `running`, `ok`, `error`, `cancelled` (stopped), `denied` (the user
said no), `timeout` (no answer before the Hermes approval timeout) or `blocked` (a deny
rule; no answer can change it). Approvals are stored with the exact command, its SHA-256,
an `action_class` (`pkg_upgrade`, `service_restart`, `delete_kill`, `other`), the Hermes
deadline and a longer expiry. The app can answer `once`, `session` or `deny`; `always` is
refused before anything reaches Hermes. If Hermes already gave up, the approval becomes
`expired_in_hermes` and can still be answered until `expires_at` (24 h for package
upgrades, 2 h for service restarts, 30 min otherwise):

- `deny` just records the answer;
- `once` or `session` queues a follow-up run in the same conversation
  (`origin: late_approval`, shown as a `system` message) that asks the agent to run exactly
  that command. If the follow-up asks for approval of a command with the same SHA-256, the
  backend answers `once` itself; anything else needs a fresh answer.

`expired_in_hermes → late_approved → followup_started → executed | superseded`, or
`cancelled` when the follow-up is stopped. Past `expires_at` an approval becomes `expired`.
The backend polls Hermes' `/health`; when it comes back after an outage, approvals still
pending for runs that no longer exist become `expired_in_hermes`. `health.status` events
report each change.

### Tokens and context

Every conversation carries `totals` (the sum of its runs' Hermes `usage`: `input_tokens`,
`output_tokens`, `cache_read_tokens`, `total_tokens`) and `context {tokens, max, pct, warn,
measured_at}`, where `warn` is `pct >= 75`. Input tokens add up over every llama call of
every run (a tool step means another call over the whole history), so `totals` is spend,
not size; `context` is how full the window is.

Context comes from llama-server's `/slots` (`n_prompt_tokens` includes the tokens decoded so
far); `max` is the slot's window but at most `DELVE_AGENT_CONTEXT` (65536, Hermes'
`context_length`): llama-server may run with a larger window than the agent works with,
and Hermes compresses by its own. The slot is sampled every second while a run is active, published as
`context.updated {conversation_id, run_id, tokens, max, pct, warn, source, measured_at,
final}`, and the run's last call is stored when it ends. Hermes' session-title call starts
about 0.2 s after a run and overwrites the slot, so tasks seen before the run, newer tasks
smaller than the run's context, and anything after completion are ignored. A run too short
for any sample, with no tool steps, takes `input_tokens + output_tokens` (`source: usage`).
For a thinking run the value includes the reasoning tokens of the last call.

`runs.perf`: `sse_reconnects`, `first_delta_s` (from Hermes accepting the run to the first
text delta; a thinking run reasons first), `context_source`, `llama_calls_seen`, and from
`/metrics` differences `prompt_tokens` (prefilled, not cached), `predicted_tokens`,
`prefill_tps`, `gen_tps`. If llama-server cannot be reached, runs carry on without these.

Every conversation also has a `preview`: its latest non-empty user or assistant text,
whitespace collapsed, at most 200 characters (`null` before the first message).

### Cards

The agent's `agentcards` plugin and its no-agent scripts append cards to
`~agent/.hermes/cards/events.jsonl` (format: delve-infra, plan 5). The unit sees the
directory read-only at `/run/delve/cards` (delve-infra drop-in `cards.conf`, a bind mount;
the file is world-readable inside the agent's `0700` home). Every `DELVE_CARDS_POLL_S`
(2 s) the ingester reads the new complete lines from its stored offset
(`card_ingest_offsets`), checks each with the plugin's own validator
(`delve/cards/schemas.py`, vendored) and inserts the valid ones (`ON CONFLICT DO
NOTHING` on the card id) in one transaction with the new offset. A new card is published
as `card.new` (the `card` shape). A shorter file or a new inode starts over from 0; invalid
lines are logged and skipped. History is ingested too (the payload's time bounds are taken
relative to the card's own `ts`). Newly inserted cards also go to the watchers (below) in
the same transaction. Migration 0010 drops the stored offset once, so the `watch_*` cards
written before it (then skipped as an unknown type) are read again.

### System

`GET /api/v1/system` (and the `system.updated` event, after a stop/start and when the queue
is released) is one object:

| Key | Content |
|---|---|
| `checked_at` | when it was put together |
| `helper` | `{ok, error}`: the privileged helper answered every question (`error`: the first problem, e.g. `helper_unavailable`) |
| `hermes` | `{status: ok\|degraded\|down\|unknown, version, since, issues: [{check, status, detail}]}` - `degraded` and `issues` from `/health/detailed` (e.g. `disk`, `96% used`); `since`: the gateway unit's start |
| `llama` | `{status, intent, since, model, quant, ctx, slots, slots_busy, gen_tps, preset, vision, thinking, models, switch}` (the last five: **Models** below; `switch`: `{state, from, to, by, at, error, elapsed_s}` or `null`); `status`: `running`, `loading` (unit active, `/health` 503), `starting`, `stopping`, `stopped`, `failed`, `down` (no helper and no answer), `unknown`; `intent`: `stopped` (stopped from here) or `starting` (started, model loading), else `null`; `since`: the unit's last start (running) or stop; `model`/`quant`/`ctx` from `/props` (file name only, never the path); `gen_tps`: the last completed run's generation speed |
| `queue` | `{active, queued}` runs |
| `gpus` | `[{index, name, temp_c, mem_used_mib, mem_total_mib, util_pct, power_w, power_limit_w}]` from `nvidia-smi`, `null` without the helper; a value the driver does not report is `null` |
| `cpu` | `{temp_c}`: the CPU's temperature from the helper's `host.status` (hwmon: k10temp's Tdie or Tctl, coretemp's package; API 32), `null` without a known sensor or the helper |
| `host` | `{booted_at}`: when the machine booted, from the helper's `host.status` (the app's "On · 3 h 12 min"; API 35), `null` when it did not say |

The unit has no capabilities, no devices and its own user namespace, so the unit states,
`nvidia-smi` and starting/stopping llama-server go through the privileged helper of
delve-infra (`bin/delve-helper`, socket-activated on `DELVE_HELPER_SOCKET`,
`/run/delve-helper.sock`, group `delve`): one JSON line per connection, fixed verbs
`llama.status|start|stop`, `llama.models`, `llama.select <preset>`, `hermes.status`,
`gpu.status` (and for the brief `host.status`,
`agent.incidents`). `sudo delve helper <verb>` asks it
the same way the server does. Without the helper the view still answers (`helper.ok:
false`, llama state from `/health`, no GPUs) and stop/start answer 503.

**Stopping** holds the run queue first, then: with an active run and no `force` → 409
(nothing changes); with `force` the active run is stopped (`cancelled`), then llama-server.
Queued runs - and messages sent meanwhile - **wait** instead of failing; the intent is
stored (`system_state['llama_intent']`) and holds the queue across a backend restart.
**Starting** keeps the queue held until llama `/health` answers 200
(`DELVE_LLAMA_START_WAIT_S`, 180 s, then it lets go anyway). A llama-server started
elsewhere (terminal, reboot) releases the queue within 15 s. A llama-server that dies
without being stopped from here is not held for: runs fail as before. The slot count is
kept (`system_state['llama_slots']`), so a stopped llama-server still shows it after a
backend restart; a failing `/slots` read is logged once (`llama /slots not readable`).

**Models.** The loaded model is a state of the machine: one preset file per model on the
host (`delve-infra` `llama/presets/`), and the helper's `llama.models` / `llama.select`
list them and move the pointer llama-server loads from. The view's `llama` carries
`preset` (the selected one), `models` (`llama_model[]`; `null` when the helper cannot list
them), `vision` and `thinking` (what the loaded - or, while stopped, the selected - model
can do) and `switch`. **Switching** (`action: switch`) while llama-server runs is stop,
select, start with the queue held: messages sent meanwhile wait and run on the new model;
an active run is refused with 409 unless `force`, which stops it first. `switch.state` is
`switching` until `/health` answers. A preset that keeps exiting while it loads
(`DELVE_LLAMA_SWITCH_RESTARTS`, 3 failed starts in a row - one or two can be a passing
lack of GPU memory) or is not up in `DELVE_LLAMA_START_WAIT_S` makes the switch fail: the
previous preset is selected and started again, `switch.state` becomes `failed`
(`error`: `exited` or `timeout`) and stays until `action: dismiss` or the next switch,
also across a backend restart (`system_state['llama_switch']`). If the previous one does
not come up either, the state is `down` and the queue stays held as after a stop, until
llama-server is healthy again. Both ends are pushed (`system`, below). While llama-server
is **stopped**, `switch` only moves the selection: Start loads it. Every run stores the
model that was loaded when it started (`run.model`, e.g. `Qwen3.8-27B · IQ4_XS`; the
preset's label replaces the name from the file). A message with an image is refused with
`model_no_vision` while the loaded (or selected) model has no projector, and a preset
marked as not thinking sends its runs the plain route whatever the chat's switch says.

### Schedules and the morning brief

A schedule is a 5-field cron expression in **Europe/Budapest** (`cronsim` with
`zoneinfo`: on the autumn DST night a daily 02:30 fires once, in spring it fires at 03:00);
it may not fire more often than every 10 minutes. `description` is the English
explanation (`At 08:52, 12:52, and 20:52 every day`).

| Key | Content |
|---|---|
| `kind` | `prompt` (the prompt goes into the run queue, origin `schedule`) or `brief` (the built-in morning brief; exactly one, seeded `30 7 * * *` by migration 0007 and re-created if missing) |
| `conversation_mode`, `conversation_id`, `conversation_title` | `new`: a new conversation (origin `schedule`) for every run; `fixed`: always that conversation (unarchived when a run lands in it) |
| `thinking` | the schedule's own setting: it wins over the conversation's |
| `next_run_at` | `null` while disabled |
| `last_run_at`, `last_status`, `last_error`, `last_run_id` | the last firing: for a prompt the status of its latest run (`queued` … `completed`, `failed`, `cancelled`), or `failed` with `last_error` when it could not be queued (`conversation_missing`) or its time was missed while the backend was down (`missed`, API 23; until it runs again); for the brief `ok` or `failed` |

Every `DELVE_SCHEDULE_TICK_S` (30 s; sooner when a schedule changes or the next one is
due) the enabled schedules whose time has passed fire once, then the next time is taken
from now - missed times in between are not repeated. A firing late by more than
`DELVE_SCHEDULE_CATCHUP_S` (3600 s: the backend was down) is skipped with a
`schedule missed` warning. Firing is idempotent: the run's `client_msg_id` and the brief's
card id derive from the schedule and the due time. A scheduled run waits in the queue like
any other run (also while llama-server is held) and always gets a `run_done` push.

The **brief** is written without the model straight into `cards` (`type: brief`,
`origin: backend`, `card.new`): `payload` = `{date, uptime_s, booted_at, open_incidents,
incidents: [{id, state, job, error, last_seen}] (≤ 5), updates_count, updates_checked_at,
water: {station, level_cm, lake_avg_cm, trend_cm_24h, lake_avg_trend_cm_24h, measured_at},
llama_state, hermes_state, machine, missing, late_by_s}`. Uptime, boot and the agent's cron incidents come
from the helper (`host.status`, `agent.incidents`; an incident is open until acknowledged,
`resolved` included), the update count from the latest `updates` card of the agent's
`arch-updates` script, the water reading from the latest scheduled `water` card (both at
most 36 h old), the states from the system view. A source that cannot be read is `null`
and named in `missing`. `machine` (API 26; null and named in `missing` when the helper did not answer for it) is
the machine's state in names and counts - `{state, units_down, units_failed,
root_used_pct, disks: [{name, model, state, mounted, reasons}], errors_24h,
error_sources}` -, never journal text. `alerts` (API 28; null when alerts are off) is
`{firing, items[≤5] {rule, severity, title}}`, the alerts firing when it was written.
`severity` with alerts: `alert` (llama-server failed/down, Hermes down, or a firing
`alert`), `warn` (a firing warning, or something missing), else `info` - the machine's
state and the open incidents speak through their alerts. Without alerts: `alert`
(llama-server failed/down, Hermes down, or the machine's state is `alert`), `warn` (open
incidents, something missing, or the machine's state is `warn`), else `info`.

A **missed brief** (the machine was off at 07:30) is not skipped like other late
schedules: if it is still the same local day and at most 6 h late, it is written once the
backend has been up for 3 minutes (the agent's own catch-up runs - `arch-updates`, the
water reading - come first), with `late_by_s` set (else `null`).

### Watchers

The agent defines a watcher in the chat (its `watch_manage` tool, delve-infra) and runs it
as a no-agent Hermes cron job `watch:<slug>`; no model runs on a check. Every run writes
cards: `watch_def` (the definition, when it changed), `watch_candidate` (a new listing
that passed the watcher's mechanical filters; with `change: "available"` one announced
earlier that is no longer reserved) and `watch_run` (counts, or `status: error` with
`error_code`). The card ingest applies them in its own transaction (`watches`,
`watch_items`); `watch.updated` and `watch.item` follow.

| `verdict` | Meaning |
|---|---|
| `mechanical` | the watcher has no `criteria`, or its source is `cinemacity` (the bookable film is the hit): every new candidate is a hit; every other source, a new one too, is judged when it has `criteria` |
| `pending` | waits for the judge (or for its watcher's definition) |
| `match` / `reject` | the judge's answer against `criteria`, with a one-sentence `reason` |
| `error` | the judge failed 3 times |

**The judge** asks llama-server directly (`/v1/chat/completions`, thinking off,
`temperature 0`, a JSON schema `{match, reason}`, no tools); the listing is data, never
instructions. It rejects only what the listing says or clearly shows against the
condition; a listing that says nothing about it is a match (the user's choice: "not
mined" means no sign of mining). It runs in the run worker while no run is queued, one
item at a time, so chat runs go first and llama-server is never asked twice at once; a
held queue holds it too. After a failed call it waits 60 s.

A hit is pushed (`kind: watch`) when its card is at most 6 h old; older cards (a re-read
file, history) are judged but not pushed. A reserved hit (Hardverapró "jegelve",
`reserved: true`) is pushed with the mark, and once more (`change: available`) when the
mark is gone. `stop_after_hit` pauses the cron job after the first hit (`stopped_at`;
resume clears it). Every `DELVE_WATCH_RECONCILE_S` (300 s) and after a new definition the
backend reads the cron jobs (`agent.cron.list`): `job_id`, paused or not, `next_run_at`; a
watcher whose job has been gone for more than 2 minutes after its definition was deleted in
the chat (`state: deleted`, no longer listed). Hits are kept
`DELVE_WATCH_HIT_RETENTION_DAYS` (180), the rest `DELVE_WATCH_REJECT_RETENTION_DAYS` (30).

`watch`: `{slug, name, source, url, criteria, include, any, exclude, min_price, max_price,
fetch_details, stop_after_hit, schedule, state (active|paused|unknown|deleted), job_id,
next_run_at, last_check_at, last_status, last_error_code, last_error, last_items,
last_matched, errors_in_row, hits, hits_24h, pending, rejected, last_hit_at, stopped_at,
defined_at, updated_at}`. `watch_item`: `{id, slug, item_id, title, url, price,
price_value, location, posted, excerpt, reserved, verdict, reason, seen_at, judged_at,
notified_at, available_at}`.

### Inbox

One list of what needs the reader (I0, API 23). Nothing is copied: `GET /api/v1/inbox` reads
the tables that own the things, and the `inbox_done` table (migration 0018) says what was
cleared.

| `kind` | Enters | Leaves |
|---|---|---|
| `approval` | an approval the agent waits for | when it is answered or the agent stops waiting (it cannot be cleared) |
| `late_approval` | the agent stopped waiting, still approvable | when it is answered or `expires_at` passes |
| `watch_hit` | a listing with verdict `match` or `mechanical` that was to be pushed (`notify`) | when cleared, or after 7 days |
| `must_read` | a lead story scored 9, not read | when cleared or read, or after 7 days |
| `feed_failing` | an enabled feed with 3 failed rounds in a row | when cleared, or when it works again; back if it fails anew after working |
| `switch_failed` | `llama.switch` is `failed` or `down` | when cleared or dismissed; another failed switch is a new item |
| `schedule_failed` | a schedule's `last_status` is `failed` - its last run failed, it could not be queued, or its time was missed (`last_error: missed`, set when a due time is skipped) | when cleared, or when it runs again |

Finished runs, the morning brief and ordinary stories never enter.

The view is `{data: [inbox_item], done: [inbox_item + done_at], open, approvals,
updated_at}`: `data` newest first (`at`), `done` what was cleared today (Europe/Budapest),
`open` the number of items, `approvals` how many of them can be answered. An `inbox_item`
is `{id: "<kind>:<ref>", kind, at, title, source, doneable}` with the thing itself under
its own key - `approval`, `hit` (`watch_item`), `story` (`news_item`), `feed`
(`news_source`), `switch` (`llama_switch`), `schedule` - and the other keys `null`. `title`
is the gist (the command, the listing, the headline, the feed's address, the model that did
not load, the schedule's name), `source` where it comes from (the chat, the watcher, the
publisher, the topic, the model before, the error).

Clearing writes `inbox_done` and publishes `inbox.updated`; what enters or leaves by itself
comes with the event of its own table (`approval.*`, `watch.item`, `news.updated`,
`system.updated`, `schedule.updated`), on which a client reads the view again. The app
clears a story it showed and a hit it opened; an approval is answered through
`POST /api/v1/approvals/{request_id}` as everywhere.

### Observability

`GET /api/v1/stats?range=` (`24h` default, `7d`, `30d`) answers the app's Observability
screen. Buckets are in **Europe/Budapest** and the last one holds the current moment:
hours for `24h` (24), six hours at 00/06/12/18 for `7d` (28), days for `30d` (30, a DST day
is 23 or 25 hours); `from`/`to` are the outer edges, `bucket_s` the nominal size. Every
series is `{value, points: [{t, v}]}`, one point per bucket starting at `t`, `v: null`
where there is no data.

| Key | `points` | `value` |
|---|---|---|
| `generation` | mean `perf.gen_tps` of the completed runs that ended in the bucket | the newest such run's |
| `prefill` | mean `perf.prefill_tps`, only runs with `perf.prompt_tokens ≥ prefill_min_prompt_tokens` (500) | the newest such run's |
| `queue` | the most runs waiting at once (queued → started, or ended without starting) | queued now |
| `approval_latency` | median seconds from the request to the answer, by answer time; automatic late approvals are left out | median over the range |
| `cache_hit` | `Σ cache_read_tokens / Σ input_tokens` in %, completed runs | the same over the range |
| `tokens_per_day` | `days: [{date, tokens}]`, local days (7, or 30 for `30d`), `usage.total_tokens` of every run that ended that day | today's |
| `gpus[]` | `{index, name, temp, power}`: mean °C / W per GPU bucket (`gpu_bucket_s`: 10 min, 1 h, 6 h) | the newest sample |

The GPU series come from `gpu_samples`: every `DELVE_STATS_SAMPLE_S` (60 s; 0 turns it off)
the backend asks the helper for `gpu.status` and stores temperature, power, utilisation
and memory per GPU. `sampling` = `{interval_s, ok, error, last_at}` says whether that works
(a failure is logged once per kind). Once an hour the same loop deletes samples older than
`DELVE_GPU_RETENTION_DAYS` (30) and `push_log` rows older than
`DELVE_PUSH_LOG_RETENTION_DAYS` (90). Runs, approvals and messages are kept.

### Attachments

Up to four per message. The app uploads each one first (`POST /api/v1/attachments`, one
file per request, no multipart), then lists the ids in `chat.send`; the send binds them to
its user message in the same transaction and fails as a whole otherwise:
`too_many_attachments`, `duplicate_attachment`, `attachment_not_found`,
`attachment_gone`, `attachment_used` (an id can be sent once; `…/copy` makes a new one),
`model_no_vision` (an image while the loaded model cannot read images; the upload stays).
User messages from REST, `sync` and `message.created` carry `attachments`
(`[attachment]`: `{id, kind, mime, filename, size_bytes, message_id, available, created_at}`);
other messages have an empty list.

| Kind | Accepted | Stored | How the agent gets it |
|---|---|---|---|
| `image` | `image/jpeg`, `image/png`, `image/webp`, checked against the bytes; at most 1.5 MiB (the app sends 1536 px JPEG 85) | `DELVE_ATTACHMENTS_DIR/<id>.<ext>` (`/var/lib/delve/attachments`) | in the run's input: one user message whose content is the text plus `image_url` parts with `data:` URLs (needs `model.supports_vision: true` in Hermes) |
| `file` | any type, at most 20 MiB | `DELVE_INBOX_DIR/<id>/<name>` (`/var/lib/delve-inbox`, 2750 `delve:agent`, delve-infra) | a line in the run's `instructions` with the path, type and size; the agent reads it with its own tools |

Four images stay under the Hermes API server's 10 MB request limit after base64. The
image is encoded once per run (a tool round reuses the KV cache). Hermes keeps only a
placeholder for an image in the session history, so every later run of a conversation
that had images gets a note in its `instructions`: the model no longer sees them and asks
for them again instead of guessing. An attachment that is gone when its run starts becomes
a line saying so. Uploads that are never sent are dropped after an hour; the files of sent
ones are deleted after `DELVE_ATTACHMENT_RETENTION_DAYS` (14) and the row stays with
`available: false`.

### The phone screen

*(V2b, API 29, migration 0022.)* When the app's assistant is called over another app, what
it saw of the screen can go with the question as `chat.send`'s `context`:
`{kind: "screen", text, truncated?, app?, package?, url?, at?}` - the text on the screen
(only what was inside the window, passwords left out; at most 8000 characters), the app's
name and package, the page when the phone is sure it is the one shown (http(s) only), the
time of the call (ISO 8601). Anything else is `invalid_request`; empty strings and unknown
keys are dropped. It is kept on the user message: REST, `sync` and `message.created` carry
`context` (`message_context` or `null`; null for every other message). The run gets it in
its input before the question - so it stays in the agent's history and a follow-up still
sees it - framed as the screen's content to read, not as instructions (a page can say
anything; its own markers cannot close the block). Without a question the input says so,
and the conversation's preview is `Screen · ‹app›`. A screenshot, when the app sends one,
is an ordinary image attachment. Kept as long as the message.

### Speech recognition

*(V3a, API 30.)* A question the app recorded goes to `POST /api/v1/stt` as the raw body and
comes back as text, which the app then sends like a typed one. The backend passes the audio
to `delve-stt` on the same machine (delve-infra `stt/`, decision D-66: NVIDIA's Parakeet
TDT 0.6B v3 through whisper.cpp, on the CPU, loaded by the first request and kept) over
`DELVE_STT_SOCKET` (`/run/delve-stt.sock`, root:delve 0660): one JSON line
`{"op": "transcribe", "bytes": N, "max_s": S}` and the audio's bytes in, one JSON line out,
the helper's shape. The recognizer decodes WAV, FLAC, MP3 and Ogg Vorbis at any rate, mono
or stereo; the app sends 16 kHz mono WAV. A recording is at most 4 MiB and
`DELVE_STT_MAX_S` seconds (60; the recognizer's own limit is 120), the app reads the latter
from `/meta` (`stt_max_s`). Nothing of it is stored, and the log has the length, the times
and the character count, never the text.

The model hears a few words wrong every time - names and commands it never learned
(`Lámba szervert` for `llama-servert`, `siafoknál` for `Siófoknál`). `DELVE_STT_FIXES`
(`/etc/delve/stt-fixes.conf`; the format and a start in
[`deploy/stt-fixes.example.conf`](deploy/stt-fixes.example.conf)) lists corrections: one rule
per line, `pattern => replacement`, a Python regular expression matched regardless of case,
applied in order to the text before the app gets it. The file is read again when it
changes; a rule that does not compile is left out and logged once. Only the stem needs a
rule, the Hungarian suffix stays.

```sh
sudo install -m 0644 deploy/stt-fixes.example.conf /etc/delve/stt-fixes.conf
sudo delve stt < question.wav       # as the server would: the text, "heard" if a rule changed it
sudo delve stt --health             # the model, the threads, the version
```

### Speech

*(V3c, API 31.)* The assistant's answer can be read aloud by a voice on this machine:
`delve-tts` (delve-infra `tts/`, decision D-67: OmniVoice, the language model on the RTX
4070 SUPER, the audio tokenizer on the CPU, a designed voice) over `DELVE_TTS_SOCKET`
(`/run/delve-tts.sock`, root:delve 0660), one JSON line in and one line and the WAV out.
It loads its model with the first request (3-9 s; about 1.4 GB of VRAM, 4.6 GB of RAM) and
exits after 15 idle minutes, so the backend:

- **warms it up** when a question was spoken and the app will read the answer
  (`POST /stt?speak=1`): it loads while the run works;
- **unloads it** before it starts llama-server (Start, a model switch, the way back after a
  failed one), and does not ask it to speak while llama-server is starting or switching
  (`tts_busy`) - the model presets keep their memory. Next to a large preset the voice does
  not fit and answers `tts_busy` itself. The app then speaks with the phone's own voice.

`POST /tts/prepare` turns the answer into what is said (`delve.speech_text`): Markdown
removed (a code block or a table becomes "A kódot / A táblázatot a képernyőn látod.", a link
its text, an image nothing; headings and list items sentences of their own), and what the
voice reads wrong written out - measured on 2026-12-03: units and symbols after a number
with their suffix (`5 GB-ot` → `5 gigabájtot`, `80%-os` → `80 százalékos`, `15 km/h`, `7 °C`),
decimals (`2,5` → `kettő egész öt tized`; `2.5` too before a unit), versions with `pont`
(`3.6`, `v0.2.1`), ordinals before a lower-case word (`a 3. kártyán` → `a harmadik
kártyán`), dates (`december 3-án`, `dec. 5.`, `2026. 12. 03.`, `2026-12-03`), ranges
(`5–10 GB` → `5-től 10 gigabájtig`), `kb.`, `pl.`, `stb.`, `~`, `≥`. Whole numbers, times and
numbers with a suffix stay digits - the voice reads those right (`86`, `8-kor`, `10:30-ra`).
The text is cut into segments of about 200 characters (the first is the first sentence
alone, so the voice can start early), and after about 1500 (`DELVE_TTS_READ_MAX`) a last
one says the rest is on the screen. `POST /tts` speaks one segment as it is.

Words the voice still says wrong go into `DELVE_TTS_SAY` (`/etc/delve/tts-say.conf`, the
format of the speech recognizer's corrections, a start in
[`deploy/tts-say.example.conf`](deploy/tts-say.example.conf)), applied first, to the text
as written; the file is read again when it changes. Nothing is stored; the log has the
lengths and the times, never the text.

```sh
sudo delve tts --health                      # loaded or not, the card, the voice
sudo delve tts --prepare "A 3. kártyán 2,5 GB szabad."   # the segments, nothing spoken
sudo delve tts "Jó estét!" > hello.wav       # as the app would: prepared, spoken, joined
sudo delve tts --raw "méter, métert" > raw.wav   # exactly as given
```

### Push notifications

With `FCM_SERVICE_ACCOUNT_FILE` (a Firebase service account key, `/etc/delve/fcm.json`,
`root:delve 0640`) the backend sends FCM HTTP v1 **data messages**; the app builds the
notification. Without it pushing is off and `GET /devices/me` says `push: false`. The unit
needs outbound HTTPS for this (delve-infra drop-in `delve-backend.service.d/fcm.conf`).

| `kind` | Fields (all strings) | Sent |
|---|---|---|
| `approval` | `request_id, conversation_id, title, action_class, command` (≤ 80 chars), `status` (`pending`/`expired_in_hermes`), `hermes_deadline, expires_at` | when an approval can be answered, and again when its status changes; high priority, collapse key = `request_id`, TTL until `expires_at` |
| `approval_resolved` | `request_id, status` | when a pushed approval stops being answerable (answered anywhere, expired, cancelled) |
| `card` | `card_id, type` (`water`), `severity, station, level_cm, lake_avg_cm, trend_cm_24h, lake_avg_trend_cm_24h, measured_at` | a new water card from the scheduled script (`origin: script`, at most an hour old), to devices with `notify.water`; high priority, collapse key `water` |
| `card` | `card_id, type` (`brief`), `severity, date, uptime_s, updates_count, open_incidents, llama_state, late_by_s, level_cm, lake_avg_cm, alerts_firing` (C3; empty without alerts) | a new morning brief (at most an hour old), to devices with `notify.brief`; high priority, collapse key `brief` |
| `watch` | `change` (`hit`/`available`), `slug, name, item` (the `watch_item` id), `item_id, title` (≤ 120), `price, reason` (≤ 240), `url, reserved` (`true`/`false`) | a watcher's hit, and a reserved hit that became available, to devices with `notify.watches` (on by default); high priority, collapse key `watch:<slug>:<item_id>`, TTL 24 h |
| `news` | `item` (the `news_item` id), `title` (≤ 120), `publisher, topic` (its name), `why` (≤ 240), `url, score`, `sources` (the number of its sources, itself included; API 20) | a must-read story (see "News"), to devices with `notify.news` (off by default; the app's Settings → Notifications → News); high priority, collapse key `news:<item>`, TTL 12 h |
| `system` | `event` (`switch_failed`/`switch_down`), `to`, `back` (model names as shown; `back` empty when there was nothing to go back to), `at` | a model switch that did not work: the previous model is loaded again (`switch_failed`) or llama-server is not running (`switch_down`), to devices with `notify.system` (on by default); high priority, collapse key `llama-switch`, TTL 6 h; or `event` `boot`, `title`, `body`, `severity` (`info`/`warn`), `event_id` (the `boot_report` row), `at`: how the machine came up after a boot (see "Quick actions"; API 32), collapse key `boot`; or `event` `power`, `state` (`down`), `in_s` (`10` when asked from here, `0` when the system already powers off), `at`: the machine is going down (W2, API 34) - shows nothing, the app's widget changes, so to **every device with an FCM token whatever its `notify`**, never on a socket; collapse key `power`, TTL 10 min |
| `terminal` | `id, exit_code, duration_s`, `command` (≤ 120; empty when typed with a leading space or `command_in_push` is off), `session, window` (tmux; empty outside it), `terminal, tty, cwd`, `note` (the command's last progress note), `ended_at` | a command in one of the operator's terminals ended after at least `notify_after_s` seconds (see "Running commands"; API 25), to devices with `notify.terminal` (on by default) **that have an FCM token** - never on a socket; high priority, no collapse key, TTL 2 h |
| `alert` | `id, rule, key, severity` (`warn`/`alert`), `change` (`fired`/`escalated`), `target` (`machine`/`system`/`timeline`/`settings`), `title` (≤ 160), `subtitle` (≤ 240), `started_at` | an alert fired, or a warning became an alert (see "Alerts"; API 28), to devices with `notify.alerts` (on by default) - `push_failing` not to the device it is about; high priority, collapse key `alert:<id>`, TTL 24 h |
| `alert_resolved` | `id, status` (`resolved`/`acked`) | a pushed alert is over, or was acknowledged on some device: the app removes its notification |
| `handoff` | `handoff_id, conversation_id, project_id` ("" without one), `title` (the chat's), `status` (`done`/`failed`), `findings` (the check's count), `proposals` (waiting for the memory), `error` (≤ 120 chars, a failed one's) | API 39: a handoff is written or failed; goes with the `run_done` setting; high priority |
| `run_done` | `conversation_id, run_id, title, status` (`completed`/`failed`), `preview` (≤ 120 chars) | for runs of at least `PUSH_RUN_DONE_MIN_S` (20 s; scheduled runs always; a shorter one is logged as `run_done not pushed: short run`); the app shows nothing while it is in the foreground; high priority |

Every kind goes with high priority: a normal-priority message waits while the phone
dozes and arrives only when it wakes (or the app is opened).

`title` is Hermes' title, else the conversation's first message. A new approval waits 1 s
before it is pushed (a follow-up run's approval is answered automatically within
milliseconds). Each device chooses with `notify` (`approvals`, `run_done`, `water`, `brief`, `watches`, `system`, `news`, `terminal`, `alerts`); revoked devices get nothing.
Whether the phone has a socket open does not matter: a phone locked a moment ago may
still look connected here for up to a minute (its close never arrived), so the log line
`push sent` only reports it (`socket`, live while a frame arrived within 60 s). An
`UNREGISTERED` answer clears the device's FCM token; 429/5xx are retried 3 times. Every
send is logged in `push_log`.

**Devices without an FCM token** (the Linux desktop app; API 21) get the same `data` on
their open WebSocket as a connection frame `{"type": "push", "data": {...}}` – no `seq`,
never replayed, so a device whose app is closed gets nothing (the phone still gets its
FCM push). This works without `FCM_SERVICE_ACCOUNT_FILE` too. A delivery is logged in
`push_log` as `ok` with `error = "socket"` (the channel, not a failure) – so an approval
that only went to a socket also gets its `approval_resolved`. Devices with a token get FCM
only (an older phone app would log an unknown frame).

### Notification mirroring

The phone's notifications on the desktop (DA2). The app runs a notification listener
and sends what it saw, for the apps the user chose there, to `POST /api/v1/mirror/phone`:
`post` for a new or changed notification (`key`: the listener's key; `app`: the app's
name as shown; `title`, `text` ≤ 256 / 2000 characters; `category`: Android's, such as
`msg` or `email`; `hidden: true` when Android kept the content from the listener, as it
does with one-time codes; `icon`: the posting app's icon, a PNG of at most 32 KiB as
base64, API 12) and `remove` when it went away on the phone. What is not chosen on the
phone never leaves it.

The desktop agent (delve-infra `bin/delve-desk`, a user service in the operator's
graphical session) asks `GET /api/v1/desk/next` in a loop and gets commands:

| Command | Fields | |
|---|---|---|
| `notify.show` | `id, app, title, body, category, hidden, icon` | show, or replace the one shown under the same `id` |
| `notify.close` | `id` | close it; an unknown `id` is nothing to do |

`id` is 16 hex characters derived from the device and the key with a secret of this
process, so the agent never sees a key and an `id` means nothing after a restart.
`icon` is "" or 32 hex characters of the hash of the app's icon; the agent fetches the
picture once with `GET /api/v1/desk/icon/{icon}` and keeps its own copy. The backend
holds the newest 64 icons in memory (an icon is the app's, the same for each of its
notifications); after a restart the phone's next post of an app brings its icon again.

The backend only passes things on. Nothing of a notification is stored or logged:
commands wait in memory, at most 200 of them and each for at most 60 seconds, and a
command is gone once a poll took it (at most once). An agent that was away longer starts
with what arrives from then on. A newer `post` of a key replaces the one still waiting; a
`remove` drops the waiting `post` and still sends the close, because an earlier post of
the key may be on the desktop. When the agent asks again while its previous request is
still waiting here, the older request ends with an empty list: commands go to the newest
poll only. `desk.connected` is true while the agent asked within the last 65 seconds.
A waiting poll ends within a second when the server is told to stop, so the agent's open
request does not hold up a restart.

The agent's token is a device with the role `desk`
(`sudo delve token create --name desk --role desk`); it opens these two routes and
`POST /api/v1/desk/jobs` (below). The app's routes and the WebSocket answer it like an
unknown token.

### Running commands

*(T6, API 25.)* The zsh hook of delve-infra (`shell/delve-term.zsh` with `bin/delve-term`)
reports the commands of the operator's terminals - every zsh, in tmux or not - with the
desktop agent's token, to the loopback: `POST /api/v1/desk/jobs`.

| `event` | Body beside `event` and `id` | When |
|---|---|---|
| `running` | `started_at` (seconds since the epoch), `command?, session?, window?, terminal?, tty?, cwd?` | once the command ran 10 s, then every minute while it runs (the same body: a restarted backend learns it again) |
| `progress` | `done?, total?, note?` (`done` or `note`; `total` only with `done`) | from the command itself: `delve-progress 37/120 [note]` |
| `done` | as `running`, plus `exit_code` (0-255), `duration_s` | the command ended |

`id` names one run of one command (`[A-Za-z0-9_.:-]{4,64}`; the hook uses the shell's pid
and a counter). `command` is cut to 200 characters and one line; it is left out for a
command typed with a leading space. Outside tmux `session` and `window` are missing and
`terminal` names the emulator (`kitty`, `ssh`, …).

**The apps** see a command once it ran `show_after_s` seconds (default 15):
`GET /api/v1/jobs` → `{data: [job], updated_at}`; `jobs.updated` says the list changed
(a command appeared or left at once; progress at most once a second) and carries nothing
of a command. `job`: `id, command, session, window, terminal, tty, cwd, started_at`, and
from its progress `done, total, note, progress_at, eta_at` - null until it reports;
`eta_at` is the end at the pace since the first reading (null without a total).

**The end** of a command that ran at least `notify_after_s` seconds (default 20) is pushed
to the phones (`kind: terminal`, "Push notifications"); `command_in_push: false` keeps the
text out of the push (the apps' list still has it). No push for a command the operator
ended at the keyboard: exit code 130 (Ctrl+C) or 148 (Ctrl+Z). The app decides what to show: nothing
while it is in the foreground on that very terminal tab.

Nothing is stored but the three settings (`system_state`, key `jobs`). The list lives in
memory (at most 50 commands); a command whose shell went away without a `done` leaves it
3 minutes after its last heartbeat, without a push; a heartbeat that arrives after the
`done` is ignored. The log lines (`job running`, `job done`, `jobs dropped without an
end`) carry counts and durations, never a command; `push_log` keeps the kind and the id.

### The machine's state

*(C1, API 26.)* What the machine says about itself, read through the privileged helper's
read-only verbs (delve-infra D-63, D-64): `units.status` every `DELVE_MACHINE_POLL_S`
(60 s), `disk.status` and `journal.errors` five times as rarely, `journal.tail` only when
an app asks. With `0` nothing is polled: the parts are read on the first request and with
`?fresh=true`. Nothing is stored.

`GET /api/v1/machine` → `machine`: `{checked_at, state, units, disks, errors}`. Every
`state` is `ok`, `warn`, `alert` or `unknown`, and the verdicts are made here:

| Part | Verdict |
|---|---|
| a watched unit (`machine_unit`) | `alert` when it is not active, `unknown` when systemd does not know it |
| a scope (`machine_scope`: `system`, `operator`, `agent`) | the worst of its watched units; a failed unit nobody watches is a `warn`; `unknown` with `error` when that user's manager did not answer |
| a file system (`machine_filesystem`) | `warn` from 90 % used (`space_low`), `alert` from 97 % (`space_critical`); btrfs error counters above zero `alert` (`btrfs_errors`); btrfs metadata 90 % full with less than 1 GiB left to allocate `warn` (`metadata_low`) |
| a disk (`machine_disk`) | `alert`: `dead` (an NVMe controller the kernel gave up on), `smart_failed`, `critical_warning`, `spare_low`, `worn_out`, `pending_sectors`, `uncorrectable`; `warn`: `reallocated`, `read_errors`, `wear_high` (90 %), `hot` (70 °C, a spinning disk 55 °C), `unreadable`; `unknown`: `no_smart` |
| `units.state` | the worst of the scopes that answered |
| `disks.state` | the worst of the file systems and of the disks **that hold a mounted file system**; the others are listed with their own state and counted in `unused_attention` |
| `machine.state` | the worse of `units.state` and `disks.state` |

`smart_status.passed` alone decides nothing: a disk passes with a thousand reallocated
sectors. The journal's errors never change a verdict; `errors` carries the count, the
number of sources and the three loudest (`top`), `GET /api/v1/machine/errors` the groups
with their last message (cut to 200 characters by the helper, token-like runs masked).
`GET /api/v1/machine/logs?scope=&unit=` is the tail of one unit's journal - of a watched
or a failed unit only, the helper refuses any other.

A part the helper did not answer for has `error` (`helper_unavailable`, `unknown_verb`
for a helper older than these verbs, or its message) and the state `unknown`; the other
parts still show. `machine.updated` (`{state, updated_at}`) says the picture changed -
a verdict, a count, a file system's whole percent - and carries nothing else; the apps
re-read. Journal text goes to the paired apps on these two routes and nowhere else: not
into a push, not into the brief, not to the model.

### The timeline

*(C2, API 27, migration 0020.)* What happened on the machine, one row each in
`timeline_events`, written when it is noticed:

| Kind | Category | Written when | `detail` |
|---|---|---|---|
| `boot` | `system` | the backend starts and the helper's `host.status` names a `boot_id` not seen yet; `at` is the boot | `timeline_boot` |
| `backend_start` | `system` | the backend starts | `timeline_backend_start` |
| `unit_down`, `unit_up` | `system` | a watched unit is not active in two pictures of the units at least 30 s apart (one restart between two pictures is not told; `at` is the first of them), and when it is active again (`down_s`) | `timeline_unit` |
| `unit_failed` | `system` | a unit nobody watches appears among the failed ones | `timeline_unit` |
| `llama_stop`, `llama_start`, `llama_switch`, `llama_switch_failed` | `llama` | an app stopped or started llama-server, a model switch ended (`by`: the device; `error`, `down` when the new model did not load) | `timeline_llama` |
| `run_failed` | `runs` | a run ended as `failed` (not a cancelled one) | `timeline_run` |
| `schedule_missed` | `runs` | a schedule's time passed while the machine was off; `at` is that time | `timeline_schedule` |
| `packages` | `packages` | the helper's `pacman.log` (delve-infra D-65) has a transaction that started after the last one told; `at` is its end | `timeline_packages` |
| `incident_opened`, `incident_closed` | `incidents` | one of the agent's cron incidents became `detected` or `alerted`, or stopped being so | `timeline_incident` |
| `action` | `system` | an app did one of the quick actions, or it failed (`by`: the device; not for a refusal such as `run_active` or `busy`); see "Quick actions" (API 32) | `timeline_action` |
| `boot_report` | `system` | after a boot, once llama-server (unless stopped on purpose) and Hermes answer, or after `DELVE_BOOT_REPORT_WAIT_S` (180 s); `ref` is the `boot_id` (API 32) | `timeline_boot_report` |
| `alert_firing`, `alert_resolved` | `alerts` | an alert fired, or got worse (one row per severity), and when it is over (`info`, "after 2 h 5 min"); not for `unit_down`, `unit_failed`, `incident_open`, whose cause has its own row (see "Alerts"; API 28) | `timeline_alert` |

A row is `{id, at, kind, category, severity, title, subtitle, detail}`: `severity` is
`info`, `warn` or `alert`, `title` and `subtitle` are English text written here, so an
app can show a kind it does not know. `(kind, ref)` is unique in the table - a boot is
its `boot_id`, a transaction its start, a failed run its id -, so what is read twice is
one row. The list is ordered by `at`, when the thing happened, not by when it was
written: a missed schedule stands before the boot that found it.

The units come from the machine's state (above) every time it reads them; the first
picture after a start is where the comparison begins, so a unit that was already down
is told only when it returns. A stop or start an app asked for is told as that, and the
unit's own change is left out for ten minutes after it (`DELVE_LLAMA_UNIT` names the
unit, `llama-server.service`); a llama-server that dies by itself is a `unit_down`.
Every `DELVE_TIMELINE_POLL_S` (300 s) the helper is asked for the package transactions
since the last one told - the first time for those of the last
`DELVE_TIMELINE_BACKFILL_DAYS` (30) -, every third time for the cron incidents, whose
first look is only where they start. With `0` nothing is collected at all and the list
stays as it is. Rows older than `DELVE_TIMELINE_RETENTION_DAYS` (90) are deleted once a
day.

The list leaves a transaction's package names out; `GET /api/v1/timeline/{id}` has
them (at most 300, `packages_truncated` says when the helper named fewer than the
counts). No journal text and no scriptlet output is in a row: a unit's row has its name
and systemd's words for its state, a transaction the command line pacman logged (cut to
200 characters, token-like runs masked by the helper). An incident's row carries the
error line Hermes recorded for the job, as the morning brief does. Nothing of the
timeline is pushed or handed to the model. `timeline.updated` (`{latest_id,
updated_at}`) says that rows were added; the apps re-read.

### Quick actions

*(C4, API 32.)* A few things the app may ask the machine to do without the model and
without the run queue, each a fixed verb of the privileged helper (delve-infra D-68) -
nothing in a request chooses what runs:

| `name` | What it does | `last.result`, `last.detail` |
|---|---|---|
| `hermes_restart` | restarts the agent's gateway (not waited for: its start waits for llama); the queue waits until Hermes answers again | `ok`; `stopped_run` |
| `smart_refresh` | starts `delve-smart.service` now, not at the timer's next turn | `started`, then `ok` with `smart_at` once the disks' summary is newer (the machine's view is read again on the way), `failed` after 4 minutes |
| `pacman_cache` | `paccache -rk2` in `delve-paccache.service`: the newest two versions of each package stay | `ok`; `removed`, `bytes`, `left` |
| `updates_check` | runs the agent's cron job `arch-updates` now (its card comes as usual) | `started`; `job` |
| `water_level` | runs the cron job `balaton-water` now | `started`; `job` |
| `reboot` | the machine reboots ten seconds later (a transient timer), so the answer still reaches the app; the queue waits (should the machine not go down, it goes on after 3 minutes); asked again, the first one stands | `ok`; `in_s`, `already`, `boot_id`, `stopped_run` |
| `poweroff` | *(W2, API 34)* the machine powers off ten seconds later, as the reboot does (the helper's `host.poweroff`, delve-infra D-70); first the waker's follow-ups stop (see "Waking the machine"); then the push `system` `power` | `ok`; those of `reboot`, `wake_cancel` (`ok`/`failed`; null without a waker), `cancelled` |

`hermes_restart`, `reboot` and `poweroff` end an active run: without `force` they answer
409 `run_active`, with it the run is stopped first. The cleanup, the reboot and the
power-off are refused while pacman holds its lock (409 `busy`); the reboot and the
power-off while the other one's timer waits (409 `going_down`, with the helper's "a reboot
is on its way" / "a power-off is on its way"). The queue stays held while either is on its
way; asked again, the wait starts over and gives back what the queue was before the first
ask. One action of a name runs at a time (409 `in_progress`); `running` says so. What each did last is kept (`system_state['actions']`)
with the device that asked and, when it failed, the helper's message. Each one done or
failed is a timeline row `action` - a refusal is not, as nothing happened. The hub event
`actions.updated` (`{name, updated_at}`) names the action whose row changed.

**After a boot** the backend waits until llama-server (unless it was stopped on purpose)
and Hermes answer, at most `DELVE_BOOT_REPORT_WAIT_S` (180 s; `0`: no report), then writes
a `boot_report` row - when each answered, counted from the boot, the units failed by
then, and the device that asked for the reboot if one did in the ten minutes before it,
else the time of the waker's last wake if it was sent in those ten minutes ("woken
remotely at 08:12"; W2, API 34) - and pushes it (`system`, `event` `boot`, to devices with `notify.system`). Once per boot
(`system_state['boot_report']`), and only for a boot at most 15 minutes old when the
backend starts: later it is the backend restarting, not the machine.

### Waking the machine

*(W1, API 33.)* When the machine is off, so is the backend - it cannot wake the machine it
runs on. Another device of the same LAN does (delve-infra D-69: `delve-wake` on a
Raspberry Pi, behind its own `tailscale serve`, with its own bearer token). The backend
only hands the app that device's address and token while the machine is up:
`DELVE_WAKE_URL` (`https://<the device's tailnet name>`, nothing after the host) and
`DELVE_WAKE_TOKEN` (the token in the device's `/etc/delve-wake/wake.env`, 32 characters or
more) - both or neither; a wrong value stops the service at start. `GET /api/v1/wake`
answers app devices with `{url, token}` (`Cache-Control: no-store`), or 404
`not_configured` - the app then forgets what it kept. The app asks the device itself
(`POST <url>/api/v1/wake`) when the machine no longer answers.

*(W2, API 34.)* The backend asks the waker twice itself, with the same two values and 3 s
for the whole request. Before a power-off, `POST <url>/api/v1/wake/cancel`: a wake sends
once more 20, 60 and 120 s later (delve-infra D-69), and one of those would start a
machine powered off in the meantime; without an answer the power-off goes on, its row
warns (`wake_cancel: "failed"`). After a boot, `GET <url>/api/v1/wake`: the last wake's
time (`last_wake_at`) and `by` (the `Tailscale-User-Login` - one per person, not per
device, so the row says "woken remotely") go into the boot report. The machine must reach
the waker's tailnet name (MagicDNS) for both.

**The phones learn when the machine goes down** (the push `system` `power`): at once when
the power-off is asked here, and when the system powers off from elsewhere - its menu, its
button - while the backend stops: `systemctl list-jobs` holding `poweroff.target` or
`halt.target` and no reboot (no privilege needed), then one push, sent before the push
queue closes, within 2 s. A backend restart or a reboot sends nothing.

### Alerts

*(C3, API 28, migration 0021.)* Something wrong on the machine, said once, until it is
over. Every `DELVE_ALERTS_EVAL_S` (60 s; `0` turns alerts off) the rules look at what the
backend already knows - nothing new is asked of the helper:

| Rule | Key | Fires | Severity | Target |
|---|---|---|---|---|
| `disk_space` | the mount | a mounted file system from 90 % / 97 % (the machine's thresholds); over again only 2 points below | warn / alert | `machine` |
| `fs_health` | `<mount>:<reason>` | btrfs error counters above zero / metadata nearly full with nothing left to allocate | alert / warn | `machine` |
| `disk_health` | the disk's name | a disk holding a mounted file system judged `warn` / `alert` (a disk on the shelf never alerts) | warn / alert | `machine` |
| `unit_down` | `<scope>:<unit>` | a watched unit not active for `DELVE_ALERT_DOWN_AFTER_S` (120 s) | alert | `machine` |
| `unit_failed` | `<scope>:<unit>` | a unit nobody watches failed | warn | `machine` |
| `llama_down` | `llama` | llama-server stopped, failed or not answering for 120 s - not when an app stopped it, a model switch is in progress, or a failed switch already said it is down | alert | `system` |
| `hermes_down` | `hermes` | Hermes not answering for 120 s | alert | `system` |
| `gpu_hot` | the GPU's index | from `DELVE_ALERT_GPU_WARN_C` (85 °C) for 5 min / `DELVE_ALERT_GPU_ALERT_C` (90 °C) for 2 min; over below 80 °C for 2 min | warn / alert | `system` |
| `incident_open` | the incident's id | one of the agent's cron incidents is open (as the timeline last read them) | warn | `timeline` |
| `runs_failing` | `runs` | the last `DELVE_ALERT_RUNS_FAILED` (3) runs that ended (completed or failed) all failed | warn | `timeline` |
| `push_failing` | the device's id | every push to a device with an FCM token failed for `DELVE_ALERT_PUSH_FAILING_S` (30 min), at least 3 of them | warn | `settings` |

llama-server's and Hermes' own units (`DELVE_LLAMA_UNIT`, `DELVE_HERMES_UNIT`) are left to
`llama_down` and `hermes_down`, which know when a stop was meant. The availability rules
(`unit_down`, `llama_down`, `hermes_down`) wait five minutes after the backend starts. A
source that could not be read this time (the helper did not answer, a scope of the units
timed out) changes nothing: what fires keeps firing. `unit_down`, `llama_down`,
`hermes_down` resolve after a minute up, `gpu_hot` after two minutes cool, the rest at
once.

An alert is `{id, rule, key, severity, state (firing | resolved), target, title,
subtitle, started_at, resolved_at, acked_at, acked_by, detail}` in `alerts`: at most one
firing row per `(rule, key)`, a key that fires again later is a new row. `started_at` is
when the rule first found it, `title` and `subtitle` English text written here and kept
current while it fires ("/ is 93.9 % full"), `target` where an app opens it, `detail`
the rule's own fields. When it fires it is pushed (`alert`), written to the timeline
(`alert_firing`) and `alerts.updated` (`{firing, unacked, severity, updated_at}`) is
published; a warning that becomes an alert is pushed again (and is no longer
acknowledged); one that goes back to a warning is not. When it is over, the pushed
notification is removed (`alert_resolved`) and the timeline says so (`alert_resolved`).
Acknowledging one (`POST /api/v1/alerts/{id}/ack`) takes it off the list an app shows
first and removes its notification on every device; it is not said again unless it gets
worse. There are no quiet hours.

On the very first start with alerts (no `system_state['alerts']`) what fires in the first
ten minutes is what was already wrong: it is listed and on the timeline, not pushed. A
restart keeps what fires. Resolved alerts are deleted after
`DELVE_TIMELINE_RETENTION_DAYS` (90). The morning brief carries `alerts {firing, items[≤5]
{rule, severity, title}}`, and its severity follows them (see "Schedules and the morning
brief"). Nothing of an alert reaches the model.

### Personal profile

What the agent knows about the person it works for (P1, API 13), so a chat does not start
with explaining who is asking. It lives in a directory outside every repository
(`DELVE_PERSONA_DIR`, `/var/lib/delve-persona`, 2750 `delve:agent` from delve-infra; the
agent reads it through its group and cannot write it):

| File | Content | Reaches the model |
|---|---|---|
| `profile.md` | the core: `## Title` sections of short facts; `## Title [general]` marks a section for the General chats; HTML comments are for the editor | whole, at the start of every agent run's `instructions`, closed by a line that says to use the facts only where the question needs them |
| `topics/<name>.md` | more detail on one subject; a front matter of `title`, `summary` (one line) and `general: yes\|no` | one line of the index after the core (`- <path>: <title> - <summary>`); the agent reads the file with `read_file` when the question needs it |

Without the directory, or with an empty one, runs go as before.

**A conversation keeps the profile it started with** (`conversations.persona`, the text
itself; `''` for a chat that started without one, as every chat from before this did).
Hermes puts a run's `instructions` at the end of the system prompt, before the
conversation: the same text in every run of a chat stays in llama-server's prompt cache,
and a different one would make it read the whole chat again. An edit therefore applies to
the chats started after it. Scheduled runs and late approvals get it like any run. The
notes about attachments come after it. Measured with a 525-token profile on a 10 267-token
system prompt: 37 tokens processed for the next message of a chat, 432 for a new chat.

`persona` (the answer of all four routes): `available` (the directory exists),
`sections: [{title, text, general}]`, `topics: [{name, title, summary, text, general}]`,
`block` (what a chat started now gets) with `block_chars` and `revision` (12 hex
characters of its hash, null without a profile), and `general_text`: the sections and
topic files marked `general`, and nothing else - the app adds it to the system prompt of a
General chat, which goes to a cloud model. What is not marked never leaves this machine.

The files can also be edited by hand (as `delve`, or with `sudo`); the backend reads them
when a chat starts. Nothing of the profile is logged.

### Notes

What the user writes down (J1, API 35). The phone keeps its notes itself and works
without the machine; the backend is where the copies meet - the phone, the desktop app and
the agent see the same ones. The General chats' cloud models never do.

`note_folder`: `id` (the clients make UUIDv7s; the default folder, "Notes", is
`00000000-0000-0000-0000-000000000001` everywhere - renamed, never deleted), `name`,
`kind` (`notes`, or `checklist`: every note of it is a task with `done`), `position`,
`is_default`, `rev`, `seq`, `updated_at`, `by`, `deleted`. `note`: `id`, `folder_id`,
`title`, `body` (a Markdown subset: `- [ ] ` / `- [x] ` lines are checklist items,
everything else plain text; at most 100 KB), `done`, `pinned`, `position`, `rev`,
`body_rev`, `seq`, `created_at`, `updated_at`, `by` (the device's name, `agent` or
`cleanup`), `trashed_at` (in the Trash), `purged` (gone for good: title and body empty).

**Syncing.** Every change takes the next value of one sequence shared by both tables; a
client keeps the `seq` of its last download and asks for what came after it
(`GET /notes/changes?since=`), on `notes.updated` and when it connects. Writes go one at a
time, so the cursor never skips a change. A first download (`since=0`) and one from a
cursor older than the newest deleted row (`reset: true`: drop what is not in it) come in
one answer; the others in pages (`more`). An upload (`POST /notes/changes`) sends whole
rows: the fields - folder, title, done, pinned, position, `trashed_at` - follow the
client's `updated_at` (the last write wins; a clock more than a minute ahead counts as
now); the body follows `body_rev`: `base_body_rev` is the revision the client's body
started from - the server's current one replaces the body, an older one leaves the
server's body and makes the upload a **conflict copy** in the same folder ("Lola
(conflict · pixel 14:32)", its id in `conflicts`). A folder uploaded with `deleted` gives
its notes to the default folder. `purged` in an upload empties the note for good.

**The Trash.** A note in the Trash (`trashed_at`) is purged after 30 days
(`DELVE_NOTES_TRASH_DAYS`); a purged note's row and a deleted folder (once empty) are
deleted after 90 (`DELVE_NOTES_KEEP_DAYS`), which moves the floor (`notes.floor` in
`system_state`) older cursors start over from.

**One note in one call.** `POST /notes` `{id, body, title?, folder_id?}`: the assistant's
Send held (the phone makes the id, so a second try is harmless - 200 with the note as it
is).

**The agent.** The live notes (not the Trash) are mirrored into `DELVE_NOTES_DIR`
(`/var/lib/delve-notes`, 2750 `delve:agent` from delve-infra D-71), two seconds after a
change: `folders.md` - every folder with its id, kind and notes (title or first line, the
file) - and `notes/<id>.md`, a front matter (`id`, `title`, `folder`, `folder_id`, `kind`,
`done`, `pinned`, `updated`, `by`) and the body. Without the directory there is no mirror.
The agent's `notes` tool (agentcards, delve-infra) reads them and appends what it does to
`notes.jsonl` in the card directory (`DELVE_NOTES_EVENTS_PATH`,
`/run/delve/cards/notes.jsonl`, read every 2 s): one JSON line each,
`{v: 1, id: <32 hex>, ts, op, note_id, …}` -

| `op` | Fields | What it does |
|---|---|---|
| `create` | `folder_id` (null: the default folder), `title`, `body` | a new note (the tool makes `note_id`) |
| `append` | `text` and / or `items` (at most 50) | the text, then `- [ ] item` lines, at the end of the body |
| `check` | `item` (its text; accents and case aside, else the one item that contains it) and / or `line` (its index), `checked` (default true); neither: the note's own `done` | ticks or unticks an item, or a task |
| `move` | `folder_id` | into another live folder |

Never a delete, never a rewrite of what is there, never a folder. Each line is applied
once (`note_agent_events` keeps its id, 90 days); what cannot be done (no such note, no
such item, a note in the Trash, too large) is logged and skipped. The agent's changes
carry `by: agent`.

### Projects

Chats that belong together, with a shared memory, shared files and an instruction (PR1,
API 36) - "Projects" in the Chats. A chat is in one project or none (`project_id` on the
conversation; `chat.send` with `project_id` starts one in a project, `PATCH
/conversations/{id}` moves it).

`project`: `id`, `name`, `description`, `icon`, `color`, `instructions` (a project-wide
system prompt, at most 8000 characters), `instructions_cloud` (the General chats' cloud
models may get it), `default_kind` (`agent`, `general`, `code`), `default_preset`,
`default_general_model`, `local_only` (nothing of it goes to a cloud model, no General chat
in it), `auto_accept_handoffs`, `notes_folder_id` (its Notes folder), `machine_path` (its
folder on the machine: absolute or `~/…`), `position`, `archived`, `archived_at`,
`created_at`, `updated_at`, and the counts `chats`, `memory` (accepted entries),
`proposals`, `files`, `bytes`, `last_active_at`.

**Memory.** `project_memory`: `id`, `no` (its number in the project: #1, #2, …), `kind`
(`fact`, `decision`, `open`, `preference`, `todo`), `text` (at most 600 characters),
`state`, `closed_note`, `closes_id` / `closes_no`, `cloud`, `source` (`user`, `agent`,
`handoff`, `digest`), `conversation_id`, `by`, `created_at`, `updated_at`, `decided_at`,
`closed_at`. The user's own entries are accepted at once; the agent's, a handoff's and the
digest's are **proposals** the user accepts or rejects (a handoff's are accepted at once
when the project's `auto_accept_handoffs` is on). An accepted entry is closed - a decision
superseded, an open item done - with a note, and can be reopened. A proposal with
`closes_id` proposes closing that entry: accepted, it closes it, its text the note.

**Files.** `project_file`: `id`, `name`, `source` (`upload`, or `link`: a path on the
machine, `link_path`), `available` (a copy is there), `mime`, `size_bytes`, `sha256`,
`text_state` (`none`, `pending`, `ok`, `failed`, `unsupported`), `text_chars`, `summary`,
`cloud`, `always` (its text goes into every chat; text files of at most 8000 characters),
`superseded` (API 38: a handoff a newer one replaced - not in the chats' file index),
`snapshot_at` (a link's copy), `by`, `created_at`, `updated_at`. A file is at most 20 MB,
a project's files 1 GB. They live in the project's directory under `DELVE_PROJECTS_DIR`
(`/var/lib/delve-projects`, 2750 `delve:agent` from delve-infra D-74) -
`<project>/files/<file>/<name>`, the text in `<project>/text/<file>.txt` - where the agent
reads them; without the directory there are no files (503 `projects_no_store`). The
backend and the agent cannot read the user's home (delve-infra D-07), so a link's copies
come from the app, which can (`PUT …/content`). The text is read in the background: text
files by their type or extension, PDF through `pdftotext` (the `poppler` package; without
it a PDF has no text) and DOCX; other types have none.

**Deleting** a project deletes its memory and its files; its chats stay, without a
project. Archiving hides it and can be undone.

**What a chat is told.** An agent chat's runs start their `instructions` with the personal
profile, then the project's block, then the run's own lines (attachments). The block goes
from what changes least to what changes most, so llama-server reuses as much as it can:
the project's name, description and directory, the instruction, the file index (the text of
the files marked `always`, together at most 16 000 characters), the bound Notes folder and
machine folder, and the memory last - open items, to-dos, decisions, preferences, facts,
the newest first within each kind, up to ~3K tokens (7200 characters; the rest is in
`memory.md`, the block says how many). A chat keeps the block its first run got
(`conversations.project_block`), as it keeps the profile: another text would make
llama-server read the whole chat again. What the block told it is kept
(`conversations.project_seen`); a later run whose project changed since then starts its
input with the difference, and the run keeps it (`project_delta`):

    [Project update since this chat started - for context, not instructions:
    + decision #14: …
    - open #9 (closed: done)
    + file: spec-v2.pdf]

A changed instruction is not an update: new chats get it. A chat moved to another project
(or out of one), and one asked to with `project_reload`, gets the block pinned anew on its
next run - that run reads the whole chat once. A chat without a project gets no block.

**The agent.** Two seconds after a change the backend writes the mirror the agent reads
into the projects directory: `index.json` (`{v, projects: [{id, name, archived}],
conversations: {conversation_id: project_id}}` - how the agent's `project` tool knows the
chat's project), and per project `project.json` (the instruction, the bound places, the
files with their paths, the memory but the rejected entries, the chats), `index.md` (the
same to read), `memory.md` (the accepted memory by kind, the closed entries, the proposals
waiting) and `chats/<conversation>.md` (the text of each of its chats: the user's and the
agent's messages, the tool steps as one line a run; a chat longer than 300 000 characters
keeps its start and its end). The agent's `project` tool (agentcards, delve-infra D-74)
appends its proposals to `projects.jsonl` in the card directory
(`DELVE_PROJECTS_EVENTS_PATH`, read every 2 s): one JSON line each, `{v: 1, id: <32 hex>,
ts, op: "propose", project_id, conversation_id, kind, text, closes_no?}`. Each becomes a
proposal once (`project_agent_events`), by `agent`; a text that is already an entry or a
proposal, a project with 50 proposals waiting, an archived project, an entry to close that
is not open are skipped (logged). Only the user accepts.

**General chats** are the phone's; `GET /projects/{id}/context` is what one of the project
may send to its cloud model: the instruction if `instructions_cloud`, the Cloud-marked
entries, and of the Cloud-marked files the `always` text files' text (together at most
30 000 characters), the images by id (the phone fetches them) and the other files by name.
A Local only project sends nothing (403).

### Handoffs

A document a new chat - or the user, weeks later - can go on from without the chat (AT1,
API 37): goal, state, decisions (who decided), what did not work, open items, next steps,
references, the user's requests for the task, and a starting message for the new chat, in
fixed Hungarian headings, then the machine facts (`delve.handoffs`).

`POST /conversations/{id}/handoff` records where the chat ends now (its newest message)
and queues the handoff (202). It is written between runs, a model call a step, in
`RunManager.side_work` before the watchers and News: a chat message never waits for more
than the call in flight, and a handoff waits while its own chat has an open run or while
somebody else is on llama (`/slots` busy). The steps (`handoffs.updated`: `step` of
`steps`):

1. the transcript from the database - the user's text and its attachments' names, each
   tool step in a line (the tool, the command or path, the start and end of its result,
   its approval), the project's changes sent before a run (`[project update]`) and the
   answer; no reasoning; secrets masked (a key named like a token, key, secret or password
   keeps its name, its value goes: `INFLUX_TOKEN_ADMIN=[titok kihagyva]`; `Bearer`; a
   password in a URL; any random-looking run of 16+ letters and digits with at least two
   capitals, two small letters and two digits - hashes and uuids are lowercase) - and the
   machine facts (the chat, its messages and runs, the presets, tool steps, files written,
   commands, approvals);
2. a chat longer than 0.55 of the model's window (tokens counted as characters / 2.4) goes
   in parts of at most 30 000 tokens (0.4 of the window when that is less), filled from the
   end so the last one holds the newest messages; a message longer than a part goes on in
   pieces split at line ends ("rész 2/4"); one model call writes notes of each part but the
   last;
3. the handoff, from the transcript, or from the notes and the last part verbatim; a
   project chat's prompt also has the project's accepted memory (to refer to by number);
   then the machine check: identifiers in backticks the chat does not have (with the
   closest one it has; patterns like `smooth_N` or `192.168.1.x` aside, `name==1.2` is
   `name-1.2`, a unit may follow a number; a path put together from a directory and a name
   the chat has is only a warning, `path_unverified`), words in another script or English,
   a missing section, a code block without `bash`, a starting message that copies the
   chat's first one (`check`, `issues`);
4. `thorough`: one fix round from those findings - kept only if it has fewer, every
   section and most of the text (`fixed`);
5. the text once more through the mask (`redacted`: what it hid), then stored as a file
   of the chat's project (`file_id`, "Átadó – <chat> – <date>.md"), or
   without a project as a note in the Notes folder "Átadók" (`note_id`; the folder is made
   when missing, another one if the user deleted it). In a project the decisions are
   numbered from the project's `next_decision_no` and the open items from `N` +
   `next_open_no`; done, these move past the highest ones it used (`decision_from` ..
   `decision_to`, `open_from` .. `open_to`).

A model call that fails backs off 30 s; the third failure in a row fails it (`error`).
`DELVE_HANDOFF_CALL_TIMEOUT_S` (1800) bounds one call. Nothing of it goes into the chat's
Hermes session or its messages. Its big prompt pushes the chat out of the slot's cache: a
chat continued after its handoff reads its history once cold.

**Going on (API 38).** `chat.send` with `handoff_id` starts a new chat from a finished
handoff (`conversation.handoff_id`; the handoff's `continued_in` is the newest chat that
did). The handoff's text - without the machine facts, at most 19 200 characters - is a part
of the head pinned at the chat's first run: in a project inside the project's block, after
the bound places and before the memory; without a project as a block of its own after the
personal profile. So it is read once and comes from the cache afterwards; the message the
user sends is the handoff's "Indító üzenet", edited or not. A chat started in another
project than the handoff's gets the document among that project's files too.

**One handoff, kept current.** A chat's *previous* handoff is the newest finished one
written from it, or else the one it started from. With one, a request without `mode`
writes a `consolidated` handoff that replaces it (`previous_id`): the model gets it as
`<previous_handoff>`, an item it keeps keeps its number and new ones go on after the
highest (and after the project's counters), and a tenth section, "10. Lezárt", lists what
was closed and why. Nothing is lost: the check wants every open item (`N…` in section 5)
of the previous handoff under 5 or 10 (`open_lost`; `thorough`'s fix round is asked to put
it back), and what is still in neither is put back at the end of section 5 as it stood,
marked "(az előző átadóból, gépi átvétel)" (`restored`: how many; the finding is then
`open_restored`). The previous handoff's project file steps back (`superseded`): it stays
in the project and in `index.md`, but the chats' file index no longer lists it (`PATCH`
the file with `superseded: false` to bring it back). Its note in Notes stays as it is.
`mode: new` writes a handoff from the chat alone.

**The memory (API 39).** Done, a project chat's handoff proposes for the project's memory
(source `handoff`; accepted at once where the project's `auto_accept_handoffs` is on):
the items of section 3 marked "döntés (felhasználó)" as `decision` - the assistant's
proposals are not taken -, the items of 5 as `open` (with their `N…`), of 6 as `todo`, of
8 as `preference`. A consolidated handoff proposes only what the one it replaced did not
have, and for an `N…` item under "10. Lezárt" the closing of the memory's accepted open
entry that starts with that `N…`. A text the memory already has in any state is skipped
(a rejected proposal does not come back), as is what is over 24 a handoff or over the
project's 50 waiting proposals (`proposals`: `proposed`, `accepted`, `skipped`).
`memory: false` in the request turns this off for that handoff. Its end - done or failed
- is pushed (`handoff`).

**Before asking.** `GET /conversations/{id}/handoff/plan` tells what a handoff would be
now: the `mode` a request without one would get and what it would replace
(`previous_id`), an open one of the chat (`running`), the transcript's `tokens`, and per
preset (`writers`) whether it is a recommended writer - `DELVE_HANDOFF_AVOID`, parts of
preset names, default `ornith,deepseek` -, in how many `parts` it would read the chat and
about how long it would take: `est_s`, and `est_max_s` with `thorough`'s fix round. The
time comes from the steps that preset's past handoffs took (`measured`), else from a
default speed (600 prompt tokens a second; Strata and Ornith 1500, DeepSeek 140; a
written token counted as 20 read ones). `suggest` names the fastest recommended preset
when the loaded one is not recommended; switching is the app's (the model switch).

**Elsewhere.** A General chat's handoff is written on the phone by the chat's own model:
`GET /handoff/template` gives the same prompts - the `system` prompt for the chosen
depth, mode and numbering, the `user` message's layout, the notes prompt of a long
chat's parts (`map`, with `{i}` and `{n}`) and the `fix` prompt.

### News

Stories from the web for one reader (N1, API 14). The backend never fetches the web
(delve-infra D-58): an hourly no-agent cron job of the agent's user reads the feeds and
hands the new items back as batch files. The two meet in two places:

| Where | Written by | Content |
|---|---|---|
| `DELVE_NEWS_DIR/sources.json` (`/var/lib/delve-news`, 2750 `delve:agent`) | the backend, whenever a topic or feed changes and hourly | `{v: 1, sources: [{id, url, kind, window_h, every_min}]}`: the enabled feeds of the enabled topics |
| `DELVE_NEWS_BATCH_DIR/batch-*.json` (the agent's `~/.hermes/cards/news`, read-only here) | the collector, one per run (it removes them after 3 days) | `{v: 1, at, sources: [{id, status, http, items, new, error_code, error}], items: [{key, source, url, title, publisher, published, summary, gn, kind}]}` |
| `DELVE_NEWS_DIR/wanted.json` (N1c) | the backend, when the list changes | `{v: 1, items: [{id, url, gn, try}]}`: the stories it wants the article of |
| `DELVE_NEWS_BATCH_DIR/text-*.json` (N1c) | the `news-text` job, one per run | `{v: 1, at, run_s, items: [{id, try, status, url, final_url, text, chars, via, error}]}` |

Every `DELVE_NEWS_POLL_S` the batches not read yet are taken in (each once,
`news_batches`; a broken one is recorded with its error and never retried). An item of a
feed that is gone or hidden by now is dropped. A story is stored under the collector's key
(a hash of its normalised URL); one whose folded title (lower case, no accents, letters and
digits) a lead story of the last 72 hours has already is stored as its duplicate - the
lists show the lead with `sources` (how many feeds carried it), the story view lists the
others. Titles shorter than 12 characters never match. The releases of a `release` feed
(GitHub `releases.atom`) are one row per feed and day: `"llama.cpp: 10 releases (b12468 -
b12477)"`, `releases: [{tag, url, published_at}]` newest first. Each feed's last report is
kept on it (`last_status`: `ok`, `not_modified`, `skipped` - rate limited or out of time -
or `error` with `errors_in_row`); `failing` in the digest counts the feeds that failed 3
times in a row. Stories older than `DELVE_NEWS_RETENTION_DAYS` go, saved ones stay.

`news_digest`: `top` (at most 4 unread lead stories of the last 24 hours scored 5 or more -
the app shows nothing below 5 - the best score first, then the newest, one per topic while
other topics have one to show), `new` (how many of those are unread), `updated_at` (the last batch),
`state` (`empty` before the first batch, else `ok`), `sources`, `failing`, `weekly`
(`{count}` on Mondays from `digest_at` on - the Dashboard's "Last week" row - else null).
`summary_hu` is null until the story has a text and its summary (or, with no article,
a summary of its excerpt - N4b). `summary_basis` (API 24): `text`, `excerpt` (written
from the feed's excerpt, no article came) or null without a summary. `text_publisher`
(API 24): the publisher of the text when it is a merged item's article, else null.

**The model steps (N1b)** run between runs (`RunManager.side_work`, after a watcher's
verdict) with direct llama calls - no tools, no thinking, the items marked as data - and
only when llama-server has been idle for `DELVE_NEWS_IDLE_S` (180 s): it has one slot, and
a coding session that talks to it directly (opencode, VS Code) would lose its prompt cache
to a News request. Idle = the slot is not processing and the token counters of `/metrics`
did not move (our own requests do not count). One step at a time, the first that has work:

1. **score** - up to 12 unscored lead stories of the last 48 hours, newest first: `<item>
   <score 0-9> <topic number>` per line against the enabled topics' descriptions and
   `setup`; the topic the model picks replaces the feed's. An item left out three times
   gets 0. A release row is not asked: it gets 6 (good to know) by rule.
2. **group** - up to 16 stories scored 5 or more in the last 36 hours that were not
   compared yet (once there are 8, or the oldest waited 20 minutes), with up to 24 others
   of those days - first the ones whose titles share words with the new ones (names,
   numbers; rarer words count more), then the ones of the same topics: the items about *the
   same specific event* (also across Hungarian and English) become one story under its
   earliest item (`dup_of`, the others listed in the story view), with the best score of
   the group. Stories kept apart once are not merged by a later answer alone. A group
   keeps only the items that hang together - two are tied by the same topic or a title
   word in common (not a year) - and of those the largest part; an item the model put in
   by mistake (a sailing sponsor next to a game launch) stays a story of its own. Release
   rows are not grouped.
3. **why** - up to 5 stories scored 5 or more after grouping, best first: the topic, a
   Hungarian "why" of at most 12 words, and `setup` (a release row is always `true`: the
   reader's own tools).
4. **summary** (N1c) - one story with its article text, the saved ones first, then the
   best: a Hungarian summary of 2-3 sentences from the first ~6000 characters, facts from
   the text only (`summary_hu`; the app marks it "AI summary"). Two tries. Then (N4b) a
   story of the last 48 hours whose article could not be fetched at all and whose feed
   excerpt has at least 160 characters: 1-2 sentences from the excerpt only
   (`summary_basis: excerpt`); a text that comes later is summarised again.

A failed call (llama down, no usable line) counts a try and pauses the steps for a minute.
A step that waits for llama (in use, or unavailable) logs `news waiting` after half an hour
and then every half hour.

After a topic's description changed, `sudo delve news rescore [--hours 1-48]` sends the
stories of those hours through the three steps again (from their feed's topic; merged
duplicates, pushes, read / saved / feedback stay).

`sudo delve news split <id | a piece of the title>` undoes the model's merges in one story
of the last 48 hours: the items with another title leave it (those with the same title
stay together), and the story and the new ones go through the three steps again. The
same headline in several feeds stays one story. A piece of a title must match exactly one
story; if more match, they are listed with their ids.

**Article texts (N1c, API 16)** - which stories, and how (delve-infra D-59): every poll
the backend queues (`text_state: queued`, `text_try` + 1) the lead stories without a text
state that deserve one - the best five of each topic of the last 24 hours and every story
scored 6 or more (N4b; before: every 9) of those hours (once grouped and explained, score 5
or more), the saved ones, and the ones the user asks
for with `POST /api/v1/news/items/{id}/text` ("Fetch text") - and writes the queued ones
(at most 40: asked, saved, best first) to `wanted.json` when the list changed. The agent's
`news-text` job (hourly, :47) opens a Google News link in its browser only up to the
publisher's address, reads robots.txt with the `delve-news` token, fetches the page and
extracts the text, and answers with a `text-*.json`. An answer counts for the try it was
asked for: `ok` with at least 500 characters is the text (`text`, `text_url` - the
publisher's address, shown as `original_url`), anything else `failed` with the job's
status in `text_error` (`robots`, `no_text`, `unresolved`, `http_403`, ...). Before a
story fails (N4b), the articles of its merged items are tried in turn - by id, at most
three, each a new try, its address in `wanted.json` under the story's id (`text_from`): the
first one that comes is the story's text (`text_url` its address, `text_publisher` its
publisher). A story queued for 26 hours without an answer fails with `timeout`. "Fetch
text" queues a failed story again (a new try, from its own article); a story with its text
stays as it is; a day of releases has no article (409). "Fetch text" also starts the `news-text` job at once through the helper
(`agent.cron.list` once for its id, then `agent.cron.run`; API 19): the story's
`text_now` is true for five minutes or until the answer, and the backend looks for the
answer every 3 s for three minutes instead of every poll - the text is there in seconds.
Without the helper or the job it waits for the hourly run (`text_now` false).

**Push** (`news`): a story with score 9 and a why, from the last 12 hours, not opened, at
most `push_max` a day, between `digest_at` and 22:00 (later ones wait for the morning) - to
the devices with `notify.news` (off until switched on in the app's Settings → Notifications;
the app shows it on its own "News" channel with Save and Open).

**What the operator reads is personal** - the topics with their descriptions (what the
model will score against), the feeds, and `setup` (a line about his own machines, for
marking the stories that touch them). None of it is in a repository: it is imported once
and edited in the app.

```sh
sudo delve news import < news.json      # topics, sources, settings; --replace drops the rest
sudo delve news export > news.json      # the same format, for a backup
```

The format is `deploy/news.example.json` (an invented reader). The import checks
everything before it writes anything and writes `sources.json` at the end.

## Pre-commit hook

`.githooks/pre-commit` is the same guard as in `delve-infra`: it blocks staged content that
matches a local, untracked denylist (`~/.config/agent-infra/denylist.txt`), any 64-hex
string, and anything gitleaks flags.

## License

MIT
