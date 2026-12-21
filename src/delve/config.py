"""Runtime configuration, read from the environment (/etc/delve/env in production).

Variable names are fixed and unprefixed per field (see deploy/delve.env.example), so the
same file can be shared with operator scripts.
"""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Annotated, Literal, Self
from urllib.parse import urlsplit

from pydantic import AliasChoices, Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


def _env(name: str) -> AliasChoices:
    return AliasChoices(name)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=None,
        extra="ignore",
        populate_by_name=False,
        frozen=True,
    )

    # --- database (peer auth over the unix socket by default) ---
    database_url: str = Field(
        default="postgresql+asyncpg:///delve?host=/run/postgresql",
        validation_alias=_env("DELVE_DATABASE_URL"),
    )
    db_connect_timeout_s: Annotated[float, Field(gt=0)] = Field(
        default=3.0, validation_alias=_env("DELVE_DB_CONNECT_TIMEOUT_S")
    )

    # --- Hermes API server ---
    hermes_base_url: str = Field(
        default="http://127.0.0.1:8642", validation_alias=_env("HERMES_BASE_URL")
    )
    hermes_api_key: SecretStr = Field(validation_alias=_env("HERMES_API_KEY"))
    hermes_expected_version: str = Field(
        default="0.22.2", validation_alias=_env("HERMES_EXPECTED_VERSION")
    )
    # Per-run thinking route (plan 1.2, decision 121): added to the run body of
    # thinking conversations only.
    hermes_think_provider: str = Field(
        default="custom:llama-qwen38-think", validation_alias=_env("HERMES_THINK_PROVIDER")
    )
    hermes_think_model: str = Field(validation_alias=_env("HERMES_THINK_MODEL"))
    # Mirrors Hermes' approvals.timeout; the backend user cannot read the agent config.
    hermes_approval_timeout_s: Annotated[int, Field(gt=0, le=86_400)] = Field(
        default=300, validation_alias=_env("HERMES_APPROVAL_TIMEOUT_S")
    )

    # --- model server ---
    llama_base_url: str = Field(
        default="http://127.0.0.1:8080", validation_alias=_env("LLAMA_BASE_URL")
    )

    # --- push (FCM HTTP v1; off without a service account key) ---
    fcm_service_account_file: Path | None = Field(
        default=None, validation_alias=_env("FCM_SERVICE_ACCOUNT_FILE")
    )
    # defaults to the key's project_id
    fcm_project_id: str | None = Field(default=None, validation_alias=_env("FCM_PROJECT_ID"))
    push_run_done_min_s: Annotated[float, Field(ge=0)] = Field(
        default=20.0, validation_alias=_env("PUSH_RUN_DONE_MIN_S")
    )

    # --- local files ---
    cards_path: Path = Field(
        default=Path("/run/delve/cards/events.jsonl"), validation_alias=_env("DELVE_CARDS_PATH")
    )
    cards_poll_s: Annotated[float, Field(gt=0)] = Field(
        default=2.0, validation_alias=_env("DELVE_CARDS_POLL_S")
    )
    # B6: attachments. Images in the backend's state directory; files in the inbox the
    # agent reads (2750 delve:agent, delve-infra); both deleted after the retention.
    inbox_dir: Path = Field(
        default=Path("/var/lib/delve-inbox"), validation_alias=_env("DELVE_INBOX_DIR")
    )
    attachments_dir: Path = Field(
        default=Path("/var/lib/delve/attachments"), validation_alias=_env("DELVE_ATTACHMENTS_DIR")
    )
    attachment_retention_days: Annotated[int, Field(ge=1, le=3650)] = Field(
        default=14, validation_alias=_env("DELVE_ATTACHMENT_RETENTION_DAYS")
    )
    # P1: the personal profile (profile.md, topics/*.md). The backend writes it, the agent
    # reads the topic files (2750 delve:agent, delve-infra). No directory: no profile.
    persona_dir: Path = Field(
        default=Path("/var/lib/delve-persona"), validation_alias=_env("DELVE_PERSONA_DIR")
    )
    # J1: Notes. The backend mirrors the live notes into notes_dir for the agent to read
    # (2750 delve:agent, delve-infra D-71; no directory: no mirror); the agent's notes tool
    # appends its changes to notes.jsonl in the card directory's read-only mount. poll_s 0:
    # no polling, no mirror, no cleanup (the tests drive them). Trash: purged after
    # trash_days; a purged note's tombstone and a deleted folder go after keep_days.
    notes_dir: Path = Field(
        default=Path("/var/lib/delve-notes"), validation_alias=_env("DELVE_NOTES_DIR")
    )
    notes_events_path: Path = Field(
        default=Path("/run/delve/cards/notes.jsonl"),
        validation_alias=_env("DELVE_NOTES_EVENTS_PATH"),
    )
    notes_poll_s: Annotated[float, Field(ge=0, le=3600)] = Field(
        default=2.0, validation_alias=_env("DELVE_NOTES_POLL_S")
    )
    notes_trash_days: Annotated[int, Field(ge=1, le=3650)] = Field(
        default=30, validation_alias=_env("DELVE_NOTES_TRASH_DAYS")
    )
    notes_keep_days: Annotated[int, Field(ge=1, le=3650)] = Field(
        default=90, validation_alias=_env("DELVE_NOTES_KEEP_DAYS")
    )
    # PR1: Projects. Each project's files (and their extracted text) and the mirror the
    # agent reads live under projects_dir (2750 delve:agent, delve-infra D-74; no directory:
    # no files, no mirror); the agent's project tool appends its proposals to projects.jsonl
    # in the card directory's read-only mount. poll_s 0: no polling, no mirror (the tests).
    projects_dir: Path = Field(
        default=Path("/var/lib/delve-projects"), validation_alias=_env("DELVE_PROJECTS_DIR")
    )
    projects_events_path: Path = Field(
        default=Path("/run/delve/cards/projects.jsonl"),
        validation_alias=_env("DELVE_PROJECTS_EVENTS_PATH"),
    )
    projects_poll_s: Annotated[float, Field(ge=0, le=3600)] = Field(
        default=2.0, validation_alias=_env("DELVE_PROJECTS_POLL_S")
    )

    # --- HTTP server ---
    # B3: privileged helper (delve-infra bin/delve-helper, delve-helper.socket)
    helper_socket: Path = Field(
        default=Path("/run/delve-helper.sock"), validation_alias=_env("DELVE_HELPER_SOCKET")
    )
    # V3a: speech to text (delve-infra stt/, delve-stt.socket) and the corrections applied
    # to its text; the longest recording taken (the recognizer's own limit is 120 s)
    stt_socket: Path = Field(
        default=Path("/run/delve-stt.sock"), validation_alias=_env("DELVE_STT_SOCKET")
    )
    stt_fixes: Path | None = Field(
        default=Path("/etc/delve/stt-fixes.conf"), validation_alias=_env("DELVE_STT_FIXES")
    )
    stt_max_s: Annotated[float, Field(ge=5, le=120)] = Field(
        default=60.0, validation_alias=_env("DELVE_STT_MAX_S")
    )
    # V3c: speech (delve-infra tts/, delve-tts.socket), the words it says wrong written as it
    # should say them, and how much of an answer is read before "the rest is on the screen"
    tts_socket: Path = Field(
        default=Path("/run/delve-tts.sock"), validation_alias=_env("DELVE_TTS_SOCKET")
    )
    tts_say: Path | None = Field(
        default=Path("/etc/delve/tts-say.conf"), validation_alias=_env("DELVE_TTS_SAY")
    )
    tts_read_max: Annotated[int, Field(ge=200, le=20000)] = Field(
        default=1500, validation_alias=_env("DELVE_TTS_READ_MAX")
    )
    llama_start_wait_s: Annotated[float, Field(gt=0, le=1800)] = Field(
        default=180.0, validation_alias=_env("DELVE_LLAMA_START_WAIT_S")
    )
    # M: switching the model. A preset that exits while loading is retried by systemd every
    # 10 s; this many failed starts in a row make the switch fail (a start can fail once or
    # twice for lack of free GPU memory and then succeed).
    llama_switch_restarts: Annotated[int, Field(ge=1, le=20)] = Field(
        default=3, validation_alias=_env("DELVE_LLAMA_SWITCH_RESTARTS")
    )
    # The context window the agent works with (Hermes' `context_length`); llama-server's
    # own window may be larger, the context fill of a chat is measured against this one.
    agent_context: Annotated[int, Field(ge=1024)] = Field(
        default=65536, validation_alias=_env("DELVE_AGENT_CONTEXT")
    )

    # B4: schedules (the morning brief is one of them, its time is in the database)
    schedule_tick_s: Annotated[float, Field(gt=0, le=300)] = Field(
        default=30.0, validation_alias=_env("DELVE_SCHEDULE_TICK_S")
    )
    schedule_catchup_s: Annotated[float, Field(ge=0, le=86_400)] = Field(
        default=3600.0, validation_alias=_env("DELVE_SCHEDULE_CATCHUP_S")
    )
    # B5: Observability. GPU samples for the temperature/power series (0 turns sampling
    # off); the cleanup drops samples and push_log rows past their retention.
    stats_sample_s: Annotated[float, Field(ge=0, le=3600)] = Field(
        default=60.0, validation_alias=_env("DELVE_STATS_SAMPLE_S")
    )
    gpu_retention_days: Annotated[int, Field(ge=1, le=3650)] = Field(
        default=30, validation_alias=_env("DELVE_GPU_RETENTION_DAYS")
    )
    push_log_retention_days: Annotated[int, Field(ge=1, le=3650)] = Field(
        default=90, validation_alias=_env("DELVE_PUSH_LOG_RETENTION_DAYS")
    )
    # C1: the machine's state - how often the units are read through the helper (the
    # disks and the journal's errors five times as rarely); 0 reads only when an app asks
    machine_poll_s: Annotated[float, Field(ge=0, le=3600)] = Field(
        default=60.0, validation_alias=_env("DELVE_MACHINE_POLL_S")
    )
    # C2: the timeline - how often the helper is asked for package transactions (the
    # agent's cron incidents every third time); 0 collects nothing at all
    timeline_poll_s: Annotated[float, Field(ge=0, le=86_400)] = Field(
        default=300.0, validation_alias=_env("DELVE_TIMELINE_POLL_S")
    )
    timeline_retention_days: Annotated[int, Field(ge=1, le=3650)] = Field(
        default=90, validation_alias=_env("DELVE_TIMELINE_RETENTION_DAYS")
    )
    timeline_backfill_days: Annotated[int, Field(ge=0, le=3650)] = Field(
        default=30, validation_alias=_env("DELVE_TIMELINE_BACKFILL_DAYS")
    )
    # the unit an app's stop and start act on, as the machine's units name it
    llama_unit: str = Field(
        default="llama-server.service", validation_alias=_env("DELVE_LLAMA_UNIT")
    )
    # C3: alerts - how often the rules are evaluated (0: never), and their thresholds
    alerts_eval_s: Annotated[float, Field(ge=0, le=3600)] = Field(
        default=60.0, validation_alias=_env("DELVE_ALERTS_EVAL_S")
    )
    alert_gpu_warn_c: Annotated[float, Field(ge=40, le=120)] = Field(
        default=85.0, validation_alias=_env("DELVE_ALERT_GPU_WARN_C")
    )
    alert_gpu_alert_c: Annotated[float, Field(ge=40, le=120)] = Field(
        default=90.0, validation_alias=_env("DELVE_ALERT_GPU_ALERT_C")
    )
    alert_down_after_s: Annotated[float, Field(ge=0, le=86_400)] = Field(
        default=120.0, validation_alias=_env("DELVE_ALERT_DOWN_AFTER_S")
    )
    alert_runs_failed: Annotated[int, Field(ge=1, le=100)] = Field(
        default=3, validation_alias=_env("DELVE_ALERT_RUNS_FAILED")
    )
    alert_push_failing_s: Annotated[float, Field(ge=60, le=7 * 86_400)] = Field(
        default=1800.0, validation_alias=_env("DELVE_ALERT_PUSH_FAILING_S")
    )
    # the agent's gateway unit, as the machine's units name it (hermes_down speaks for it)
    hermes_unit: str = Field(
        default="hermes-gateway.service", validation_alias=_env("DELVE_HERMES_UNIT")
    )
    # C4: after a boot, how long the report waits for llama-server and Hermes (0: no report)
    boot_report_wait_s: Annotated[float, Field(ge=0, le=3600)] = Field(
        default=180.0, validation_alias=_env("DELVE_BOOT_REPORT_WAIT_S")
    )
    # W1: the device that wakes this machine (delve-infra D-69), handed to the app by
    # GET /api/v1/wake: its tailnet URL (https://<name>) and bearer token. Unset: no Wake.
    wake_url: str | None = Field(default=None, validation_alias=_env("DELVE_WAKE_URL"))
    wake_token: SecretStr | None = Field(default=None, validation_alias=_env("DELVE_WAKE_TOKEN"))
    # W2: watchers - agent.cron.list reconciliation, the judge's llama call, retention
    watch_reconcile_s: Annotated[float, Field(ge=0, le=86_400)] = Field(
        default=300.0, validation_alias=_env("DELVE_WATCH_RECONCILE_S")
    )
    watch_judge_timeout_s: Annotated[float, Field(gt=0, le=600)] = Field(
        default=90.0, validation_alias=_env("DELVE_WATCH_JUDGE_TIMEOUT_S")
    )
    watch_hit_retention_days: Annotated[int, Field(ge=1, le=3650)] = Field(
        default=180, validation_alias=_env("DELVE_WATCH_HIT_RETENTION_DAYS")
    )
    watch_reject_retention_days: Annotated[int, Field(ge=1, le=3650)] = Field(
        default=30, validation_alias=_env("DELVE_WATCH_REJECT_RETENTION_DAYS")
    )
    # N1: News. The backend writes the feed list for the agent's collector into news_dir
    # (2750 delve:agent, delve-infra); the collector's batch files come back through the
    # card directory's read-only mount. Items older than the retention go (saved ones stay).
    news_dir: Path = Field(
        default=Path("/var/lib/delve-news"), validation_alias=_env("DELVE_NEWS_DIR")
    )
    news_batch_dir: Path = Field(
        default=Path("/run/delve/cards/news"), validation_alias=_env("DELVE_NEWS_BATCH_DIR")
    )
    news_poll_s: Annotated[float, Field(ge=0, le=3600)] = Field(
        default=30.0, validation_alias=_env("DELVE_NEWS_POLL_S")
    )
    news_retention_days: Annotated[int, Field(ge=1, le=3650)] = Field(
        default=30, validation_alias=_env("DELVE_NEWS_RETENTION_DAYS")
    )
    # N1b: the model steps run between runs, and only after llama-server has had nothing
    # to do for this long (an opencode or VS Code session talks to it directly: one slot,
    # so a News request would push its prompt cache out). Seconds; the timeout of one call.
    news_idle_s: Annotated[float, Field(ge=0, le=86400)] = Field(
        default=180.0, validation_alias=_env("DELVE_NEWS_IDLE_S")
    )
    news_call_timeout_s: Annotated[float, Field(gt=0, le=600)] = Field(
        default=120.0, validation_alias=_env("DELVE_NEWS_CALL_TIMEOUT_S")
    )
    # AT1: one model call of a handoff (a long chat's write step reads up to ~0.55 of the
    # window cold: minutes on a slow preset). Seconds.
    handoff_call_timeout_s: Annotated[float, Field(gt=0, le=7200)] = Field(
        default=1800.0, validation_alias=_env("DELVE_HANDOFF_CALL_TIMEOUT_S")
    )
    # AT1c: presets a handoff should not be written with (parts of their names, comma
    # separated - decision 2778); the app offers a recommended one instead.
    handoff_avoid: str = Field(
        default="ornith,deepseek", validation_alias=_env("DELVE_HANDOFF_AVOID")
    )
    bind: str = Field(default="127.0.0.1:8700", validation_alias=_env("DELVE_BIND"))
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = Field(
        default="INFO", validation_alias=_env("DELVE_LOG_LEVEL")
    )

    @field_validator("hermes_think_provider")
    @classmethod
    def _custom_provider(cls, v: str) -> str:
        if not v.startswith("custom:") or len(v) <= len("custom:"):
            raise ValueError("must be 'custom:<name>' (a custom_providers entry in Hermes)")
        return v

    @field_validator("hermes_think_model")
    @classmethod
    def _non_empty(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("must not be empty")
        return v

    @field_validator("hermes_base_url", "llama_base_url")
    @classmethod
    def _http_url(cls, v: str) -> str:
        if not v.startswith(("http://", "https://")):
            raise ValueError("must be an http(s) URL")
        return v.rstrip("/")

    @field_validator("wake_url")
    @classmethod
    def _wake_url(cls, v: str | None) -> str | None:
        if v is None or not v.strip():
            return None
        u = urlsplit(v.strip())
        if (
            u.scheme != "https"
            or not u.hostname
            or u.path not in ("", "/")
            or u.query
            or u.fragment
            or u.username
            or u.password
        ):
            raise ValueError("must be https://<host>[:port] of the waking device")
        return f"https://{u.netloc}"

    @field_validator("wake_token")
    @classmethod
    def _wake_token(cls, v: SecretStr | None) -> SecretStr | None:
        if v is None or not v.get_secret_value().strip():
            return None
        token = v.get_secret_value().strip()
        if len(token) < 32 or any(ch.isspace() or not ch.isprintable() for ch in token):
            raise ValueError("must be the waking device's token (32 characters or more)")
        return SecretStr(token)

    @model_validator(mode="after")
    def _wake_both(self) -> Self:
        if (self.wake_url is None) != (self.wake_token is None):
            raise ValueError("DELVE_WAKE_URL and DELVE_WAKE_TOKEN go together")
        return self

    @field_validator("database_url")
    @classmethod
    def _asyncpg_url(cls, v: str) -> str:
        if not v.startswith("postgresql+asyncpg://"):
            raise ValueError("must use the postgresql+asyncpg:// driver")
        return v

    @field_validator("bind")
    @classmethod
    def _bind(cls, v: str) -> str:
        host, sep, port = v.rpartition(":")
        if not sep or not host or not port.isdigit() or not 0 < int(port) < 65536:
            raise ValueError("must be HOST:PORT")
        return v

    @property
    def bind_host(self) -> str:
        return self.bind.rpartition(":")[0].strip("[]")

    @property
    def bind_port(self) -> int:
        return int(self.bind.rpartition(":")[2])


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    # required fields come from the environment
    return Settings()
