from __future__ import annotations

import os
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve import protocol
from delve.app import create_app
from delve.auth import create_device
from delve.config import Settings

from .fake_hermes import FakeHermes, StreamingASGITransport
from .fake_llama import FakeLlama
from .harness import FAST, Harness, make_harness

# every event the app publishes in a test must match delve.protocol exactly
protocol.STRICT = True

ROOT = Path(__file__).resolve().parent.parent
FIXTURES = Path(__file__).resolve().parent / "fixtures"

# Minimal valid environment; individual tests override what they exercise.
BASE_ENV = {
    "HERMES_API_KEY": "test-key",
    "HERMES_THINK_MODEL": "/home/<operator>/models/test.gguf",
    # unreachable on purpose: unit tests must not depend on a database
    "DELVE_DATABASE_URL": "postgresql+asyncpg://nobody@127.0.0.1:1/none",
    "DELVE_DB_CONNECT_TIMEOUT_S": "0.5",
    # never the machine's real helper; no GPU sampler beside the app tests' fake helpers
    # (test_stats drives the sampler itself)
    "DELVE_HELPER_SOCKET": "/nonexistent/delve-helper.sock",
    "DELVE_STATS_SAMPLE_S": "0",
    # never the machine's real state or inbox directories (test_attachments uses tmp_path)
    "DELVE_ATTACHMENTS_DIR": "/nonexistent/delve-attachments",
    "DELVE_INBOX_DIR": "/nonexistent/delve-inbox",
    # never the machine's real profile (test_persona uses tmp_path)
    "DELVE_PERSONA_DIR": "/nonexistent/delve-persona",
    # nor its notes mirror or the agent's notes events, no polling (test_notes drives them)
    "DELVE_NOTES_DIR": "/nonexistent/delve-notes",
    "DELVE_NOTES_EVENTS_PATH": "/nonexistent/delve-notes.jsonl",
    "DELVE_NOTES_POLL_S": "0",
    # nor its projects directory or the agent's proposals, no polling (test_projects
    # drives them)
    "DELVE_PROJECTS_DIR": "/nonexistent/delve-projects",
    "DELVE_PROJECTS_EVENTS_PATH": "/nonexistent/delve-projects.jsonl",
    "DELVE_PROJECTS_POLL_S": "0",
    # no cron-list polling of the (missing) helper in the app tests; test_watches drives it
    "DELVE_WATCH_RECONCILE_S": "0",
    # never the machine's real news directories, no polling (test_news drives the service)
    "DELVE_NEWS_DIR": "/nonexistent/delve-news",
    "DELVE_NEWS_BATCH_DIR": "/nonexistent/delve-news-batches",
    "DELVE_NEWS_POLL_S": "0",
    # no polling of the (missing) helper for the machine's state; test_machine drives it
    "DELVE_MACHINE_POLL_S": "0",
    # the timeline collects nothing beside the other tests; test_timeline drives it
    "DELVE_TIMELINE_POLL_S": "0",
    # no alert evaluation beside the other tests; test_alerts drives it
    "DELVE_ALERTS_EVAL_S": "0",
    # no report after a boot beside the other tests; test_actions drives it
    "DELVE_BOOT_REPORT_WAIT_S": "0",
    # never the machine's speech recognizer or its corrections (test_stt uses tmp_path)
    "DELVE_STT_SOCKET": "/nonexistent/delve-stt.sock",
    "DELVE_STT_FIXES": "/nonexistent/stt-fixes.conf",
    # nor its voice (test_tts uses tmp_path)
    "DELVE_TTS_SOCKET": "/nonexistent/delve-tts.sock",
    "DELVE_TTS_SAY": "/nonexistent/tts-say.conf",
}


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch) -> Iterator[pytest.MonkeyPatch]:
    for key in list(os.environ):
        if key.startswith(("DELVE_", "HERMES_", "LLAMA_")) and not key.startswith("DELVE_TEST_"):
            monkeypatch.delenv(key)
    for key, value in BASE_ENV.items():
        monkeypatch.setenv(key, value)
    yield monkeypatch


@pytest.fixture
def pg_url() -> str:
    url = os.environ.get("DELVE_TEST_DATABASE_URL")
    if not url:
        pytest.skip("DELVE_TEST_DATABASE_URL not set")
    return url


# --- database fixtures for the run manager / API tests --------------------------------

TABLES = (
    "handoffs, project_agent_events, project_files, project_memory, projects, "
    "notes, note_folders, note_agent_events, "
    "alerts, timeline_events, inbox_done, news_items, news_sources, news_topics, news_batches, "
    "watch_items, watches, gpu_samples, push_log, devices, system_state, schedules, "
    "card_ingest_offsets, cards, approvals, tool_steps, run_events, runs, attachments, "
    "messages, conversations"
)


@pytest.fixture(scope="session")
def migrated_url() -> str:
    """DELVE_TEST_DATABASE_URL upgraded to head once per session."""
    import subprocess
    import sys

    url = os.environ.get("DELVE_TEST_DATABASE_URL")
    if not url:
        pytest.skip("DELVE_TEST_DATABASE_URL not set")
    r = subprocess.run(  # fixed argv, test-only
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        cwd=ROOT,
        env={**os.environ, "DELVE_DATABASE_URL": url},
        capture_output=True,
        text=True,
        check=False,
    )
    assert r.returncode == 0, r.stderr
    return url


@pytest.fixture
async def db(migrated_url: str) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    """A sessionmaker on an emptied database."""
    from sqlalchemy import text

    from delve.db.session import make_engine, make_sessionmaker

    engine = make_engine(migrated_url)
    async with engine.begin() as conn:
        await conn.execute(text(f"TRUNCATE {TABLES} RESTART IDENTITY CASCADE"))
    try:
        yield make_sessionmaker(engine)
    finally:
        await engine.dispose()


@pytest.fixture
async def h(db: async_sessionmaker[AsyncSession]) -> AsyncIterator[Harness]:
    """RunManager + EventHub + fake Hermes (streaming transport) on an empty database."""
    async with make_harness(db) as harness:
        yield harness


# --- app-level fixtures (test_api, test_pairing) ------------------------------------


@pytest.fixture
async def token(db: async_sessionmaker[AsyncSession]) -> str:
    async with db() as s:
        _, tok = await create_device(s, "pixel")
        await s.commit()
    return tok


@pytest.fixture
def fake() -> FakeHermes:
    return FakeHermes()


@pytest.fixture
def llama() -> FakeLlama:
    fl = FakeLlama()
    fl.set(task=100, processing=False, tokens=300)
    return fl


@pytest.fixture
def client(
    env: pytest.MonkeyPatch,
    migrated_url: str,
    fake: FakeHermes,
    llama: FakeLlama,
    db: async_sessionmaker[AsyncSession],
) -> Iterator[TestClient]:
    env.setenv("DELVE_DATABASE_URL", migrated_url)
    env.setenv("HERMES_API_KEY", "fake-key")
    app = create_app(
        Settings(),  # type: ignore[call-arg]
        hermes_transport=StreamingASGITransport(fake.app),
        llama_transport=StreamingASGITransport(llama.app),
        timing=FAST,
    )
    with TestClient(app) as c:
        yield c
