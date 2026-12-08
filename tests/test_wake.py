"""Waking the machine (W1, API 33): the settings of the waking device and the route that
hands them to the app."""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from delve.auth import ROLE_DESK, create_device
from delve.config import Settings

from .test_api import auth

URL = "https://delve-wake.tail0000.ts.net"
TOKEN = "w" * 20 + "0123456789abcdefGHIJ"  # 40 characters


# --- settings ---------------------------------------------------------------------------


def test_unset_by_default(env: pytest.MonkeyPatch) -> None:
    s = Settings()  # type: ignore[call-arg]
    assert s.wake_url is None and s.wake_token is None


def test_empty_values_are_unset(env: pytest.MonkeyPatch) -> None:
    env.setenv("DELVE_WAKE_URL", " ")
    env.setenv("DELVE_WAKE_TOKEN", "")
    s = Settings()  # type: ignore[call-arg]
    assert s.wake_url is None and s.wake_token is None


@pytest.mark.parametrize(
    ("given", "kept"),
    [
        (URL, URL),
        (URL + "/", URL),
        ("  " + URL + "  ", URL),
        ("https://delve-wake.tail0000.ts.net:8443", "https://delve-wake.tail0000.ts.net:8443"),
    ],
)
def test_url_kept(env: pytest.MonkeyPatch, given: str, kept: str) -> None:
    env.setenv("DELVE_WAKE_URL", given)
    env.setenv("DELVE_WAKE_TOKEN", f" {TOKEN} ")
    s = Settings()  # type: ignore[call-arg]
    assert s.wake_url == kept
    assert s.wake_token is not None and s.wake_token.get_secret_value() == TOKEN
    assert TOKEN not in repr(s)


@pytest.mark.parametrize(
    ("var", "value"),
    [
        ("DELVE_WAKE_URL", "http://delve-wake.tail0000.ts.net"),
        ("DELVE_WAKE_URL", "delve-wake.tail0000.ts.net"),
        ("DELVE_WAKE_URL", "https://"),
        ("DELVE_WAKE_URL", URL + "/api/v1/wake"),
        ("DELVE_WAKE_URL", URL + "?x=1"),
        ("DELVE_WAKE_URL", URL + "#x"),
        ("DELVE_WAKE_URL", "https://user:pw@delve-wake.tail0000.ts.net"),
        ("DELVE_WAKE_TOKEN", "x" * 31),
        ("DELVE_WAKE_TOKEN", "x" * 20 + " " + "y" * 20),
    ],
)
def test_rejects(env: pytest.MonkeyPatch, var: str, value: str) -> None:
    env.setenv("DELVE_WAKE_URL", URL)
    env.setenv("DELVE_WAKE_TOKEN", TOKEN)
    env.setenv(var, value)
    with pytest.raises(ValidationError):
        Settings()  # type: ignore[call-arg]


@pytest.mark.parametrize("only", ["DELVE_WAKE_URL", "DELVE_WAKE_TOKEN"])
def test_both_or_neither(env: pytest.MonkeyPatch, only: str) -> None:
    env.setenv(only, URL if only == "DELVE_WAKE_URL" else TOKEN)
    with pytest.raises(ValidationError, match="go together"):
        Settings()  # type: ignore[call-arg]


# --- the route --------------------------------------------------------------------------


@pytest.fixture
def wake_env(env: pytest.MonkeyPatch) -> Iterator[None]:
    env.setenv("DELVE_WAKE_URL", URL + "/")
    env.setenv("DELVE_WAKE_TOKEN", TOKEN)
    yield


@pytest.fixture
async def desk_token(db: async_sessionmaker[AsyncSession]) -> str:
    async with db() as s:
        _, tok = await create_device(s, "desk", role=ROLE_DESK)
        await s.commit()
    return tok


@pytest.mark.pg
def test_not_configured(client: TestClient, token: str) -> None:
    r = client.get("/api/v1/wake", headers=auth(token))
    assert r.status_code == 404
    assert r.json()["detail"]["code"] == "not_configured"


@pytest.mark.pg
def test_configured(wake_env: None, client: TestClient, token: str) -> None:
    r = client.get("/api/v1/wake", headers=auth(token))
    assert r.status_code == 200
    assert r.json() == {"url": URL, "token": TOKEN}
    assert r.headers["cache-control"] == "no-store"


@pytest.mark.pg
def test_app_devices_only(wake_env: None, client: TestClient, token: str, desk_token: str) -> None:
    assert client.get("/api/v1/wake").status_code == 401
    assert client.get("/api/v1/wake", headers=auth("nope")).status_code == 401
    r = client.get("/api/v1/wake", headers=auth(desk_token))
    assert r.status_code == 401
    assert TOKEN not in r.text


@pytest.mark.pg
def test_revision(client: TestClient) -> None:
    assert client.get("/api/v1/meta").json()["api_revision"] >= 33
