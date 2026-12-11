"""The backend's own two questions to the device that wakes this machine (W2, API 34).

The app asks the waker (delve-infra D-69, D-70: `delve-wake` on a Raspberry Pi of the LAN,
behind its own `tailscale serve`) directly; the backend only when the machine is about to
go down or has just come up:

    POST /api/v1/wake/cancel   before a power-off: the follow-ups of a recent wake stop,
                               or one of them would start the machine again -> cancelled
    GET  /api/v1/wake          after a boot: when the last wake was sent, so the boot
                               report can say the machine was woken -> last_wake_at, by

`DELVE_WAKE_URL` and `DELVE_WAKE_TOKEN`, the same values the app gets. A short timeout for
the whole request (httpx's counts per phase): the power-off waits for it and then goes on
without the waker; the report is written without it.
"""

from __future__ import annotations

import asyncio
import contextlib
from datetime import datetime
from typing import Any

import httpx

TIMEOUT_S = 3.0
CANCEL_PATH = "/api/v1/wake/cancel"
WAKE_PATH = "/api/v1/wake"


class WakerUnavailable(Exception):
    """The waker did not answer, or not as expected."""


def _parse(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    with contextlib.suppress(ValueError):
        ts = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return ts if ts.tzinfo is not None else None
    return None


class WakerClient:
    def __init__(
        self,
        url: str,
        token: str,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout_s: float = TIMEOUT_S,
    ) -> None:
        self._timeout_s = timeout_s
        self._http = httpx.AsyncClient(
            base_url=url,
            headers={"Authorization": f"Bearer {token}"},
            timeout=timeout_s,
            transport=transport,
            follow_redirects=False,
        )

    async def _json(self, method: str, path: str) -> dict[str, Any]:
        try:
            async with asyncio.timeout(self._timeout_s):
                r = await self._http.request(
                    method, path, content=b"" if method == "POST" else None
                )
        except (httpx.HTTPError, TimeoutError) as exc:
            raise WakerUnavailable(f"{path}: {type(exc).__name__}") from exc
        if r.status_code != 200:
            raise WakerUnavailable(f"{path}: HTTP {r.status_code}")
        try:
            body = r.json()
        except ValueError as exc:
            raise WakerUnavailable(f"{path}: not JSON") from exc
        if not isinstance(body, dict):
            raise WakerUnavailable(f"{path}: not an object")
        return body

    async def cancel(self) -> int:
        """The follow-ups of the last wake that were still to be sent, now not."""
        n = (await self._json("POST", CANCEL_PATH)).get("cancelled")
        if not isinstance(n, int) or isinstance(n, bool) or n < 0:
            raise WakerUnavailable(f"{CANCEL_PATH}: no count")
        return n

    async def last_wake(self) -> tuple[datetime | None, str | None]:
        """When the last wake was sent (None: none since the waker started) and the
        `Tailscale-User-Login` that asked for it."""
        body = await self._json("GET", WAKE_PATH)
        by = body.get("by")
        return _parse(body.get("last_wake_at")), by if isinstance(by, str) and by else None

    async def aclose(self) -> None:
        await self._http.aclose()
