"""The backend's client of the waker (W2, API 34): cancel and the last wake, and every way
the waker can fail to answer."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

from delve.waker import WakerClient, WakerUnavailable

TOKEN = "t" * 32


class FakeWaker:
    """`POST /api/v1/wake/cancel` and `GET /api/v1/wake` of delve-wake (delve-infra D-70)."""

    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        self.status = 200
        self.cancelled: Any = 2
        self.last_wake_at: str | None = None
        self.by: str | None = "akos@github"
        self.body: bytes | None = None  # an answer that is not what it should be

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.status != 200:
            return httpx.Response(self.status, json={"error": "unauthorized"})
        if self.body is not None:
            return httpx.Response(200, content=self.body)
        if request.method == "POST" and request.url.path == "/api/v1/wake/cancel":
            return httpx.Response(200, json={"cancelled": self.cancelled})
        if request.method == "GET" and request.url.path == "/api/v1/wake":
            return httpx.Response(
                200,
                json={"name": "the computer", "last_wake_at": self.last_wake_at, "by": self.by},
            )
        return httpx.Response(404, json={"error": "not_found"})

    def client(self, **kw: Any) -> WakerClient:
        return WakerClient(
            "https://wake.example", TOKEN, transport=httpx.MockTransport(self.handler), **kw
        )


async def test_cancel() -> None:
    fw = FakeWaker()
    waker = fw.client()
    try:
        assert await waker.cancel() == 2
        (req,) = fw.requests
        assert (req.method, str(req.url)) == ("POST", "https://wake.example/api/v1/wake/cancel")
        assert req.headers["authorization"] == f"Bearer {TOKEN}"
        assert req.headers["content-length"] == "0"  # the waker reads a body by its length
        for bad in (None, -1, True, "2"):
            fw.cancelled = bad
            with pytest.raises(WakerUnavailable):
                await waker.cancel()
    finally:
        await waker.aclose()


async def test_last_wake() -> None:
    fw = FakeWaker()
    waker = fw.client()
    try:
        assert await waker.last_wake() == (None, "akos@github")  # none since the waker started
        fw.last_wake_at, fw.by = "2026-12-11T07:12:30Z", None
        assert await waker.last_wake() == (datetime(2026, 12, 11, 7, 12, 30, tzinfo=UTC), None)
        fw.last_wake_at = "yesterday"
        assert (await waker.last_wake())[0] is None
        fw.last_wake_at = "2026-12-11T07:12:30"  # no zone: not trusted
        assert (await waker.last_wake())[0] is None
        assert fw.requests[0].method == "GET" and fw.requests[0].url.path == "/api/v1/wake"
    finally:
        await waker.aclose()


async def test_no_answer() -> None:
    fw = FakeWaker()
    waker = fw.client()
    try:
        for status in (401, 404, 502):
            fw.status = status
            with pytest.raises(WakerUnavailable, match=f"HTTP {status}"):
                await waker.cancel()
        fw.status = 200
        for body in (b"<html>", b"[1, 2]"):
            fw.body = body
            with pytest.raises(WakerUnavailable):
                await waker.last_wake()
    finally:
        await waker.aclose()

    def refused(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    down = WakerClient("https://wake.example", TOKEN, transport=httpx.MockTransport(refused))
    try:
        with pytest.raises(WakerUnavailable, match="ConnectError"):
            await down.cancel()
    finally:
        await down.aclose()

    async def slow(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(5)
        return httpx.Response(200, json={"cancelled": 0})

    late = WakerClient(
        "https://wake.example", TOKEN, transport=httpx.MockTransport(slow), timeout_s=0.1
    )
    try:
        with pytest.raises(WakerUnavailable, match="TimeoutError"):
            await late.cancel()
    finally:
        await late.aclose()
