"""In-process fake of llama-server's `/slots`, `/metrics`, `/health`, `/props` and the
chat completion the watchers' judge uses - or of Strata's answers on the same port."""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, PlainTextResponse, Response

from .fake_hermes import load_json


class FakeLlama:
    def __init__(self) -> None:
        self.slot: dict[str, Any] = load_json("llama/slots.json")[0]
        self.counters: dict[str, float] = {
            "prompt_tokens_total": 1000.0,
            "prompt_seconds_total": 1.0,
            "tokens_predicted_total": 100.0,
            "tokens_predicted_seconds_total": 5.0,
        }
        self.down = False
        self.slot_reads = 0
        # /health: "ok" -> 200, "loading" -> 503, "gone" -> 500 (the client: unavailable)
        self.health = "ok"
        self.props: dict[str, Any] = load_json("system/llama-props.json")
        # /v1/chat/completions: the request bodies, and what the "model" writes
        self.chats: list[dict[str, Any]] = []
        self.reply: Callable[[dict[str, Any]], str] = lambda body: json.dumps(
            {"match": True, "reason": "Megfelel."}
        )
        self.chat_status = 200
        # Strata on the same port (delve-infra D-72): `/metrics` answers this JSON and
        # `/slots` this slot without a task id; None: llama-server
        self.strata: dict[str, Any] | None = None
        self.strata_slot: dict[str, Any] = load_json("strata/slots-idle.json")[0]
        self.app = self._build()

    def set(self, *, task: int, processing: bool, tokens: int, decoded: int = 0) -> None:
        self.slot = {
            **self.slot,
            "id_task": task,
            "is_processing": processing,
            "n_prompt_tokens": tokens,
            "next_token": [{**self.slot["next_token"][0], "n_decoded": decoded}],
        }

    def add(self, **delta: float) -> None:
        for k, v in delta.items():
            self.counters[k] = self.counters.get(k, 0.0) + v

    def _build(self) -> FastAPI:
        app = FastAPI()
        fake = self

        @app.get("/slots")
        async def slots() -> Response:
            fake.slot_reads += 1
            if fake.down:
                return JSONResponse({"error": "down"}, status_code=503)
            if fake.strata is not None:
                return JSONResponse([fake.strata_slot])
            return JSONResponse([fake.slot])

        @app.get("/health")
        async def health() -> Response:
            if fake.health == "unloaded":  # 200, but the body says the model is not in yet
                return JSONResponse({"status": "ok", "loaded": False, "service": "strata"})
            if fake.health == "maya-unloaded":  # Maya's way of saying the same (D-73)
                return JSONResponse({"status": "ok", "unloaded": True})
            code = {"ok": 200, "loading": 503}.get(fake.health, 500)
            return JSONResponse({"status": fake.health}, status_code=code)

        @app.get("/props")
        async def props() -> Response:
            if fake.health != "ok":
                return JSONResponse({"error": fake.health}, status_code=503)
            return JSONResponse(fake.props)

        @app.post("/v1/chat/completions")
        async def chat(request: Request) -> Response:
            body = await request.json()
            fake.chats.append(body)
            if fake.down or fake.chat_status != 200:
                return JSONResponse({"error": "down"}, status_code=fake.chat_status or 503)
            content = fake.reply(body)
            return JSONResponse(
                {
                    "choices": [
                        {"index": 0, "finish_reason": "stop",
                         "message": {"role": "assistant", "content": content}}
                    ],
                    "usage": {"prompt_tokens": 230, "completion_tokens": 40,
                              "total_tokens": 270},
                }
            )  # fmt: skip

        @app.get("/metrics")
        async def metrics() -> Response:
            if fake.down:
                return PlainTextResponse("down", status_code=503)
            if fake.strata is not None:
                return JSONResponse(fake.strata)
            lines = []
            for k, v in fake.counters.items():
                lines += [f"# TYPE llamacpp:{k} counter", f"llamacpp:{k} {v}"]
            return PlainTextResponse("\n".join(lines) + "\n")

        return app
