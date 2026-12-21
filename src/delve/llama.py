"""Read-only client for llama-server's `/slots`, `/metrics`, `/health` and `/props`.

The backend never controls generation through this; it samples the slot to measure
context fill, reads the Prometheus counters for per-run throughput (plan 6.13) and shows
the model and its state in the system view (B3). Starting and stopping the server goes
through the privileged helper (`delve.system`).

A Strata preset (delve-infra D-72) is served on the same port by Strata, which answers
these endpoints in its own shape: `/slots` has no task id and counts the prompt only, and
`/metrics` is JSON (the request in flight under `live`, running sums under `totals`). The
slot and the counters are then made from that JSON, so the meter and the throughput see
what llama-server would have said. Project Maya (delve-infra D-73) answers the same way
- its `/slots` has no token count at all, its `/metrics` the same `live`, `totals` and
`requests` - and is read by the same code; its `/health` says `"unloaded": true` while the
model is not in memory.
"""

from __future__ import annotations

import contextlib
import json
import re
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Any

import httpx

METRIC_PREFIX = "llamacpp:"


class LlamaUnavailable(Exception):
    """llama-server could not be reached or answered with something unusable."""


@dataclass(frozen=True, slots=True)
class Slot:
    """One `/slots` entry, reduced to what context measurement needs.

    `tokens` is `n_prompt_tokens`. Recorded against llama.cpp e287bd872 (fixture
    `llama/slots-run.jsonl`): while a request generates, `n_prompt_tokens` grows with every
    decoded token (`n_prompt_tokens - next_token[0].n_decoded` stays constant), so it is
    the slot's whole token count, i.e. the context the call occupies.
    """

    task: int
    processing: bool
    tokens: int
    decoded: int
    n_ctx: int

    @classmethod
    def parse(cls, raw: dict[str, Any]) -> Slot:
        nt = raw.get("next_token")
        first = nt[0] if isinstance(nt, list) and nt and isinstance(nt[0], dict) else {}
        return cls(
            task=int(raw["id_task"]),
            processing=bool(raw["is_processing"]),
            tokens=int(raw["n_prompt_tokens"]),
            decoded=int(first.get("n_decoded") or 0),
            n_ctx=int(raw["n_ctx"]),
        )


_GGUF_NAME = re.compile(
    r"^(?P<name>.+?)-(?:UD-)?(?P<quant>(?:I?Q\d\w*|BF16|F16|F32))$", re.IGNORECASE
)
_GGUF_SPLIT = re.compile(r"-\d{5}-of-\d{5}$")  # a split model's first file: `…-00001-of-00002`


def model_label(path: str, ftype: str | None = None) -> tuple[str, str | None]:
    """`…/Qwen3.8-27B-UD-IQ4_XS.gguf` -> ("Qwen3.8-27B", "IQ4_XS"); a split model's
    `…-UD-Q6_K_XL-00001-of-00002.gguf` -> (…, "Q6_K_XL").

    Only the file name leaves the backend, never the path (it names the operator's home).
    """
    stem = PurePosixPath(path).name
    if stem.lower().endswith(".gguf"):
        stem = _GGUF_SPLIT.sub("", stem[: -len(".gguf")])
    m = _GGUF_NAME.match(stem)
    if m:
        return m["name"], m["quant"].upper()
    quant = ftype.split(" ", 1)[0] if ftype else None  # "IQ4_XS - 4.25 bpw"
    return stem, quant or None


@dataclass(frozen=True, slots=True)
class Props:
    """What the system view shows from `/props` (fixture `system/llama-props.json`)."""

    model: str
    quant: str | None
    n_ctx: int | None
    slots: int | None
    file: str | None = None  # the model's file name: which preset is loaded (M)
    vision: bool | None = None  # `modalities.vision`: a projector is loaded

    @classmethod
    def parse(cls, raw: dict[str, Any]) -> Props:
        path = raw.get("model_path") or raw.get("model_alias")
        if not isinstance(path, str) or not path:
            raise KeyError("model_path")
        ftype = raw.get("model_ftype")
        name, quant = model_label(path, ftype if isinstance(ftype, str) else None)
        dgs = raw.get("default_generation_settings")
        n_ctx = dgs.get("n_ctx") if isinstance(dgs, dict) else None
        slots = raw.get("total_slots")
        modalities = raw.get("modalities")
        vision = modalities.get("vision") if isinstance(modalities, dict) else None
        return cls(
            model=name,
            quant=quant,
            n_ctx=n_ctx if isinstance(n_ctx, int) else None,
            slots=slots if isinstance(slots, int) else None,
            file=PurePosixPath(path).name or None,
            vision=vision if isinstance(vision, bool) else None,
        )


def _num(value: Any) -> float | None:
    if isinstance(value, int | float) and not isinstance(value, bool):
        return float(value)
    return None


def strata_counters(data: Any) -> dict[str, float]:
    """Strata's `/metrics` JSON -> the llama-server counters `throughput` uses. Its
    `totals.prompt_tokens` includes what was reused from its conversation cache; what was
    read, as llama-server counts it, is that minus `totals.reused`."""
    totals = data.get("totals") if isinstance(data, dict) else None
    if not isinstance(totals, dict):
        return {}
    prompt, reused = _num(totals.get("prompt_tokens")), _num(totals.get("reused"))
    prompt_ms, output = _num(totals.get("prompt_ms")), _num(totals.get("output_tokens"))
    decode_ms = _num(totals.get("decode_ms"))
    out: dict[str, float] = {}
    if prompt is not None:
        out["prompt_tokens_total"] = max(0.0, prompt - (reused or 0.0))
    if prompt_ms is not None:
        out["prompt_seconds_total"] = prompt_ms / 1000
    if output is not None:
        out["tokens_predicted_total"] = output
    if decode_ms is not None:
        out["tokens_predicted_seconds_total"] = decode_ms / 1000
    return out


def strata_slot(raw: dict[str, Any], metrics: dict[str, Any]) -> Slot:
    """A Strata slot from its `/metrics`: the finished-request counter numbers the calls
    (the one in flight is the next), and the context is the prompt plus what was
    generated - what llama-server's slot counts. Idle, it is the last request's."""
    totals = metrics["totals"]
    done = _num(totals.get("requests")) if isinstance(totals, dict) else None
    if done is None:
        raise KeyError("totals.requests")
    live_raw = metrics.get("live")
    live: dict[str, Any] = live_raw if isinstance(live_raw, dict) else {}
    state = live.get("state")
    processing = state != "idle" if isinstance(state, str) else bool(raw.get("is_processing"))
    if processing:
        generated = int(_num(live.get("generated")) or 0)
        tokens = int(_num(live.get("prompt_tokens")) or _num(raw.get("n_prompt_tokens")) or 0)
        tokens += generated
    else:
        generated = 0
        done_requests = [r for r in metrics.get("requests") or [] if isinstance(r, dict)]
        last = max(done_requests, key=lambda r: _num(r.get("time")) or 0.0, default=None)
        if last is not None:
            prompt = _num(last.get("prompt_total")) or _num(last.get("prompt_tokens")) or 0.0
            tokens = int(prompt + (_num(last.get("output_tokens")) or 0.0))
        else:
            tokens = int(_num(raw.get("n_prompt_tokens")) or 0)
    engine_raw = metrics.get("engine")
    engine: dict[str, Any] = engine_raw if isinstance(engine_raw, dict) else {}
    n_ctx = _num(raw.get("n_ctx")) or _num(engine.get("max_context")) or 0.0
    return Slot(
        task=int(done) + (1 if processing else 0),
        processing=processing,
        tokens=tokens,
        decoded=generated,
        n_ctx=int(n_ctx),
    )


def parse_metrics(text: str) -> dict[str, float]:
    """`llamacpp:<name> <value>` lines -> {name: value}; comments and labels skipped.
    Strata's JSON is turned into the same names (`strata_counters`)."""
    if text.lstrip().startswith("{"):
        try:
            return strata_counters(json.loads(text))
        except ValueError:
            return {}
    out: dict[str, float] = {}
    for line in text.splitlines():
        if not line.startswith(METRIC_PREFIX):
            continue
        name, _, value = line.partition(" ")
        if "{" in name:
            continue
        try:
            out[name[len(METRIC_PREFIX) :]] = float(value.strip())
        except ValueError:
            continue
    return out


class LlamaClient:
    def __init__(
        self,
        base_url: str,
        *,
        timeout_s: float = 1.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._http = httpx.AsyncClient(
            base_url=base_url, timeout=timeout_s, transport=transport, trust_env=False
        )

    async def aclose(self) -> None:
        await self._http.aclose()

    async def _get(self, path: str) -> httpx.Response:
        try:
            r = await self._http.get(path)
        except httpx.HTTPError as exc:
            raise LlamaUnavailable(f"{path}: {type(exc).__name__}") from exc
        if r.status_code != 200:
            raise LlamaUnavailable(f"{path}: HTTP {r.status_code}")
        return r

    async def slot(self) -> Slot:
        """Slot 0 (llama runs with `-np 1`). A slot without a task id is Strata's: it is
        made from Strata's `/metrics` (`strata_slot`)."""
        r = await self._get("/slots")
        try:
            raw = r.json()[0]
            if isinstance(raw, dict) and "id_task" not in raw:
                return strata_slot(raw, await self._metrics_json())
            return Slot.parse(raw)
        except (ValueError, KeyError, IndexError, TypeError) as exc:
            raise LlamaUnavailable(f"/slots: unexpected body ({type(exc).__name__})") from exc

    async def busy(self) -> bool:
        """Whether slot 0 works on a request now - all that those who only wait for their
        turn need (a handoff, News). Unlike `slot` it also reads a llama-server whose
        `/slots` is the short form (`id`, `n_ctx`, `is_processing` - no task id, no token
        counts) beside Prometheus `/metrics`: such a slot is no Strata one, and `slot` has
        nothing to measure the context from."""
        r = await self._get("/slots")
        try:
            raw = r.json()[0]
            if not isinstance(raw, dict):
                raise TypeError("slot")
            if "id_task" not in raw:
                try:
                    return strata_slot(raw, await self._metrics_json()).processing
                except (ValueError, KeyError, TypeError):
                    pass  # not Strata's metrics: the short form
            return bool(raw["is_processing"])
        except (ValueError, KeyError, IndexError, TypeError) as exc:
            raise LlamaUnavailable(f"/slots: unexpected body ({type(exc).__name__})") from exc

    async def _metrics_json(self) -> dict[str, Any]:
        data = (await self._get("/metrics")).json()
        if not isinstance(data, dict):
            raise TypeError("metrics")
        return data

    async def metrics(self) -> dict[str, float]:
        return parse_metrics((await self._get("/metrics")).text)

    async def health(self) -> bool:
        """True once the model is loaded; False while it loads (503, Strata's
        `"loaded": false` or Maya's `"unloaded": true`)."""
        try:
            r = await self._http.get("/health")
        except httpx.HTTPError as exc:
            raise LlamaUnavailable(f"/health: {type(exc).__name__}") from exc
        if r.status_code == 200:
            # Strata and Maya name it in the answer (their ports open only after loading,
            # so far): Strata's `loaded`, Maya's `unloaded`
            with contextlib.suppress(ValueError):
                body = r.json()
                if isinstance(body, dict) and (
                    body.get("loaded") is False or body.get("unloaded") is True
                ):
                    return False
            return True
        if r.status_code == 503:
            return False
        raise LlamaUnavailable(f"/health: HTTP {r.status_code}")

    async def props(self) -> Props:
        r = await self._get("/props")
        try:
            return Props.parse(r.json())
        except (ValueError, KeyError, TypeError) as exc:
            raise LlamaUnavailable(f"/props: unexpected body ({type(exc).__name__})") from exc

    async def chat(self, body: dict[str, Any], *, timeout_s: float) -> dict[str, Any]:
        """One OpenAI-compatible chat completion (the watchers' judge, W2). The body is
        sent as is; the answer is the parsed JSON object."""
        try:
            r = await self._http.post("/v1/chat/completions", json=body, timeout=timeout_s)
        except httpx.HTTPError as exc:
            raise LlamaUnavailable(f"/v1/chat/completions: {type(exc).__name__}") from exc
        if r.status_code != 200:
            raise LlamaUnavailable(f"/v1/chat/completions: HTTP {r.status_code}")
        try:
            data = r.json()
        except ValueError as exc:
            raise LlamaUnavailable("/v1/chat/completions: not JSON") from exc
        if not isinstance(data, dict):
            raise LlamaUnavailable("/v1/chat/completions: unexpected body")
        return data
