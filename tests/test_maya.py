"""A Project Maya preset on llama-server's port (delve-infra D-73): Maya answers in
Strata's shape, so the slot, the counters and `/health` are read by the same code - checked
here against Maya's own answers (`fixtures/maya/`) - and the label takes the quantization
from the preset's file, as Maya's alias names none."""

from __future__ import annotations

import copy
from typing import Any

import pytest

from delve.llama import LlamaClient, Props, parse_metrics, strata_slot
from delve.system import loaded_label, model_out

from .fake_hermes import load_json, load_text
from .fake_llama import FakeLlama
from .harness import StreamingASGITransport

SHARD = "DeepSeek-V4.1-Flash-1017-Maya-XS-v2-IQ1_S-00001-of-00003.gguf"
ROW = {"name": "ds", "engine": "maya", "file": SHARD, "label": "DeepSeek v4.1 Flash"}


def j(name: str) -> Any:
    return copy.deepcopy(load_json(f"maya/{name}"))


def test_slot_from_metrics() -> None:
    busy = {"id": 0, "n_ctx": 131072, "is_processing": True}
    s = strata_slot(busy, j("metrics-reading.json"))
    assert (s.task, s.processing, s.tokens, s.decoded, s.n_ctx) == (2, True, 71, 0, 131072)
    s = strata_slot(busy, j("metrics-generating.json"))
    assert (s.task, s.processing, s.tokens, s.decoded) == (2, True, 167, 96)
    # idle: the newest request's prompt and answer (Maya's rows have no `prompt_total`)
    s = strata_slot(j("slots-idle.json")[0], j("metrics-idle.json"))
    assert (s.task, s.processing, s.tokens, s.decoded, s.n_ctx) == (3, False, 181, 0, 131072)


def test_counters() -> None:
    assert parse_metrics(load_text("maya/metrics-idle.json")) == {
        "prompt_tokens_total": 196.0,
        "prompt_seconds_total": pytest.approx(23.2951),
        "tokens_predicted_total": 204.0,
        "tokens_predicted_seconds_total": pytest.approx(25.3585),
    }


@pytest.fixture
def maya() -> FakeLlama:
    fake = FakeLlama()
    fake.strata = j("metrics-idle.json")
    fake.strata_slot = j("slots-idle.json")[0]
    fake.props = j("props.json")
    return fake


@pytest.fixture
def client(maya: FakeLlama) -> LlamaClient:
    return LlamaClient("http://llama", transport=StreamingASGITransport(maya.app))


async def test_client_reads_maya(maya: FakeLlama, client: LlamaClient) -> None:
    s = await client.slot()
    assert (s.task, s.processing, s.tokens, s.n_ctx) == (3, False, 181, 131072)
    p = await client.props()
    assert (p.model, p.quant, p.n_ctx, p.slots, p.file, p.vision) == (
        "deepseek-v4.1-flash", None, 131072, 1, "deepseek-v4.1-flash", None,
    )  # fmt: skip
    assert await client.health() is True
    maya.health = "maya-unloaded"
    assert await client.health() is False
    await client.aclose()


def test_label_of_a_maya_preset() -> None:
    props = Props.parse(j("props.json"))
    listing = {"active": "ds", "models": [ROW]}
    assert loaded_label(props, listing) == ("DeepSeek v4.1 Flash", "IQ1_S")
    # without a label, or for a llama.cpp preset, the alias is all there is
    assert loaded_label(props, {"active": "ds", "models": [{**ROW, "label": None}]}) == (
        "deepseek-v4.1-flash", None,
    )  # fmt: skip
    assert loaded_label(props, {"active": "ds", "models": [{**ROW, "engine": "llama"}]}) == (
        "deepseek-v4.1-flash", None,
    )  # fmt: skip
    assert loaded_label(props, {"active": "ds", "models": [{**ROW, "file": None}]}) == (
        "DeepSeek v4.1 Flash", None,
    )  # fmt: skip
    out = model_out(ROW, "ds")
    assert (out["model"], out["quant"], out["active"]) == ("DeepSeek v4.1 Flash", "IQ1_S", True)
    assert "engine" not in out
