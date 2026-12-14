"""A Strata preset on llama-server's port (delve-infra D-72): the slot, the counters,
`/health` and the label, against Strata's own answers (`fixtures/strata/`)."""

from __future__ import annotations

import copy
import json
from typing import Any

import pytest

from delve.llama import LlamaClient, LlamaUnavailable, Props, Slot, parse_metrics, strata_slot
from delve.runs.context import ContextTracker, Measurement, throughput
from delve.system import loaded_label, model_out

from .fake_hermes import StreamingASGITransport, load_json
from .fake_llama import FakeLlama

SHARD = "Qwen3.8-Flash-Next-GSQ-RCO-IQ3_XXS-00001-of-00002.gguf"


def j(name: str) -> Any:
    return copy.deepcopy(load_json(f"strata/{name}"))


def busy_slot() -> dict[str, Any]:
    return {**j("slots-idle.json")[0], "is_processing": True}


# --- the slot -----------------------------------------------------------------------


def test_slot_while_reading_and_generating() -> None:
    """The request in flight is the one after the 7 finished; prompt plus generated."""
    s = strata_slot(busy_slot(), j("metrics-reading.json"))
    assert (s.task, s.processing, s.tokens, s.decoded, s.n_ctx) == (8, True, 1522, 0, 131072)
    s = strata_slot(busy_slot(), j("metrics-generating.json"))
    assert (s.task, s.processing, s.tokens, s.decoded) == (8, True, 1522 + 21, 21)


def test_idle_slot_is_the_last_request() -> None:
    idle = j("slots-idle.json")[0]
    s = strata_slot(idle, j("metrics-idle.json"))
    assert (s.task, s.processing, s.tokens, s.decoded) == (9, False, 1522 + 26, 0)
    m = j("metrics-idle.json")
    m["requests"].reverse()  # the newest by its time, whatever the order
    assert strata_slot(idle, m).tokens == 1548
    m["requests"] = []  # none kept: the slot's own count
    assert strata_slot(idle, m).tokens == 1522
    m.pop("engine")
    assert strata_slot({"is_processing": False}, m).n_ctx == 0
    with pytest.raises(KeyError):
        strata_slot(idle, {"live": {"state": "idle"}})
    with pytest.raises(KeyError):
        strata_slot(idle, {"totals": {"requests": "nine"}})


def test_tracker_follows_strata_slots() -> None:
    """The made-up task numbers keep the meter's rules: own calls only, not the title."""
    tr = ContextTracker()
    tr.prime(strata_slot(j("slots-idle.json")[0], j("metrics-idle.json")))  # 9 done
    assert tr.observe(Slot(10, True, 1522, 0, 131072))
    assert tr.observe(Slot(10, True, 1543, 21, 131072))
    assert tr.observe(Slot(11, True, 1700, 3, 131072))  # the next call carries the history
    assert not tr.observe(Slot(12, True, 300, 2, 131072))  # Hermes' title call after it
    assert tr.final(Slot(12, False, 320, 0, 131072)) == Measurement(1700, 131072, "sample")
    assert tr.final(Slot(11, False, 1760, 0, 131072)) == Measurement(1760, 131072, "final_read")


# --- the counters ---------------------------------------------------------------------


def test_counters() -> None:
    m = parse_metrics(json.dumps(j("metrics-idle.json")))
    assert m == {
        "prompt_tokens_total": 3710 - 1515,
        "prompt_seconds_total": pytest.approx(10.1202),
        "tokens_predicted_total": 600,
        "tokens_predicted_seconds_total": pytest.approx(13.2128),
    }
    # the second request alone: 7 tokens read (1 515 came from the cache) and 26 written
    first = j("metrics-idle.json")
    first["totals"].update(prompt_tokens=2188, reused=0, output_tokens=574, prompt_ms=9947.1,
                           decode_ms=12710.6)  # fmt: skip
    assert throughput(parse_metrics(json.dumps(first)), m) == {
        "prompt_tokens": 7, "predicted_tokens": 26, "prefill_tps": 40.4, "gen_tps": 51.8,
    }  # fmt: skip
    assert parse_metrics("{broken") == {}
    assert parse_metrics('{"engine": {}}') == {}
    assert parse_metrics('{"totals": {"output_tokens": 5, "decode_ms": true}}') == {
        "tokens_predicted_total": 5.0
    }


# --- the client against a fake Strata ---------------------------------------------------


@pytest.fixture
def strata() -> FakeLlama:
    fake = FakeLlama()
    fake.strata = j("metrics-idle.json")
    fake.props = j("props.json")
    return fake


@pytest.fixture
def client(strata: FakeLlama) -> LlamaClient:
    return LlamaClient("http://llama", transport=StreamingASGITransport(strata.app))


async def test_client_reads_strata(strata: FakeLlama, client: LlamaClient) -> None:
    s = await client.slot()
    assert (s.task, s.processing, s.tokens, s.n_ctx) == (9, False, 1548, 131072)
    strata.strata, strata.strata_slot = j("metrics-generating.json"), busy_slot()
    s = await client.slot()
    assert (s.task, s.processing, s.tokens, s.decoded) == (8, True, 1543, 21)
    assert (await client.metrics())["tokens_predicted_total"] == 539
    p = await client.props()
    assert (p.model, p.quant, p.n_ctx, p.slots, p.vision) == (
        "qwen3.8-flash-next", "IQ3_XXS", 131072, 1, None,
    )  # fmt: skip
    strata.strata = {"engine": {}}  # no counters: the slot cannot be told
    with pytest.raises(LlamaUnavailable):
        await client.slot()
    await client.aclose()


async def test_health(strata: FakeLlama, client: LlamaClient) -> None:
    assert await client.health() is True
    strata.health = "unloaded"
    assert await client.health() is False
    strata.health = "loading"
    assert await client.health() is False
    await client.aclose()


# --- the label --------------------------------------------------------------------------


def test_label_of_a_strata_preset() -> None:
    props = Props.parse(j("props.json"))
    row = {"name": "fn", "engine": "strata", "file": SHARD, "label": "Qwen3.8-Flash-Next (Strata)"}
    assert loaded_label(props, {"active": "fn", "models": [row]}) == (
        "Qwen3.8-Flash-Next (Strata)", "IQ3_XXS",
    )  # fmt: skip
    # a llama.cpp preset still needs its own file to be the loaded one
    llama_row = {**row, "engine": "llama"}
    assert loaded_label(props, {"active": "fn", "models": [llama_row]}) == (
        "qwen3.8-flash-next", "IQ3_XXS",
    )  # fmt: skip
    out = model_out(row, "fn")
    assert (out["model"], out["quant"], out["active"]) == (
        "Qwen3.8-Flash-Next (Strata)",
        "IQ3_XXS",
        True,
    )
    assert "engine" not in out  # the app's view does not change
