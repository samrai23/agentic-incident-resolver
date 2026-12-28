"""LLM gateway: budget guard, retries, repair, cache, caps. No network."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime
from types import SimpleNamespace

import pytest
from pydantic import BaseModel

from pipeline.llm.budget import QUOTA_TZ, BudgetExhausted, BudgetGuard, day_start
from pipeline.llm.cache import DiskCache
from pipeline.llm.gateway import (
    CappedGateway,
    ChatMessage,
    FakeLLMGateway,
    LiteLLMGateway,
    LLMCallCap,
    LLMError,
    LLMOutputInvalid,
    LLMUnavailable,
    ToolSpec,
    TransientLLMError,
    UnconfiguredGateway,
    gateway_from_settings,
    strip_fences,
)
from pipeline.settings import load_settings


class Answer(BaseModel):
    answer: str
    confidence: float


class Clock:
    def __init__(self, t: float) -> None:
        self.t = t
        self.slept: list[float] = []

    def __call__(self) -> float:
        return self.t

    def sleep(self, s: float) -> None:
        self.slept.append(s)
        self.t += s


def reply(content: str = "", tool_calls: list | None = None) -> SimpleNamespace:
    calls = [
        SimpleNamespace(id=c[0], function=SimpleNamespace(name=c[1], arguments=json.dumps(c[2])))
        for c in tool_calls or []
    ]
    message = SimpleNamespace(content=content, tool_calls=calls)
    return SimpleNamespace(choices=[SimpleNamespace(message=message)])


class Transport:
    """Scripted litellm.completion: each item is a reply or an exception."""

    def __init__(self, *items: object) -> None:
        self.items = list(items)
        self.requests: list[dict] = []

    def __call__(self, **kwargs: object) -> object:
        self.requests.append(kwargs)
        item = self.items.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def gateway(transport: Transport, tmp_path, **kw: object) -> LiteLLMGateway:
    clock = kw.pop("clock", None) or Clock(1_800_000_000.0)
    guard = BudgetGuard(
        tmp_path / "b.sqlite",
        kw.pop("rpm", 100),
        kw.pop("rpd", 100),
        clock=clock,
        sleep=clock.sleep,
    )
    return LiteLLMGateway(
        "gemini/test-lite", completion=transport, guard=guard, sleep=lambda s: None, **kw
    )


# ------------------------------------------------------------------------------ budget
def test_daily_budget_raises_once_spent(tmp_path) -> None:
    clock = Clock(1_800_000_000.0)
    guard = BudgetGuard(tmp_path / "b.sqlite", rpm=100, rpd=3, clock=clock, sleep=clock.sleep)
    for _ in range(3):
        guard.acquire("m")
    with pytest.raises(BudgetExhausted, match="3/3"):
        guard.acquire("m")
    guard.acquire("other-model")  # budgets are per model
    assert guard.usage("m") == {"day": 3, "rpd": 3, "minute": 3, "rpm": 100}


def test_daily_budget_resets_at_pacific_midnight(tmp_path) -> None:
    noon = datetime(2026, 12, 14, 12, 0, tzinfo=QUOTA_TZ).timestamp()
    clock = Clock(noon)
    guard = BudgetGuard(tmp_path / "b.sqlite", rpm=100, rpd=1, clock=clock, sleep=clock.sleep)
    guard.acquire("m")
    with pytest.raises(BudgetExhausted):
        guard.acquire("m")
    clock.t = datetime(2026, 12, 15, 0, 0, 1, tzinfo=QUOTA_TZ).timestamp()
    guard.acquire("m")  # a new quota day
    assert day_start(clock.t) == datetime(2026, 12, 15, tzinfo=QUOTA_TZ).timestamp()


def test_rpm_throttles_below_the_limit_instead_of_failing(tmp_path) -> None:
    clock = Clock(1_800_000_000.0)
    guard = BudgetGuard(tmp_path / "b.sqlite", rpm=2, rpd=100, clock=clock, sleep=clock.sleep)
    guard.acquire("m")
    clock.t += 10
    guard.acquire("m")
    guard.acquire("m")  # third in the same minute: waits for the first to age out
    assert clock.slept and sum(clock.slept) == pytest.approx(50, abs=0.1)


def test_budget_is_shared_through_the_file(tmp_path) -> None:
    clock = Clock(1_800_000_000.0)
    a = BudgetGuard(tmp_path / "b.sqlite", rpm=100, rpd=2, clock=clock, sleep=clock.sleep)
    b = BudgetGuard(tmp_path / "b.sqlite", rpm=100, rpd=2, clock=clock, sleep=clock.sleep)
    a.acquire("m")
    b.acquire("m")
    with pytest.raises(BudgetExhausted):
        a.acquire("m")


def test_reserving_several_requests_at_once(tmp_path) -> None:
    clock = Clock(1_800_000_000.0)
    guard = BudgetGuard(tmp_path / "b.sqlite", rpm=10, rpd=10, clock=clock, sleep=clock.sleep)
    guard.acquire("m", 7)
    with pytest.raises(BudgetExhausted):
        guard.acquire("m", 4)
    with pytest.raises(ValueError):
        guard.acquire("m", 11)


# ------------------------------------------------------------------------------ structured
def test_structured_reply_is_validated(tmp_path) -> None:
    t = Transport(reply('```json\n{"answer": "4", "confidence": 1.0}\n```'))
    g = gateway(t, tmp_path, api_key="k")
    assert g.generate_structured("2+2?", Answer) == Answer(answer="4", confidence=1.0)
    assert g.calls == 1
    assert t.requests[0]["response_format"] is Answer and t.requests[0]["api_key"] == "k"


def test_one_repair_round_trip_then_give_up(tmp_path) -> None:
    t = Transport(reply('{"answer": "4"}'), reply('{"answer": "4", "confidence": 0.9}'))
    g = gateway(t, tmp_path)
    assert g.generate_structured("q", Answer).confidence == 0.9
    repair = t.requests[1]["messages"]
    assert repair[-1]["role"] == "user" and "did not match" in repair[-1]["content"]
    t2 = Transport(reply("not json"), reply("still not json"))
    with pytest.raises(LLMOutputInvalid):
        gateway(t2, tmp_path / "2").generate_structured("q", Answer)


def test_transient_errors_are_retried_then_reported(tmp_path) -> None:
    ok = reply('{"answer": "a", "confidence": 0.5}')
    t = Transport(TransientLLMError("503 overloaded"), ok)
    g = gateway(t, tmp_path, max_retries=2)
    assert g.generate_structured("q", Answer).answer == "a"
    assert g.calls == 2  # every request counts, retries included
    t2 = Transport(*[TransientLLMError("503")] * 3)
    with pytest.raises(LLMUnavailable, match=r"did not answer after 3 attempts \(\w+\)$"):
        gateway(t2, tmp_path / "2", max_retries=2).generate_structured("q", Answer)


def test_retry_delay_honours_the_provider_hint(tmp_path) -> None:
    g = gateway(Transport(), tmp_path)
    assert 17 <= g._delay(0, '{"retryDelay": "17s"}') <= 18
    assert g._delay(5, "503") <= 60 * 1.25


def test_provider_daily_quota_counts_as_budget_exhausted(tmp_path) -> None:
    t = Transport(TransientLLMError("429 RESOURCE_EXHAUSTED quota GenerateRequestsPerDay"))
    with pytest.raises(BudgetExhausted, match="provider daily quota"):
        gateway(t, tmp_path).generate_structured("q", Answer)


def test_non_retryable_errors_fail_fast(tmp_path) -> None:
    t = Transport(ValueError("bad request"))
    with pytest.raises(LLMError) as err:
        gateway(t, tmp_path).generate_structured("q", Answer)
    assert not isinstance(err.value, LLMUnavailable)


def test_budget_is_checked_before_every_request(tmp_path) -> None:
    t = Transport(reply('{"answer": "a", "confidence": 0.5}'))
    g = gateway(t, tmp_path, rpd=1)
    g.generate_structured("q", Answer)
    with pytest.raises(BudgetExhausted):
        g.generate_structured("q2", Answer)
    assert len(t.requests) == 1


def test_cache_serves_identical_requests_without_spending(tmp_path) -> None:
    cache = DiskCache(tmp_path / "cache")
    t = Transport(reply('{"answer": "a", "confidence": 0.5}'))
    g = gateway(t, tmp_path, cache=cache, rpd=1)
    first = g.generate_structured("same", Answer)
    second = g.generate_structured("same", Answer)  # rpd=1: only possible from the cache
    assert first == second and cache.hits == 1 and len(t.requests) == 1


def test_strong_model_falls_back_to_the_default(tmp_path) -> None:
    t = Transport(*[TransientLLMError("503")] * 2, reply('{"answer": "a", "confidence": 0.5}'))
    g = gateway(t, tmp_path, strong_model="gemini/test-strong", max_retries=1)
    assert g.generate_structured("q", Answer, strong=True).answer == "a"
    assert [r["model"] for r in t.requests] == [
        "gemini/test-strong",
        "gemini/test-strong",
        "gemini/test-lite",
    ]


def test_chat_returns_tool_calls(tmp_path) -> None:
    t = Transport(reply("", [("c1", "get_pod_log", {"pod": "p"})]))
    g = gateway(t, tmp_path)
    out = g.chat(
        [ChatMessage(role="user", content="why?")],
        [ToolSpec(name="get_pod_log", description="d", parameters={"type": "object"})],
    )
    assert out.tool_calls[0].name == "get_pod_log" and out.tool_calls[0].arguments == {"pod": "p"}
    assert t.requests[0]["tools"][0]["function"]["name"] == "get_pod_log"


def test_reserve_spends_budget_for_external_callers(tmp_path) -> None:
    g = gateway(Transport(), tmp_path, rpd=5, rpm=10)
    g.reserve(5)
    with pytest.raises(BudgetExhausted):
        g.reserve(1)


# ------------------------------------------------------------------------------ wrappers
def test_capped_gateway_counts_from_creation() -> None:
    fake = FakeLLMGateway(structured=lambda p, s, purpose: Answer(answer="x", confidence=0.1))
    fake.generate_structured("before", Answer)
    capped = CappedGateway(fake, 2)
    capped.generate_structured("1", Answer)
    capped.generate_structured("2", Answer)
    assert capped.calls == 2 and capped.remaining == 0
    with pytest.raises(LLMCallCap):
        capped.generate_structured("3", Answer)


def test_missing_llm_settings_give_a_degrading_gateway() -> None:
    s = load_settings(env={"LLM_MODEL": "gemini/"}, config=None)
    g = gateway_from_settings(s)
    assert isinstance(g, UnconfiguredGateway)
    with pytest.raises(LLMError, match="GEMINI_API_KEY"):
        g.generate_structured("q", Answer)


def test_importing_litellm_never_loads_a_dotenv_file() -> None:
    """LiteLLM's DEV default loads the nearest .env: real credentials in every process."""
    code = (
        "import dotenv\n"
        "def boom(*a, **k): raise SystemExit('load_dotenv was called')\n"
        "dotenv.load_dotenv = boom\n"
        "from pipeline.llm.gateway import LiteLLMGateway\n"
        "LiteLLMGateway._litellm(None)\n"
    )
    env = {k: v for k, v in os.environ.items() if k != "LITELLM_MODE"}
    done = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True)
    assert done.returncode == 0, done.stderr


def test_strip_fences() -> None:
    assert strip_fences('```json\n{"a": 1}\n```') == '{"a": 1}'
    assert strip_fences(' {"a": 1} ') == '{"a": 1}'


def test_tracing_is_off_without_a_key() -> None:
    from pipeline.llm.tracing import tracer_from_settings

    assert tracer_from_settings(load_settings(env={"LANGSMITH_API_KEY": ""})) is None
    tracer = tracer_from_settings(
        load_settings(
            env={
                "LANGSMITH_API_KEY": "lsv2_pt_test",
                "LANGSMITH_ENDPOINT": "https://aws.api.smith.langchain.com",
            }
        )
    )
    assert tracer is not None and tracer.url == "https://aws.api.smith.langchain.com/runs/batch"


class RecordingTracer:
    def __init__(self) -> None:
        self.runs: list[dict] = []

    def record(self, **kw: object) -> None:
        self.runs.append(kw)


def test_each_call_is_traced_with_purpose_run_id_and_tokens(tmp_path) -> None:
    from pipeline.logging_setup import bind_run_id

    answer = reply('{"answer": "a", "confidence": 0.9}')
    answer.usage = SimpleNamespace(prompt_tokens=120, completion_tokens=30, total_tokens=150)
    tracer = RecordingTracer()
    gw = gateway(Transport(answer), tmp_path, tracer=tracer)
    with bind_run_id("aiops-pipeline-1234"):
        gw.generate_structured("q", Answer, purpose="one_shot")
    [run] = tracer.runs
    assert run["name"] == "one_shot"
    assert run["tags"] == ["incident-copilot", "one_shot", "aiops-pipeline-1234"]
    assert run["usage"]["total_tokens"] == 150
    assert run["messages"] and run["model"] == "gemini/test-lite"


def test_langsmith_tracer_posts_one_run_and_never_raises() -> None:
    import httpx
    import respx

    from pipeline.llm.tracing import LangSmithTracer

    now = datetime(2026, 12, 28, 12, 0, 0)
    kw = dict(
        name="one_shot",
        model="gemini/test-lite",
        messages=[{"role": "user", "content": "q"}],
        output={"content": "a"},
        started=now,
        ended=now,
        tags=["incident-copilot"],
        metadata={"copilot_run_id": "r"},
    )
    with respx.mock:
        route = respx.post("https://aws.api.smith.langchain.com/runs/batch").mock(
            return_value=httpx.Response(202)
        )
        t = LangSmithTracer("k", "incident-copilot", "https://aws.api.smith.langchain.com/")
        t.record(**kw)
        body = json.loads(route.calls[0].request.content)["post"][0]
        assert route.calls[0].request.headers["x-api-key"] == "k"
        assert body["session_name"] == "incident-copilot" and body["run_type"] == "llm"
        assert body["dotted_order"].endswith(body["id"]) and body["trace_id"] == body["id"]
        assert t.sent == 1
        route.mock(side_effect=httpx.ConnectError("down"))
        t.record(**kw)  # a LangSmith outage must not fail the diagnosis
        assert t.sent == 1
