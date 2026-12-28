"""The LLM gateway: every model call in the pipeline goes through here.

* LiteLLM underneath, so the provider is a model string (`gemini/gemini-3.5-flash-lite`).
* `generate_structured(prompt, schema)` returns a validated Pydantic object, with one
  repair round trip when the reply doesn't validate.
* `chat(messages, tools)` is the tool-calling turn the ReAct agent needs.
* Every request passes the `BudgetGuard` first; when the day's budget is spent the
  caller gets `BudgetExhausted` and degrades (path "none"), it never crashes.
* 429 / 5xx / timeouts are retried with exponential backoff and jitter, honouring the
  provider's `retryDelay`. A provider *daily* quota error counts as `BudgetExhausted`.
* Optional disk cache keyed by (model, messages, schema, tools) for eval and tests.

`FakeLLMGateway` scripts replies for tests; `CappedGateway` enforces a per-investigation
call cap (the novel path's `NOVEL_MAX_LLM_CALLS`).
"""

from __future__ import annotations

import json
import logging
import os
import random
import re
import time
from collections.abc import Callable
from typing import Any, Literal, Protocol, TypeVar

from pydantic import BaseModel, Field, ValidationError

from pipeline.llm.budget import BudgetExhausted, BudgetGuard, LLMError
from pipeline.llm.cache import DiskCache, cache_key
from pipeline.logging_setup import current_run_id
from pipeline.settings import Settings

log = logging.getLogger("pipeline.llm.gateway")

M = TypeVar("M", bound=BaseModel)

__all__ = [
    "BudgetExhausted",
    "CappedGateway",
    "ChatMessage",
    "ChatReply",
    "ChatToolCall",
    "FakeLLMGateway",
    "LLMCallCap",
    "LLMError",
    "LLMGateway",
    "LLMOutputInvalid",
    "LLMUnavailable",
    "LiteLLMGateway",
    "ToolSpec",
    "TransientLLMError",
    "UnconfiguredGateway",
    "gateway_from_settings",
]


class LLMUnavailable(LLMError):
    """The provider kept failing (5xx, timeouts, rate limits) after all retries."""


class LLMOutputInvalid(LLMError):
    """The reply did not match the schema, even after the repair round trip."""


class LLMCallCap(LLMError):
    """The per-investigation cap on LLM calls was reached."""


class ChatToolCall(BaseModel):
    id: str
    name: str
    arguments: dict[str, Any] = Field(default_factory=dict)


class ChatMessage(BaseModel):
    role: Literal["system", "user", "assistant", "tool"]
    content: str = ""
    tool_calls: list[ChatToolCall] = Field(default_factory=list)
    tool_call_id: str | None = None
    name: str | None = None

    def wire(self) -> dict[str, Any]:
        msg: dict[str, Any] = {"role": self.role, "content": self.content}
        if self.tool_calls:
            msg["tool_calls"] = [
                {
                    "id": c.id,
                    "type": "function",
                    "function": {"name": c.name, "arguments": json.dumps(c.arguments)},
                }
                for c in self.tool_calls
            ]
        if self.tool_call_id:
            msg["tool_call_id"] = self.tool_call_id
        if self.name and self.role == "tool":
            msg["name"] = self.name
        return msg


class ToolSpec(BaseModel):
    name: str
    description: str
    parameters: dict[str, Any]  # JSON schema of the arguments

    def wire(self) -> dict[str, Any]:
        return {
            "type": "function",
            "function": {
                "name": self.name,
                "description": self.description,
                "parameters": self.parameters,
            },
        }


class ChatReply(BaseModel):
    content: str
    tool_calls: list[ChatToolCall]
    model: str


class LLMGateway(Protocol):
    calls: int  # requests made (each retry counts)

    def reserve(self, n: int) -> None:
        """Count `n` requests made by another client (HolmesGPT) against the shared budget."""
        ...

    def generate_structured(
        self,
        prompt: str,
        schema: type[M],
        *,
        system: str | None = None,
        strong: bool = False,
        purpose: str = "",
    ) -> M: ...

    def chat(
        self,
        messages: list[ChatMessage],
        tools: list[ToolSpec] | None = None,
        *,
        purpose: str = "",
        tool_choice: ToolChoice | None = None,
    ) -> ChatReply: ...


# "required": the model must call a tool on this turn (Gemini function-calling mode ANY).
ToolChoice = Literal["auto", "required"]

_FENCE = re.compile(r"^\s*```(?:json)?\s*(.*?)\s*```\s*$", re.S)
_RETRY_DELAY = re.compile(r'"retryDelay"\s*:\s*"(\d+(?:\.\d+)?)s"')
_DAILY_QUOTA = re.compile(r"per\s*day|PerDay|requests_per_day|daily", re.I)


def strip_fences(text: str) -> str:
    match = _FENCE.match(text or "")
    return match.group(1) if match else (text or "").strip()


def _parse_args(raw: Any) -> dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    try:
        value = json.loads(raw or "{}")
    except ValueError:
        return {"_raw": str(raw)}
    return value if isinstance(value, dict) else {"_value": value}


class LiteLLMGateway:
    def __init__(
        self,
        model: str,
        *,
        strong_model: str | None = None,
        api_key: str | None = None,
        guard: BudgetGuard | None = None,
        cache: DiskCache | None = None,
        timeout_s: float = 120.0,
        max_retries: int = 4,
        completion: Callable[..., Any] | None = None,
        sleep: Callable[[float], None] = time.sleep,
        tracer: Any | None = None,
    ) -> None:
        self.model = model
        self.strong_model = strong_model or None
        self.api_key = api_key or None
        self.guard = guard
        self.cache = cache
        self.timeout_s = timeout_s
        self.max_retries = max_retries
        self._completion = completion
        self.sleep = sleep
        self.calls = 0
        self.models_used: list[str] = []
        self.tracer = tracer  # a LiteLLM callback (LangSmith) or None

    # ------------------------------------------------------------------ transport
    def _litellm(self) -> Any:
        os.environ.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")  # no network on import
        # In its default DEV mode the import loads the nearest `.env` into os.environ, which
        # would hand this process every credential in it and override what it was started with.
        os.environ["LITELLM_MODE"] = "PRODUCTION"
        import litellm

        litellm.telemetry = False
        litellm.suppress_debug_info = True
        tracer = getattr(self, "tracer", None)
        if tracer is not None and tracer not in litellm.callbacks:
            litellm.callbacks.append(tracer)
        return litellm

    def _retryable(self) -> tuple[type[BaseException], ...]:
        lt = self._litellm()
        return (
            lt.RateLimitError,
            lt.ServiceUnavailableError,
            lt.InternalServerError,
            lt.BadGatewayError,
            lt.APIConnectionError,
            lt.Timeout,
        )

    def _complete(
        self,
        model: str,
        messages: list[dict[str, Any]],
        *,
        response_format: type[BaseModel] | None = None,
        tools: list[dict[str, Any]] | None = None,
        tool_choice: ToolChoice | None = None,
        purpose: str,
    ) -> dict[str, Any]:
        payload = {
            "messages": messages,
            "schema": response_format.model_json_schema() if response_format else None,
            "tools": tools,
            **({"tool_choice": tool_choice} if tool_choice else {}),
        }
        key = cache_key(model, payload)
        if self.cache is not None and (hit := self.cache.get(key)) is not None:
            log.info("llm cache hit", extra={"model": model, "purpose": purpose})
            return hit

        completion = self._completion or self._litellm().completion
        retryable = (*self._retryable(), TransientLLMError)
        kwargs: dict[str, Any] = {"model": model, "messages": messages, "timeout": self.timeout_s}
        if self.api_key:
            kwargs["api_key"] = self.api_key
        if response_format is not None:
            kwargs["response_format"] = response_format
        if tools:
            kwargs["tools"] = tools
            if tool_choice:
                kwargs["tool_choice"] = tool_choice
        if self.tracer is not None:
            kwargs["metadata"] = trace_metadata(purpose)
        for attempt in range(self.max_retries + 1):
            if self.guard is not None:
                self.guard.acquire(model)
            self.calls += 1
            started = time.monotonic()
            try:
                response = completion(**kwargs)
            except retryable as exc:
                text = str(exc)
                if "429" in text and _DAILY_QUOTA.search(text):
                    raise BudgetExhausted(f"provider daily quota reached for {model}") from exc
                if attempt == self.max_retries:
                    # The message reaches the incident; the provider's raw body only the log.
                    log.error("llm unavailable", extra={"model": model, "error": text[:500]})
                    raise LLMUnavailable(
                        f"{model} did not answer after {attempt + 1} attempts "
                        f"({type(exc).__name__})"
                    ) from exc
                delay = self._delay(attempt, text)
                log.warning(
                    "llm retry",
                    extra={
                        "model": model,
                        "purpose": purpose,
                        "attempt": attempt + 1,
                        "error": type(exc).__name__,
                        "delay_s": round(delay, 1),
                    },
                )
                self.sleep(delay)
                continue
            except BudgetExhausted:
                raise
            except Exception as exc:  # auth, bad request, unknown model: not retryable
                raise LLMError(f"{model}: {type(exc).__name__}: {str(exc)[:300]}") from exc
            message = response.choices[0].message
            data = {
                "content": message.content or "",
                "tool_calls": [
                    {
                        "id": c.id or f"call_{i}",
                        "name": c.function.name,
                        "arguments": _parse_args(c.function.arguments),
                    }
                    for i, c in enumerate(getattr(message, "tool_calls", None) or [])
                ],
                "model": model,
            }
            self.models_used.append(model)
            log.info(
                "llm call",
                extra={
                    "model": model,
                    "purpose": purpose,
                    "latency_ms": int((time.monotonic() - started) * 1000),
                    "tool_calls": len(data["tool_calls"]),
                },
            )
            if self.cache is not None:
                self.cache.put(key, data)
            return data
        raise LLMUnavailable(f"{model}: retries exhausted")  # pragma: no cover

    def _delay(self, attempt: int, text: str) -> float:
        hinted = _RETRY_DELAY.search(text)
        if hinted:
            return min(60.0, float(hinted.group(1)) + random.uniform(0, 1))
        # Six retries span about two minutes: an incident can wait out a demand spike.
        return min(60.0, 2.0 * (2**attempt)) * random.uniform(0.75, 1.25)

    # ------------------------------------------------------------------ API
    def reserve(self, n: int) -> None:
        """Count `n` requests made outside this gateway (HolmesGPT) against the budget."""
        if self.guard is not None and n > 0:
            self.guard.acquire(self.model, min(n, self.guard.rpm))

    def generate_structured(
        self,
        prompt: str,
        schema: type[M],
        *,
        system: str | None = None,
        strong: bool = False,
        purpose: str = "",
    ) -> M:
        model = self.strong_model if strong and self.strong_model else self.model
        messages: list[dict[str, Any]] = []
        if system:
            messages.append({"role": "system", "content": system})
        messages.append({"role": "user", "content": prompt})
        try:
            data = self._complete(model, messages, response_format=schema, purpose=purpose)
        except LLMUnavailable:
            if model == self.model:
                raise
            log.warning("strong model unavailable; using the default model", extra={"model": model})
            model = self.model
            data = self._complete(model, messages, response_format=schema, purpose=purpose)
        try:
            return schema.model_validate_json(strip_fences(data["content"]))
        except (ValidationError, ValueError) as first:
            errors = str(first)[:1500]
        log.warning("llm reply invalid; one repair attempt", extra={"purpose": purpose})
        messages += [
            {"role": "assistant", "content": data["content"]},
            {
                "role": "user",
                "content": "Your reply did not match the required JSON schema. Errors:\n"
                f"{errors}\nReturn only the corrected JSON object, nothing else.",
            },
        ]
        data = self._complete(model, messages, response_format=schema, purpose=purpose + ":repair")
        try:
            return schema.model_validate_json(strip_fences(data["content"]))
        except (ValidationError, ValueError) as exc:
            raise LLMOutputInvalid(f"{purpose}: reply still invalid after repair: {exc}") from exc

    def chat(
        self,
        messages: list[ChatMessage],
        tools: list[ToolSpec] | None = None,
        *,
        purpose: str = "",
        tool_choice: ToolChoice | None = None,
    ) -> ChatReply:
        data = self._complete(
            self.model,
            [m.wire() for m in messages],
            tools=[t.wire() for t in tools] if tools else None,
            tool_choice=tool_choice,
            purpose=purpose,
        )
        return ChatReply.model_validate(data)


class TransientLLMError(Exception):
    """A transient failure an injected transport can raise (retried like a 503)."""


class CappedGateway:
    """Wraps a gateway and refuses calls beyond `max_calls` (counted from creation)."""

    def __init__(self, inner: LLMGateway, max_calls: int) -> None:
        self.inner = inner
        self.max_calls = max_calls
        self._start = inner.calls

    @property
    def calls(self) -> int:
        return self.inner.calls - self._start

    @property
    def remaining(self) -> int:
        return max(0, self.max_calls - self.calls)

    def reserve(self, n: int) -> None:
        self.inner.reserve(n)

    def _check(self) -> None:
        if self.calls >= self.max_calls:
            raise LLMCallCap(f"LLM call cap of {self.max_calls} reached")

    def generate_structured(self, prompt: str, schema: type[M], **kw: Any) -> M:
        self._check()
        return self.inner.generate_structured(prompt, schema, **kw)

    def chat(
        self,
        messages: list[ChatMessage],
        tools: list[ToolSpec] | None = None,
        *,
        purpose: str = "",
        tool_choice: ToolChoice | None = None,
    ) -> ChatReply:
        self._check()
        return self.inner.chat(messages, tools, purpose=purpose, tool_choice=tool_choice)


StructuredResponder = Callable[[str, type[BaseModel], str], BaseModel | str | Exception]
ChatResponder = Callable[[list[ChatMessage], list[ToolSpec]], ChatReply | Exception]


class FakeLLMGateway:
    """Scripted gateway for tests: callables decide each reply from the request."""

    def __init__(
        self,
        structured: StructuredResponder | None = None,
        chat: ChatResponder | None = None,
    ) -> None:
        self._structured = structured
        self._chat = chat
        self.calls = 0
        self.prompts: list[tuple[str, str]] = []  # (purpose, prompt)
        self.chats: list[list[ChatMessage]] = []
        self.tool_choices: list[ToolChoice | None] = []
        self.reserved: list[int] = []

    def reserve(self, n: int) -> None:
        self.reserved.append(n)

    def generate_structured(
        self,
        prompt: str,
        schema: type[M],
        *,
        system: str | None = None,
        strong: bool = False,
        purpose: str = "",
    ) -> M:
        self.calls += 1
        self.prompts.append((purpose, prompt))
        if self._structured is None:
            raise LLMError("FakeLLMGateway has no structured responder")
        reply = self._structured(prompt, schema, purpose)
        if isinstance(reply, Exception):
            raise reply
        if isinstance(reply, str):
            return schema.model_validate_json(strip_fences(reply))
        return schema.model_validate(reply.model_dump())

    def chat(
        self,
        messages: list[ChatMessage],
        tools: list[ToolSpec] | None = None,
        *,
        purpose: str = "",
        tool_choice: ToolChoice | None = None,
    ) -> ChatReply:
        self.calls += 1
        self.chats.append(list(messages))
        self.tool_choices.append(tool_choice)
        if self._chat is None:
            raise LLMError("FakeLLMGateway has no chat responder")
        reply = self._chat(list(messages), list(tools or []))
        if isinstance(reply, Exception):
            raise reply
        return reply


class UnconfiguredGateway:
    """Stands in when no model/key is configured: every call fails as an LLMError, so the
    run still ends with an evidence-only diagnosis (path "none") instead of crashing."""

    def __init__(self, reason: str) -> None:
        self.reason = reason
        self.calls = 0

    def reserve(self, n: int) -> None:
        raise LLMError(self.reason)

    def generate_structured(self, prompt: str, schema: type[M], **kw: Any) -> M:
        raise LLMError(self.reason)

    def chat(
        self,
        messages: list[ChatMessage],
        tools: list[ToolSpec] | None = None,
        *,
        purpose: str = "",
        tool_choice: ToolChoice | None = None,
    ) -> ChatReply:
        raise LLMError(self.reason)


def trace_metadata(purpose: str) -> dict[str, Any]:
    """What a trace carries besides the request: the step's purpose and the triage run,
    so one incident's calls can be filtered together. `run_id` is not used as the
    LangSmith key, because LangSmith expects a UUID there."""
    run = current_run_id()
    return {
        "run_name": purpose,
        "tags": [t for t in ("incident-copilot", purpose, run) if t],
        "copilot_run_id": run or "",
    }


def langsmith_tracer(s: Settings) -> Any | None:
    """LiteLLM's LangSmith logger, sending each call as soon as it finishes.

    Step pods live for seconds, so the logger's default batching would drop traces
    when the process exits; a batch size of 1 sends one request per call.
    """
    key = s.langsmith_api_key.get_secret_value()
    if not key:
        return None
    os.environ.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")
    os.environ["LITELLM_MODE"] = "PRODUCTION"
    from litellm.integrations.langsmith import LangsmithLogger

    project = s.langsmith_project or "incident-copilot"
    tracer = LangsmithLogger(langsmith_api_key=key, langsmith_project=project)
    tracer.batch_size = 1
    log.info("llm tracing on", extra={"backend": "langsmith", "project": project})
    return tracer


def gateway_from_settings(s: Settings) -> LiteLLMGateway | UnconfiguredGateway:
    missing = s.missing("llm")
    if missing:
        log.error("LLM not configured", extra={"missing": missing})
        return UnconfiguredGateway(f"LLM not configured: set {', '.join(missing)}")
    return LiteLLMGateway(
        s.llm_model,
        strong_model=s.llm_model_strong or None,
        api_key=s.gemini_api_key.get_secret_value(),
        guard=BudgetGuard(s.llm_state_db, s.llm_rpm, s.llm_rpd),
        cache=DiskCache(s.llm_cache_dir) if s.llm_cache_enabled else None,
        timeout_s=s.llm_timeout_s,
        max_retries=s.llm_max_retries,
        tracer=langsmith_tracer(s),
    )
