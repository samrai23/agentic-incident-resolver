"""ReAct fallback of the novel path: LangGraph's prebuilt agent over our tools (12.4).

The agent's model is `GatewayChatModel`, a LangChain chat model whose every call goes
through our `LLMGateway`, so the budget guard, retries, cache and the per-investigation
call cap apply to the agent exactly as to the other paths. Used when HolmesGPT is
disabled (`NOVEL_PATH=react`), missing, times out or fails; tests drive it with a fake
gateway.
"""

from __future__ import annotations

import logging
from typing import Any

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import (
    AIMessage,
    BaseMessage,
    HumanMessage,
    SystemMessage,
    ToolMessage,
)
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.utils.function_calling import convert_to_openai_tool
from pydantic import BaseModel, ConfigDict, Field

from pipeline.investigation.prompts import SYSTEM
from pipeline.investigation.toolbox import Toolbox
from pipeline.llm.gateway import (
    CappedGateway,
    ChatMessage,
    ChatToolCall,
    LLMCallCap,
    LLMGateway,
    ToolSpec,
)

log = logging.getLogger("pipeline.investigation.react_agent")

AGENT_SYSTEM = (
    SYSTEM + " You can call read-only tools. Call a tool only when its result can change your "
    "conclusion; do not repeat a call with the same arguments. Confirm the cause with at "
    "least one tool result before you answer. When you have confirmed the root "
    "cause, or the tools add nothing new, stop calling tools and write your answer."
)


def _text(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "\n".join(
            p.get("text", "") if isinstance(p, dict) else str(p) for p in content
        ).strip()
    return str(content or "")


def to_chat_message(message: BaseMessage) -> ChatMessage:
    if isinstance(message, SystemMessage):
        return ChatMessage(role="system", content=_text(message.content))
    if isinstance(message, HumanMessage):
        return ChatMessage(role="user", content=_text(message.content))
    if isinstance(message, AIMessage):
        return ChatMessage(
            role="assistant",
            content=_text(message.content),
            tool_calls=[
                ChatToolCall(
                    id=c.get("id") or f"call_{i}", name=c["name"], arguments=c.get("args") or {}
                )
                for i, c in enumerate(message.tool_calls or [])
            ],
        )
    if isinstance(message, ToolMessage):
        return ChatMessage(
            role="tool",
            content=_text(message.content),
            tool_call_id=message.tool_call_id,
            name=message.name,
        )
    return ChatMessage(role="user", content=_text(message.content))


class GatewayChatModel(BaseChatModel):
    """A LangChain chat model backed by our LLM gateway."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    gateway: Any
    tool_specs: list[ToolSpec] = Field(default_factory=list)
    purpose: str = "react"

    @property
    def _llm_type(self) -> str:
        return "incident-copilot-gateway"

    def bind_tools(self, tools: Any, **kwargs: Any) -> GatewayChatModel:  # type: ignore[override]
        specs = []
        for tool in tools:
            fn = convert_to_openai_tool(tool)["function"]
            specs.append(
                ToolSpec(
                    name=fn["name"],
                    description=fn.get("description", ""),
                    parameters=fn.get("parameters") or {"type": "object", "properties": {}},
                )
            )
        return self.model_copy(update={"tool_specs": specs})

    def _generate(
        self,
        messages: list[BaseMessage],
        stop: list[str] | None = None,
        run_manager: Any = None,
        **kwargs: Any,
    ) -> ChatResult:
        # Until a tool has answered, the model must call one: a prompt asking it to verify
        # is not enough (ADR-31), so the API call enforces it.
        verified = any(isinstance(m, ToolMessage) for m in messages)
        reply = self.gateway.chat(
            [to_chat_message(m) for m in messages],
            self.tool_specs or None,
            purpose=self.purpose,
            tool_choice=None if verified or not self.tool_specs else "required",
        )
        message = AIMessage(
            content=reply.content,
            tool_calls=[
                {"name": c.name, "args": c.arguments, "id": c.id, "type": "tool_call"}
                for c in reply.tool_calls
            ],
        )
        return ChatResult(generations=[ChatGeneration(message=message)])


class ReactResult(BaseModel):
    answer: str
    transcript: str
    tool_calls: list[str]
    llm_calls: int
    capped: bool
    stop_reason: str


def render_transcript(messages: list[BaseMessage], limit: int = 1500) -> str:
    lines: list[str] = []
    for m in messages:
        if isinstance(m, AIMessage):
            for c in m.tool_calls or []:
                lines.append(f"→ called {c['name']}({c.get('args') or {}})")
            if _text(m.content):
                lines.append(f"assistant: {_text(m.content)}")
        elif isinstance(m, ToolMessage):
            body = _text(m.content)
            lines.append(f"← {m.name}: {body[:limit]}" + (" …" if len(body) > limit else ""))
    return "\n".join(lines)


class ReactInvestigator:
    def __init__(self, gateway: LLMGateway, toolbox: Toolbox, max_llm_calls: int) -> None:
        self.gateway = gateway
        self.toolbox = toolbox
        self.max_llm_calls = max_llm_calls

    def investigate(self, prompt: str) -> ReactResult:
        from langgraph.errors import GraphRecursionError
        from langgraph.prebuilt import create_react_agent

        capped = CappedGateway(self.gateway, self.max_llm_calls)
        agent = create_react_agent(
            GatewayChatModel(gateway=capped),
            self.toolbox.langchain_tools(),
            prompt=AGENT_SYSTEM,
        )
        state: dict[str, Any] | None = None
        stop = "answered"
        try:
            for snapshot in agent.stream(
                {"messages": [HumanMessage(content=prompt)]},
                config={"recursion_limit": 2 * self.max_llm_calls + 3},
                stream_mode="values",
            ):
                state = snapshot  # keep the last state: it survives a cap mid-run
        except LLMCallCap:
            stop = "llm_call_cap"
        except GraphRecursionError:
            stop = "step_limit"
        messages: list[BaseMessage] = list((state or {}).get("messages") or [])
        answer = ""
        for m in reversed(messages):
            if isinstance(m, AIMessage) and _text(m.content) and not m.tool_calls:
                answer = _text(m.content)
                break
        log.info(
            "react done",
            extra={"stop": stop, "llm_calls": capped.calls, "tool_calls": self.toolbox.calls},
        )
        return ReactResult(
            answer=answer,
            transcript=render_transcript(messages),
            tool_calls=list(self.toolbox.calls),
            llm_calls=capped.calls,
            capped=stop != "answered",
            stop_reason=stop,
        )
