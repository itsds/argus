"""
Integration test infrastructure for Argus e2e tests.

Provides ScriptedLLM — a mock LLM that replays pre-recorded responses —
and shared fixtures for deterministic end-to-end testing without an
API key.

Design
------
ScriptedLLM sits at the LLM-client level, so everything above it runs
real code:

    Router → Agent → build_graph() → StateGraph nodes → ToolNode
    → real @tool functions (simulated data) → state reducers
    → Pydantic report validation → AgentResult

Only the LLM reasoning is scripted.  Tools execute with real (simulated)
infrastructure data, state reducers merge normally, and reports are
validated against real Pydantic schemas.

Shared response queue
---------------------
A single ScriptedLLM instance holds the master response list.  Every
variant of the model — .bind_tools(), .with_structured_output() — draws
from the **same** list in graph-execution order.

    response[0]  →  llm_node (AIMessage with tool_calls)
    response[1]  →  llm_node (AIMessage with more tool_calls, or done)
    response[2]  →  report_node (Pydantic report object)

This works because:
  - bind_tools() returns a RunnableBinding that wraps the same ScriptedLLM
  - with_structured_output() returns a custom wrapper that calls _pop_next()
  - graph execution order is deterministic (entry → llm → tools → llm → report)
"""

from __future__ import annotations

import uuid
from typing import Any, Optional
from unittest.mock import patch

import pytest
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from pydantic import Field, PrivateAttr

from argus.agents.base import TriggerContext
from argus.core.config import ArgusConfig


# ---------------------------------------------------------------------------
# ScriptedLLM — the core mock
# ---------------------------------------------------------------------------

class ScriptedLLM(BaseChatModel):
    """
    Mock LLM that replays pre-recorded responses in call order.

    Responses are consumed sequentially by all variants of this model:
    .invoke(), .bind_tools().invoke(), and .with_structured_output().invoke()
    all draw from the same response list.

    Example
    -------
    ::

        llm = ScriptedLLM(responses=[
            # Response 0: investigation — call a tool
            AIMessage(content="", tool_calls=[{
                "name": "query_gate_results",
                "args": {"run_date": "2026-09-28"},
                "id": "call_001",
            }]),
            # Response 1: done investigating (no tool_calls)
            AIMessage(content="Investigation complete."),
            # Response 2: structured report (Pydantic object)
            ReconReport(gate_failed="gate_3", ...),
        ])

    When ``build_recon_graph`` calls ``llm.bind_tools(RECON_TOOLS)``,
    the returned model still uses this ScriptedLLM's ``_generate``.
    When it calls ``llm.with_structured_output(ReconReport)``, the
    wrapper returns the next response from the same list — which should
    be a Pydantic ReconReport instance.
    """

    responses: list[Any] = Field(default_factory=list)
    _call_index: int = PrivateAttr(default=0)

    @property
    def _llm_type(self) -> str:
        return "scripted"

    @property
    def _identifying_params(self) -> dict[str, Any]:
        return {"responses_count": len(self.responses)}

    # -- Core generation (called by invoke/bind_tools chains) ----------------

    def _generate(
        self,
        messages: list[BaseMessage],
        stop: Optional[list[str]] = None,
        run_manager: Any = None,
        **kwargs: Any,
    ) -> ChatResult:
        """Return the next scripted AIMessage response."""
        response = self._pop_next()
        if not isinstance(response, AIMessage):
            raise TypeError(
                f"ScriptedLLM._generate: expected AIMessage at index "
                f"{self._call_index - 1}, got {type(response).__name__}. "
                f"Pydantic objects should only be consumed via "
                f"with_structured_output()."
            )
        return ChatResult(generations=[ChatGeneration(message=response)])

    def _pop_next(self) -> Any:
        """Pop and return the next response from the script."""
        if self._call_index >= len(self.responses):
            raise IndexError(
                f"ScriptedLLM: exhausted all {len(self.responses)} "
                f"scripted responses after {self._call_index} calls. "
                f"The graph made more LLM calls than expected."
            )
        response = self.responses[self._call_index]
        self._call_index += 1
        return response

    # -- bind_tools override ---------------------------------------------------
    # BaseChatModel.bind_tools() raises NotImplementedError — each provider
    # (Google, OpenAI, etc.) overrides it.  For ScriptedLLM, tools don't
    # affect responses, so we just wrap self in a RunnableBinding that
    # passes tools through as kwargs (which _generate ignores).

    def bind_tools(self, tools: Any, **kwargs: Any):
        """Wrap self so ToolNode can find tool_calls — tools are ignored."""
        return self.bind(tools=tools, **kwargs)

    # -- Structured output override ------------------------------------------

    def with_structured_output(self, schema: type, **kwargs: Any):
        """
        Return a wrapper that pops the next response as a Pydantic object.

        Unlike the base class (which chains LLM + parser), this wrapper
        directly returns the scripted Pydantic instance.  The response at
        the current index must be an instance of ``schema``.
        """
        return _StructuredOutputRunnable(llm=self, schema=schema)

    # -- Introspection helpers for tests -------------------------------------

    @property
    def calls_made(self) -> int:
        """How many responses have been consumed so far."""
        return self._call_index

    @property
    def calls_remaining(self) -> int:
        """How many scripted responses are left unconsumed."""
        return len(self.responses) - self._call_index


class _StructuredOutputRunnable:
    """
    Mimics the Runnable returned by ``with_structured_output()``.

    Pops the next response from the shared ScriptedLLM and returns it
    as a Pydantic object, verifying it matches the expected schema.
    """

    def __init__(self, llm: ScriptedLLM, schema: type):
        self._llm = llm
        self._schema = schema

    def invoke(self, input: Any, config: Any = None, **kwargs: Any) -> Any:
        """Return the next scripted Pydantic object."""
        response = self._llm._pop_next()
        if not isinstance(response, self._schema):
            raise TypeError(
                f"StructuredOutputRunnable: expected {self._schema.__name__} "
                f"at index {self._llm._call_index - 1}, got "
                f"{type(response).__name__}. Check your scripted response "
                f"ordering — Pydantic objects must align with the graph's "
                f"report/plan node position in the call sequence."
            )
        return response


# ---------------------------------------------------------------------------
# Helper — build AIMessages with tool calls
# ---------------------------------------------------------------------------

_call_counter = 0


def make_tool_call(
    tool_name: str,
    args: dict[str, Any],
    call_id: str | None = None,
) -> AIMessage:
    """
    Create an AIMessage with a single tool call.

    This is the scripted equivalent of "the LLM decided to call this tool
    with these arguments."  ToolNode will pick up the tool_calls field,
    execute the real @tool function, and return a ToolMessage.

    Args:
        tool_name: Name of the tool (must match a registered @tool function).
        args: Arguments to pass to the tool.
        call_id: Optional call ID; auto-generated if not provided.

    Returns:
        AIMessage with one tool_call entry.
    """
    global _call_counter
    if call_id is None:
        _call_counter += 1
        call_id = f"call_{_call_counter:04d}"

    return AIMessage(
        content="",
        tool_calls=[{
            "name": tool_name,
            "args": args,
            "id": call_id,
        }],
    )


def make_multi_tool_call(
    calls: list[tuple[str, dict[str, Any]]],
    call_id_prefix: str | None = None,
) -> AIMessage:
    """
    Create an AIMessage with multiple tool calls (parallel execution).

    Some agents call multiple tools in one LLM turn.  ToolNode executes
    all of them and returns one ToolMessage per call.

    Args:
        calls: List of (tool_name, args) tuples.
        call_id_prefix: Optional prefix for auto-generated call IDs.

    Returns:
        AIMessage with multiple tool_call entries.
    """
    global _call_counter
    prefix = call_id_prefix or "call"
    tool_calls = []
    for tool_name, args in calls:
        _call_counter += 1
        tool_calls.append({
            "name": tool_name,
            "args": args,
            "id": f"{prefix}_{_call_counter:04d}",
        })

    return AIMessage(content="", tool_calls=tool_calls)


def make_done_message(content: str = "Investigation complete.") -> AIMessage:
    """
    Create an AIMessage with no tool calls (signals "done investigating").

    When _should_continue() sees this, it routes to the report node.

    Args:
        content: Optional reasoning text from the LLM.

    Returns:
        AIMessage with no tool_calls.
    """
    return AIMessage(content=content)


# ---------------------------------------------------------------------------
# Helper — test configs
# ---------------------------------------------------------------------------

def make_test_config(**overrides: Any) -> ArgusConfig:
    """
    Create a minimal ArgusConfig for integration tests.

    Uses an inline dict (no disk files needed).  Override any nested key:

        config = make_test_config(max_iterations=5)

    Default values are tuned for fast, deterministic test runs:
      - provider: "google" (irrelevant since ScriptedLLM is used)
      - max_iterations: 10 (generous but bounded)
      - temperature: 0 (deterministic — again, irrelevant with ScriptedLLM)
    """
    base = {
        "llm": {
            "provider": "google",
            "model": "gemini-2.0-flash",
            "temperature": 0,
        },
        "logging": {
            "level": "WARNING",  # quiet during tests
            "format": "json",
        },
        "agents": {
            "reconciliation": {
                "max_iterations": overrides.pop("max_iterations", 10),
            },
            "dlq_triage": {
                "max_iterations": overrides.pop("dlq_max_iterations", 10),
            },
            "backfill": {
                "max_iterations": overrides.pop("backfill_max_iterations", 10),
                "max_plan_iterations": overrides.pop("max_plan_iterations", 3),
            },
        },
        "pipeline": {},
        "output": {},
    }
    # Apply any remaining overrides to the top-level config
    base.update(overrides)
    return ArgusConfig(base)


# ---------------------------------------------------------------------------
# Helper — trigger contexts
# ---------------------------------------------------------------------------

def make_recon_context(
    run_date: str = "2026-09-28",
    gate_name: str = "gate_3",
    **extra_params: Any,
) -> TriggerContext:
    """Create a TriggerContext for the Reconciliation agent."""
    return TriggerContext(
        agent_name="reconciliation",
        trigger_source="integration_test",
        run_date=run_date,
        correlation_id=f"test-recon-{uuid.uuid4().hex[:8]}",
        params={
            "gate_failure": True,
            "gate_name": gate_name,
            **extra_params,
        },
    )


def make_dlq_context(
    run_date: str = "2026-09-28",
    source_lane: str = "kafka",
    **extra_params: Any,
) -> TriggerContext:
    """Create a TriggerContext for the DLQ Triage agent."""
    return TriggerContext(
        agent_name="dlq_triage",
        trigger_source="integration_test",
        run_date=run_date,
        correlation_id=f"test-dlq-{uuid.uuid4().hex[:8]}",
        params={
            "dlq_threshold_breached": True,
            "source_lane": source_lane,
            **extra_params,
        },
    )


def make_backfill_context(
    run_date: str = "2026-09-28",
    incident_id: str = "INC-20260928-001",
    **extra_params: Any,
) -> TriggerContext:
    """Create a TriggerContext for the Backfill agent."""
    return TriggerContext(
        agent_name="backfill",
        trigger_source="integration_test",
        run_date=run_date,
        correlation_id=f"test-backfill-{uuid.uuid4().hex[:8]}",
        params={
            "backfill_requested": True,
            "incident_id": incident_id,
            **extra_params,
        },
    )


# ---------------------------------------------------------------------------
# Pytest fixtures — shared across all integration tests
# ---------------------------------------------------------------------------

@pytest.fixture
def test_config():
    """A default ArgusConfig for integration tests."""
    return make_test_config()


@pytest.fixture
def patch_create_llm():
    """
    Context-manager fixture that patches create_llm in all graph modules.

    Usage in a test::

        def test_recon_happy_path(patch_create_llm):
            scripted = ScriptedLLM(responses=[...])
            with patch_create_llm(scripted):
                agent = ReconciliationAgent(test_config)
                result = await agent.invoke(context)

    The patch targets create_llm in each graph module (where it's
    imported via ``from argus.core.llm import create_llm``).  This
    ensures the graph builder gets our ScriptedLLM instead of a real
    provider client.
    """
    class _PatchContext:
        """Callable that returns a context manager patching all graph modules."""

        # Every graph module that imports create_llm
        _TARGETS = [
            "argus.agents.reconciliation.graph.create_llm",
            "argus.agents.dlq_triage.graph.create_llm",
            "argus.agents.backfill.graph.create_llm",
        ]

        def __call__(self, scripted_llm: ScriptedLLM):
            """Return a context manager that patches all graph modules."""
            return _MultiPatch(self._TARGETS, scripted_llm)

    class _MultiPatch:
        """Context manager that stacks patches for multiple targets."""

        def __init__(self, targets: list[str], scripted_llm: ScriptedLLM):
            self._targets = targets
            self._llm = scripted_llm
            self._patchers: list[Any] = []

        def __enter__(self):
            for target in self._targets:
                p = patch(target, return_value=self._llm)
                p.start()
                self._patchers.append(p)
            return self._llm

        def __exit__(self, *args):
            for p in self._patchers:
                p.stop()
            self._patchers.clear()

    return _PatchContext()
