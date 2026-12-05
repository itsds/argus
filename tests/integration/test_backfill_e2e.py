"""
End-to-end integration tests for the Incident & Backfill Planning agent.

These tests use ScriptedLLM to replay pre-recorded LLM responses while
running real tool functions (investigation + execution), real state
management, real LangGraph HITL interrupt/resume, real checkpointing,
and real Pydantic structured output.  No API key needed.

WHAT MAKES THESE TESTS DIFFERENT FROM RECON/DLQ:

  The Backfill agent has a TWO-PHASE lifecycle:
    invoke() → needs_approval (graph paused at interrupt)
    resume() → success (graph completed after execution)

  This introduces several testing challenges:

  1. THREE LLM CONFIGS sharing one ScriptedLLM:
     - bind_tools(INVESTIGATION_TOOLS) → investigation ReAct loop
     - with_structured_output(BackfillPlan) → plan generation
     - bind_tools(EXECUTION_TOOLS) → execution ReAct loop
     All consume from the same response queue in graph-execution order.

  2. INTERRUPT / RESUME across two agent calls:
     The ScriptedLLM must have the right number of responses for the
     invoke() phase, and the agent.resume() call must work because
     the MemorySaver checkpointer persists state across the boundary.

  3. REJECTION LOOP:
     resume(rejected) → revise → plan_node → interrupt again →
     resume(approved) → execute → END.
     The ScriptedLLM response list must include responses for BOTH
     the original plan AND the revised plan.

  4. MODULE-LEVEL STATE CLEANUP:
     backfill_tools._ACTIVE_LOCKS, _EXECUTION_AUDIT persist across
     tests and must be cleaned up between runs.

Test scenarios:
  1. Happy path — invoke → approve → execute → success
  2. Rejection loop — invoke → reject → revise → approve → success
  3. Max plan iterations — invoke → reject until exhausted → failure
  4. Execution audit trail — verify lock/step/release audit entries
  5. Minimal flow — fewest tool calls possible
  6. Correlation ID propagation — verify ID flows through lifecycle
"""

from __future__ import annotations

import pytest

from argus.agents.backfill.agent import BackfillAgent
from argus.schemas.reports import (
    BackfillPlan,
    BackfillStep,
    Notification,
    Severity,
)

# Re-export Severity enum values for readability
# Notification fields: severity (Severity), channel (str), title (str), body (str)
from argus.tools.pipeline import backfill_tools

from tests.integration.conftest import (
    ScriptedLLM,
    make_done_message,
    make_test_config,
    make_tool_call,
    make_backfill_context,
)


# ---------------------------------------------------------------------------
# Module-level fixture: clean execution state between tests
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def _reset_backfill_state():
    """Clear module-level execution state before/after each test.

    The backfill tools track pipeline locks and execution audit in
    module-level variables that persist across tests.  Without cleanup,
    a previous test's lock could block the next test's acquire_pipeline_lock,
    and audit entries would accumulate.
    """
    backfill_tools._ACTIVE_LOCKS.clear()
    backfill_tools._EXECUTION_AUDIT.clear()
    yield
    backfill_tools._ACTIVE_LOCKS.clear()
    backfill_tools._EXECUTION_AUDIT.clear()


# ---------------------------------------------------------------------------
# Shared plan builder
# ---------------------------------------------------------------------------

def _gate3_backfill_plan() -> BackfillPlan:
    """Standard backfill plan for the Gate 3 failure scenario (2026-09-28).

    This plan is what the plan_node produces via with_structured_output().
    It's the INTERMEDIATE output that goes to the human for approval.

    Two steps: Silver replay → Gold replay (upstream-first ordering).
    """
    return BackfillPlan(
        incident_summary=(
            "Gate 3 pre-Gold reconciliation failed: Silver booking_detail "
            "is 111 rows short of Bronze booking_raw due to upstream "
            "re-delivery causing duplicate booking IDs."
        ),
        root_cause=(
            "Kafka consumer lag spike at 05:42 UTC caused upstream "
            "re-delivery of 111 booking records. Silver MERGE INTO "
            "deduplicated them, but the row count check in Gate 3 "
            "compares against Bronze (which has the duplicates)."
        ),
        affected_partitions=["2026-09-28"],
        proposed_steps=[
            BackfillStep(
                order=1,
                description=(
                    "Replay Bronze snapshot 5765432198 through Silver "
                    "MERGE INTO for partition 2026-09-28"
                ),
                watermark_key="booking__backfill",
                snapshot_range="5765432198",
                collision_check="Silver MERGE INTO handles dedup by booking_id",
                requires_lock=True,
                requires_approval=True,
            ),
            BackfillStep(
                order=2,
                description=(
                    "Run Gold transformation for partition 2026-09-28 "
                    "using refreshed Silver data"
                ),
                watermark_key="booking__backfill",
                snapshot_range="from_silver_latest",
                collision_check="Gold INSERT OVERWRITE replaces partition",
                requires_lock=True,
                requires_approval=True,
            ),
        ],
        estimated_duration_minutes=35,
        risk_assessment=(
            "LOW — Silver MERGE INTO is idempotent (dedup on booking_id), "
            "Gold INSERT OVERWRITE replaces the full partition. Rollback: "
            "restore from previous Iceberg snapshots."
        ),
        recommended_severity=Severity.P2,
        notifications=[
            Notification(
                severity=Severity.P2,
                channel="slack",
                title="Backfill plan for 2026-09-28 Gate 3 failure",
                body="Silver row count mismatch resolved via backfill",
            ),
        ],
    )


def _revised_gate3_plan() -> BackfillPlan:
    """Revised plan after human rejects the first attempt.

    Adds a rollback note to risk_assessment per human feedback.
    """
    plan = _gate3_backfill_plan()
    plan.risk_assessment = (
        "LOW — Silver MERGE INTO is idempotent (dedup on booking_id), "
        "Gold INSERT OVERWRITE replaces the full partition. "
        "ROLLBACK PLAN: If Silver replay fails, restore Silver table "
        "from Iceberg snapshot 5765432190. If Gold fails, partition "
        "2026-09-28 was never created so no rollback needed."
    )
    return plan


# ---------------------------------------------------------------------------
# Test classes
# ---------------------------------------------------------------------------


class TestBackfillHappyPath:
    """Happy path: invoke → needs_approval → resume(approved) → success.

    Response sequence consumed by ScriptedLLM:
      [0] investigate_llm: call get_incident_context
      [1] investigate_llm: call assess_data_gaps + validate_source_readiness
      [2] investigate_llm: done investigating (no tool_calls)
      [3] plan_node: BackfillPlan (via with_structured_output)
      --- INTERRUPT (approval gate) ---
      [4] execute_llm: call acquire_pipeline_lock
      [5] execute_llm: call execute_backfill_step (Silver)
      [6] execute_llm: call execute_backfill_step (Gold)
      [7] execute_llm: call release_pipeline_lock
      [8] execute_llm: done executing (no tool_calls)
    """

    @pytest.fixture
    def responses(self):
        return [
            # --- Phase 1: Investigation ---
            make_tool_call("get_incident_context", {"run_date": "2026-09-28"}),
            make_tool_call("assess_data_gaps", {"run_date": "2026-09-28", "entity": "booking"}),
            make_done_message("Investigation complete. Ready to produce plan."),
            # --- Phase 2: Planning (structured output) ---
            _gate3_backfill_plan(),
            # --- INTERRUPT happens here ---
            # --- Phase 4: Execution (after approval) ---
            make_tool_call("acquire_pipeline_lock", {
                "entity": "booking",
                "layers": ["silver", "gold"],
                "reason": "Backfill for Gate 3 failure on 2026-09-28",
            }),
            make_tool_call("execute_backfill_step", {
                "step_order": 1,
                "entity": "booking",
                "layer": "silver",
                "partition": "2026-09-28",
                "source_snapshot_id": 5765432198,
                "watermark_key": "booking__backfill",
                "description": "Replay Bronze snapshot through Silver MERGE INTO",
            }),
            make_tool_call("execute_backfill_step", {
                "step_order": 2,
                "entity": "booking",
                "layer": "gold",
                "partition": "2026-09-28",
                "source_snapshot_id": 5765432198,
                "watermark_key": "booking__backfill",
                "description": "Run Gold transformation for partition 2026-09-28",
            }),
            make_tool_call("release_pipeline_lock", {
                "entity": "booking",
                "layers": ["silver", "gold"],
            }),
            make_done_message("Execution complete. All steps succeeded."),
        ]

    async def test_invoke_returns_needs_approval(self, responses, patch_create_llm):
        """invoke() runs investigation + planning and pauses at approval gate."""
        config = make_test_config(backfill_max_iterations=10, max_plan_iterations=3)
        scripted = ScriptedLLM(responses=responses)
        context = make_backfill_context()

        with patch_create_llm(scripted):
            agent = BackfillAgent(config)
            result = await agent.invoke(context)

        assert result.status == "needs_approval"
        assert result.agent_name == "backfill"
        assert result.correlation_id == context.correlation_id

        # Plan should be in the report (as a dict from model_dump())
        assert "incident_summary" in result.report
        assert "proposed_steps" in result.report
        assert len(result.report["proposed_steps"]) == 2
        assert result.report["recommended_severity"] == "P2"

        # Investigation tools should have been called
        assert "get_incident_context" in result.actions_taken
        assert "assess_data_gaps" in result.actions_taken

        # Agent should have pending approval
        assert agent.has_pending_approval is True

    async def test_full_lifecycle(self, responses, patch_create_llm):
        """Full lifecycle: invoke → approve → success with execution audit."""
        config = make_test_config(backfill_max_iterations=10, max_plan_iterations=3)
        scripted = ScriptedLLM(responses=responses)
        context = make_backfill_context()

        with patch_create_llm(scripted):
            agent = BackfillAgent(config)

            # Phase 1: invoke — expect interrupt at approval gate
            result = await agent.invoke(context)
            assert result.status == "needs_approval"

            # Phase 2: resume with approval — expect execution + success
            result = await agent.resume(decision="approved")

        assert result.status == "success"
        assert result.errors == []

        # Report should contain the approved plan
        assert result.report["plan"] is not None
        assert result.report["plan"]["incident_summary"] is not None

        # NOTE: execution_audit in the report comes from graph state,
        # which no node currently populates. The actual audit trail
        # lives in the module-level backfill_tools._EXECUTION_AUDIT.
        # This is a known gap — the graph state field exists but
        # nothing writes to it. We verify the module-level audit below.
        assert len(backfill_tools._EXECUTION_AUDIT) > 0

        # Execution tools should have been called
        assert "acquire_pipeline_lock" in result.actions_taken
        assert "execute_backfill_step" in result.actions_taken
        assert "release_pipeline_lock" in result.actions_taken

        # Agent should be cleared (ready for new invoke)
        assert agent.has_pending_approval is False


class TestBackfillRejectionLoop:
    """Rejection loop: invoke → reject → revise → approve → success.

    Response sequence:
      [0] investigate_llm: call get_incident_context
      [1] investigate_llm: done investigating
      [2] plan_node: first BackfillPlan
      --- INTERRUPT (1st approval gate) ---
      --- resume(rejected, feedback) ---
      [3] plan_node: revised BackfillPlan (after revise_node injects feedback)
      --- INTERRUPT (2nd approval gate) ---
      --- resume(approved) ---
      [4] execute_llm: call acquire_pipeline_lock
      [5] execute_llm: call execute_backfill_step
      [6] execute_llm: call release_pipeline_lock
      [7] execute_llm: done executing
    """

    async def test_reject_then_approve(self, patch_create_llm):
        """Human rejects first plan, approves revised plan."""
        responses = [
            # Investigation
            make_tool_call("get_incident_context", {"run_date": "2026-09-28"}),
            make_done_message("Investigation complete."),
            # First plan
            _gate3_backfill_plan(),
            # --- INTERRUPT (1st) ---
            # --- After resume(rejected) → revise_node → plan_node ---
            # Revised plan (plan_node runs again with_structured_output)
            _revised_gate3_plan(),
            # --- INTERRUPT (2nd) ---
            # --- After resume(approved) → execution ---
            make_tool_call("acquire_pipeline_lock", {
                "entity": "booking",
                "layers": ["silver", "gold"],
                "reason": "Backfill for Gate 3 failure",
            }),
            make_tool_call("execute_backfill_step", {
                "step_order": 1,
                "entity": "booking",
                "layer": "silver",
                "partition": "2026-09-28",
                "source_snapshot_id": 5765432198,
                "watermark_key": "booking__backfill",
                "description": "Silver replay",
            }),
            make_tool_call("release_pipeline_lock", {
                "entity": "booking",
                "layers": ["silver", "gold"],
            }),
            make_done_message("Execution complete."),
        ]

        config = make_test_config(backfill_max_iterations=10, max_plan_iterations=3)
        scripted = ScriptedLLM(responses=responses)
        context = make_backfill_context()

        with patch_create_llm(scripted):
            agent = BackfillAgent(config)

            # Phase 1: invoke → needs_approval (first plan)
            result = await agent.invoke(context)
            assert result.status == "needs_approval"
            first_plan = result.report

            # Reject with feedback
            result = await agent.resume(
                decision="rejected",
                feedback="Add explicit rollback steps for each partition",
            )
            # Agent should produce a revised plan → needs_approval again
            assert result.status == "needs_approval"
            revised_plan = result.report

            # The revised plan should have the updated risk assessment
            assert "ROLLBACK PLAN" in revised_plan["risk_assessment"]

            # Approve the revised plan
            result = await agent.resume(decision="approved")

        assert result.status == "success"
        assert result.errors == []
        # Module-level audit trail has the execution records
        assert len(backfill_tools._EXECUTION_AUDIT) > 0
        assert agent.has_pending_approval is False


class TestBackfillMaxPlanIterations:
    """Max plan iterations: reject until cap is hit → failure.

    With max_plan_iterations=1, the FIRST rejection hits the cap
    (plan_iterations=1 >= max_plan_iterations=1), so the graph
    routes to END with an error.

    Response sequence:
      [0] investigate_llm: call get_incident_context
      [1] investigate_llm: done
      [2] plan_node: BackfillPlan
      --- INTERRUPT ---
      --- resume(rejected) ---
      approval_gate sees plan_iterations (1) >= max_plan_iterations (1)
      → sets approval_status="max_revisions" → routes to END
    """

    async def test_max_revisions_exceeded(self, patch_create_llm):
        """Graph ends with failure when max plan iterations are exhausted."""
        responses = [
            # Investigation
            make_tool_call("get_incident_context", {"run_date": "2026-09-28"}),
            make_done_message("Investigation complete."),
            # Plan
            _gate3_backfill_plan(),
            # --- INTERRUPT ---
            # resume(rejected) will hit max_revisions since
            # max_plan_iterations=1 and plan_iterations will be 1
        ]

        config = make_test_config(
            backfill_max_iterations=10,
            max_plan_iterations=1,  # Only 1 plan attempt allowed
        )
        scripted = ScriptedLLM(responses=responses)
        context = make_backfill_context()

        with patch_create_llm(scripted):
            agent = BackfillAgent(config)

            # Phase 1: invoke → needs_approval
            result = await agent.invoke(context)
            assert result.status == "needs_approval"

            # Reject — this should hit the max_plan_iterations cap
            result = await agent.resume(
                decision="rejected",
                feedback="This plan is insufficient.",
            )

        # Graph should have ended with failure (max revisions)
        assert result.status == "failure"
        assert len(result.errors) > 0
        assert any("rejected" in e.lower() or "max" in e.lower()
                    for e in result.errors)
        assert agent.has_pending_approval is False


class TestBackfillExecutionAudit:
    """Verify the execution audit trail captures lock/step/release."""

    async def test_audit_trail_contains_all_actions(self, patch_create_llm):
        """Execution audit should record lock acquire, steps, and release."""
        responses = [
            # Investigation (minimal)
            make_tool_call("get_incident_context", {"run_date": "2026-09-28"}),
            make_done_message("Investigation complete."),
            # Plan
            _gate3_backfill_plan(),
            # --- INTERRUPT ---
            # Execution
            make_tool_call("acquire_pipeline_lock", {
                "entity": "booking",
                "layers": ["silver", "gold"],
                "reason": "Backfill",
            }),
            make_tool_call("execute_backfill_step", {
                "step_order": 1,
                "entity": "booking",
                "layer": "silver",
                "partition": "2026-09-28",
                "source_snapshot_id": 5765432198,
                "watermark_key": "booking__backfill",
                "description": "Silver replay",
            }),
            make_tool_call("execute_backfill_step", {
                "step_order": 2,
                "entity": "booking",
                "layer": "gold",
                "partition": "2026-09-28",
                "source_snapshot_id": 5765432198,
                "watermark_key": "booking__backfill",
                "description": "Gold transformation",
            }),
            make_tool_call("release_pipeline_lock", {
                "entity": "booking",
                "layers": ["silver", "gold"],
            }),
            make_done_message("Done."),
        ]

        config = make_test_config(backfill_max_iterations=10, max_plan_iterations=3)
        scripted = ScriptedLLM(responses=responses)
        context = make_backfill_context()

        with patch_create_llm(scripted):
            agent = BackfillAgent(config)
            result = await agent.invoke(context)
            assert result.status == "needs_approval"
            result = await agent.resume(decision="approved")

        assert result.status == "success"

        # The execution_audit in the module-level state should have
        # lock_acquired, 2 backfill_steps, and lock_released
        audit = backfill_tools._EXECUTION_AUDIT
        actions = [entry["action"] for entry in audit]

        assert "lock_acquired" in actions
        assert actions.count("backfill_step") == 2
        assert "lock_released" in actions

        # Verify ordering: lock first, then steps, then release
        lock_idx = actions.index("lock_acquired")
        release_idx = actions.index("lock_released")
        step_indices = [i for i, a in enumerate(actions) if a == "backfill_step"]

        assert lock_idx < min(step_indices), "Lock must precede steps"
        assert max(step_indices) < release_idx, "Steps must precede release"

        # Verify step details
        step_entries = [e for e in audit if e["action"] == "backfill_step"]
        assert step_entries[0]["layer"] == "silver"
        assert step_entries[1]["layer"] == "gold"
        assert step_entries[0]["status"] == "success"
        assert step_entries[1]["status"] == "success"

        # Pipeline locks should be released (empty after cleanup)
        assert len(backfill_tools._ACTIVE_LOCKS) == 0


class TestBackfillMinimalFlow:
    """Minimal flow: single investigation tool, plan, approve, single
    execution step — the fewest LLM calls possible for a complete lifecycle."""

    async def test_minimal_lifecycle(self, patch_create_llm):
        """Minimal complete lifecycle with fewest tool calls."""
        responses = [
            # Investigation — single tool call
            make_tool_call("get_incident_context", {"run_date": "2026-09-28"}),
            make_done_message("Done."),
            # Plan
            _gate3_backfill_plan(),
            # --- INTERRUPT ---
            # Execution — single step (skip Silver, just Gold)
            make_tool_call("acquire_pipeline_lock", {
                "entity": "booking",
                "layers": ["gold"],
                "reason": "Quick fix",
            }),
            make_tool_call("execute_backfill_step", {
                "step_order": 1,
                "entity": "booking",
                "layer": "gold",
                "partition": "2026-09-28",
                "source_snapshot_id": 5765432198,
                "watermark_key": "booking__backfill",
                "description": "Gold replay",
            }),
            make_tool_call("release_pipeline_lock", {
                "entity": "booking",
                "layers": ["gold"],
            }),
            make_done_message("Done."),
        ]

        config = make_test_config(backfill_max_iterations=10, max_plan_iterations=3)
        scripted = ScriptedLLM(responses=responses)
        context = make_backfill_context()

        with patch_create_llm(scripted):
            agent = BackfillAgent(config)
            result = await agent.invoke(context)
            assert result.status == "needs_approval"
            result = await agent.resume(decision="approved")

        assert result.status == "success"
        assert result.errors == []
        assert "get_incident_context" in result.actions_taken
        assert "acquire_pipeline_lock" in result.actions_taken
        assert "release_pipeline_lock" in result.actions_taken


class TestBackfillCorrelationId:
    """Verify correlation_id propagates through the two-phase lifecycle."""

    async def test_correlation_id_survives_interrupt_resume(self, patch_create_llm):
        """correlation_id flows from invoke() through resume() into final result."""
        responses = [
            make_tool_call("get_incident_context", {"run_date": "2026-09-28"}),
            make_done_message("Done."),
            _gate3_backfill_plan(),
            # --- INTERRUPT ---
            make_tool_call("acquire_pipeline_lock", {
                "entity": "booking",
                "layers": ["silver", "gold"],
                "reason": "Backfill",
            }),
            make_tool_call("release_pipeline_lock", {
                "entity": "booking",
                "layers": ["silver", "gold"],
            }),
            make_done_message("Done."),
        ]

        config = make_test_config(backfill_max_iterations=10, max_plan_iterations=3)
        scripted = ScriptedLLM(responses=responses)
        context = make_backfill_context()

        with patch_create_llm(scripted):
            agent = BackfillAgent(config)

            # Phase 1
            result1 = await agent.invoke(context)
            assert result1.correlation_id == context.correlation_id
            assert result1.correlation_id.startswith("test-backfill-")

            # Phase 2
            result2 = await agent.resume(decision="approved")
            assert result2.correlation_id == context.correlation_id

        # Same correlation_id across both phases
        assert result1.correlation_id == result2.correlation_id


class TestBackfillNoPendingApproval:
    """Calling resume() without invoke() should raise ValueError."""

    async def test_resume_without_invoke_raises(self):
        """resume() raises ValueError when no invoke() was called."""
        config = make_test_config()
        agent = BackfillAgent(config)

        with pytest.raises(ValueError, match="No pending approval"):
            await agent.resume(decision="approved")
