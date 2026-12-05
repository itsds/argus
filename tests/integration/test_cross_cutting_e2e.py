"""
Cross-cutting end-to-end integration tests.

These tests verify behavior that spans multiple agents or touches
platform-level infrastructure:

  1. Router dispatch — context params route to the correct agent
  2. Router error handling — unknown context, unregistered agent
  3. Full router → agent → result flow — route then invoke
  4. Correlation ID propagation across the platform
  5. Agent isolation — module-level state doesn't leak between agents
"""

from __future__ import annotations

import pytest

from argus.agents.base import TriggerContext
from argus.agents.backfill.agent import BackfillAgent
from argus.agents.dlq_triage.agent import DLQTriageAgent
from argus.agents.reconciliation.agent import ReconciliationAgent
from argus.core.router import AgentRouter
from argus.schemas.reports import (
    BackfillPlan,
    BackfillStep,
    DLQClassification,
    DLQRecord,
    DLQTriageReport,
    Notification,
    ReconReport,
    ReconciliationFinding,
    Severity,
)
from argus.tools.pipeline import backfill_tools, dlq_tools

from tests.integration.conftest import (
    ScriptedLLM,
    make_done_message,
    make_test_config,
    make_tool_call,
)


# ---------------------------------------------------------------------------
# Module-level fixture: clean ALL module-level state between tests
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def _reset_all_module_state():
    """Clear module-level state from ALL agents before/after each test.

    Cross-cutting tests may invoke multiple agent types in sequence,
    so we clean up state for every agent, not just one.
    """
    dlq_tools._REQUEUED_RECORDS.clear()
    backfill_tools._ACTIVE_LOCKS.clear()
    backfill_tools._EXECUTION_AUDIT.clear()
    yield
    dlq_tools._REQUEUED_RECORDS.clear()
    backfill_tools._ACTIVE_LOCKS.clear()
    backfill_tools._EXECUTION_AUDIT.clear()


# ---------------------------------------------------------------------------
# Router dispatch tests (no LLM calls, pure routing logic)
# ---------------------------------------------------------------------------


class TestRouterDispatch:
    """Verify rules-based routing selects the correct agent."""

    @pytest.fixture
    def router(self):
        """Create a router with all three implemented agents registered."""
        config = make_test_config()
        router = AgentRouter()
        router.register(ReconciliationAgent(config))
        router.register(DLQTriageAgent(config))
        router.register(BackfillAgent(config))
        return router

    def test_gate_failure_routes_to_recon(self, router):
        """gate_failure param routes to the reconciliation agent."""
        context = TriggerContext(
            agent_name="",
            trigger_source="airflow_callback",
            run_date="2026-09-28",
            correlation_id="test-route-recon",
            params={"gate_failure": "gate_3"},
        )
        agent = router.route(context)
        assert agent.name == "reconciliation"

    def test_dlq_threshold_routes_to_dlq_triage(self, router):
        """dlq_threshold_breached param routes to the DLQ agent."""
        context = TriggerContext(
            agent_name="",
            trigger_source="airflow_callback",
            run_date="2026-09-28",
            correlation_id="test-route-dlq",
            params={"dlq_threshold_breached": True, "source_lane": "kafka"},
        )
        agent = router.route(context)
        assert agent.name == "dlq_triage"

    def test_backfill_requested_routes_to_backfill(self, router):
        """backfill_requested param routes to the backfill agent."""
        context = TriggerContext(
            agent_name="",
            trigger_source="cli",
            run_date="2026-09-28",
            correlation_id="test-route-backfill",
            params={"backfill_requested": True, "incident_id": "INC-42"},
        )
        agent = router.route(context)
        assert agent.name == "backfill"

    def test_direct_dispatch_by_agent_name(self, router):
        """Explicit agent_name bypasses rules-based routing."""
        context = TriggerContext(
            agent_name="dlq_triage",
            trigger_source="api",
            run_date="2026-09-28",
            correlation_id="test-direct",
            params={},  # No routing params — name overrides
        )
        agent = router.route(context)
        assert agent.name == "dlq_triage"

    def test_direct_dispatch_takes_priority_over_params(self, router):
        """When both agent_name and routing params are present, name wins."""
        context = TriggerContext(
            agent_name="backfill",
            trigger_source="cli",
            run_date="2026-09-28",
            correlation_id="test-priority",
            params={"gate_failure": "gate_3"},  # Would route to recon
        )
        agent = router.route(context)
        # agent_name="backfill" takes priority over gate_failure param
        assert agent.name == "backfill"


class TestRouterErrors:
    """Verify router error handling for edge cases."""

    @pytest.fixture
    def router(self):
        config = make_test_config()
        router = AgentRouter()
        router.register(ReconciliationAgent(config))
        return router

    def test_unknown_params_raises_value_error(self, router):
        """Context with no matching params raises ValueError."""
        context = TriggerContext(
            agent_name="",
            trigger_source="api",
            run_date="2026-09-28",
            correlation_id="test-unknown",
            params={"unknown_trigger": True},
        )
        with pytest.raises(ValueError, match="No agent matched"):
            router.route(context)

    def test_empty_params_raises_value_error(self, router):
        """Context with no params and no agent_name raises ValueError."""
        context = TriggerContext(
            agent_name="",
            trigger_source="api",
            run_date="2026-09-28",
            correlation_id="test-empty",
            params={},
        )
        with pytest.raises(ValueError, match="No agent matched"):
            router.route(context)

    def test_unregistered_agent_name_raises(self, router):
        """Direct dispatch to an unregistered agent falls through to rules."""
        context = TriggerContext(
            agent_name="spark_debugger",  # Not registered
            trigger_source="api",
            run_date="2026-09-28",
            correlation_id="test-unreg",
            params={"spark_app_id": "app-123"},
        )
        # agent_name doesn't match any registered agent → falls through
        # to rules, spark_app_id matches spark_debugger dispatch, but
        # spark_debugger isn't registered → ValueError
        with pytest.raises(ValueError, match="spark_debugger"):
            router.route(context)

    def test_registered_agents_property(self, router):
        """registered_agents returns list of agent names."""
        assert "reconciliation" in router.registered_agents
        assert len(router.registered_agents) == 1


# ---------------------------------------------------------------------------
# Full router → agent → result flow
# ---------------------------------------------------------------------------


class TestRouterToAgentFlow:
    """Full integration: router dispatches, agent runs, result returned."""

    async def test_route_to_recon_and_invoke(self, patch_create_llm):
        """Router → ReconAgent → AgentResult with structured report."""
        report = ReconReport(
            gate_failed="gate_3",
            run_date="2026-09-28",
            findings=[
                ReconciliationFinding(
                    check_name="row_count",
                    table="silver.booking_detail",
                    partition="2026-09-28",
                    expected="14934",
                    actual="14823",
                    delta="-111",
                    possible_cause="Duplicate booking IDs from upstream re-delivery",
                ),
            ],
            root_cause_summary="Silver row count mismatch due to dedup",
            suggested_fix="Rerun Silver MERGE INTO with dedup logic",
            recommended_severity=Severity.P2,
        )

        responses = [
            make_tool_call("compare_row_counts", {
                "run_date": "2026-09-28",
                "entity": "booking",
                "source_layer": "bronze",
                "target_layer": "silver",
            }),
            make_done_message("Investigation complete."),
            report,
        ]

        config = make_test_config()
        scripted = ScriptedLLM(responses=responses)

        context = TriggerContext(
            agent_name="",
            trigger_source="airflow_callback",
            run_date="2026-09-28",
            correlation_id="test-flow-recon-001",
            params={"gate_failure": "gate_3"},
        )

        with patch_create_llm(scripted):
            router = AgentRouter()
            router.register(ReconciliationAgent(config))
            agent = router.route(context)
            result = await agent.invoke(context)

        assert result.status == "success"
        assert result.agent_name == "reconciliation"
        assert result.correlation_id == "test-flow-recon-001"
        assert result.report["gate_failed"] == "gate_3"

    async def test_route_to_dlq_and_invoke(self, patch_create_llm):
        """Router → DLQTriageAgent → AgentResult."""
        report = DLQTriageReport(
            total_records=3,
            records=[
                DLQRecord(
                    record_id="dlq-001",
                    source_lane="kafka_dlq",
                    classification=DLQClassification.TRANSIENT,
                    confidence=0.92,
                    reason="Kafka timeout",
                    action_taken="requeued",
                ),
            ],
            auto_requeued=1,
            quarantined=0,
            escalated=0,
            summary="1 transient requeued",
            recommended_severity=Severity.P3,
        )

        responses = [
            make_tool_call("fetch_dlq_records", {"source_lane": "kafka"}),
            make_done_message("Done."),
            report,
        ]

        config = make_test_config()
        scripted = ScriptedLLM(responses=responses)

        context = TriggerContext(
            agent_name="",
            trigger_source="airflow_callback",
            run_date="2026-09-28",
            correlation_id="test-flow-dlq-001",
            params={"dlq_threshold_breached": True, "source_lane": "kafka"},
        )

        with patch_create_llm(scripted):
            router = AgentRouter()
            router.register(DLQTriageAgent(config))
            agent = router.route(context)
            result = await agent.invoke(context)

        assert result.status == "success"
        assert result.agent_name == "dlq_triage"
        assert result.correlation_id == "test-flow-dlq-001"


# ---------------------------------------------------------------------------
# Correlation ID propagation
# ---------------------------------------------------------------------------


class TestCorrelationIdPropagation:
    """Verify correlation_id flows from context through router to result."""

    async def test_custom_correlation_id_preserved(self, patch_create_llm):
        """A custom correlation_id set by the trigger layer survives."""
        report = ReconReport(
            gate_failed="gate_3",
            run_date="2026-09-28",
            findings=[],
            root_cause_summary="No issues found",
            suggested_fix="None needed",
        )
        responses = [
            make_done_message("Nothing to investigate."),
            report,
        ]

        config = make_test_config()
        scripted = ScriptedLLM(responses=responses)

        custom_id = "airflow-ttag_main-gate3-20260928-abc123"
        context = TriggerContext(
            agent_name="reconciliation",
            trigger_source="airflow_callback",
            run_date="2026-09-28",
            correlation_id=custom_id,
            params={"gate_failure": "gate_3"},
        )

        with patch_create_llm(scripted):
            router = AgentRouter()
            router.register(ReconciliationAgent(config))
            agent = router.route(context)
            result = await agent.invoke(context)

        assert result.correlation_id == custom_id
        assert result.agent_name == "reconciliation"


# ---------------------------------------------------------------------------
# Agent isolation
# ---------------------------------------------------------------------------


class TestAgentIsolation:
    """Verify that running one agent doesn't affect another's state."""

    async def test_recon_then_dlq_no_state_leakage(self, patch_create_llm):
        """Running Recon then DLQ produces independent, clean results."""
        # --- Recon responses ---
        recon_report = ReconReport(
            gate_failed="gate_3",
            run_date="2026-09-28",
            findings=[
                ReconciliationFinding(
                    check_name="row_count",
                    table="silver.booking_detail",
                    partition="2026-09-28",
                    expected="14934",
                    actual="14823",
                    delta="-111",
                    possible_cause="Dedup",
                ),
            ],
            root_cause_summary="Row count mismatch",
            suggested_fix="Rerun Silver",
        )
        recon_responses = [
            make_tool_call("compare_row_counts", {
                "run_date": "2026-09-28",
                "entity": "booking",
                "source_layer": "bronze",
                "target_layer": "silver",
            }),
            make_done_message("Done."),
            recon_report,
        ]

        # --- DLQ responses ---
        dlq_report = DLQTriageReport(
            total_records=1,
            records=[
                DLQRecord(
                    record_id="dlq-100",
                    source_lane="kafka_dlq",
                    classification=DLQClassification.TRANSIENT,
                    confidence=0.90,
                    reason="Timeout",
                    action_taken="requeued",
                ),
            ],
            auto_requeued=1,
            summary="1 requeued",
        )
        dlq_responses = [
            make_tool_call("fetch_dlq_records", {"source_lane": "kafka"}),
            make_done_message("Done."),
            dlq_report,
        ]

        config = make_test_config()

        # Run Recon agent
        recon_scripted = ScriptedLLM(responses=recon_responses)
        recon_context = TriggerContext(
            agent_name="reconciliation",
            trigger_source="cli",
            run_date="2026-09-28",
            correlation_id="iso-recon-001",
            params={"gate_failure": "gate_3"},
        )

        with patch_create_llm(recon_scripted):
            recon_agent = ReconciliationAgent(config)
            recon_result = await recon_agent.invoke(recon_context)

        # Run DLQ agent
        dlq_scripted = ScriptedLLM(responses=dlq_responses)
        dlq_context = TriggerContext(
            agent_name="dlq_triage",
            trigger_source="cli",
            run_date="2026-09-28",
            correlation_id="iso-dlq-001",
            params={"dlq_threshold_breached": True, "source_lane": "kafka"},
        )

        with patch_create_llm(dlq_scripted):
            dlq_agent = DLQTriageAgent(config)
            dlq_result = await dlq_agent.invoke(dlq_context)

        # Both should succeed independently
        assert recon_result.status == "success"
        assert dlq_result.status == "success"

        # Each has its own correlation_id
        assert recon_result.correlation_id == "iso-recon-001"
        assert dlq_result.correlation_id == "iso-dlq-001"

        # Each has the correct agent name
        assert recon_result.agent_name == "reconciliation"
        assert dlq_result.agent_name == "dlq_triage"

        # Recon report doesn't have DLQ fields and vice versa
        assert "gate_failed" in recon_result.report
        assert "gate_failed" not in dlq_result.report
        assert "total_records" in dlq_result.report
        assert "total_records" not in recon_result.report
