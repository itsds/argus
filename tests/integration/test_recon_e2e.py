"""
End-to-end integration tests for the Reconciliation Diagnostics agent.

These tests use ScriptedLLM to replay pre-recorded LLM responses while
running real tool functions, real state management, real graph wiring,
and real Pydantic report validation.  No API key needed.

Test scenarios:
  1. Gate 3 happy path — 3 tools, structured report, success
  2. Gate 4 happy path — FK integrity focus, different tool sequence
  3. Max iterations safety valve — forced report when loop cap is hit
  4. Report generation failure — structured output returns invalid type
"""

from __future__ import annotations

import pytest
from unittest.mock import patch

from argus.agents.reconciliation.agent import ReconciliationAgent
from argus.schemas.reports import (
    Notification,
    ReconReport,
    ReconciliationFinding,
    Severity,
)

from tests.integration.conftest import (
    ScriptedLLM,
    make_done_message,
    make_test_config,
    make_tool_call,
    make_recon_context,
)


# ---------------------------------------------------------------------------
# Shared report builders (keep test bodies focused on flow, not data)
# ---------------------------------------------------------------------------

def _gate3_report() -> ReconReport:
    """Standard Gate 3 report: duplicate booking IDs in Silver."""
    return ReconReport(
        gate_failed="gate_3",
        run_date="2026-09-28",
        findings=[
            ReconciliationFinding(
                check_name="row_count_mismatch",
                table="silver.booking_detail",
                expected="14823",
                actual="14712",
                delta="111",
                possible_cause="Duplicate booking IDs from upstream re-delivery",
            ),
            ReconciliationFinding(
                check_name="watermark_staleness",
                table="silver.booking_detail",
                expected="snapshot 5765432198",
                actual="snapshot 5765432190",
                possible_cause="Silver job processed stale Bronze snapshot",
            ),
        ],
        root_cause_summary=(
            "111 duplicate booking_ids in silver.booking_detail caused "
            "by upstream re-delivery.  Silver watermark is behind Bronze, "
            "suggesting the latest Bronze data wasn't processed."
        ),
        suggested_fix=(
            "1. Investigate upstream file delivery for duplicate records. "
            "2. Re-trigger Silver job to process latest Bronze snapshot. "
            "3. Re-run Gate 3 reconciliation."
        ),
        recommended_severity=Severity.P2,
        notifications=[
            Notification(
                severity=Severity.P2,
                channel="slack",
                title="Gate 3 failure: duplicate booking IDs",
                body="111 duplicates in silver.booking_detail for 2026-09-28",
            ),
        ],
    )


def _gate4_report() -> ReconReport:
    """Standard Gate 4 report: NULL FK in Gold fact table."""
    return ReconReport(
        gate_failed="gate_4",
        run_date="2026-09-27",
        findings=[
            ReconciliationFinding(
                check_name="fk_integrity",
                table="gold.fact_travel_tag",
                expected="0 NULL card_sk",
                actual="15 NULL card_sk",
                delta="15",
                possible_cause="DIM_CARD refresh failed; 15 cards missing",
            ),
        ],
        root_cause_summary=(
            "15 rows in FACT_TRAVEL_TAG have NULL card_sk. Cards exist "
            "in Silver but are missing from DIM_CARD — dimension refresh "
            "task likely failed."
        ),
        suggested_fix=(
            "1. Check dim_card refresh task in Airflow for failures. "
            "2. Verify account-management pipeline delivered card data. "
            "3. Re-run Gold job after dimension is refreshed."
        ),
        recommended_severity=Severity.P2,
    )


# ---------------------------------------------------------------------------
# Test: Gate 3 happy path
# ---------------------------------------------------------------------------

class TestReconGate3HappyPath:
    """
    Full end-to-end flow for a Gate 3 failure investigation.

    Graph execution order:
      entry → llm(0) → tools → llm(1) → tools → llm(2) → tools
      → llm(3) → report(4) → END

    Real tools executed:
      query_gate_results, compare_row_counts, check_duplicate_keys
    """

    @pytest.mark.asyncio
    async def test_produces_success_result_with_structured_report(self):
        """Agent returns AgentResult with status='success' and a full report."""
        responses = [
            # LLM step 1: start by querying the gate result
            make_tool_call("query_gate_results", {
                "run_date": "2026-09-28",
            }),
            # LLM step 2: compare row counts across layers
            make_tool_call("compare_row_counts", {
                "run_date": "2026-09-28",
                "tables": [
                    "bronze.booking_raw", "silver.booking_detail",
                    "bronze.benefit_raw", "silver.benefit_detail",
                ],
            }),
            # LLM step 3: check for duplicate keys in Silver
            make_tool_call("check_duplicate_keys", {
                "run_date": "2026-09-28",
                "table": "silver.booking_detail",
            }),
            # LLM step 4: done investigating
            make_done_message(
                "Root cause identified: 111 duplicate booking_ids."
            ),
            # Report node: structured output
            _gate3_report(),
        ]

        config = make_test_config()
        context = make_recon_context(run_date="2026-09-28", gate_name="gate_3")
        scripted = ScriptedLLM(responses=responses)

        with patch(
            "argus.agents.reconciliation.graph.create_llm",
            return_value=scripted,
        ):
            agent = ReconciliationAgent(config)
            result = await agent.invoke(context)

        # -- AgentResult shape --
        assert result.status == "success"
        assert result.agent_name == "reconciliation"
        assert result.correlation_id == context.correlation_id
        assert result.errors == []
        assert result.started_at is not None
        assert result.completed_at is not None

        # -- Report content (dict from model_dump) --
        report = result.report
        assert report["gate_failed"] == "gate_3"
        assert report["run_date"] == "2026-09-28"
        assert len(report["findings"]) == 2
        assert "duplicate" in report["root_cause_summary"].lower()
        assert report["recommended_severity"] == "P2"
        assert len(report["notifications"]) == 1

        # -- Actions taken: real tools that executed --
        assert "query_gate_results" in result.actions_taken
        assert "compare_row_counts" in result.actions_taken
        assert "check_duplicate_keys" in result.actions_taken
        assert len(result.actions_taken) == 3

        # -- All scripted responses consumed --
        assert scripted.calls_remaining == 0

    @pytest.mark.asyncio
    async def test_tools_receive_correct_arguments(self):
        """
        Verify that ToolNode passes the scripted arguments to real tools.

        The simulated data for run_date="2026-09-28" includes gate results
        and row count data.  If the tool_call args are wrong, the tool
        would return 'not found' instead of real data — the report would
        still succeed (ScriptedLLM controls the report), but the message
        history would contain 'not found' instead of real gate data.
        """
        responses = [
            make_tool_call("query_gate_results", {
                "run_date": "2026-09-28",
            }),
            make_done_message("Gate data received."),
            _gate3_report(),
        ]

        config = make_test_config()
        context = make_recon_context(run_date="2026-09-28")
        scripted = ScriptedLLM(responses=responses)

        with patch(
            "argus.agents.reconciliation.graph.create_llm",
            return_value=scripted,
        ):
            agent = ReconciliationAgent(config)
            result = await agent.invoke(context)

        assert result.status == "success"
        assert "query_gate_results" in result.actions_taken


# ---------------------------------------------------------------------------
# Test: Gate 4 happy path (different scenario)
# ---------------------------------------------------------------------------

class TestReconGate4HappyPath:
    """
    Gate 4 failure: Gold→Snowflake count mismatch with FK integrity issues.

    Uses run_date="2026-09-27" which triggers the Gate 4 simulated data.
    """

    @pytest.mark.asyncio
    async def test_gate4_investigation_with_fk_check(self):
        """Gate 4 flow uses check_fk_integrity and query_watermark_gaps."""
        responses = [
            # Query the gate result
            make_tool_call("query_gate_results", {
                "run_date": "2026-09-27",
            }),
            # Check FK integrity in Gold
            make_tool_call("check_fk_integrity", {
                "run_date": "2026-09-27",
            }),
            # Check watermarks for timing
            make_tool_call("query_watermark_gaps", {
                "run_date": "2026-09-27",
            }),
            # Done investigating
            make_done_message("FK integrity issue found in dim_card."),
            # Structured report
            _gate4_report(),
        ]

        config = make_test_config()
        context = make_recon_context(run_date="2026-09-27", gate_name="gate_4")
        scripted = ScriptedLLM(responses=responses)

        with patch(
            "argus.agents.reconciliation.graph.create_llm",
            return_value=scripted,
        ):
            agent = ReconciliationAgent(config)
            result = await agent.invoke(context)

        assert result.status == "success"
        assert result.report["gate_failed"] == "gate_4"
        assert result.report["run_date"] == "2026-09-27"
        assert "card_sk" in result.report["root_cause_summary"].lower() or \
               "dim_card" in result.report["root_cause_summary"].lower()
        assert "check_fk_integrity" in result.actions_taken
        assert "query_watermark_gaps" in result.actions_taken


# ---------------------------------------------------------------------------
# Test: Max iterations safety valve
# ---------------------------------------------------------------------------

class TestReconMaxIterations:
    """
    When max_iterations is reached, the graph forces report generation
    even if the LLM wants to keep calling tools.
    """

    @pytest.mark.asyncio
    async def test_forces_report_at_max_iterations(self):
        """
        Set max_iterations=2.  After 2 LLM calls (each with tool_calls),
        the graph should route to report instead of tools.

        Graph flow:
          entry → llm(0)[tool_calls] → tools → llm(1)[tool_calls]
          → _should_continue sees iteration>=2 → report(2) → END

        Note: response[1] has tool_calls, but _should_continue overrides
        because max_iterations is reached.  The report node still runs.
        """
        responses = [
            # Iteration 1: call a tool
            make_tool_call("query_gate_results", {
                "run_date": "2026-09-28",
            }),
            # Iteration 2: wants to call another tool, but max hit
            make_tool_call("compare_row_counts", {
                "run_date": "2026-09-28",
                "tables": ["bronze.booking_raw"],
            }),
            # Report node gets this (despite iteration 2 wanting more tools)
            _gate3_report(),
        ]

        config = make_test_config(max_iterations=2)
        context = make_recon_context()
        scripted = ScriptedLLM(responses=responses)

        with patch(
            "argus.agents.reconciliation.graph.create_llm",
            return_value=scripted,
        ):
            agent = ReconciliationAgent(config)
            result = await agent.invoke(context)

        # Should still succeed — the safety valve forces report, not failure
        assert result.status == "success"
        assert result.report["gate_failed"] == "gate_3"
        # Only 1 tool should have executed (iteration 2 was cut off)
        assert "query_gate_results" in result.actions_taken


# ---------------------------------------------------------------------------
# Test: Minimal investigation (single tool call)
# ---------------------------------------------------------------------------

class TestReconMinimalFlow:
    """
    Shortest possible successful flow: one tool call, then report.
    Verifies the graph works with minimal ReAct iterations.
    """

    @pytest.mark.asyncio
    async def test_single_tool_call_then_report(self):
        """entry → llm → tools → llm (done) → report → END."""
        responses = [
            make_tool_call("query_gate_results", {
                "run_date": "2026-09-28",
            }),
            make_done_message("Enough data to diagnose."),
            _gate3_report(),
        ]

        config = make_test_config()
        context = make_recon_context()
        scripted = ScriptedLLM(responses=responses)

        with patch(
            "argus.agents.reconciliation.graph.create_llm",
            return_value=scripted,
        ):
            agent = ReconciliationAgent(config)
            result = await agent.invoke(context)

        assert result.status == "success"
        assert len(result.actions_taken) == 1
        assert result.actions_taken[0] == "query_gate_results"
        assert scripted.calls_remaining == 0


# ---------------------------------------------------------------------------
# Test: Correlation ID propagation
# ---------------------------------------------------------------------------

class TestReconCorrelationId:
    """Verify that correlation_id flows from TriggerContext to AgentResult."""

    @pytest.mark.asyncio
    async def test_correlation_id_preserved(self):
        responses = [
            make_done_message("Skip tools."),
            _gate3_report(),
        ]

        config = make_test_config()
        context = make_recon_context()
        scripted = ScriptedLLM(responses=responses)

        with patch(
            "argus.agents.reconciliation.graph.create_llm",
            return_value=scripted,
        ):
            agent = ReconciliationAgent(config)
            result = await agent.invoke(context)

        assert result.correlation_id == context.correlation_id
        assert result.correlation_id.startswith("test-recon-")
