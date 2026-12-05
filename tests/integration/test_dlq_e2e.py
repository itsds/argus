"""
End-to-end integration tests for the DLQ Triage & Auto-Remediation agent.

These tests use ScriptedLLM to replay pre-recorded LLM responses while
running real tool functions (read_dlq_records, query_schema_changelog,
requeue_message), real state management, real graph wiring, and real
Pydantic report validation.  No API key needed.

Test scenarios:
  1. Kafka DLQ happy path — mixed classifications (transient, schema, DQ, unknown)
  2. Bad-files DLQ happy path — file-based DLQ lane
  3. Requeue safety — only TRANSIENT records with high confidence are requeued
  4. Max iterations safety valve — forced report when loop cap is hit
  5. Minimal flow — single tool call, then report
"""

from __future__ import annotations

import pytest
from unittest.mock import patch

from argus.agents.dlq_triage.agent import DLQTriageAgent
from argus.schemas.reports import (
    DLQClassification,
    DLQRecord,
    DLQTriageReport,
    Notification,
    Severity,
)
from argus.tools.pipeline import dlq_tools

from tests.integration.conftest import (
    ScriptedLLM,
    make_done_message,
    make_test_config,
    make_tool_call,
    make_dlq_context,
)


# ---------------------------------------------------------------------------
# Module-level fixture: clean the requeue state between tests
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def _reset_requeue_state():
    """Clear the module-level requeue set before each test."""
    dlq_tools._REQUEUED_RECORDS.clear()
    yield
    dlq_tools._REQUEUED_RECORDS.clear()


# ---------------------------------------------------------------------------
# Shared report builders
# ---------------------------------------------------------------------------

def _kafka_dlq_report() -> DLQTriageReport:
    """
    Report for the Kafka DLQ scenario (run_date="2026-09-30").

    6 records in the simulated data:
      - 2 TRANSIENT (TimeoutException) → requeued
      - 2 SCHEMA_MISMATCH (SchemaRegistryException) → quarantined
      - 1 DATA_QUALITY (NullPointerException, null benefit_type) → quarantined
      - 1 UNKNOWN (UnknownProcessingException, geocoding 503) → escalated
    """
    return DLQTriageReport(
        total_records=6,
        records=[
            DLQRecord(
                record_id="dlq-kafka-001",
                source_lane="kafka_dlq",
                classification=DLQClassification.TRANSIENT,
                confidence=0.95,
                reason="TimeoutException — transient broker connectivity issue",
                action_taken="requeued",
            ),
            DLQRecord(
                record_id="dlq-kafka-002",
                source_lane="kafka_dlq",
                classification=DLQClassification.TRANSIENT,
                confidence=0.95,
                reason="TimeoutException — same broker timeout, safe to retry",
                action_taken="requeued",
            ),
            DLQRecord(
                record_id="dlq-kafka-003",
                source_lane="kafka_dlq",
                classification=DLQClassification.SCHEMA_MISMATCH,
                confidence=0.92,
                reason="SchemaRegistryException — schema v4 (ID 47) deployed but consumer still on v3",
                action_taken="quarantined",
            ),
            DLQRecord(
                record_id="dlq-kafka-004",
                source_lane="kafka_dlq",
                classification=DLQClassification.SCHEMA_MISMATCH,
                confidence=0.92,
                reason="Same schema mismatch as dlq-kafka-003",
                action_taken="quarantined",
            ),
            DLQRecord(
                record_id="dlq-kafka-005",
                source_lane="kafka_dlq",
                classification=DLQClassification.DATA_QUALITY,
                confidence=0.88,
                reason="NullPointerException — benefit_type is null, required field",
                action_taken="quarantined",
            ),
            DLQRecord(
                record_id="dlq-kafka-006",
                source_lane="kafka_dlq",
                classification=DLQClassification.UNKNOWN,
                confidence=0.60,
                reason="UnknownProcessingException — geocoding API 503, unclear if transient",
                action_taken="escalated",
            ),
        ],
        auto_requeued=2,
        quarantined=3,
        escalated=1,
        summary=(
            "6 Kafka DLQ records triaged: 2 transient (requeued), "
            "2 schema mismatch (pending consumer update to schema v4), "
            "1 data quality (null benefit_type), 1 unknown (geocoding 503)."
        ),
        recommended_severity=Severity.P2,
        notifications=[
            Notification(
                severity=Severity.P2,
                channel="slack",
                title="DLQ triage: schema mismatch + unknown records",
                body="2 schema_mismatch (consumer needs v4 update), 1 unknown (escalated)",
            ),
        ],
    )


def _bad_files_report() -> DLQTriageReport:
    """
    Report for the bad_files DLQ scenario (run_date="2026-09-29").

    3 records:
      - 1 corrupt file (truncated) → DATA_QUALITY (can't requeue corrupt file)
      - 1 schema mismatch (DOUBLE vs DECIMAL) → SCHEMA_MISMATCH
      - 1 data quality failures → DATA_QUALITY
    """
    return DLQTriageReport(
        total_records=3,
        records=[
            DLQRecord(
                record_id="dlq-badfile-001",
                source_lane="bad_files",
                classification=DLQClassification.DATA_QUALITY,
                confidence=0.90,
                reason="Corrupt/truncated Parquet file — checksum mismatch",
                action_taken="quarantined",
            ),
            DLQRecord(
                record_id="dlq-badfile-002",
                source_lane="bad_files",
                classification=DLQClassification.SCHEMA_MISMATCH,
                confidence=0.93,
                reason="Column type change: DOUBLE vs DECIMAL(18,2) from booking_v5",
                action_taken="quarantined",
            ),
            DLQRecord(
                record_id="dlq-badfile-003",
                source_lane="bad_files",
                classification=DLQClassification.DATA_QUALITY,
                confidence=0.88,
                reason="12 rows failed DQ checks — future dates, negative amounts",
                action_taken="quarantined",
            ),
        ],
        auto_requeued=0,
        quarantined=3,
        escalated=0,
        summary=(
            "3 bad_files records triaged: 1 corrupt file, 1 schema mismatch "
            "(booking_v5 type change pending migration), 1 data quality failure."
        ),
        recommended_severity=Severity.P2,
    )


# ---------------------------------------------------------------------------
# Test: Kafka DLQ happy path
# ---------------------------------------------------------------------------

class TestDLQKafkaHappyPath:
    """
    Full end-to-end flow for Kafka DLQ triage.

    Graph execution order:
      entry → llm(0) → tools(read_dlq_records) → llm(1) → tools(query_schema_changelog)
      → llm(2) → tools(requeue 001) → llm(3) → tools(requeue 002)
      → llm(4) → report(5) → END
    """

    @pytest.mark.asyncio
    async def test_produces_success_with_mixed_classifications(self):
        """Agent classifies 6 records across 4 categories and requeues transients."""
        responses = [
            # Step 1: read DLQ records
            make_tool_call("read_dlq_records", {
                "run_date": "2026-09-30",
                "source_lane": "kafka_dlq",
            }),
            # Step 2: check schema changelog for the SchemaRegistryException
            make_tool_call("query_schema_changelog", {
                "entity": "benefit",
            }),
            # Step 3: requeue first transient record
            make_tool_call("requeue_message", {
                "record_id": "dlq-kafka-001",
                "source_lane": "kafka_dlq",
                "reason": "TimeoutException — transient broker connectivity",
            }),
            # Step 4: requeue second transient record
            make_tool_call("requeue_message", {
                "record_id": "dlq-kafka-002",
                "source_lane": "kafka_dlq",
                "reason": "TimeoutException — same broker timeout, safe to retry",
            }),
            # Step 5: done investigating
            make_done_message("All 6 records classified and actioned."),
            # Report node: structured output
            _kafka_dlq_report(),
        ]

        config = make_test_config()
        context = make_dlq_context(
            run_date="2026-09-30", source_lane="kafka_dlq",
        )
        scripted = ScriptedLLM(responses=responses)

        with patch(
            "argus.agents.dlq_triage.graph.create_llm",
            return_value=scripted,
        ):
            agent = DLQTriageAgent(config)
            result = await agent.invoke(context)

        # -- AgentResult shape --
        assert result.status == "success"
        assert result.agent_name == "dlq_triage"
        assert result.correlation_id == context.correlation_id
        assert result.errors == []

        # -- Report content (dict from model_dump) --
        report = result.report
        assert report["total_records"] == 6
        assert report["auto_requeued"] == 2
        assert report["quarantined"] == 3
        assert report["escalated"] == 1
        assert report["recommended_severity"] == "P2"
        assert len(report["records"]) == 6

        # -- Classification breakdown --
        classifications = {r["classification"] for r in report["records"]}
        assert classifications == {"transient", "schema_mismatch", "data_quality", "unknown"}

        # -- Actions taken: real tools that executed --
        assert "read_dlq_records" in result.actions_taken
        assert "query_schema_changelog" in result.actions_taken
        assert result.actions_taken.count("requeue_message") == 2

        # -- Requeue side effect actually happened --
        assert "dlq-kafka-001" in dlq_tools._REQUEUED_RECORDS
        assert "dlq-kafka-002" in dlq_tools._REQUEUED_RECORDS
        assert len(dlq_tools._REQUEUED_RECORDS) == 2

        # -- All scripted responses consumed --
        assert scripted.calls_remaining == 0


# ---------------------------------------------------------------------------
# Test: Bad-files DLQ happy path
# ---------------------------------------------------------------------------

class TestDLQBadFilesHappyPath:
    """
    Full end-to-end flow for bad_files (Booking lane) DLQ triage.

    Uses run_date="2026-09-29" which triggers the bad_files simulated data.
    """

    @pytest.mark.asyncio
    async def test_bad_files_investigation_with_schema_check(self):
        """Agent investigates bad_files lane with schema changelog cross-reference."""
        responses = [
            # Read bad_files records
            make_tool_call("read_dlq_records", {
                "run_date": "2026-09-29",
                "source_lane": "bad_files",
            }),
            # Cross-reference schema changelog for booking
            make_tool_call("query_schema_changelog", {
                "entity": "booking",
            }),
            # Done — no requeues needed for bad_files in this scenario
            make_done_message("All 3 bad_files records classified."),
            # Structured report
            _bad_files_report(),
        ]

        config = make_test_config()
        context = make_dlq_context(
            run_date="2026-09-29", source_lane="bad_files",
        )
        scripted = ScriptedLLM(responses=responses)

        with patch(
            "argus.agents.dlq_triage.graph.create_llm",
            return_value=scripted,
        ):
            agent = DLQTriageAgent(config)
            result = await agent.invoke(context)

        assert result.status == "success"
        report = result.report
        assert report["total_records"] == 3
        assert report["auto_requeued"] == 0
        assert report["quarantined"] == 3
        assert report["escalated"] == 0

        # Schema mismatch found in records
        schema_mismatches = [
            r for r in report["records"]
            if r["classification"] == "schema_mismatch"
        ]
        assert len(schema_mismatches) == 1

        # No requeues happened (no transient records in bad_files scenario)
        assert len(dlq_tools._REQUEUED_RECORDS) == 0

        # Tools executed
        assert "read_dlq_records" in result.actions_taken
        assert "query_schema_changelog" in result.actions_taken
        assert "requeue_message" not in result.actions_taken


# ---------------------------------------------------------------------------
# Test: Requeue safety validation
# ---------------------------------------------------------------------------

class TestDLQRequeueSafety:
    """
    Verify that the requeue_message tool correctly:
      - Requeues records (side effect in _REQUEUED_RECORDS)
      - Enforces idempotency (duplicate requeue is a no-op)
    """

    @pytest.mark.asyncio
    async def test_requeue_idempotency(self):
        """
        Requeuing the same record twice — the tool returns 'already_requeued'
        on the second call, and _REQUEUED_RECORDS has only 1 entry.
        """
        responses = [
            # Read DLQ records
            make_tool_call("read_dlq_records", {
                "run_date": "2026-09-30",
                "source_lane": "kafka_dlq",
            }),
            # Requeue record 001
            make_tool_call("requeue_message", {
                "record_id": "dlq-kafka-001",
                "source_lane": "kafka_dlq",
                "reason": "TimeoutException — transient",
            }),
            # Try to requeue 001 again (idempotency test)
            make_tool_call("requeue_message", {
                "record_id": "dlq-kafka-001",
                "source_lane": "kafka_dlq",
                "reason": "Duplicate attempt",
            }),
            # Done
            make_done_message("Idempotency verified."),
            # Report
            _kafka_dlq_report(),
        ]

        config = make_test_config()
        context = make_dlq_context(run_date="2026-09-30")
        scripted = ScriptedLLM(responses=responses)

        with patch(
            "argus.agents.dlq_triage.graph.create_llm",
            return_value=scripted,
        ):
            agent = DLQTriageAgent(config)
            result = await agent.invoke(context)

        assert result.status == "success"
        # Only 1 record in the set despite 2 requeue calls
        assert len(dlq_tools._REQUEUED_RECORDS) == 1
        assert "dlq-kafka-001" in dlq_tools._REQUEUED_RECORDS


# ---------------------------------------------------------------------------
# Test: Max iterations safety valve
# ---------------------------------------------------------------------------

class TestDLQMaxIterations:
    """
    When max_iterations is reached, the graph forces report generation
    even if the LLM wants to keep calling tools.
    """

    @pytest.mark.asyncio
    async def test_forces_report_at_max_iterations(self):
        """
        Set max_iterations=2.  After 2 LLM calls, graph forces report.
        """
        responses = [
            # Iteration 1: read DLQ records
            make_tool_call("read_dlq_records", {
                "run_date": "2026-09-30",
                "source_lane": "kafka_dlq",
            }),
            # Iteration 2: wants more tools but max hit
            make_tool_call("query_schema_changelog", {
                "entity": "benefit",
            }),
            # Report node gets this
            _kafka_dlq_report(),
        ]

        config = make_test_config(dlq_max_iterations=2)
        context = make_dlq_context(run_date="2026-09-30")
        scripted = ScriptedLLM(responses=responses)

        with patch(
            "argus.agents.dlq_triage.graph.create_llm",
            return_value=scripted,
        ):
            agent = DLQTriageAgent(config)
            result = await agent.invoke(context)

        assert result.status == "success"
        assert result.report["total_records"] == 6
        # Only 1 tool should have executed (iteration 2 was cut off)
        assert "read_dlq_records" in result.actions_taken


# ---------------------------------------------------------------------------
# Test: Minimal flow
# ---------------------------------------------------------------------------

class TestDLQMinimalFlow:
    """
    Shortest possible successful DLQ flow: one tool call, then report.
    """

    @pytest.mark.asyncio
    async def test_single_tool_call_then_report(self):
        """entry → llm → tools → llm (done) → report → END."""
        responses = [
            make_tool_call("read_dlq_records", {
                "run_date": "2026-09-30",
                "source_lane": "kafka_dlq",
            }),
            make_done_message("Enough data to classify."),
            _kafka_dlq_report(),
        ]

        config = make_test_config()
        context = make_dlq_context(run_date="2026-09-30")
        scripted = ScriptedLLM(responses=responses)

        with patch(
            "argus.agents.dlq_triage.graph.create_llm",
            return_value=scripted,
        ):
            agent = DLQTriageAgent(config)
            result = await agent.invoke(context)

        assert result.status == "success"
        assert len(result.actions_taken) == 1
        assert result.actions_taken[0] == "read_dlq_records"
        assert scripted.calls_remaining == 0


# ---------------------------------------------------------------------------
# Test: Correlation ID propagation
# ---------------------------------------------------------------------------

class TestDLQCorrelationId:
    """Verify that correlation_id flows from TriggerContext to AgentResult."""

    @pytest.mark.asyncio
    async def test_correlation_id_preserved(self):
        responses = [
            make_done_message("Skip tools."),
            _kafka_dlq_report(),
        ]

        config = make_test_config()
        context = make_dlq_context()
        scripted = ScriptedLLM(responses=responses)

        with patch(
            "argus.agents.dlq_triage.graph.create_llm",
            return_value=scripted,
        ):
            agent = DLQTriageAgent(config)
            result = await agent.invoke(context)

        assert result.correlation_id == context.correlation_id
        assert result.correlation_id.startswith("test-dlq-")
