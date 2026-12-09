"""
Argus Phase 4 — Backfill Agent Live Test
==========================================
A live integration test that runs the full Incident & Backfill Planning
agent against a real LLM (Gemini free tier) with simulated pipeline data.

This is NOT a unit test — it makes real API calls and costs (free) tokens.
Run this to verify the full TWO-PHASE agent lifecycle works end-to-end:

  TriggerContext → invoke() → needs_approval → resume() → success

WHY THIS FILE EXISTS (learning concepts):

  Unit tests (test_backfill_agent.py) verify structure and plumbing with
  mocked graphs. But mocks can't tell you:

    1. Does the LLM investigate the incident thoroughly enough to produce
       a meaningful BackfillPlan?
    2. Does interrupt() actually pause the graph and return the plan?
    3. Does Command(resume=...) correctly deliver the human's decision
       back into the paused approval_gate node?
    4. Can the LLM revise a plan after rejection feedback, or does it
       just repeat the same plan?
    5. Does the execution phase correctly lock, execute steps, and
       release in order?

  This live test answers those questions. It tests the COMPLETE lifecycle:

    invoke() → review plan → resume(approved) → verify execution
    invoke() → review plan → resume(rejected, feedback) → review revised plan → approve

WHAT'S DIFFERENT FROM DLQ LIVE TEST:

  - TWO-PHASE INVOCATION — DLQ has a single invoke() → success. The
    Backfill agent has invoke() → needs_approval → resume() → success.
    This is the first live test to exercise LangGraph's interrupt/resume.

  - PLAN DISPLAY — between invoke() and resume(), we display the
    BackfillPlan the agent produced, mimicking a human reviewing it.

  - EXECUTION AUDIT — after resume(approved), we show the full
    Lock → Execute → Release audit trail.

  - REJECTION SCENARIO — the gate4 scenario demonstrates the rejection
    loop: invoke → plan → reject("Gold-only") → revised plan → approve.

  - TWO TOOL REGISTRIES — the agent uses BACKFILL_INVESTIGATION_TOOLS
    (5 read-only) during investigation and BACKFILL_EXECUTION_TOOLS
    (3 with side effects) during execution. The --show-tools flag
    displays both registries.

  - SAFETY VALIDATION — post-hoc check that the Lock → Execute → Release
    pattern was followed correctly and all execution steps succeeded.

SCENARIOS (match simulated data in backfill_tools.py):

  gate3: 2026-09-28, Gate 3 failure, Silver booking_detail 111 rows
         short of Bronze booking_raw. Kafka consumer lag caused duplicate
         re-deliveries that Silver MERGE INTO deduplicated.
         Flow: invoke → approve → execute (Silver + Gold backfill)

  gate4: 2026-09-27, Gate 4 failure, 15 NULL card_sk in Gold from
         missing DIM_CARD refresh. Tests the REJECTION LOOP:
         invoke → reject("Gold-only") → revised plan → approve → execute

PREREQUISITES:
  - GOOGLE_API_KEY must be set (Gemini free tier — no cost)
  - Run from repo root: python experiments/backfill_live_test.py

USAGE:
  # Run the default scenario (Gate 3 — straight approve):
  python experiments/backfill_live_test.py

  # Run the rejection loop scenario (Gate 4):
  python experiments/backfill_live_test.py --scenario gate4

  # Run both scenarios:
  python experiments/backfill_live_test.py --scenario both

  # Show tool schemas (both investigation + execution registries):
  python experiments/backfill_live_test.py --show-tools
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import time
from pathlib import Path

# ── Ensure repo root is on sys.path ──────────────────────────────────
# When running as `python experiments/backfill_live_test.py`, the repo root
# isn't automatically on sys.path. We add it so `from argus.xxx` works.
REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from argus.agents.base import TriggerContext
from argus.agents.backfill.agent import BackfillAgent
from argus.core.config import load_config
from argus.tools.pipeline.backfill_tools import (
    BACKFILL_INVESTIGATION_TOOLS,
    BACKFILL_EXECUTION_TOOLS,
    _ACTIVE_LOCKS,
    _EXECUTION_AUDIT,
)


# ---------------------------------------------------------------------------
# ANSI colors — same style as dlq_live_test.py and recon_live_test.py
# ---------------------------------------------------------------------------

BOLD    = "\033[1m"
DIM     = "\033[2m"
GREEN   = "\033[32m"
BLUE    = "\033[34m"
CYAN    = "\033[36m"
YELLOW  = "\033[33m"
RED     = "\033[31m"
MAGENTA = "\033[35m"
RESET   = "\033[0m"


def _separator(label: str, color: str = GREEN) -> None:
    """Print a separator line with a label."""
    print(f"\n{color}{'─' * 60}")
    print(f"  {label}")
    print(f"{'─' * 60}{RESET}\n")


# ---------------------------------------------------------------------------
# Scenario definitions — match the simulated data in backfill_tools.py
# ---------------------------------------------------------------------------
# _SIMULATED_INCIDENTS in backfill_tools.py has two entries:
#   "INC-20260928-001" → Gate 3, Silver 111 rows short, booking entity
#   "INC-20260927-002" → Gate 4, 15 NULL card_sk, DIM_CARD failure

SCENARIOS = {
    "gate3": {
        "name": "Gate 3 Failure — Silver Row Count Mismatch (Approve)",
        "description": (
            "Gate 3 pre-Gold reconciliation failure on 2026-09-28.\n"
            "  Silver booking_detail is 111 rows short of Bronze booking_raw.\n"
            "  Root cause: Kafka consumer lag → duplicate re-deliveries that\n"
            "  Silver MERGE INTO deduplicated.\n"
            "\n"
            "  Expected backfill: Silver replay + Gold re-run\n"
            "  Expected execution: lock → execute Silver → execute Gold → release\n"
            "  Approval flow: invoke → approve (straight through)"
        ),
        "context": TriggerContext(
            agent_name="backfill",
            trigger_source="live_test",
            run_date="2026-09-28",
            correlation_id="live-test-gate3-001",
            params={
                "incident_id": "INC-20260928-001",
                "dag_id": "ttag_daily_dag",
                "error": "Gate 3 failure — Silver booking_detail 111 rows "
                         "short of Bronze booking_raw",
            },
        ),
        "approval_decision": "approved",
        "rejection_feedback": None,
    },
    "gate4": {
        "name": "Gate 4 Failure — NULL FK + Rejection Loop",
        "description": (
            "Gate 4 post-Gold check failure on 2026-09-27.\n"
            "  15 rows with NULL card_sk in Gold (missing DIM_CARD refresh).\n"
            "\n"
            "  This scenario exercises the REJECTION LOOP:\n"
            "    1. invoke() → agent investigates and produces initial plan\n"
            "    2. Human REJECTS: 'Silver is fine — only re-run Gold'\n"
            "    3. Agent revises the plan based on feedback\n"
            "    4. Human APPROVES the revised plan\n"
            "    5. Agent executes (Gold-only backfill)\n"
            "\n"
            "  Expected backfill: Gold-only re-run after DIM_CARD recovery\n"
            "  Approval flow: invoke → reject → revised plan → approve"
        ),
        "context": TriggerContext(
            agent_name="backfill",
            trigger_source="live_test",
            run_date="2026-09-27",
            correlation_id="live-test-gate4-001",
            params={
                "incident_id": "INC-20260927-002",
                "dag_id": "ttag_daily_dag",
                "error": "Gate 4 failure — Snowflake FACT_TRAVEL_TAG 15 rows "
                         "short of Gold Iceberg. 15 rows have NULL card_sk.",
            },
        ),
        "approval_decision": "rejected",
        "rejection_feedback": (
            "Silver data is already correct — only re-run the Gold layer. "
            "DIM_CARD has recovered, so a Gold-only re-run should resolve "
            "the NULL card_sk rows. No need to touch Silver."
        ),
    },
}


# ---------------------------------------------------------------------------
# Tool schema display — both investigation and execution registries
# ---------------------------------------------------------------------------

def show_tool_schemas() -> None:
    """
    Print the tool schemas the LLM sees for both registries.

    The Backfill agent uses TWO sets of tools (unlike Recon/DLQ which
    have one). They're bound to different LLM nodes in the graph:
      - investigate_llm gets BACKFILL_INVESTIGATION_TOOLS (5 read-only)
      - execute_llm gets BACKFILL_EXECUTION_TOOLS (3 with side effects)
    """
    _separator("INVESTIGATION TOOL SCHEMAS (Phase 1 — read-only)", CYAN)

    for i, tool_fn in enumerate(BACKFILL_INVESTIGATION_TOOLS, 1):
        _print_one_tool(i, tool_fn)

    print(f"  {DIM}Total investigation tools: "
          f"{len(BACKFILL_INVESTIGATION_TOOLS)}{RESET}")
    print(f"  {DIM}Bound to: investigate_llm node via "
          f"llm.bind_tools(INVESTIGATION_TOOLS){RESET}\n")

    _separator("EXECUTION TOOL SCHEMAS (Phase 2 — side effects)", RED)

    for i, tool_fn in enumerate(BACKFILL_EXECUTION_TOOLS, 1):
        _print_one_tool(i, tool_fn)

    print(f"  {DIM}Total execution tools: "
          f"{len(BACKFILL_EXECUTION_TOOLS)}{RESET}")
    print(f"  {DIM}Bound to: execute_llm node via "
          f"llm.bind_tools(EXECUTION_TOOLS){RESET}")
    print(f"  {DIM}Only available AFTER human approval "
          f"(graph topology enforces this){RESET}\n")


def _print_one_tool(index: int, tool_fn) -> None:
    """Print a single tool's name, description, and parameters."""
    print(f"  {BOLD}{index}. {tool_fn.name}{RESET}")
    desc = tool_fn.description or ""
    if len(desc) > 120:
        desc = desc[:120] + "..."
    print(f"     {DIM}{desc}{RESET}")

    schema = tool_fn.args_schema.model_json_schema() if tool_fn.args_schema else {}
    props = schema.get("properties", {})
    for param_name, param_info in props.items():
        param_type = param_info.get("type", "any")
        param_desc = param_info.get("description", "")
        print(f"     → {param_name}: {param_type}")
        if param_desc:
            print(f"       {DIM}{param_desc[:80]}{RESET}")
    print()


# ---------------------------------------------------------------------------
# Display helpers
# ---------------------------------------------------------------------------

def _print_plan(plan: dict, label: str = "PLAN") -> None:
    """
    Pretty-print a BackfillPlan dict.

    This is the human review step in the HITL flow. In production, this
    would be a UI or Slack message. Here we print it so you can see
    exactly what the LLM produced.
    """
    _separator(f"📋 {label} FOR REVIEW", MAGENTA)

    print(f"  {BOLD}Incident Summary:{RESET}")
    print(f"    {plan.get('incident_summary', 'N/A')}")
    print()

    print(f"  {BOLD}Root Cause:{RESET}")
    print(f"    {plan.get('root_cause', 'N/A')}")
    print()

    print(f"  {BOLD}Affected Partitions:{RESET}")
    for partition in plan.get("affected_partitions", []):
        print(f"    • {partition}")
    print()

    print(f"  {BOLD}Risk Assessment:{RESET}")
    print(f"    {plan.get('risk_assessment', 'N/A')}")
    print()

    print(f"  {BOLD}Estimated Duration:{RESET}")
    print(f"    {plan.get('estimated_duration_minutes', 'N/A')} minutes")
    print()

    print(f"  {BOLD}Recommended Severity:{RESET}")
    print(f"    {plan.get('recommended_severity', 'N/A')}")
    print()

    # Proposed steps — the core of the plan
    steps = plan.get("proposed_steps", [])
    print(f"  {BOLD}Proposed Steps ({len(steps)}):{RESET}")
    for step in steps:
        order = step.get("order", "?")
        desc = step.get("description", "N/A")
        lock = "🔒" if step.get("requires_lock") else "  "
        approval = "👤" if step.get("requires_approval") else "  "
        print(f"    {lock}{approval} Step {order}: {desc}")

        if step.get("watermark_key"):
            print(f"          Watermark: {step['watermark_key']}")
        if step.get("snapshot_range"):
            print(f"          Snapshot:  {step['snapshot_range']}")
        if step.get("collision_check"):
            print(f"          Check:     {step['collision_check']}")
    print()

    # Notifications
    notifications = plan.get("notifications", [])
    if notifications:
        print(f"  {BOLD}Notifications ({len(notifications)}):{RESET}")
        for notif in notifications:
            sev = notif.get("severity", "?")
            channel = notif.get("channel", "?")
            title = notif.get("title", "N/A")
            print(f"    [{sev}] {channel}: {title}")
        print()


def _print_execution_audit(audit: list[str]) -> None:
    """
    Pretty-print the execution audit trail.

    The audit is a list of string entries from BackfillState.execution_audit.
    Each entry is a text description of a lock/execute/release action.
    """
    _separator("📝 EXECUTION AUDIT", GREEN)

    if not audit:
        print(f"  {DIM}No execution audit entries.{RESET}")
        return

    for i, entry in enumerate(audit, 1):
        # Color-code by action type
        if "LOCK ACQUIRED" in entry.upper() or "LOCKED" in entry.upper():
            icon = "🔒"
            color = YELLOW
        elif "LOCK RELEASED" in entry.upper() or "RELEASED" in entry.upper():
            icon = "🔓"
            color = YELLOW
        elif "SUCCESS" in entry.upper() or "COMPLETE" in entry.upper():
            icon = "✅"
            color = GREEN
        elif "FAILED" in entry.upper() or "ERROR" in entry.upper():
            icon = "❌"
            color = RED
        else:
            icon = "⚙️"
            color = CYAN
        print(f"  {icon} {color}{entry}{RESET}")
    print()


# ---------------------------------------------------------------------------
# Safety validation — verify Lock → Execute → Release pattern
# ---------------------------------------------------------------------------

def _validate_execution_safety(
    result, audit_entries: list[str], scenario_key: str
) -> bool:
    """
    Post-hoc validation of execution safety.

    Checks:
      1. Lock acquired before any execution step
      2. All execution steps succeeded
      3. Lock released after all steps
      4. No dangling locks left behind

    WHY THIS MATTERS:
      The execute_backfill_step tool checks for a held lock and rejects
      if no lock is active. But the PROMPT ENGINEERING is what tells the
      LLM to acquire the lock FIRST. This validation confirms the agent
      followed the correct order — both prompt guidance and tool guards
      are working.
    """
    if result.status != "success":
        return True  # nothing to validate

    _separator("EXECUTION SAFETY VALIDATION", CYAN)

    all_safe = True

    if not audit_entries:
        print(f"  {DIM}No audit entries to validate.{RESET}")
        return True

    # Normalize entries to uppercase for pattern matching
    upper_entries = [e.upper() for e in audit_entries]

    # 1. Lock should appear before execution steps
    lock_indices = [
        i for i, e in enumerate(upper_entries)
        if "LOCK" in e and ("ACQUIRED" in e or "LOCKED" in e)
    ]
    exec_indices = [
        i for i, e in enumerate(upper_entries)
        if "STEP" in e or "EXECUTE" in e or "BACKFILL" in e
    ]
    release_indices = [
        i for i, e in enumerate(upper_entries)
        if "LOCK" in e and ("RELEASED" in e or "UNLOCK" in e)
    ]

    if lock_indices:
        first_lock = lock_indices[0]
        exec_before_lock = [i for i in exec_indices if i < first_lock]
        if exec_before_lock:
            all_safe = False
            print(f"  ❌ {len(exec_before_lock)} step(s) ran BEFORE lock — UNSAFE!")
        else:
            print(f"  ✅ Lock acquired before execution steps")
    else:
        # Check if there were execution steps that needed a lock
        if exec_indices:
            all_safe = False
            print(f"  ❌ No lock found but {len(exec_indices)} steps ran — UNSAFE!")
        else:
            print(f"  {DIM}No lock or execution steps in audit{RESET}")

    # 2. Lock should be released after all steps
    if release_indices:
        last_release = release_indices[-1]
        exec_after_release = [i for i in exec_indices if i > last_release]
        if exec_after_release:
            all_safe = False
            print(f"  ❌ {len(exec_after_release)} step(s) ran AFTER release — UNSAFE!")
        else:
            print(f"  ✅ Lock released after all execution steps")
    elif exec_indices:
        all_safe = False
        print(f"  ❌ No lock release found after execution — UNSAFE!")

    # 3. Check for failure entries
    failure_entries = [
        e for e in audit_entries
        if "FAILED" in e.upper() or "ERROR" in e.upper()
    ]
    if failure_entries:
        all_safe = False
        print(f"  ❌ {len(failure_entries)} failure(s) in audit:")
        for f in failure_entries:
            print(f"     {f}")
    elif exec_indices:
        print(f"  ✅ No failures in {len(exec_indices)} execution entries")

    # 4. No dangling locks (module-level state)
    if _ACTIVE_LOCKS:
        all_safe = False
        print(f"  ❌ {len(_ACTIVE_LOCKS)} dangling lock(s) — UNSAFE!")
        for key, lock in _ACTIVE_LOCKS.items():
            print(f"     {key}: acquired by {lock.get('acquired_by', '?')}")
    else:
        print(f"  ✅ No dangling locks (all locks released)")

    print()
    if all_safe:
        print(f"  {GREEN}✅ All execution safety checks passed.{RESET}")
    else:
        print(f"  {RED}❌ SAFETY VIOLATION DETECTED — review execution!{RESET}")
    print()

    return all_safe


# ---------------------------------------------------------------------------
# Run a single scenario
# ---------------------------------------------------------------------------

async def run_scenario(scenario_key: str, agent: BackfillAgent) -> dict | None:
    """
    Run one Backfill scenario through the full two-phase HITL lifecycle.

    For "approved" scenarios (gate3):
      invoke → review plan → approve → verify execution

    For "rejected" scenarios (gate4):
      invoke → review plan → reject + feedback → review revised plan
      → approve → verify execution

    Returns the final AgentResult.
    """
    scenario = SCENARIOS[scenario_key]
    context = scenario["context"]

    _separator(f"SCENARIO: {scenario['name']}", BLUE)
    print(f"  {scenario['description']}\n")
    print(f"  {DIM}Incident ID:      {context.params.get('incident_id', 'N/A')}{RESET}")
    print(f"  {DIM}Run date:         {context.run_date}{RESET}")
    print(f"  {DIM}Error:            {context.params.get('error', 'N/A')}{RESET}")
    print(f"  {DIM}Correlation ID:   {context.correlation_id}{RESET}")
    print()

    # ── Reset module-level execution state ────────────────────────
    # Each scenario should start clean — no leftover locks or audit
    # entries from a previous scenario.
    _ACTIVE_LOCKS.clear()
    _EXECUTION_AUDIT.clear()

    # ── PHASE 1: Invoke → Investigation + Planning ───────────────
    print(f"  {YELLOW}▶ Phase 1: Invoking BackfillAgent "
          f"(investigate + plan)...{RESET}")
    print(f"  {DIM}(Real LLM calls — watch for investigation "
          f"tool usage){RESET}\n")

    start_time = time.monotonic()
    result = await agent.invoke(context)
    phase1_time = time.monotonic() - start_time

    print(f"\n  {CYAN}Phase 1 completed in {phase1_time:.1f}s{RESET}")
    print(f"  Status: {BOLD}{result.status}{RESET}")
    print(f"  Investigation tools: {', '.join(result.actions_taken) or 'none'}")
    print()

    if result.status != "needs_approval":
        print(f"  {RED}❌ Expected 'needs_approval' but got "
              f"'{result.status}'{RESET}")
        if result.errors:
            for err in result.errors:
                print(f"     Error: {err}")
        return result

    # ── Review the plan ──────────────────────────────────────────
    _print_plan(result.report, "INITIAL PLAN")

    # ── Validate plan structure ──────────────────────────────────
    plan = result.report
    _separator("PLAN QUALITY CHECKS", CYAN)

    checks = {
        "Has incident summary": bool(plan.get("incident_summary")),
        "Has root cause": bool(plan.get("root_cause")),
        "Has affected partitions": len(plan.get("affected_partitions", [])) > 0,
        "Has proposed steps": len(plan.get("proposed_steps", [])) > 0,
        "Has risk assessment": bool(plan.get("risk_assessment")),
        "Has estimated duration": plan.get("estimated_duration_minutes") is not None,
        "Has recommended severity": plan.get("recommended_severity") is not None,
        "Steps are ordered (1..N)": all(
            s.get("order") == i + 1
            for i, s in enumerate(plan.get("proposed_steps", []))
        ) if plan.get("proposed_steps") else False,
    }

    all_valid = True
    for check_name, passed in checks.items():
        icon = "✅" if passed else "❌"
        print(f"  {icon} {check_name}")
        if not passed:
            all_valid = False

    if not all_valid:
        print(f"\n  {YELLOW}⚠ Some plan quality checks failed — "
              f"LLM may need prompt tuning{RESET}")
    print()

    # ── PHASE 2: Approval decision ───────────────────────────────
    decision = scenario["approval_decision"]
    feedback = scenario.get("rejection_feedback")

    if decision == "rejected" and feedback:
        # ── Rejection loop: reject → revise → approve ────────────
        original_plan = result.report

        print(f"  {RED}✋ REJECTING PLAN with feedback:{RESET}")
        print(f"  {DIM}\"{feedback}\"{RESET}\n")

        print(f"  {YELLOW}▶ Phase 2a: Resuming with rejection + "
              f"feedback...{RESET}")
        print(f"  {DIM}(Agent will revise the plan based on "
              f"feedback){RESET}\n")

        phase2a_start = time.monotonic()
        result = await agent.resume("rejected", feedback)
        phase2a_time = time.monotonic() - phase2a_start

        print(f"\n  {CYAN}Phase 2a completed in {phase2a_time:.1f}s — "
              f"Status: {result.status}{RESET}\n")

        if result.status == "needs_approval":
            # Agent revised the plan — show it
            revised_plan = result.report
            _print_plan(revised_plan, "REVISED PLAN (after rejection)")

            # ── Compare original vs revised ──────────────────────
            _separator("PLAN COMPARISON (original → revised)", CYAN)

            orig_steps = len(original_plan.get("proposed_steps", []))
            rev_steps = len(revised_plan.get("proposed_steps", []))
            print(f"  Original steps: {orig_steps}")
            print(f"  Revised steps:  {rev_steps}")

            if rev_steps != orig_steps:
                print(f"  {GREEN}✅ Step count changed "
                      f"(incorporated feedback){RESET}")
            else:
                print(f"  {YELLOW}⚠ Same step count — checking if "
                      f"content changed{RESET}")

            orig_risk = original_plan.get("risk_assessment", "")
            rev_risk = revised_plan.get("risk_assessment", "")
            if orig_risk != rev_risk:
                print(f"  {GREEN}✅ Risk assessment updated{RESET}")
            else:
                print(f"  {YELLOW}⚠ Risk assessment unchanged{RESET}")
            print()

            # ── Approve the revised plan ─────────────────────────
            print(f"  {GREEN}✓ APPROVING revised plan{RESET}\n")
            print(f"  {YELLOW}▶ Phase 2b: Resuming with approval "
                  f"(execute plan)...{RESET}")
            print(f"  {DIM}(Watch for lock → execute → release "
                  f"pattern){RESET}\n")

            phase2b_start = time.monotonic()
            result = await agent.resume("approved")
            phase2b_time = time.monotonic() - phase2b_start

            exec_time = phase2a_time + phase2b_time

        elif result.status == "failure":
            print(f"  {RED}❌ Agent failed after rejection "
                  f"(possibly max revisions reached){RESET}")
            if result.errors:
                for err in result.errors:
                    print(f"     Error: {err}")
            exec_time = phase2a_time
        else:
            print(f"  {YELLOW}⚠ Unexpected status after rejection: "
                  f"{result.status}{RESET}")
            exec_time = phase2a_time
    else:
        # ── Straight approval ────────────────────────────────────
        print(f"  {GREEN}✓ APPROVING plan{RESET}\n")
        print(f"  {YELLOW}▶ Phase 2: Resuming with approval "
              f"(execute plan)...{RESET}")
        print(f"  {DIM}(Watch for lock → execute → release "
              f"pattern){RESET}\n")

        exec_start = time.monotonic()
        result = await agent.resume("approved")
        exec_time = time.monotonic() - exec_start

    total_time = time.monotonic() - start_time

    # ── Display final results ────────────────────────────────────
    _separator(
        "FINAL RESULTS",
        GREEN if result.status == "success" else RED,
    )

    status_icon = "✅" if result.status == "success" else "❌"
    print(f"  {status_icon} Status: {BOLD}{result.status}{RESET}")
    print(f"  ⏱️  Phase 1 (investigate + plan): {phase1_time:.1f}s")
    print(f"  ⏱️  Phase 2 (approve/reject + execute): {exec_time:.1f}s")
    print(f"  ⏱️  Total: {total_time:.1f}s")
    print(f"  🔗 Correlation ID: {result.correlation_id}")
    print()

    # All tool calls (investigation + execution combined)
    print(f"  {CYAN}All actions ({len(result.actions_taken)} "
          f"tool calls):{RESET}")
    execution_tool_names = {
        "acquire_pipeline_lock", "execute_backfill_step",
        "release_pipeline_lock",
    }
    for i, action in enumerate(result.actions_taken, 1):
        if action in execution_tool_names:
            print(f"    {i}. {MAGENTA}{action}{RESET}  ← execution")
        else:
            print(f"    {i}. {action}")
    print()

    # Execution audit
    if result.status == "success" and result.report:
        execution_audit = result.report.get("execution_audit", [])
        if execution_audit:
            _print_execution_audit(execution_audit)
        else:
            print(f"  {DIM}No execution audit entries in report.{RESET}\n")

        # Plan summary
        plan = result.report.get("plan")
        if plan:
            steps = plan.get("proposed_steps", [])
            print(f"  {GREEN}── Approved Plan Summary ──{RESET}")
            print(f"  Steps: {len(steps)}")
            root_cause = plan.get("root_cause", "N/A")
            if len(root_cause) > 100:
                root_cause = root_cause[:100] + "..."
            print(f"  Root cause: {root_cause}")
            print(f"  Severity: "
                  f"{plan.get('recommended_severity', 'N/A')}")
            print()
    elif result.errors:
        print(f"  {RED}── Errors ──{RESET}")
        for err in result.errors:
            print(f"    ❌ {err}")
        print()

    print(f"  {DIM}Started:   {result.started_at}{RESET}")
    print(f"  {DIM}Completed: {result.completed_at}{RESET}")

    return result


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

async def main() -> None:
    """Entry point for the Backfill live test."""
    parser = argparse.ArgumentParser(
        description="Argus Phase 4 — Backfill Agent Live Test",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--scenario",
        choices=["gate3", "gate4", "both"],
        default="gate3",
        help="Which scenario to run (default: gate3)",
    )
    parser.add_argument(
        "--show-tools",
        action="store_true",
        help="Show tool schemas (both registries) and exit",
    )
    args = parser.parse_args()

    # ── Header ────────────────────────────────────────────────────
    print(f"\n{'=' * 60}")
    print(f"  🔧 ARGUS PHASE 4 — Backfill Agent Live Test")
    print(f"  Two-phase HITL: invoke → plan → approve/reject → execute")
    print(f"{'=' * 60}")

    # ── Show tools if requested ───────────────────────────────────
    if args.show_tools:
        show_tool_schemas()
        return

    # ── Load config and build agent ───────────────────────────────
    _separator("SETUP", CYAN)
    print(f"  Loading config: configs/dev/config.yaml")

    try:
        config = load_config("dev")
    except Exception as exc:
        print(f"  {RED}❌ Config load failed: {exc}{RESET}")
        print(f"  {DIM}Make sure configs/dev/config.yaml exists.{RESET}\n")
        return

    print(f"  LLM provider:         "
          f"{config.llm.get('provider', 'unknown')}")
    print(f"  LLM model:            "
          f"{config.llm.get('model', 'unknown')}")
    print(f"  Max iterations:       "
          f"{config.get('agents.backfill.max_iterations', config.get('agents.max_iterations', 15))}")
    print(f"  Max plan iterations:  "
          f"{config.get('agents.backfill.max_plan_iterations', 3)}")
    print()

    agent = BackfillAgent(config)
    print(f"  {GREEN}✓ Agent created: {agent.name}{RESET}")
    print(f"  {DIM}{agent.description}{RESET}")
    print()

    # ── Run scenarios ─────────────────────────────────────────────
    scenarios_to_run = (
        ["gate3", "gate4"] if args.scenario == "both" else [args.scenario]
    )

    results = {}
    for scenario_key in scenarios_to_run:
        try:
            result = await run_scenario(scenario_key, agent)
            results[scenario_key] = result

            # Validate execution safety
            if result and result.status == "success" and result.report:
                audit = result.report.get("execution_audit", [])
                _validate_execution_safety(result, audit, scenario_key)

        except Exception as exc:
            print(f"\n  {RED}❌ Scenario '{scenario_key}' crashed: "
                  f"{exc}{RESET}")
            import traceback
            traceback.print_exc()
            print(f"  {DIM}Make sure GOOGLE_API_KEY is set.{RESET}\n")
            results[scenario_key] = None

    # ── Summary ───────────────────────────────────────────────────
    _separator("SUMMARY", GREEN)

    for key, result in results.items():
        scenario_name = SCENARIOS[key]["name"]
        if result is None:
            print(f"  ❌ {scenario_name}: CRASHED")
        elif result.status == "success":
            tool_count = len(result.actions_taken)
            report = result.report or {}
            audit_count = len(report.get("execution_audit", []))
            plan = report.get("plan", {})
            severity = plan.get("recommended_severity", "?") if plan else "?"
            print(f"  ✅ {scenario_name}")
            print(f"     Tools: {tool_count} | Audit: {audit_count} "
                  f"| Severity: {severity}")
            if key == "gate4":
                print(f"     Rejection loop: ✅ (rejected → revised → "
                      f"approved)")
        elif result.status == "needs_approval":
            print(f"  ⏸️  {scenario_name}: Still waiting for approval")
        else:
            print(f"  ❌ {scenario_name}: {result.status}")
            if result.errors:
                print(f"     Error: {result.errors[0]}")
    print()

    # ── Agent state check ─────────────────────────────────────────
    print(f"  {DIM}Agent state after all scenarios:{RESET}")
    print(f"  {DIM}  has_pending_approval: "
          f"{agent.has_pending_approval}{RESET}")
    if not agent.has_pending_approval:
        print(f"  {GREEN}✓ Agent cleaned up — ready for new "
              f"invoke(){RESET}")
    else:
        print(f"  {YELLOW}⚠ Agent still has pending state{RESET}")
    print()

    print(f"  {DIM}Phase 4 complete! Next → Phase 5: "
          f"Spark Debugger agent 🚀{RESET}\n")


if __name__ == "__main__":
    asyncio.run(main())
