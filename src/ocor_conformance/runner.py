"""Four causal adapter flows for the v0.1 conformance profile."""

from __future__ import annotations

from typing import Any, Dict, Iterable

from .client import AdapterClient
from .lifecycle import LifecycleHarness, digest
from .protocol import COMMANDS, ProtocolViolation


FLOW_IDS = (
    "success-fact",
    "typed-failure",
    "cancel-late-completion",
    "outcome-unknown-reconciliation",
)


def apply_poll(harness: LifecycleHarness, response: Dict[str, Any]) -> None:
    for fact in response.get("facts", []):
        harness.record_fact(fact)
    status = response["status"]
    if status == "succeeded":
        harness.complete(response["result"], response["attempt_id"])
    elif status == "failed":
        harness.fail(response["error"], response["attempt_id"])
    elif status == "cancelled":
        harness.cancel_ack(response["attempt_id"])


def start_attempt(
    harness: LifecycleHarness,
    adapter_name: str,
    lease_id: str,
    scenario: str,
) -> Dict[str, Any]:
    attempt = harness.lease(
        lease_id,
        adapter_name,
        conformance_scenario=scenario,
    )
    response = harness.execution_started()
    if response.get("status") != "accepted":
        raise RuntimeError(f"start_rejected:{response}")
    return attempt


def flow_success_fact(client: AdapterClient, adapter_name: str) -> LifecycleHarness:
    harness = LifecycleHarness(client)
    harness.submit("flow-success", {"operation": "echo", "input": {"value": 1}})
    attempt = start_attempt(harness, adapter_name, "lease-success", "success_fact")
    apply_poll(harness, client.poll(attempt["attempt_id"]))
    if harness.job["state"] != "succeeded" or len(harness.accepted_facts) != 1:
        raise AssertionError("success_fact_outcome_mismatch")
    harness.cleanup()
    return harness


def flow_typed_failure(client: AdapterClient, adapter_name: str) -> LifecycleHarness:
    harness = LifecycleHarness(client)
    harness.submit("flow-failure", {"operation": "fail", "input": {}})
    attempt = start_attempt(harness, adapter_name, "lease-failure", "typed_failure")
    apply_poll(harness, client.poll(attempt["attempt_id"]))
    if harness.job["state"] != "failed":
        raise AssertionError("typed_failure_outcome_mismatch")
    error = harness.job.get("result_body") or {}
    if error.get("category") != "operation" or not error.get("code"):
        raise AssertionError("typed_failure_evidence_mismatch")
    harness.cleanup()
    return harness


def flow_cancel_late(client: AdapterClient, adapter_name: str) -> LifecycleHarness:
    harness = LifecycleHarness(client)
    harness.submit("flow-cancel", {"operation": "hold", "input": {}})
    attempt = start_attempt(harness, adapter_name, "lease-cancel", "cancel_late_success")
    acknowledgement = harness.cancel_requested()
    if acknowledgement.get("status") != "accepted":
        raise AssertionError("cancel_not_acknowledged")
    harness.cancel_ack(acknowledgement["attempt_id"])
    apply_poll(harness, client.poll(attempt["attempt_id"]))
    if harness.job["state"] != "cancelled" or harness.last_late_event != "result_quarantined":
        raise AssertionError("late_completion_not_quarantined")
    harness.cleanup()
    return harness


def flow_reconciliation(client: AdapterClient, adapter_name: str) -> LifecycleHarness:
    harness = LifecycleHarness(client)
    harness.submit("flow-reconcile", {"operation": "hold", "input": {}})
    stale = start_attempt(harness, adapter_name, "lease-stale", "deferred_success")
    harness.lease_expired(stale["attempt_id"])
    active = start_attempt(harness, adapter_name, "lease-active", "reconcile_success")
    harness.transport_lost(active["attempt_id"])
    apply_poll(harness, client.poll(stale["attempt_id"]))
    if harness.job["state"] != "outcome_unknown":
        raise AssertionError("stale_terminal_mutated_job")
    if harness.last_late_event != "completion_evidence_stale_attempt_quarantined":
        raise AssertionError("stale_terminal_not_quarantined")
    apply_poll(harness, client.poll(active["attempt_id"]))
    if harness.job["state"] != "succeeded":
        raise AssertionError("active_reconciliation_failed")
    harness.cleanup()
    return harness


FLOW_FUNCTIONS = {
    "success-fact": flow_success_fact,
    "typed-failure": flow_typed_failure,
    "cancel-late-completion": flow_cancel_late,
    "outcome-unknown-reconciliation": flow_reconciliation,
}


def run_flow(flow_id: str, adapter_argv: Iterable[str]) -> Dict[str, Any]:
    client = AdapterClient(adapter_argv)
    try:
        description = client.describe()
        harness = FLOW_FUNCTIONS[flow_id](client, description["adapter"])
        return {
            "id": flow_id,
            "pass": True,
            "final_state": harness.job["state"],
            "retention": harness.job["retention"],
            "command_sequence": list(client.commands),
            "commands_observed": sorted(set(client.commands), key=COMMANDS.index),
            "normalized_trace_digest": digest(harness.trace),
            "diagnostics": [],
        }
    except ProtocolViolation as exc:
        return {
            "id": flow_id,
            "pass": False,
            "command_sequence": list(client.commands),
            "commands_observed": sorted(set(client.commands), key=COMMANDS.index),
            "diagnostics": [exc.diagnostic(flow_id)],
        }
    except Exception as exc:
        return {
            "id": flow_id,
            "pass": False,
            "command_sequence": list(client.commands),
            "commands_observed": sorted(set(client.commands), key=COMMANDS.index),
            "diagnostics": [
                {
                    "category": "operation",
                    "code": "flow_failed",
                    "flow": flow_id,
                    "command": client.commands[-1] if client.commands else None,
                    "rule_or_field": "flow",
                    "expected": "flow exit assertion",
                    "observed": f"{type(exc).__name__}:{exc}"[:240],
                }
            ],
        }
    finally:
        client.close()


def run_conformance(adapter_argv: Iterable[str], flow_ids: Iterable[str] = FLOW_IDS) -> Dict[str, Any]:
    argv = list(adapter_argv)
    results = [run_flow(flow_id, argv) for flow_id in flow_ids]
    observed = sorted(
        {command for result in results for command in result["commands_observed"]},
        key=COMMANDS.index,
    )
    missing = [command for command in COMMANDS if command not in observed]
    diagnostics = [item for result in results for item in result["diagnostics"]]
    return {
        "schema_version": "ocor-conformance-report.v0.1",
        "protocol_version": "0.1",
        "adapter_command": argv,
        "pass": all(result["pass"] for result in results) and not missing,
        "command_coverage": {
            "required": list(COMMANDS),
            "observed": observed,
            "missing": missing,
            "complete": not missing,
            "scope": "per adapter across selected flows",
        },
        "flow_count": len(results),
        "pass_count": sum(1 for result in results if result["pass"]),
        "flows": results,
        "diagnostics": diagnostics,
    }
