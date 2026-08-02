"""Focused tests for adapter conformance and stale evidence."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

from controller_vectors import build_dual_result, load_vectors
from ocor_conformance.lifecycle import (
    LifecycleHarness,
    ToyAdapter,
    bounded_error,
    digest,
    validate_fact,
)
from ocor_conformance.runner import FLOW_IDS, run_conformance
from subprocess_adapter import SubprocessToyAdapter


class DualVectorTests(unittest.TestCase):
    def test_every_vector_passes_both_targets_with_trace_parity(self) -> None:
        result = build_dual_result(load_vectors())
        self.assertEqual(result["vector_count"], 12)
        self.assertTrue(result["targets"]["inprocess"]["pass"])
        self.assertTrue(result["targets"]["subprocess"]["pass"])
        self.assertTrue(result["trace_parity"], result["trace_mismatches"])
        self.assertTrue(result["pass"])

class LifecycleTests(unittest.TestCase):
    def test_canonical_request_digest_ignores_object_key_order(self) -> None:
        self.assertEqual(digest({"a": 1, "b": 2}), digest({"b": 2, "a": 1}))

    def test_attempt_has_complete_binding(self) -> None:
        harness = LifecycleHarness()
        harness.submit("key", {"operation": "echo", "input": {}})
        attempt = harness.lease("lease", "toy/0.1", {"cpu": 1})
        self.assertEqual(
            set(attempt),
            {
                "request_digest",
                "attempt_id",
                "lease_id",
                "capability_snapshot_digest",
                "limits",
                "execution_started",
            },
        )

    def test_outcome_unknown_cannot_retry_or_start_again(self) -> None:
        harness = LifecycleHarness()
        harness.submit("key", {"operation": "hold", "input": {}})
        attempt = harness.lease("lease", "toy/0.1")
        harness.execution_started()
        harness.transport_lost(attempt["attempt_id"])
        starts = harness.adapter.start_count
        self.assertEqual(harness.retry(), {"error": "retry_forbidden_outcome_unknown"})
        self.assertEqual(harness.adapter.start_count, starts)
        self.assertEqual(harness.job["state"], "outcome_unknown")

    def test_stale_terminal_evidence_cannot_mutate_successor(self) -> None:
        harness = LifecycleHarness()
        harness.submit("key", {"operation": "hold", "input": {}})
        stale = harness.lease("lease-a", "toy/0.1")
        harness.lease_expired(stale["attempt_id"])
        current = harness.lease("lease-b", "toy/0.1")
        harness.execution_started()
        harness.complete({"value": "stale"}, stale["attempt_id"])
        self.assertEqual(harness.job["state"], "running")
        self.assertEqual(harness._attempt_id(), current["attempt_id"])
        self.assertEqual(
            harness.last_late_event,
            "completion_evidence_stale_attempt_quarantined",
        )

    def test_stale_fact_is_rejected(self) -> None:
        harness = LifecycleHarness()
        harness.submit("key", {"operation": "hold", "input": {}})
        stale = harness.lease("lease-a", "toy/0.1")
        harness.lease_expired(stale["attempt_id"])
        harness.lease("lease-b", "toy/0.1")
        harness.execution_started()
        response = harness.record_fact(
            {
                "name": "runtime.os_family",
                "scope": "sandbox",
                "value": "synthetic-os",
                "producer": "toy/0.1",
                "observed_at": "synthetic-time",
                "method": "runtime-api",
                "attempt_id": stale["attempt_id"],
            }
        )
        self.assertEqual(response, {"error": "fact_attempt_stale"})
        self.assertEqual(harness.accepted_facts, [])

    def test_first_terminal_evidence_is_immutable(self) -> None:
        harness = LifecycleHarness()
        harness.submit("key", {"operation": "echo", "input": {}})
        attempt = harness.lease("lease", "toy/0.1")
        harness.execution_started()
        harness.complete({"value": 1}, attempt["attempt_id"])
        first_digest = harness.job["terminal_digest"]
        harness.cancel_ack(attempt["attempt_id"])
        self.assertEqual(harness.job["state"], "succeeded")
        self.assertEqual(harness.job["terminal_digest"], first_digest)
        self.assertEqual(harness.last_late_event, "cancel_ack_quarantined")

    def test_trace_is_normalized_and_monotonic(self) -> None:
        harness = LifecycleHarness()
        harness.submit("key", {"operation": "echo", "input": {}})
        harness.lease("lease", "toy/0.1")
        required = {
            "seq",
            "job_id",
            "attempt_id",
            "from_state",
            "to_state",
            "event_type",
            "producer_scope",
            "data_digest",
        }
        self.assertEqual(
            [event["seq"] for event in harness.trace],
            list(range(1, len(harness.trace) + 1)),
        )
        self.assertTrue(all(set(event) == required for event in harness.trace))

    def test_facts_require_scoping_and_attempt_id(self) -> None:
        self.assertEqual(
            validate_fact(
                {
                    "name": "runtime.os_family",
                    "scope": "host",
                    "value": "bad",
                    "producer": "toy/0.1",
                    "observed_at": "synthetic-time",
                    "method": "guess",
                    "attempt_id": "attempt-001",
                }
            ),
            "fact_scope_invalid",
        )
        self.assertEqual(
            validate_fact(
                {
                    "name": "runtime.os_family",
                    "scope": "sandbox",
                    "value": "synthetic-os",
                    "producer": "toy/0.1",
                    "observed_at": "synthetic-time",
                    "method": "runtime-api",
                }
            ),
            "fact_attempt_missing",
        )

    def test_bounded_errors_are_typed_and_truncated(self) -> None:
        records = [
            bounded_error(category, "code", "x" * 500)
            for category in ("protocol", "transport", "operation")
        ]
        self.assertEqual(
            {record["category"] for record in records},
            {"protocol", "transport", "operation"},
        )
        self.assertTrue(
            all(len(record["stderr_excerpt"]) == 160 for record in records)
        )


class AdapterBoundaryTests(unittest.TestCase):
    def exercise_five_commands(self, adapter) -> None:
        description = adapter.describe()
        binding = {
            "request_digest": digest({"request": 1}),
            "attempt_id": "attempt-001",
            "lease_id": "lease-001",
            "capability_snapshot_digest": digest(description),
            "limits": {},
        }
        started = adapter.start(binding)
        self.assertEqual(started["status"], "accepted")
        self.assertEqual(started["attempt_id"], "attempt-001")
        self.assertEqual(adapter.poll("attempt-001")["status"], "running")
        self.assertEqual(adapter.cancel("attempt-001")["status"], "accepted")
        self.assertEqual(adapter.cleanup("attempt-001")["status"], "cleaned")

    def test_inprocess_five_commands(self) -> None:
        self.exercise_five_commands(ToyAdapter())

    def test_subprocess_five_commands(self) -> None:
        with SubprocessToyAdapter() as adapter:
            self.exercise_five_commands(adapter)

    def test_worker_does_not_import_lifecycle(self) -> None:
        source = Path(__file__).with_name("jsonl_worker.py").read_text(
            encoding="utf-8"
        )
        self.assertNotIn("import lifecycle", source)
        self.assertNotIn("from lifecycle", source)


class LocalAlphaTests(unittest.TestCase):
    def adapter_command(self, module: str) -> list[str]:
        return [sys.executable, "-m", module]

    def test_reference_adapter_passes_four_causal_flows(self) -> None:
        result = run_conformance(
            self.adapter_command("ocor_conformance.reference_adapter")
        )
        self.assertTrue(result["pass"], result["diagnostics"])
        self.assertEqual(result["flow_count"], 4)
        self.assertEqual(result["pass_count"], 4)
        self.assertTrue(result["command_coverage"]["complete"])
        self.assertEqual(tuple(item["id"] for item in result["flows"]), FLOW_IDS)
        self.assertTrue(all(item["retention"] == "tombstoned" for item in result["flows"]))

    def test_malformed_terminal_poll_has_actionable_diagnostic(self) -> None:
        result = run_conformance(
            self.adapter_command("ocor_conformance.malformed_adapter"),
            ["success-fact"],
        )
        self.assertFalse(result["pass"])
        self.assertEqual(
            result["diagnostics"],
            [
                {
                    "category": "protocol",
                    "code": "adapter_contract_violation",
                    "flow": "success-fact",
                    "command": "poll",
                    "rule_or_field": "attempt_id",
                    "expected": "required terminal evidence binding",
                    "observed": "missing",
                }
            ],
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
