"""Dependency-free Phase 0 lifecycle harness and deterministic toy adapter.

The adapter is an in-memory callable boundary.  It never launches a process or
performs I/O.  The lifecycle harness owns state, event ordering, and terminal
precedence.
"""

from __future__ import annotations

import hashlib
import json
from copy import deepcopy
from typing import Any, Dict, List, Optional


NONTERMINAL_STATES = {
    "accepted",
    "leased",
    "dispatching",
    "running",
    "cancel_requested",
    "outcome_unknown",
}
TERMINAL_STATES = {
    "succeeded",
    "failed",
    "cancelled",
    "expired",
    "rejected",
    "dead_lettered",
}
FACT_SCOPES = {"controller", "executor", "sandbox"}


def canonical_json(value: Any) -> str:
    """Return the stable JSON representation used for identity digests."""

    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def digest(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def bounded_error(category: str, code: str, stderr: str = "", limit: int = 160) -> Dict[str, str]:
    """Create a categorized, bounded error record without affecting identity."""

    if category not in {"protocol", "transport", "operation"}:
        raise ValueError("error_category_invalid")
    redacted = stderr.replace("\r", " ").replace("\n", " ")[:limit]
    return {"category": category, "code": code, "stderr_excerpt": redacted}


def validate_fact(fact: Dict[str, Any]) -> Optional[str]:
    required = {"name", "scope", "value", "producer", "observed_at", "method"}
    if not required.issubset(fact):
        return "fact_fields_missing"
    if fact["scope"] not in FACT_SCOPES:
        return "fact_scope_invalid"
    if fact["scope"] in {"executor", "sandbox"} and not fact.get("attempt_id"):
        return "fact_attempt_missing"
    return None


class ToyAdapter:
    """A separately designed, deterministic implementation of five commands."""

    def __init__(self) -> None:
        self.start_count = 0
        self.runs: Dict[str, Dict[str, Any]] = {}
        self.cleaned: set[str] = set()

    def describe(self) -> Dict[str, Any]:
        return {
            "adapter": "toy/0.1",
            "version": "0.1",
            "capabilities": {
                "commands": ["describe", "start", "poll", "cancel", "cleanup"],
                "execution": "synthetic",
            },
        }

    def start(self, attempt: Dict[str, Any]) -> Dict[str, Any]:
        required = {
            "request_digest",
            "attempt_id",
            "lease_id",
            "capability_snapshot_digest",
            "limits",
        }
        if not required.issubset(attempt):
            return {"status": "rejected", "execution_started": False, "code": "attempt_binding_missing"}
        attempt_id = attempt["attempt_id"]
        if attempt_id in self.runs:
            return {
                "status": "accepted",
                "execution_started": True,
                "attempt_id": attempt_id,
                "replay": True,
            }
        self.start_count += 1
        self.runs[attempt_id] = {"status": "running", "binding": deepcopy(attempt)}
        return {
            "status": "accepted",
            "execution_started": True,
            "attempt_id": attempt_id,
        }

    def poll(self, attempt_id: str) -> Dict[str, Any]:
        run = self.runs.get(attempt_id)
        return {"status": run["status"] if run else "unknown", "facts": []}

    def cancel(self, attempt_id: str) -> Dict[str, Any]:
        run = self.runs.get(attempt_id)
        if not run:
            return {"status": "unsupported"}
        if run["status"] in {"succeeded", "failed", "cancelled"}:
            return {"status": "already-terminal"}
        return {"status": "accepted"}

    def cleanup(self, attempt_id: str) -> Dict[str, Any]:
        if attempt_id in self.cleaned:
            return {"status": "already-clean"}
        if attempt_id not in self.runs:
            return {"status": "unknown"}
        self.cleaned.add(attempt_id)
        self.runs.pop(attempt_id, None)
        return {"status": "cleaned"}


class LifecycleHarness:
    """Deterministic lifecycle owner used by the vector conformance runner."""

    def __init__(self, adapter: Optional[ToyAdapter] = None) -> None:
        self.adapter = adapter or ToyAdapter()
        self.jobs: Dict[str, Dict[str, Any]] = {}
        self.key_index: Dict[str, Dict[str, str]] = {}
        self.current_job_id: Optional[str] = None
        self.trace: List[Dict[str, Any]] = []
        self.seq = 0
        self.job_counter = 0
        self.attempt_counter = 0
        self.last_error: Optional[str] = None
        self.retry_error: Optional[str] = None
        self.last_late_event: Optional[str] = None
        self.new_attempt_allowed = False
        self.accepted_facts: List[Dict[str, Any]] = []
        self.submit_job_ids: List[str] = []

    @property
    def job(self) -> Dict[str, Any]:
        if self.current_job_id is None:
            raise RuntimeError("job_not_submitted")
        return self.jobs[self.current_job_id]

    def _attempt_id(self) -> Optional[str]:
        attempt = self.job.get("current_attempt")
        return attempt["attempt_id"] if attempt else None

    def _emit(
        self,
        from_state: Optional[str],
        to_state: Optional[str],
        event_type: str,
        producer_scope: str,
        data: Optional[Dict[str, Any]] = None,
        attempt_id: Optional[str] = None,
    ) -> None:
        self.seq += 1
        self.trace.append(
            {
                "seq": self.seq,
                "job_id": self.current_job_id,
                "attempt_id": attempt_id if attempt_id is not None else (self._attempt_id() if self.current_job_id else None),
                "from_state": from_state,
                "to_state": to_state,
                "event_type": event_type,
                "producer_scope": producer_scope,
                "data_digest": digest(data or {}),
            }
        )

    def _transition(
        self,
        to_state: str,
        event_type: str,
        producer_scope: str = "controller",
        data: Optional[Dict[str, Any]] = None,
    ) -> bool:
        old = self.job["state"]
        if old in TERMINAL_STATES:
            self._diagnostic(event_type + "_quarantined", producer_scope, data)
            return False
        self.job["state"] = to_state
        self._emit(old, to_state, event_type, producer_scope, data)
        return True

    def _terminal(
        self,
        state: str,
        event_type: str,
        evidence: Optional[Dict[str, Any]] = None,
        producer_scope: str = "executor",
    ) -> bool:
        if state not in TERMINAL_STATES:
            raise ValueError("terminal_state_invalid")
        old = self.job["state"]
        if old in TERMINAL_STATES:
            self._diagnostic(event_type + "_quarantined", producer_scope, evidence)
            return False
        terminal_digest = digest({"state": state, "event_type": event_type, "evidence": evidence or {}})
        self.job["state"] = state
        self.job["terminal_digest"] = terminal_digest
        if evidence is not None:
            self.job["result_body"] = deepcopy(evidence)
        self._emit(old, state, event_type, producer_scope, {"terminal_digest": terminal_digest})
        return True

    def _diagnostic(
        self, event_type: str, producer_scope: str = "controller", data: Optional[Dict[str, Any]] = None
    ) -> None:
        state = self.job["state"]
        self.job["diagnostics"].append({"event_type": event_type, "data_digest": digest(data or {})})
        self.last_late_event = event_type
        self._emit(state, state, event_type, producer_scope, data)

    def _accept_attempt_evidence(
        self,
        attempt_id: str,
        event_type: str,
        producer_scope: str,
        data: Optional[Dict[str, Any]] = None,
    ) -> bool:
        active_attempt_id = self._attempt_id()
        if attempt_id and attempt_id == active_attempt_id:
            return True
        self._diagnostic(
            event_type + "_stale_attempt_quarantined",
            producer_scope,
            {
                "presented_attempt_id": attempt_id,
                "active_attempt_id": active_attempt_id,
                **(data or {}),
            },
        )
        return False

    def submit(self, key: str, request: Dict[str, Any]) -> Dict[str, Any]:
        request_digest = digest(request)
        indexed = self.key_index.get(key)
        if indexed:
            self.current_job_id = indexed["job_id"]
            if indexed["request_digest"] != request_digest:
                self.last_error = "idempotency_conflict"
                self._diagnostic(
                    "idempotency_conflict",
                    "controller",
                    {"presented_request_digest": request_digest},
                )
                return {"error": self.last_error, "job_id": self.current_job_id}
            self.submit_job_ids.append(self.current_job_id)
            self._emit(
                self.job["state"],
                self.job["state"],
                "idempotent_replay",
                "controller",
                {"request_digest": request_digest},
            )
            return {"job_id": self.current_job_id, "replay": True}

        self.job_counter += 1
        job_id = f"job-{self.job_counter:03d}"
        self.current_job_id = job_id
        self.jobs[job_id] = {
            "job_id": job_id,
            "key": key,
            "request_digest": request_digest,
            "request_body": deepcopy(request),
            "result_body": None,
            "state": "accepted",
            "retention": "live",
            "terminal_digest": None,
            "attempts": [],
            "current_attempt": None,
            "facts": [],
            "diagnostics": [],
        }
        self.key_index[key] = {"request_digest": request_digest, "job_id": job_id}
        self.submit_job_ids.append(job_id)
        self._emit(None, "accepted", "request_accepted", "controller", {"request_digest": request_digest})
        return {"job_id": job_id, "replay": False}

    def lease(
        self,
        lease_id: str,
        adapter_name: str,
        limits: Optional[Dict[str, Any]] = None,
        conformance_scenario: Optional[str] = None,
    ) -> Dict[str, Any]:
        if self.job["state"] != "accepted":
            self.last_error = "lease_state_invalid"
            return {"error": self.last_error}
        description = self.adapter.describe()
        if adapter_name != description["adapter"]:
            self.last_error = "adapter_identity_mismatch"
            return {"error": self.last_error}
        self.attempt_counter += 1
        attempt = {
            "request_digest": self.job["request_digest"],
            "attempt_id": f"attempt-{self.attempt_counter:03d}",
            "lease_id": lease_id,
            "capability_snapshot_digest": digest(description),
            "limits": deepcopy(limits or {}),
            "execution_started": False,
        }
        if conformance_scenario is not None:
            attempt["conformance_scenario"] = conformance_scenario
        self.job["attempts"].append(deepcopy(attempt))
        self.job["current_attempt"] = attempt
        self._transition("leased", "lease_acquired", "controller", {"binding_digest": digest(attempt)})
        return deepcopy(attempt)

    def execution_started(self) -> Dict[str, Any]:
        if self.job["state"] != "leased":
            self.last_error = "start_state_invalid"
            return {"error": self.last_error}
        self._transition("dispatching", "dispatch_requested", "controller")
        response = self.adapter.start(deepcopy(self.job["current_attempt"]))
        if response["status"] == "rejected":
            self._terminal("rejected", "adapter_rejected", response, "executor")
            return response
        if response.get("execution_started"):
            active_attempt_id = self._attempt_id()
            if response.get("attempt_id") != active_attempt_id:
                mismatch = {
                    "status": "rejected",
                    "execution_started": False,
                    "code": "adapter_start_attempt_mismatch",
                    "attempt_id": response.get("attempt_id"),
                }
                self._terminal("rejected", "adapter_start_binding_mismatch", mismatch, "executor")
                return mismatch
            self.job["current_attempt"]["execution_started"] = True
            self.job["attempts"][-1]["execution_started"] = True
            self._transition("running", "execution_started", "executor")
        return response

    def lease_expired(self, attempt_id: str) -> None:
        if not self._accept_attempt_evidence(attempt_id, "lease_expiry", "controller"):
            return
        crossed = bool(self.job["current_attempt"].get("execution_started"))
        if crossed:
            self._transition("outcome_unknown", "lease_expired_after_boundary", "controller")
        else:
            self._transition("accepted", "lease_expired_before_boundary", "controller")
            self.new_attempt_allowed = True

    def transport_lost(self, attempt_id: str) -> None:
        if not self._accept_attempt_evidence(attempt_id, "transport_loss", "controller"):
            return
        crossed = bool(self.job.get("current_attempt") and self.job["current_attempt"].get("execution_started"))
        if crossed:
            self._transition("outcome_unknown", "transport_lost_after_boundary", "controller")
        else:
            self._transition("accepted", "transport_lost_before_boundary", "controller")
            self.new_attempt_allowed = True

    def retry(self) -> Dict[str, Any]:
        if self.job["state"] == "outcome_unknown":
            self.retry_error = "retry_forbidden_outcome_unknown"
            self._diagnostic(self.retry_error)
            return {"error": self.retry_error}
        if self.job["state"] != "accepted":
            self.retry_error = "retry_state_invalid"
            return {"error": self.retry_error}
        return {"status": "allowed"}

    def cancel_requested(self) -> Dict[str, Any]:
        if self.job["state"] not in {"leased", "dispatching", "running"}:
            self.last_error = "cancel_state_invalid"
            return {"error": self.last_error}
        self._transition("cancel_requested", "cancel_requested", "controller")
        attempt_id = self._attempt_id()
        return self.adapter.cancel(attempt_id) if attempt_id else {"status": "unsupported"}

    def cancel_ack(self, attempt_id: str) -> None:
        if not self._accept_attempt_evidence(attempt_id, "cancel_ack", "executor"):
            return
        if self.job["state"] in TERMINAL_STATES:
            self._diagnostic("cancel_ack_quarantined", "executor")
            return
        if self.job["state"] != "cancel_requested":
            self.last_error = "cancel_ack_state_invalid"
            return
        self._terminal("cancelled", "cancel_acknowledged", None, "executor")

    def complete(self, result: Dict[str, Any], attempt_id: str) -> None:
        if not self._accept_attempt_evidence(
            attempt_id,
            "completion_evidence",
            "executor",
            {"result_digest": digest(result)},
        ):
            return
        if self.job["state"] in TERMINAL_STATES:
            self._diagnostic("result_quarantined", "executor", result)
            return
        if self.job["state"] not in {"running", "cancel_requested", "outcome_unknown"}:
            self.last_error = "complete_state_invalid"
            return
        self._terminal("succeeded", "completion_evidence", result, "executor")

    def fail(self, error: Dict[str, Any], attempt_id: str) -> None:
        if not self._accept_attempt_evidence(
            attempt_id,
            "failure_evidence",
            "executor",
            {"error_digest": digest(error)},
        ):
            return
        self._terminal("failed", "failure_evidence", error, "executor")

    def request_expired(self) -> None:
        if self.job["state"] in TERMINAL_STATES:
            self._diagnostic("request_expiry_quarantined")
        elif bool(
            self.job.get("current_attempt")
            and self.job["current_attempt"].get("execution_started")
        ):
            self._transition("outcome_unknown", "request_expired_after_boundary", "controller")
        else:
            self._terminal("expired", "request_expired_before_boundary", None, "controller")

    def dead_letter(self) -> None:
        if self.job["state"] != "outcome_unknown":
            self.last_error = "dead_letter_state_invalid"
            return
        self._terminal("dead_lettered", "explicit_dead_letter", None, "controller")

    def record_fact(self, fact: Dict[str, Any]) -> Dict[str, Any]:
        error = validate_fact(fact)
        if error:
            self.last_error = error
            self._diagnostic(error, "controller", {"fact_digest": digest(fact)})
            return {"error": error}
        if (
            fact["scope"] in {"executor", "sandbox"}
            and fact.get("attempt_id") != self._attempt_id()
        ):
            self.last_error = "fact_attempt_stale"
            self._diagnostic(
                self.last_error,
                "controller",
                {
                    "fact_digest": digest(fact),
                    "presented_attempt_id": fact.get("attempt_id"),
                    "active_attempt_id": self._attempt_id(),
                },
            )
            return {"error": self.last_error}
        copied = deepcopy(fact)
        self.accepted_facts.append(copied)
        self.job["facts"].append(copied)
        state = self.job["state"]
        self._emit(state, state, "fact_recorded", fact["scope"], {"fact_digest": digest(fact)})
        return {"status": "accepted"}

    def cleanup(self) -> Dict[str, Any]:
        if self.job["state"] not in TERMINAL_STATES:
            self.last_error = "cleanup_state_invalid"
            return {"error": self.last_error}
        attempt_id = self._attempt_id()
        response = self.adapter.cleanup(attempt_id) if attempt_id else {"status": "unknown"}
        self.job["request_body"] = None
        self.job["result_body"] = None
        self.job["facts"] = []
        self.job["retention"] = "tombstoned"
        state = self.job["state"]
        self._emit(state, state, "cleanup_tombstoned", "controller", response)
        return response

    def apply_action(self, action: Dict[str, Any]) -> Any:
        op = action["op"]
        if op == "submit":
            return self.submit(action["key"], action["request"])
        if op == "lease":
            return self.lease(action["lease"], action["adapter"], action.get("limits"))
        if op == "execution_started":
            return self.execution_started()
        if op == "lease_expired":
            return self.lease_expired(action["attempt_id"])
        if op == "transport_lost":
            return self.transport_lost(action["attempt_id"])
        if op == "retry":
            return self.retry()
        if op == "cancel_requested":
            return self.cancel_requested()
        if op == "cancel_ack":
            return self.cancel_ack(action["attempt_id"])
        if op == "complete":
            return self.complete(action["result"], action["attempt_id"])
        if op == "request_expired":
            return self.request_expired()
        if op == "record_fact":
            return self.record_fact(action["fact"])
        if op == "cleanup":
            return self.cleanup()
        if op == "dead_letter":
            return self.dead_letter()
        raise ValueError(f"operation_unsupported:{op}")

    def observed(self) -> Dict[str, Any]:
        job = self.job
        return {
            "adapter_start_count": self.adapter.start_count,
            "same_job": len(self.submit_job_ids) >= 2 and len(set(self.submit_job_ids)) == 1,
            "final_state": job["state"],
            "error": self.last_error,
            "retry_error": self.retry_error,
            "late_event": self.last_late_event,
            "new_attempt_allowed": self.new_attempt_allowed,
            "accepted_fact_count": len(self.accepted_facts),
            "fact_error": self.last_error if self.last_error and self.last_error.startswith("fact_") else None,
            "retention": job["retention"],
            "bodies_removed": job["request_body"] is None and job["result_body"] is None,
        }
