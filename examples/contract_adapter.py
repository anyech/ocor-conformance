#!/usr/bin/env python3
"""Minimal standard-library OCOR v0.1 JSON-lines adapter example."""

from __future__ import annotations

import json
import sys
from typing import Any


PROTOCOL_VERSION = "0.1"
ADAPTER_NAME = "contract-only-consumer-example"
ADAPTER_VERSION = "0.1.0"
COMMANDS = ["describe", "start", "poll", "cancel", "cleanup"]
SCENARIOS = [
    "success_fact",
    "typed_failure",
    "cancel_late_success",
    "deferred_success",
    "reconcile_success",
]
ATTEMPT_FIELDS = [
    "request_digest",
    "attempt_id",
    "lease_id",
    "capability_snapshot_digest",
    "limits",
    "conformance_scenario",
]


class Adapter:
    """In-memory deterministic implementation of the five-command surface."""

    def __init__(self) -> None:
        self.attempts: dict[str, dict[str, Any]] = {}

    @staticmethod
    def _error(name: str) -> dict[str, Any]:
        return {"name": name}

    def dispatch(self, request: Any) -> dict[str, Any]:
        if not isinstance(request, dict):
            return {"id": None, "ok": False, "error": self._error("invalid-request")}

        request_id = request.get("id")
        if request.get("protocol_version") != PROTOCOL_VERSION:
            return {
                "id": request_id,
                "ok": False,
                "error": self._error("unsupported-protocol-version"),
            }

        command = request.get("command")
        payload = request.get("payload")
        if command not in COMMANDS:
            return {
                "id": request_id,
                "ok": False,
                "error": self._error("unsupported-command"),
            }
        if not isinstance(payload, dict):
            return {
                "id": request_id,
                "ok": False,
                "error": self._error("invalid-payload"),
            }

        handler = getattr(self, f"handle_{command}")
        try:
            result = handler(payload)
        except ValueError as exc:
            return {
                "id": request_id,
                "ok": False,
                "error": self._error(str(exc)),
            }
        return {"id": request_id, "ok": True, "result": result}

    def handle_describe(self, payload: dict[str, Any]) -> dict[str, Any]:
        del payload
        return {
            "protocol_version": PROTOCOL_VERSION,
            "adapter": ADAPTER_NAME,
            "version": ADAPTER_VERSION,
            "capabilities": {
                "commands": COMMANDS,
                "conformance_scenarios": SCENARIOS,
            },
        }

    def handle_start(self, payload: dict[str, Any]) -> dict[str, Any]:
        attempt = payload.get("attempt")
        if not isinstance(attempt, dict):
            raise ValueError("invalid-attempt")
        if any(field not in attempt for field in ATTEMPT_FIELDS):
            raise ValueError("incomplete-attempt-binding")

        attempt_id = attempt["attempt_id"]
        scenario = attempt["conformance_scenario"]
        if not isinstance(attempt_id, str) or not attempt_id:
            raise ValueError("invalid-attempt-id")
        if scenario not in SCENARIOS:
            return {"status": "rejected", "execution_started": False}

        execution_started = scenario != "deferred_success"
        self.attempts[attempt_id] = {
            "scenario": scenario,
            "cancel_acknowledged": False,
            "terminal": False,
        }
        result: dict[str, Any] = {
            "status": "accepted",
            "execution_started": execution_started,
        }
        if execution_started:
            result["attempt_id"] = attempt_id
        return result

    def handle_poll(self, payload: dict[str, Any]) -> dict[str, Any]:
        attempt_id = payload.get("attempt_id")
        if not isinstance(attempt_id, str) or not attempt_id:
            raise ValueError("invalid-attempt-id")
        state = self.attempts.get(attempt_id)
        if state is None:
            return {"status": "unknown", "facts": []}

        scenario = state["scenario"]
        if scenario == "cancel_late_success" and not state["cancel_acknowledged"]:
            return {"status": "running", "facts": []}

        state["terminal"] = True
        if scenario == "typed_failure":
            return {
                "status": "failed",
                "facts": [],
                "attempt_id": attempt_id,
                "error": {
                    "category": "operation",
                    "code": "deterministic-failure",
                },
            }

        facts: list[dict[str, Any]] = []
        if scenario == "success_fact":
            facts.append(
                {
                    "name": "deterministic-sandbox-fact",
                    "scope": "sandbox",
                    "value": True,
                    "producer": ADAPTER_NAME,
                    "observed_at": "2000-01-01T00:00:00Z",
                    "method": "conformance-scenario",
                    "attempt_id": attempt_id,
                }
            )
        return {
            "status": "succeeded",
            "facts": facts,
            "attempt_id": attempt_id,
            "result": {"scenario": scenario},
        }

    def handle_cancel(self, payload: dict[str, Any]) -> dict[str, Any]:
        attempt_id = payload.get("attempt_id")
        if not isinstance(attempt_id, str) or not attempt_id:
            raise ValueError("invalid-attempt-id")
        state = self.attempts.get(attempt_id)
        if state is None:
            return {"status": "unsupported"}
        if state["terminal"]:
            return {"status": "already-terminal"}
        state["cancel_acknowledged"] = True
        return {"status": "accepted", "attempt_id": attempt_id}

    def handle_cleanup(self, payload: dict[str, Any]) -> dict[str, Any]:
        attempt_id = payload.get("attempt_id")
        if not isinstance(attempt_id, str) or not attempt_id:
            raise ValueError("invalid-attempt-id")
        if attempt_id not in self.attempts:
            return {"status": "already-clean"}
        del self.attempts[attempt_id]
        return {"status": "cleaned"}


def main() -> int:
    adapter = Adapter()
    for line in sys.stdin:
        try:
            request = json.loads(line)
            response = adapter.dispatch(request)
        except json.JSONDecodeError:
            response = {
                "id": None,
                "ok": False,
                "error": {"name": "invalid-json"},
            }
        sys.stdout.write(json.dumps(response, separators=(",", ":")) + "\n")
        sys.stdout.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
