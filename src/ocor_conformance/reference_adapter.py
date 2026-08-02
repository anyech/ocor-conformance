"""Deterministic reference adapter for the four v0.1 causal flows."""

from __future__ import annotations

import json
import sys
from copy import deepcopy
from typing import Any, Dict

from .protocol import COMMANDS, PROTOCOL_VERSION


SCENARIOS = (
    "success_fact",
    "typed_failure",
    "cancel_late_success",
    "deferred_success",
    "reconcile_success",
)


class ReferenceAdapter:
    def __init__(self) -> None:
        self.runs: Dict[str, Dict[str, Any]] = {}
        self.cleaned: set[str] = set()

    def describe(self) -> Dict[str, Any]:
        return {
            "protocol_version": PROTOCOL_VERSION,
            "adapter": "ocor-reference/0.1",
            "version": "0.1",
            "capabilities": {
                "commands": list(COMMANDS),
                "conformance_scenarios": list(SCENARIOS),
            },
        }

    def start(self, attempt: Dict[str, Any]) -> Dict[str, Any]:
        required = {
            "request_digest",
            "attempt_id",
            "lease_id",
            "capability_snapshot_digest",
            "limits",
            "conformance_scenario",
        }
        if not required.issubset(attempt):
            return {
                "status": "rejected",
                "execution_started": False,
                "code": "attempt_binding_missing",
            }
        attempt_id = attempt["attempt_id"]
        if attempt_id in self.runs:
            run = self.runs[attempt_id]
            return {
                "status": "accepted",
                "execution_started": run["execution_started"],
                "attempt_id": attempt_id,
                "replay": True,
            }
        scenario = attempt["conformance_scenario"]
        if scenario not in SCENARIOS:
            return {
                "status": "rejected",
                "execution_started": False,
                "code": "scenario_unsupported",
            }
        execution_started = scenario != "deferred_success"
        self.runs[attempt_id] = {
            "attempt": deepcopy(attempt),
            "scenario": scenario,
            "execution_started": execution_started,
            "cancelled": False,
        }
        return {
            "status": "accepted",
            "execution_started": execution_started,
            "attempt_id": attempt_id,
        }

    def poll(self, attempt_id: str) -> Dict[str, Any]:
        run = self.runs.get(attempt_id)
        if run is None:
            return {"status": "unknown", "facts": []}
        scenario = run["scenario"]
        if scenario == "success_fact":
            return {
                "status": "succeeded",
                "attempt_id": attempt_id,
                "result": {"value": "ok"},
                "facts": [
                    {
                        "name": "runtime.os_family",
                        "scope": "sandbox",
                        "value": "synthetic-os",
                        "producer": "ocor-reference/0.1",
                        "observed_at": "synthetic-time",
                        "method": "adapter-poll",
                        "attempt_id": attempt_id,
                    }
                ],
            }
        if scenario == "typed_failure":
            return {
                "status": "failed",
                "attempt_id": attempt_id,
                "error": {
                    "category": "operation",
                    "code": "synthetic_failure",
                    "stderr_excerpt": "",
                },
                "facts": [],
            }
        if scenario in {"cancel_late_success", "deferred_success", "reconcile_success"}:
            return {
                "status": "succeeded",
                "attempt_id": attempt_id,
                "result": {"scenario": scenario},
                "facts": [],
            }
        return {"status": "running", "facts": []}

    def cancel(self, attempt_id: str) -> Dict[str, Any]:
        run = self.runs.get(attempt_id)
        if run is None:
            return {"status": "unsupported"}
        run["cancelled"] = True
        return {"status": "accepted", "attempt_id": attempt_id}

    def cleanup(self, attempt_id: str) -> Dict[str, Any]:
        if attempt_id in self.cleaned:
            return {"status": "already-clean"}
        if attempt_id not in self.runs:
            return {"status": "unknown"}
        self.cleaned.add(attempt_id)
        self.runs.pop(attempt_id, None)
        return {"status": "cleaned"}

    def dispatch(self, command: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        if command == "describe":
            return self.describe()
        if command == "start":
            return self.start(payload["attempt"])
        if command == "poll":
            return self.poll(payload["attempt_id"])
        if command == "cancel":
            return self.cancel(payload["attempt_id"])
        if command == "cleanup":
            return self.cleanup(payload["attempt_id"])
        raise ValueError(f"command_unsupported:{command}")


def serve(adapter: ReferenceAdapter) -> None:
    for line in sys.stdin:
        request: Dict[str, Any] | None = None
        try:
            request = json.loads(line)
            if request.get("protocol_version") != PROTOCOL_VERSION:
                raise ValueError("protocol_version_unsupported")
            result = adapter.dispatch(request["command"], request.get("payload", {}))
            response = {"id": request["id"], "ok": True, "result": result}
        except Exception as exc:
            response = {
                "id": request.get("id") if isinstance(request, dict) else None,
                "ok": False,
                "error": type(exc).__name__,
            }
        print(json.dumps(response, sort_keys=True), flush=True)


def main() -> None:
    serve(ReferenceAdapter())


if __name__ == "__main__":
    main()
