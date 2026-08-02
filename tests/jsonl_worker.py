"""Independent standard-library-only JSON-lines toy adapter.

This process implements only the five public adapter commands. It does not
import the lifecycle harness.
"""

from __future__ import annotations

import json
import sys
from copy import deepcopy
from typing import Any, Dict


class WorkerAdapter:
    def __init__(self) -> None:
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
            return {
                "status": "rejected",
                "execution_started": False,
                "code": "attempt_binding_missing",
            }
        attempt_id = attempt["attempt_id"]
        if attempt_id in self.runs:
            return {
                "status": "accepted",
                "execution_started": True,
                "attempt_id": attempt_id,
                "replay": True,
            }
        self.runs[attempt_id] = {
            "status": "running",
            "binding": deepcopy(attempt),
        }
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


def main() -> None:
    adapter = WorkerAdapter()
    for line in sys.stdin:
        request: Dict[str, Any] | None = None
        try:
            request = json.loads(line)
            result = adapter.dispatch(request["command"], request.get("payload", {}))
            response = {"id": request["id"], "ok": True, "result": result}
        except Exception as exc:
            response = {
                "id": request.get("id") if isinstance(request, dict) else None,
                "ok": False,
                "error": type(exc).__name__,
            }
        print(json.dumps(response, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
