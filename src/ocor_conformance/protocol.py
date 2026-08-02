"""Protocol constants and dependency-free response validation."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any, Dict


PROTOCOL_VERSION = "0.1"
REPORT_SCHEMA_VERSION = "ocor-conformance-report.v0.1"
COMMANDS = ("describe", "start", "poll", "cancel", "cleanup")
POLL_STATUSES = {"running", "succeeded", "failed", "cancelled", "unknown"}
TERMINAL_POLL_STATUSES = {"succeeded", "failed", "cancelled"}


def canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def digest(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


@dataclass
class ProtocolViolation(Exception):
    command: str
    rule: str
    expected: str
    observed: Any

    def __str__(self) -> str:
        return f"{self.command}:{self.rule}: expected {self.expected}; observed {self.observed!r}"

    def diagnostic(self, flow: str) -> Dict[str, Any]:
        return {
            "category": "protocol",
            "code": "adapter_contract_violation",
            "flow": flow,
            "command": self.command,
            "rule_or_field": self.rule,
            "expected": self.expected,
            "observed": self.observed,
        }


def require(condition: bool, command: str, rule: str, expected: str, observed: Any) -> None:
    if not condition:
        raise ProtocolViolation(command, rule, expected, observed)


def validate_result(command: str, result: Any) -> Dict[str, Any]:
    require(isinstance(result, dict), command, "result", "object", type(result).__name__)
    assert isinstance(result, dict)
    if command == "describe":
        require(
            result.get("protocol_version") == PROTOCOL_VERSION,
            command,
            "protocol_version",
            PROTOCOL_VERSION,
            result.get("protocol_version", "missing"),
        )
        capabilities = result.get("capabilities")
        require(isinstance(capabilities, dict), command, "capabilities", "object", capabilities)
        advertised = capabilities.get("commands") if isinstance(capabilities, dict) else None
        require(
            isinstance(advertised, list) and all(item in advertised for item in COMMANDS),
            command,
            "capabilities.commands",
            f"list containing {list(COMMANDS)}",
            advertised,
        )
        require(isinstance(result.get("adapter"), str), command, "adapter", "string", result.get("adapter"))
    elif command == "start":
        require(result.get("status") in {"accepted", "rejected"}, command, "status", "accepted|rejected", result.get("status"))
        require(isinstance(result.get("execution_started"), bool), command, "execution_started", "boolean", result.get("execution_started"))
        if result.get("execution_started"):
            require(bool(result.get("attempt_id")), command, "attempt_id", "active attempt binding", result.get("attempt_id", "missing"))
    elif command == "poll":
        status = result.get("status")
        require(status in POLL_STATUSES, command, "status", "running|succeeded|failed|cancelled|unknown", status)
        require(isinstance(result.get("facts", []), list), command, "facts", "array", result.get("facts"))
        if status in TERMINAL_POLL_STATUSES:
            require(bool(result.get("attempt_id")), command, "attempt_id", "required terminal evidence binding", result.get("attempt_id", "missing"))
        if status == "succeeded":
            require(isinstance(result.get("result"), dict), command, "result", "object for succeeded", result.get("result"))
        if status == "failed":
            error = result.get("error")
            require(isinstance(error, dict), command, "error", "typed error object", error)
            if isinstance(error, dict):
                require(error.get("category") in {"protocol", "transport", "operation"}, command, "error.category", "protocol|transport|operation", error.get("category"))
                require(isinstance(error.get("code"), str), command, "error.code", "string", error.get("code"))
    elif command == "cancel":
        require(result.get("status") in {"accepted", "already-terminal", "unsupported"}, command, "status", "accepted|already-terminal|unsupported", result.get("status"))
        if result.get("status") == "accepted":
            require(bool(result.get("attempt_id")), command, "attempt_id", "cancel acknowledgement binding", result.get("attempt_id", "missing"))
    elif command == "cleanup":
        require(result.get("status") in {"cleaned", "already-clean", "unknown"}, command, "status", "cleaned|already-clean|unknown", result.get("status"))
    else:
        raise ProtocolViolation(command, "command", f"one of {list(COMMANDS)}", command)
    return result
