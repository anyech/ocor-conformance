"""JSON-lines subprocess client for the five-command OCOR wire surface."""

from __future__ import annotations

import json
import subprocess
from copy import deepcopy
from typing import Any, Dict, Iterable

from .protocol import PROTOCOL_VERSION, ProtocolViolation, validate_result


class AdapterClient:
    def __init__(self, argv: Iterable[str]) -> None:
        self.argv = list(argv)
        if not self.argv:
            raise ValueError("adapter_command_empty")
        self.process = subprocess.Popen(
            self.argv,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        self.request_id = 0
        self.start_count = 0
        self.commands: list[str] = []
        self._description: Dict[str, Any] | None = None

    def _call(self, command: str, payload: Dict[str, Any] | None = None) -> Dict[str, Any]:
        if self.process.stdin is None or self.process.stdout is None:
            raise RuntimeError("adapter_pipe_unavailable")
        self.request_id += 1
        request = {
            "id": self.request_id,
            "protocol_version": PROTOCOL_VERSION,
            "command": command,
            "payload": payload or {},
        }
        self.commands.append(command)
        self.process.stdin.write(json.dumps(request, sort_keys=True) + "\n")
        self.process.stdin.flush()
        line = self.process.stdout.readline()
        if not line:
            stderr = ""
            if self.process.stderr is not None:
                stderr = self.process.stderr.read(400)
            raise ProtocolViolation(command, "response", "one JSON response line", f"process ended: {stderr[:160]}")
        try:
            response = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ProtocolViolation(command, "response", "valid JSON object", line[:160]) from exc
        if not isinstance(response, dict):
            raise ProtocolViolation(command, "response", "object", type(response).__name__)
        if response.get("id") != self.request_id:
            raise ProtocolViolation(command, "response.id", str(self.request_id), response.get("id"))
        if response.get("ok") is not True:
            raise ProtocolViolation(command, "response.ok", "true", response.get("error", response.get("ok")))
        return validate_result(command, response.get("result"))

    def describe(self) -> Dict[str, Any]:
        if self._description is None:
            self._description = deepcopy(self._call("describe"))
        return deepcopy(self._description)

    def start(self, attempt: Dict[str, Any]) -> Dict[str, Any]:
        response = self._call("start", {"attempt": attempt})
        if response.get("status") == "accepted" and not response.get("replay"):
            self.start_count += 1
        return response

    def poll(self, attempt_id: str) -> Dict[str, Any]:
        return self._call("poll", {"attempt_id": attempt_id})

    def cancel(self, attempt_id: str) -> Dict[str, Any]:
        return self._call("cancel", {"attempt_id": attempt_id})

    def cleanup(self, attempt_id: str) -> Dict[str, Any]:
        return self._call("cleanup", {"attempt_id": attempt_id})

    def close(self) -> None:
        if self.process.poll() is None and self.process.stdin is not None:
            self.process.stdin.close()
        if self.process.poll() is None:
            try:
                self.process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                self.process.terminate()
                self.process.wait(timeout=2)
        for stream in (self.process.stdout, self.process.stderr):
            if stream is not None and not stream.closed:
                stream.close()

    def __enter__(self) -> "AdapterClient":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()
