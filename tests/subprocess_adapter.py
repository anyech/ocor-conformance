"""Client for the independent JSON-lines toy adapter process."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict


class SubprocessToyAdapter:
    def __init__(self, worker_path: Path | None = None) -> None:
        self.worker_path = worker_path or Path(__file__).with_name("jsonl_worker.py")
        self.process = subprocess.Popen(
            [sys.executable, str(self.worker_path)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        self.request_id = 0
        self.start_count = 0

    def _call(self, command: str, payload: Dict[str, Any] | None = None) -> Dict[str, Any]:
        if self.process.stdin is None or self.process.stdout is None:
            raise RuntimeError("adapter_pipe_unavailable")
        self.request_id += 1
        request = {
            "id": self.request_id,
            "command": command,
            "payload": payload or {},
        }
        self.process.stdin.write(json.dumps(request, sort_keys=True) + "\n")
        self.process.stdin.flush()
        line = self.process.stdout.readline()
        if not line:
            stderr = ""
            if self.process.stderr is not None:
                stderr = self.process.stderr.read(400)
            raise RuntimeError(f"adapter_process_ended:{stderr}")
        response = json.loads(line)
        if response.get("id") != self.request_id:
            raise RuntimeError("adapter_response_id_mismatch")
        if not response.get("ok"):
            raise RuntimeError(f"adapter_error:{response.get('error', 'unknown')}")
        result = response.get("result")
        if not isinstance(result, dict):
            raise RuntimeError("adapter_result_invalid")
        return result

    def describe(self) -> Dict[str, Any]:
        return self._call("describe")

    def start(self, attempt: Dict[str, Any]) -> Dict[str, Any]:
        result = self._call("start", {"attempt": attempt})
        if result.get("status") == "accepted" and not result.get("replay"):
            self.start_count += 1
        return result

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

    def __enter__(self) -> "SubprocessToyAdapter":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()
