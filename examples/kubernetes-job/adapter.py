#!/usr/bin/env python3
"""OCOR v0.1 adapter backed by real Kubernetes Jobs through kubectl."""

from __future__ import annotations

import argparse
import hashlib
import json
import shlex
import subprocess
import sys
import time
import uuid
from typing import Any


PROTOCOL_VERSION = "0.1"
ADAPTER_NAME = "ocor-kubernetes-job/0.1"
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


class KubectlError(RuntimeError):
    """A bounded kubectl invocation failure."""


class Kubectl:
    def __init__(self, command: str, namespace: str, timeout: float) -> None:
        self.argv = shlex.split(command)
        if not self.argv:
            raise ValueError("kubectl-command-empty")
        self.namespace = namespace
        self.timeout = timeout

    def run(
        self,
        args: list[str],
        *,
        input_text: str | None = None,
        check: bool = True,
    ) -> subprocess.CompletedProcess[str]:
        completed = subprocess.run(
            [*self.argv, *args],
            input=input_text,
            capture_output=True,
            text=True,
            timeout=self.timeout,
            check=False,
        )
        if check and completed.returncode != 0:
            detail = (completed.stderr or completed.stdout).strip()[:240]
            raise KubectlError(f"kubectl-exit-{completed.returncode}:{detail}")
        return completed

    def apply(self, manifest: dict[str, Any]) -> dict[str, Any]:
        completed = self.run(
            ["-n", self.namespace, "apply", "-f", "-", "-o", "json"],
            input_text=json.dumps(manifest),
        )
        return json.loads(completed.stdout)

    def get(self, kind: str, *, name: str | None = None, selector: str | None = None) -> Any:
        args = ["-n", self.namespace, "get", kind]
        if name:
            args.append(name)
        if selector:
            args.extend(["-l", selector])
        args.extend(["-o", "json"])
        completed = self.run(args, check=False)
        if completed.returncode != 0:
            detail = (completed.stderr or completed.stdout).lower()
            if "notfound" in detail or "not found" in detail:
                return None
            raise KubectlError(f"kubectl-get-exit-{completed.returncode}:{detail[:240]}")
        return json.loads(completed.stdout)

    def delete_job(self, name: str, *, orphan: bool = False) -> None:
        args = [
            "-n",
            self.namespace,
            "delete",
            "job",
            name,
            "--ignore-not-found=true",
            "--wait=true",
        ]
        if orphan:
            args.append("--cascade=orphan")
        self.run(args)

    def delete_pods(self, selector: str) -> None:
        self.run(
            [
                "-n",
                self.namespace,
                "delete",
                "pod",
                "-l",
                selector,
                "--ignore-not-found=true",
                "--wait=true",
            ]
        )


class KubernetesJobAdapter:
    """Translate the five-command OCOR surface to Kubernetes Job operations."""

    def __init__(
        self,
        kubectl_command: str,
        namespace: str,
        image: str,
        poll_timeout: float,
        poll_interval: float,
    ) -> None:
        self.kubectl = Kubectl(kubectl_command, namespace, poll_timeout + 15)
        self.namespace = namespace
        self.image = image
        self.poll_timeout = poll_timeout
        self.poll_interval = poll_interval
        self.instance_id = uuid.uuid4().hex[:8]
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
        try:
            result = getattr(self, f"handle_{command}")(payload)
        except (ValueError, KubectlError, subprocess.TimeoutExpired) as exc:
            return {
                "id": request_id,
                "ok": False,
                "error": self._error(str(exc)[:240]),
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
                "executor": "kubernetes-job",
            },
        }

    @staticmethod
    def _job_command(scenario: str) -> list[str]:
        commands = {
            "success_fact": ["sh", "-c", "echo success"],
            "typed_failure": ["sh", "-c", "echo deterministic-failure >&2; exit 23"],
            "cancel_late_success": ["sh", "-c", "sleep 3; echo late-success"],
            "deferred_success": ["sh", "-c", "sleep 1; echo deferred-success"],
            "reconcile_success": ["sh", "-c", "sleep 1; echo reconcile-success"],
        }
        return commands[scenario]

    def _manifest(self, attempt: dict[str, Any], name: str, label: str) -> dict[str, Any]:
        scenario = attempt["conformance_scenario"]
        labels = {
            "app.kubernetes.io/name": "ocor-conformance",
            "ocor-attempt": label,
            "ocor-instance": self.instance_id,
        }
        return {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {
                "name": name,
                "namespace": self.namespace,
                "labels": labels,
                "annotations": {
                    "ocor.dev/attempt-id": attempt["attempt_id"],
                    "ocor.dev/request-digest": attempt["request_digest"],
                    "ocor.dev/scenario": scenario,
                },
            },
            "spec": {
                "backoffLimit": 0,
                "template": {
                    "metadata": {"labels": labels},
                    "spec": {
                        "restartPolicy": "Never",
                        "containers": [
                            {
                                "name": "work",
                                "image": self.image,
                                "command": self._job_command(scenario),
                            }
                        ],
                    },
                },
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
        if attempt_id in self.attempts:
            state = self.attempts[attempt_id]
            result: dict[str, Any] = {
                "status": "accepted",
                "execution_started": state["execution_started"],
                "replay": True,
            }
            if state["execution_started"]:
                result["attempt_id"] = attempt_id
            return result

        label = hashlib.sha256(
            f"{attempt_id}:{attempt['request_digest']}".encode("utf-8")
        ).hexdigest()[:16]
        name = f"ocor-{self.instance_id}-{label}"
        job = self.kubectl.apply(self._manifest(attempt, name, label))
        execution_started = scenario != "deferred_success"
        self.attempts[attempt_id] = {
            "attempt_id": attempt_id,
            "scenario": scenario,
            "job_name": name,
            "job_uid": job.get("metadata", {}).get("uid"),
            "label": label,
            "selector": f"ocor-attempt={label}",
            "execution_started": execution_started,
            "cancel_acknowledged": False,
        }
        result = {"status": "accepted", "execution_started": execution_started}
        if execution_started:
            result["attempt_id"] = attempt_id
        return result

    def _pod(self, state: dict[str, Any]) -> dict[str, Any] | None:
        listing = self.kubectl.get("pods", selector=state["selector"])
        if not isinstance(listing, dict):
            return None
        items = listing.get("items", [])
        if not items:
            return None
        return sorted(
            items,
            key=lambda item: item.get("metadata", {}).get("creationTimestamp", ""),
        )[-1]

    def _success(self, state: dict[str, Any], pod: dict[str, Any] | None) -> dict[str, Any]:
        attempt_id = state["attempt_id"]
        pod_metadata = (pod or {}).get("metadata", {})
        facts: list[dict[str, Any]] = []
        if state["scenario"] == "success_fact":
            facts.append(
                {
                    "name": "executor.kind",
                    "scope": "executor",
                    "value": "kubernetes-job",
                    "producer": ADAPTER_NAME,
                    "observed_at": pod_metadata.get("creationTimestamp", "unknown"),
                    "method": "kubectl-get",
                    "attempt_id": attempt_id,
                }
            )
        return {
            "status": "succeeded",
            "facts": facts,
            "attempt_id": attempt_id,
            "result": {
                "executor": "kubernetes-job",
                "namespace": self.namespace,
                "job_name": state["job_name"],
                "job_uid": state["job_uid"],
                "pod_uid": pod_metadata.get("uid"),
                "scenario": state["scenario"],
            },
        }

    def _failure(self, state: dict[str, Any]) -> dict[str, Any]:
        return {
            "status": "failed",
            "facts": [],
            "attempt_id": state["attempt_id"],
            "error": {
                "category": "operation",
                "code": "kubernetes-job-failed",
            },
        }

    def handle_poll(self, payload: dict[str, Any]) -> dict[str, Any]:
        attempt_id = payload.get("attempt_id")
        if not isinstance(attempt_id, str) or not attempt_id:
            raise ValueError("invalid-attempt-id")
        state = self.attempts.get(attempt_id)
        if state is None:
            return {"status": "unknown", "facts": []}

        deadline = time.monotonic() + self.poll_timeout
        while True:
            pod = self._pod(state)
            if pod is not None:
                phase = pod.get("status", {}).get("phase")
                if phase == "Succeeded":
                    return self._success(state, pod)
                if phase == "Failed":
                    return self._failure(state)

            job = self.kubectl.get("job", name=state["job_name"])
            if isinstance(job, dict):
                status = job.get("status", {})
                if status.get("succeeded", 0):
                    return self._success(state, pod)
                if status.get("failed", 0):
                    return self._failure(state)
            elif pod is None:
                return {"status": "unknown", "facts": []}

            if time.monotonic() >= deadline:
                return {"status": "running", "facts": []}
            time.sleep(self.poll_interval)

    def _wait_for_pod(self, state: dict[str, Any], timeout: float = 30.0) -> None:
        deadline = time.monotonic() + timeout
        while self._pod(state) is None:
            if time.monotonic() >= deadline:
                raise KubectlError("pod-not-created-before-cancel")
            time.sleep(self.poll_interval)

    def handle_cancel(self, payload: dict[str, Any]) -> dict[str, Any]:
        attempt_id = payload.get("attempt_id")
        if not isinstance(attempt_id, str) or not attempt_id:
            raise ValueError("invalid-attempt-id")
        state = self.attempts.get(attempt_id)
        if state is None:
            return {"status": "unsupported"}
        if state["cancel_acknowledged"]:
            return {"status": "accepted", "attempt_id": attempt_id}

        # Orphaning preserves a Pod that may complete after the Job-level cancel
        # acknowledgement. That gives the conformance flow genuine late executor
        # evidence to quarantine instead of fabricating a completion in memory.
        self._wait_for_pod(state)
        self.kubectl.delete_job(state["job_name"], orphan=True)
        state["cancel_acknowledged"] = True
        return {"status": "accepted", "attempt_id": attempt_id}

    def handle_cleanup(self, payload: dict[str, Any]) -> dict[str, Any]:
        attempt_id = payload.get("attempt_id")
        if not isinstance(attempt_id, str) or not attempt_id:
            raise ValueError("invalid-attempt-id")
        state = self.attempts.pop(attempt_id, None)
        if state is None:
            return {"status": "already-clean"}
        self.kubectl.delete_job(state["job_name"])
        self.kubectl.delete_pods(state["selector"])
        return {"status": "cleaned"}

    def close(self) -> None:
        for attempt_id in list(self.attempts):
            try:
                self.handle_cleanup({"attempt_id": attempt_id})
            except Exception:
                pass


def serve(adapter: KubernetesJobAdapter) -> int:
    try:
        for line in sys.stdin:
            try:
                response = adapter.dispatch(json.loads(line))
            except json.JSONDecodeError:
                response = {
                    "id": None,
                    "ok": False,
                    "error": {"name": "invalid-json"},
                }
            sys.stdout.write(json.dumps(response, separators=(",", ":")) + "\n")
            sys.stdout.flush()
    finally:
        adapter.close()
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kubectl-command", default="kubectl")
    parser.add_argument("--namespace", default="ocor-conformance")
    parser.add_argument("--image", default="busybox:1.36.1")
    parser.add_argument("--poll-timeout", type=float, default=90.0)
    parser.add_argument("--poll-interval", type=float, default=0.25)
    args = parser.parse_args()
    return serve(
        KubernetesJobAdapter(
            args.kubectl_command,
            args.namespace,
            args.image,
            args.poll_timeout,
            args.poll_interval,
        )
    )


if __name__ == "__main__":
    raise SystemExit(main())
