#!/usr/bin/env python3
"""Run the Kubernetes Job adapter against an isolated disposable k3s container."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

from ocor_conformance.runner import run_conformance


DEFAULT_K3S_IMAGE = "rancher/k3s:v1.35.5-k3s1"


def run(argv: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        argv,
        capture_output=True,
        text=True,
        check=check,
    )


def wait_ready(container: str, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    last_detail = ""
    while time.monotonic() < deadline:
        probe = run(
            ["docker", "exec", container, "kubectl", "get", "--raw=/readyz"],
            check=False,
        )
        if probe.returncode == 0 and probe.stdout.strip() == "ok":
            return
        last_detail = (probe.stderr or probe.stdout).strip()[-240:]
        time.sleep(1)
    raise RuntimeError(f"k3s-not-ready:{last_detail}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--k3s-image", default=DEFAULT_K3S_IMAGE)
    parser.add_argument("--job-image", default="busybox:1.36.1")
    parser.add_argument("--ready-timeout", type=float, default=120.0)
    args = parser.parse_args()

    if shutil.which("docker") is None:
        raise SystemExit("docker is required")

    container = f"ocor-k3s-{os.getpid()}"
    namespace = "ocor-conformance"
    adapter = Path(__file__).with_name("adapter.py").resolve()
    try:
        run(
            [
                "docker",
                "run",
                "--detach",
                "--privileged",
                "--name",
                container,
                "--hostname",
                container,
                args.k3s_image,
                "server",
                "--disable=traefik",
                "--disable=servicelb",
                "--write-kubeconfig-mode=644",
            ]
        )
        wait_ready(container, args.ready_timeout)
        run(["docker", "exec", container, "kubectl", "create", "namespace", namespace])

        adapter_argv = [
            sys.executable,
            str(adapter),
            "--kubectl-command",
            f"docker exec -i {container} kubectl",
            "--namespace",
            namespace,
            "--image",
            args.job_image,
            "--poll-timeout",
            "90",
        ]
        result = run_conformance(adapter_argv)
        print(json.dumps(result, sort_keys=True, indent=2))
        return 0 if result["pass"] else 1
    finally:
        run(["docker", "rm", "--force", container], check=False)


if __name__ == "__main__":
    raise SystemExit(main())
