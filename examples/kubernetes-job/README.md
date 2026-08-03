# Kubernetes Job flagship example

This example maps the OCOR five-command adapter surface to real Kubernetes
`Job` and `Pod` resources through `kubectl`.

```text
OpenClaw or another controller
              │ OCOR JSON Lines
              ▼
examples/kubernetes-job/adapter.py
              │ kubectl
              ▼
Kubernetes Job and Pod on k3s
```

It is intentionally outside `src/ocor_conformance/`: Kubernetes is a reference
executor, not a core dependency.

## Disposable run

Prerequisite: Docker with permission to run privileged containers.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install .
.venv/bin/python examples/kubernetes-job/run_disposable_k3s.py
```

The runner starts an isolated k3s server in a Docker container, creates a
temporary namespace, runs all four conformance flows, prints the normal OCOR
report, and removes the container in `finally`.

The adapter uses real infrastructure semantics:

- `start` creates a Job and stores the controller's `attempt_id` in annotations;
- `poll` reads Job and Pod state and emits typed terminal evidence;
- `cancel` orphans a live Pod while deleting the Job, producing a genuine late
  completion race for the controller to quarantine;
- `cleanup` deletes the retained Job/Pod resources;
- the reconciliation flow runs stale and active Jobs with distinct attempt
  bindings.

## Existing cluster

Create a namespace, then point the adapter at any `kubectl` command that has
access to it:

```bash
kubectl create namespace ocor-conformance
.venv/bin/ocor-conformance --adapter \
  ".venv/bin/python examples/kubernetes-job/adapter.py --namespace ocor-conformance"
```

The example assumes permission to create, get, list, and delete Jobs and Pods
in that namespace. It is a conformance demonstration, not a production RBAC or
multi-tenant deployment recipe.
