# How OCOR relates to popular frameworks and packages

OCOR is easiest to understand as **contract testing for an asynchronous job
handoff**. It sits beside an executor or orchestration framework; it is not a
smaller implementation of one.

## Closest conceptual relatives

### Pact

[Pact](https://github.com/pact-foundation/pact-js) verifies consumer/provider
contracts for HTTP APIs and asynchronous messages. OCOR borrows the executable
contract mindset, but fixes the interaction model to a five-command job
lifecycle and tests causal properties such as attempt binding, terminal
precedence, cancellation races, and stale evidence.

### MCP Conformance

[MCP Conformance](https://github.com/modelcontextprotocol/conformance) drives
clients and servers through protocol scenarios. OCOR plays a similar black-box
role for job adapters: launch a process, exchange protocol messages, and emit a
machine-readable report. The subject is different—job lifecycle evidence rather
than MCP features.

## Execution and workflow systems

### Kubernetes Jobs and k3s

A [Kubernetes Job](https://kubernetes.io/docs/concepts/workloads/controllers/job/)
creates Pods and tracks batch work to completion. k3s packages Kubernetes in a
lightweight distribution. They are execution substrates. An OCOR adapter maps
the contract to Job create/status/delete operations while retaining both the
controller's `attempt_id` and Kubernetes Job/Pod identities.

Use OCOR when a controller needs evidence that this mapping handles retries,
late status, cancellation, and cleanup correctly. Skip OCOR when you call the
Kubernetes API directly and do not expose a reusable adapter boundary.

### Temporal

[Temporal](https://docs.temporal.io/) is a durable execution platform: workflow
history and replay let applications resume through failures. Temporal can own
much more lifecycle state than a thin executor.

OCOR does not replace that durability. It can test a narrow adapter used when an
agent/controller starts or observes a Temporal Workflow. In a fully
Temporal-native application with no separate adapter boundary, OCOR may add no
value.

### Argo Workflows

[Argo Workflows](https://argo-workflows.readthedocs.io/en/latest/) is a
Kubernetes-native workflow engine for multi-step container workflows and DAGs.
Argo owns workflow definitions, scheduling, retries, artifacts, and execution.

OCOR can check the boundary that submits and observes an Argo Workflow. It does
not model the DAG or replace the Argo controller.

### Celery

[Celery](https://docs.celeryq.dev/en/stable/getting-started/introduction.html)
is a distributed task queue built around clients, brokers, and workers. An OCOR
adapter can translate `start` to task submission, `poll` to result state, and
`cancel` to revoke/termination semantics.

Celery still owns delivery and worker execution. OCOR is useful only if you want
the wrapper itself to satisfy a portable lifecycle contract.

### Ray and Dask

[Ray Jobs](https://docs.ray.io/en/latest/cluster/running-applications/job-submission/index.html)
and [Dask distributed](https://distributed.dask.org/en/stable/) submit and manage
distributed computation. They own scheduling, workers, data movement, and
compute execution.

OCOR can sit in front of either system when a controller needs the same adapter
shape across multiple backends. It does not replace their scheduler or data
model.

## Agent orchestration

### LangGraph

[LangGraph](https://docs.langchain.com/oss/python/langgraph/overview) is a
runtime for long-running, stateful agent workflows with durable execution,
streaming, and human-in-the-loop support.

OCOR can be used at a LangGraph node or tool boundary that launches an external
job. LangGraph owns the agent graph and persistence; OCOR checks the external
job adapter. Neither requires the other.

### OpenClaw

OCOR began as the **OpenClaw Offload Runner**. In the flagship use case,
OpenClaw is the controller, the OCOR adapter is the translation boundary, and a
k3s Kubernetes Job is the executor:

```text
OpenClaw job intent
        │
        ▼
OCOR start / poll / cancel / cleanup
        │
        ▼
Kubernetes Job and Pod on k3s
```

The public `ocor-conformance` package intentionally imports neither OpenClaw nor
Kubernetes. This makes the same contract usable by another controller or
executor without carrying the original stack.

## Quick decision guide

Use OCOR when all three are true:

1. a controller hands asynchronous work to another system;
2. that handoff is implemented as a reusable adapter or plugin boundary;
3. attempt identity, cancellation races, late results, or cleanup correctness
   matter across that boundary.

Do not use OCOR merely because a job is asynchronous. If one framework already
owns the entire lifecycle and there is no independently implemented boundary,
its native tests are usually the simpler answer.
