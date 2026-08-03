# OCOR Conformance

**Test the lifecycle seam between an agent/controller and the system that actually runs its jobs.**

**OCOR originally stood for OpenClaw Offload Runner.** The name records the
project's origin; this repository is the extracted, platform-neutral contract
and verifier, with no OpenClaw or Kubernetes runtime dependency.

An agent can hand work to a process, queue, workflow engine, or cluster and then
lose the causal story: a cancelled job reports success late, an old attempt
overwrites a retry, or an executor result arrives without enough identity to be
trusted. OCOR gives adapter authors a small executable contract for that seam
and a black-box CLI that checks it over JSON Lines.

OCOR does **not** run, schedule, persist, authorize, or sandbox jobs. Your chosen
executor still does that.

## The 30-second model

```text
 agent / controller          adapter you implement             executor you chose
┌──────────────────┐      ┌────────────────────────┐      ┌────────────────────────┐
│ owns job state   │ JSONL│ maps lifecycle evidence│ API  │ Kubernetes Job        │
│ and attempt IDs  ├─────►│ to an executor         ├─────►│ Celery / Temporal      │
│ applies precedence│ 5 cmd│ and back              │      │ Ray / local process    │
└──────────────────┘      └────────────────────────┘      └────────────────────────┘
          ▲                         │
          └──── OCOR drives and checks this boundary ────┘
```

The five commands are `describe`, `start`, `poll`, `cancel`, and `cleanup`.
The controller owns lifecycle ordering, terminal precedence, and stale-evidence
quarantine. The adapter translates those commands to the executor's native API.

## Five-minute quickstart

```bash
git clone https://github.com/anyech/ocor-conformance.git
cd ocor-conformance
python3 -m venv .venv
.venv/bin/python -m pip install .
.venv/bin/ocor-conformance --adapter '.venv/bin/ocor-reference-adapter'
```

A successful run ends with a report shaped like this:

```json
{
  "pass": true,
  "flow_count": 4,
  "pass_count": 4,
  "command_coverage": {
    "complete": true,
    "observed": ["describe", "start", "poll", "cancel", "cleanup"]
  }
}
```

This proves that the adapter process speaks the v0.1 contract and survives the
four exercised lifecycle races. It is not a production-readiness certificate.

## What you implement

Implement one long-running command that reads one JSON request per line and
writes one flushed JSON response per request:

```json
{"id":1,"protocol_version":"0.1","command":"describe","payload":{}}
{"id":1,"ok":true,"result":{"protocol_version":"0.1","adapter":"my-adapter/0.1","capabilities":{"commands":["describe","start","poll","cancel","cleanup"]}}}
```

Start from the dependency-free example:

```bash
.venv/bin/ocor-conformance \
  --adapter ".venv/bin/python $(pwd)/examples/contract_adapter.py"
```

Then replace its in-memory operations with calls to your executor. See
[How it works](docs/how-it-works.md) for the ownership model and
[Frameworks and packages](docs/frameworks-and-packages.md) for concrete mapping
ideas.

## How it relates to familiar systems

| System | What it owns | OCOR's relationship |
|---|---|---|
| Kubernetes `Job` | Pods and batch execution | An OCOR adapter can map the five commands to Job create/status/delete; Kubernetes remains the executor. |
| Celery | Broker-backed task distribution and workers | OCOR can check a wrapper around task submit/result/revoke; it does not replace the queue. |
| Temporal | Durable workflow execution, history, retries | OCOR can test a handoff adapter into a Workflow; it does not replace Temporal durability. |
| Argo Workflows | Kubernetes-native DAG/workflow orchestration | OCOR checks an adapter boundary; Argo still owns workflow execution and scheduling. |
| LangGraph | Stateful agent orchestration | OCOR fits where a graph node/tool launches an external job; it is not an agent graph or memory runtime. |
| Pact / MCP Conformance | Executable contract and protocol conformance testing | These are the closest conceptual relatives; OCOR specializes that idea for attempt-bound job lifecycle evidence. |

The detailed comparison also covers Ray and Dask and explains when OCOR adds no
value: [Frameworks and packages](docs/frameworks-and-packages.md).

## Flagship use case: OpenClaw to Kubernetes Jobs

OCOR originated as the **OpenClaw Offload Runner**. This public repository is a
deliberately narrower extraction: the platform-neutral contract and conformance
tool only. OpenClaw and Kubernetes are consumers, not core dependencies.

The two public repositories are complementary, not replacements:

- **This repository, `ocor-conformance`,** owns the neutral contract, schemas,
  vectors, reference adapter, and black-box verifier.
- **[`anyech/openclaw-ocor`](https://github.com/anyech/openclaw-ocor)** is the
  flagship native OpenClaw plugin and Kubernetes Job implementation. It consumes
  this contract and runs this repository's suite in CI.

Choose `openclaw-ocor` when you want the ready-to-run OpenClaw→Kubernetes
product. Choose `ocor-conformance` when you are authoring or checking an adapter
for any controller/executor pair.

The flagship story is:

```text
OpenClaw ──► OCOR JSONL adapter ──► Kubernetes Job on k3s
```

The live example under [`examples/kubernetes-job/`](examples/kubernetes-job/)
creates real Jobs in a disposable k3s container and exercises success, failure,
cancellation with late completion, cleanup, and stale-attempt reconciliation.
The default five-minute path above remains cluster-free.

## Contract surface

- Human contract: [`spec/CONTRACT.md`](spec/CONTRACT.md)
- Machine protocol: [`spec/PROTOCOL-v0.1.json`](spec/PROTOCOL-v0.1.json)
- Request/report schemas: [`src/ocor_conformance/schemas/`](src/ocor_conformance/schemas/)
- CLI: `ocor-conformance --adapter '<command>'`
- Reference adapter: `ocor-reference-adapter`
- Minimal adapter: [`examples/contract_adapter.py`](examples/contract_adapter.py)

The v0.1 alpha exercises:

1. success plus an active-attempt-scoped fact;
2. typed operation failure;
3. cancel acknowledgement followed by quarantined late completion;
4. `outcome_unknown` reconciliation where stale evidence cannot mutate the job.

## Development

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONWARNINGS=error::ResourceWarning \
  .venv/bin/python -m unittest discover -s tests -p 'test_*.py' -v

.venv/bin/python tests/controller_vectors.py
```

The core package uses only the Python standard library at runtime.

## Security boundary

`ocor-conformance` executes the adapter command supplied by the caller. Treat
an untrusted adapter as untrusted code and isolate it accordingly. See
[`SECURITY.md`](SECURITY.md).

## License

Licensed under the Apache License, Version 2.0. See [`LICENSE`](LICENSE).
