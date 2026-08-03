# How OCOR works

OCOR checks one boundary: the translation between a controller's job lifecycle
and an external executor's native API.

```text
┌──────────────────────────────┐
│ Agent or controller          │
│                              │
│ owns:                        │
│ - canonical job identity     │
│ - attempt and lease binding  │
│ - state and terminal order   │
│ - stale-evidence quarantine  │
└──────────────┬───────────────┘
               │ JSON Lines
               │ describe / start / poll / cancel / cleanup
               ▼
┌──────────────────────────────┐
│ Adapter                      │
│                              │
│ owns:                        │
│ - protocol translation       │
│ - executor identity mapping  │
│ - typed status and facts     │
└──────────────┬───────────────┘
               │ native API
               ▼
┌──────────────────────────────┐
│ Executor                     │
│                              │
│ process / queue / workflow   │
│ engine / Kubernetes cluster  │
└──────────────────────────────┘
```

## The five commands

1. `describe` identifies the adapter and its supported conformance scenarios.
2. `start` binds the controller's `attempt_id` to executor work and states
   whether the execution boundary was observed.
3. `poll` translates native state into `running`, `succeeded`, `failed`,
   `cancelled`, or `unknown`, with typed facts and terminal evidence.
4. `cancel` acknowledges a cancellation request; the controller decides when
   that acknowledgement becomes terminal.
5. `cleanup` removes retained executor resources without rewriting lifecycle
   history.

## Why the attempt binding matters

Suppose attempt A loses its lease and attempt B becomes current. A late success
from A is real executor evidence, but it must not complete B's job. The adapter
returns the evidence with A's `attempt_id`; the controller quarantines it and
keeps B authoritative.

```text
attempt A starts ── lease lost ───────── late success A ──► quarantine
                         └─ attempt B starts ── success B ──► succeeded
```

The same rule applies to executor and sandbox facts. OCOR tests the causal
binding; it does not decide how your executor schedules the work.

## Mapping an executor

The controller supplies `attempt_id`. Keep it as the cross-system correlation
key and separately retain the executor's native identity:

| OCOR concept | Kubernetes Job example | Celery example | Temporal example |
|---|---|---|---|
| `attempt_id` | label/annotation on a Job | task header or wrapper record | Workflow memo/search attribute |
| executor identity | Job UID and Pod UID | task ID | Workflow ID + Run ID |
| `start` | create Job | `apply_async` | start Workflow |
| `poll` | Job/Pod status | `AsyncResult.state` | describe/query Workflow |
| `cancel` | delete/terminate Job | revoke task | request cancellation |
| `cleanup` | delete retained objects | forget result | apply retention policy outside workflow history |

These are mapping examples, not normative requirements for those projects.
Each adapter must preserve the OCOR attempt binding even when the executor has
its own retry or run identity.

## Two runnable paths

- **Five-minute path:** the standard-library adapter in
  `examples/contract_adapter.py`. Use it to understand and copy the wire shape.
- **Flagship path:** `examples/kubernetes-job/`. Use it to see the same contract
  crossing a real asynchronous infrastructure boundary.

OpenClaw can be the controller above either adapter. It does not need to be
imported by the core package.
