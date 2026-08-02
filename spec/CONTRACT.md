# OCOR agent-job adapter contract v0.1

Status: alpha; normative for the exercised v0.1 conformance surface

Scope: local conformance alpha. This is not a scheduler, workflow engine,
authorization system, remote executor, sandbox, security boundary, durability
claim, deployment claim, or workflow engine.

The machine-readable companion is `PROTOCOL-v0.1.json`. Its request envelope
and report envelope have JSON Schema companions under
`src/ocor_conformance/schemas/`.

## Transport

An adapter is a long-running command that reads one JSON request per line and
writes exactly one JSON response per request. The request is:

```json
{"id":1,"protocol_version":"0.1","command":"describe","payload":{}}
```

A successful response is:

```json
{"id":1,"ok":true,"result":{}}
```

The response `id` must equal the request `id`. A process-level dispatch error
uses `ok:false` plus a bounded error name. Lifecycle failure is returned as a
typed `poll` result, not as a dispatch error.

## Five commands

- `describe` returns `protocol_version`, adapter identity/version, and
  capabilities. Capabilities list all five commands and the deterministic
  conformance scenarios implemented by the adapter.
- `start` receives an attempt binding. It returns `accepted` or `rejected` and
  a boolean `execution_started`. When true, it must echo the matching
  `attempt_id`; this is the only v0.1 execution-boundary assertion.
- `poll` receives `attempt_id` and returns `running`, `succeeded`, `failed`,
  `cancelled`, or `unknown`, plus a facts array. Terminal responses require the
  matching `attempt_id`. Success includes an object `result`; failure includes
  a typed error.
- `cancel` receives `attempt_id` and returns `accepted`, `already-terminal`, or
  `unsupported`. `accepted` is a cancel acknowledgement and must echo the
  matching `attempt_id`.
- `cleanup` receives `attempt_id` and returns `cleaned`, `already-clean`, or
  `unknown`. Cleanup is retention teardown, not a lifecycle transition.

All command payloads and results are defined exactly in `PROTOCOL-v0.1.json`.

## Attempt and evidence binding

Every attempt binds `request_digest`, `attempt_id`, `lease_id`,
`capability_snapshot_digest`, and `limits`. The local conformance profile adds
`conformance_scenario` so race and reconciliation behavior is deterministic
through the declared five-command surface; it does not add a hidden injection
hook or sixth command.

Only evidence naming the active attempt may mutate the lifecycle. Stale
terminal evidence and stale executor/sandbox facts are diagnostic evidence and
must be quarantined.

## Lifecycle ownership

The controller owns state ordering, idempotency, lease expiry, terminal
precedence, tombstones, and normalized traces. The adapter supplies only wire
evidence through the five commands.

Nonterminal states are `accepted`, `leased`, `dispatching`, `running`,
`cancel_requested`, and `outcome_unknown`. Terminal states are `succeeded`,
`failed`, `cancelled`, `expired`, `rejected`, and `dead_lettered`.

Normative behavior:

1. Canonical request identity and idempotency conflict handling remain stable.
2. Pre-boundary lease loss may permit a new attempt; post-boundary loss becomes
   `outcome_unknown` and cannot auto-retry.
3. Cancel is nonterminal until its acknowledgement is applied.
4. First terminal evidence wins; conflicting later evidence is quarantined.
5. `outcome_unknown` resolves only through active-attempt terminal evidence or
   explicit controller dead-lettering.
6. Facts use `controller`, `executor`, or `sandbox` scope. Executor/sandbox
   facts require active-attempt binding.
7. Errors use `protocol`, `transport`, or `operation` category. Raw stderr is
   bounded/redacted and excluded from lifecycle identity.
8. Cleanup may remove bodies but retains replay/conflict identity and terminal
   digest data.

## Conformance result

The CLI runs four causal flows: success with scoped fact, typed failure,
cancel acknowledgement followed by quarantined late completion, and
`outcome_unknown` reconciliation where stale evidence cannot mutate the job.

Each flow begins with `describe`; each completed flow uses `cleanup`. Command
coverage is asserted per adapter across the four flows, not per flow. The
adapter evidence path contains no direct completion, fact, or cancel-ack
injection.

Exactly one negative smoke is normative: a terminal `poll` response without
`attempt_id` must exit nonzero and report flow, command, violated rule/field,
expected condition, and observed condition.

Behavior exercised by the conformance suite is normative for v0.1 alpha;
unexercised fields remain provisional.
