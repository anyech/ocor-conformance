# Fact-provenance vocabulary

The public contract must not use unqualified `host facts`. Every observed fact
has an explicit scope and producer.

## Scopes

- `controller`: facts created by the lifecycle owner, including job identity,
  canonical request digest, idempotency decision, deadlines, event ordering,
  and cancel requests.
- `executor`: facts observed by the adapter/executor boundary, including
  adapter identity/version, attempt identity, execution-boundary crossing,
  process/run identity, exit status, and executor clock observations.
- `sandbox`: facts observed from inside the isolated job environment, such as
  OS family, architecture, interpreter version, and allocated CPU count.

`host` is not an allowed scope in v0. A container/Pod/process may report only
its own sandbox view; it must not imply properties of the physical node or
controller machine.

## Required fact record

```json
{
  "name": "runtime.os_family",
  "scope": "sandbox",
  "value": "synthetic-os",
  "producer": "toy-adapter/0.1",
  "observed_at": "2026-01-01T00:00:00Z",
  "method": "runtime-api",
  "attempt_id": "attempt-001"
}
```

Rules:

1. `scope` is exactly `controller`, `executor`, or `sandbox`.
2. `producer`, `observed_at`, and `method` are mandatory.
3. Executor/sandbox facts must bind to the active, known `attempt_id`.
4. A controller must not rewrite executor/sandbox facts as its own observation.
5. Derived values must name the derivation method; inference is not attestation.
6. Unscoped facts and `host` scope fail validation.
7. A stale or unknown attempt reference is rejected or quarantined and cannot
   affect the active job.
8. Fact records are evidence, not security or isolation proof.
