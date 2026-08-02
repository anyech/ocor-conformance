# OCOR Conformance

OCOR is an executable agent-job lifecycle contract and a black-box JSON-lines
adapter conformance CLI. The v0.1 alpha checks four causal flows across five
commands: `describe`, `start`, `poll`, `cancel`, and `cleanup`.

It is not a scheduler, workflow engine, authorization system, remote executor,
sandbox, durability layer, or deployment system.

## Quickstart

From this repository:

```bash
python3 -m venv .venv
.venv/bin/python -m pip install --no-deps .
```

Run the bundled reference adapter:

```bash
.venv/bin/ocor-conformance \
  --adapter '.venv/bin/ocor-reference-adapter'
```

Run the standalone example adapter:

```bash
.venv/bin/ocor-conformance \
  --adapter ".venv/bin/python $(pwd)/examples/contract_adapter.py"
```

A passing JSON report has `pass: true`, four passing flows, and complete
aggregate command coverage.

## Contract

- Human contract: `spec/CONTRACT.md`
- Machine protocol: `spec/PROTOCOL-v0.1.json`
- Request/report schemas: `src/ocor_conformance/schemas/`
- CLI: `ocor-conformance --adapter '<command>'`
- Reference adapter: `ocor-reference-adapter`
- Minimal adapter example: `examples/contract_adapter.py`

Adapter-originated completion, failure, fact, and cancel evidence enters the
lifecycle only through the five public commands. The controller owns state
ordering, attempt binding, terminal precedence, and stale-evidence quarantine.

## Exercised flows

1. success plus an active-attempt scoped fact;
2. typed operation failure;
3. cancel acknowledgement followed by quarantined late completion;
4. `outcome_unknown` reconciliation after stale-attempt evidence is
   quarantined.

The negative smoke checks that terminal `poll` evidence without `attempt_id`
fails with a field-level diagnostic.

## Development

```bash
PYTHONDONTWRITEBYTECODE=1 PYTHONWARNINGS=error::ResourceWarning \
  .venv/bin/python -m unittest discover -s tests -p 'test_*.py' -v

.venv/bin/python tests/controller_vectors.py
```

The implementation uses only the Python standard library at runtime.

## Security boundary

`ocor-conformance` executes the adapter command supplied by the caller. Treat
an untrusted adapter as untrusted code and isolate it accordingly. See
`SECURITY.md` for the complete alpha boundary.

## License

Licensed under the Apache License, Version 2.0. See `LICENSE`.
