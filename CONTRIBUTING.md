# Contributing

Contributions are welcome. Changes should preserve the five-command wire
surface and controller-owned lifecycle semantics described in
`spec/CONTRACT.md`. Open an issue before proposing a breaking protocol change.

## Local checks

```bash
python3 -m venv .venv
.venv/bin/python -m pip install --no-deps .
PYTHONDONTWRITEBYTECODE=1 PYTHONWARNINGS=error::ResourceWarning \
  .venv/bin/python -m unittest discover -s tests -p 'test_*.py' -v
```

Tests and examples must remain deterministic and must not require network
access, provider credentials, or live infrastructure.
