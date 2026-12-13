# Contributing

## Development

Use Python 3.10 or later:

```powershell
python -m pip install -e ".[dev,full]"
python -m pytest
python -m ruff check .
python -m build
```

Keep the core offline-testable. Add a focused regression test for behavior changes. Never use live shared Kafka resources in unit tests. Integration tests require explicit authorization and isolated resources.

## Design and safety

Preserve the raw collector contract and collection boundary; the separate collector package's API must remain unchanged. ACLs establish potential authorization, not traffic. Store enough evidence to explain every generated relationship. Never infer transformations from shared credentials or alter Kafka resources. Do not commit credentials, real ACL dumps, message payloads, or sensitive environment data.

