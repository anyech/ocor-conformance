"""Single negative fixture: terminal poll evidence omits attempt_id."""

from __future__ import annotations

from typing import Any, Dict

from .reference_adapter import ReferenceAdapter, serve


class MalformedPollAdapter(ReferenceAdapter):
    def poll(self, attempt_id: str) -> Dict[str, Any]:
        result = super().poll(attempt_id)
        if result.get("status") in {"succeeded", "failed", "cancelled"}:
            result.pop("attempt_id", None)
        return result


def main() -> None:
    serve(MalformedPollAdapter())


if __name__ == "__main__":
    main()
