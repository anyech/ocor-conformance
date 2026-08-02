"""Command-line entry point for OCOR adapter conformance."""

from __future__ import annotations

import argparse
import json
import shlex
from pathlib import Path

from .runner import FLOW_IDS, run_conformance


def main() -> None:
    parser = argparse.ArgumentParser(prog="ocor-conformance")
    parser.add_argument("--adapter", required=True, help="quoted JSON-lines adapter command")
    parser.add_argument("--flow", action="append", choices=FLOW_IDS, dest="flows")
    parser.add_argument("--output")
    args = parser.parse_args()
    result = run_conformance(shlex.split(args.adapter), args.flows or FLOW_IDS)
    rendered = json.dumps(result, sort_keys=True, indent=2) + "\n"
    if args.output:
        Path(args.output).write_text(rendered, encoding="utf-8")
    print(rendered, end="")
    if not result["pass"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
