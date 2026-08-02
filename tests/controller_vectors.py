"""Run controller vectors against in-process and JSON-lines adapters."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any, Dict, List

from ocor_conformance.lifecycle import LifecycleHarness, ToyAdapter
from subprocess_adapter import SubprocessToyAdapter


def load_vectors() -> Dict[str, Any]:
    path = Path(__file__).with_name("vectors.json")
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def make_adapter(target: str):
    if target == "inprocess":
        return ToyAdapter()
    if target == "subprocess":
        return SubprocessToyAdapter()
    raise ValueError(f"target_unsupported:{target}")


def run_vector(vector: Dict[str, Any], target: str) -> Dict[str, Any]:
    adapter = make_adapter(target)
    harness = LifecycleHarness(adapter)
    try:
        for action in vector["actions"]:
            harness.apply_action(action)
        observed_all = harness.observed()
        observed = {key: observed_all.get(key) for key in vector["expect"]}
        mismatches = {
            key: {"expected": expected, "observed": observed.get(key)}
            for key, expected in vector["expect"].items()
            if observed.get(key) != expected
        }
        return {
            "id": vector["id"],
            "target": target,
            "pass": not mismatches,
            "demonstrates": vector["demonstrates"],
            "expected": vector["expect"],
            "observed": observed,
            "mismatches": mismatches,
            "normalized_trace": harness.trace,
        }
    finally:
        close = getattr(adapter, "close", None)
        if close is not None:
            close()


def build_result(document: Dict[str, Any], target: str) -> Dict[str, Any]:
    vector_results: List[Dict[str, Any]] = [
        run_vector(vector, target) for vector in document["vectors"]
    ]
    passed = [result for result in vector_results if result["pass"]]
    invariant_ids = sorted(
        {item for result in passed for item in result["demonstrates"]},
        key=lambda item: int(item[1:]),
    )
    return {
        "schema_version": "agent-job-conformance-v0.1.controller",
        "target": target,
        "vector_count": len(vector_results),
        "pass_count": len(passed),
        "invariant_ids_demonstrated": invariant_ids,
        "pass": len(passed) == len(vector_results),
        "vector_results": vector_results,
    }


def build_dual_result(document: Dict[str, Any]) -> Dict[str, Any]:
    results = {
        target: build_result(document, target)
        for target in ("inprocess", "subprocess")
    }
    inprocess_vectors = {
        item["id"]: item for item in results["inprocess"]["vector_results"]
    }
    subprocess_vectors = {
        item["id"]: item for item in results["subprocess"]["vector_results"]
    }
    trace_mismatches = [
        vector_id
        for vector_id in inprocess_vectors
        if inprocess_vectors[vector_id]["normalized_trace"]
        != subprocess_vectors[vector_id]["normalized_trace"]
    ]
    return {
        "schema_version": "agent-job-conformance-v0.1.controller-dual",
        "vector_count": len(document["vectors"]),
        "targets": results,
        "trace_parity": not trace_mismatches,
        "trace_mismatches": trace_mismatches,
        "pass": all(result["pass"] for result in results.values())
        and not trace_mismatches,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--target",
        choices=("inprocess", "subprocess", "both"),
        default="both",
    )
    parser.add_argument("--output")
    args = parser.parse_args()

    document = load_vectors()
    result = (
        build_dual_result(document)
        if args.target == "both"
        else build_result(document, args.target)
    )
    rendered = json.dumps(result, sort_keys=True, indent=2) + "\n"
    if args.output:
        Path(args.output).write_text(rendered, encoding="utf-8")
    print(rendered, end="")
    if not result["pass"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
