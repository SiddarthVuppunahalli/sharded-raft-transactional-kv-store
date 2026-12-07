"""Reject empty, skipped or failed measurements even when kvbench exits zero."""
import json
import math
import re
import sys


def check(result):
    if not isinstance(result, dict):
        raise ValueError("Benchmark evidence must be an object")
    workload = result.get("workload")
    if workload not in ("kv", "linear", "bank"):
        raise ValueError("Missing or unsupported workload")
    for key in ("ok", "errors"):
        value = result.get(key)
        if type(value) is not int or value < 0:
            raise ValueError(f"Invalid {key}")
    if result["ok"] == 0:
        raise ValueError("No completed operations")
    label = result.get("label", "")
    if workload == "kv" and isinstance(label, str) and (
        label in ("baseline-mixed50", "baseline-write95") or label.startswith("scaling-c")
    ):
        count = result.get("write", {}).get("count", 0)
        if type(count) is not int or count <= 0:
            raise ValueError("No completed writes in a write-bearing baseline/scaling workload")
    for key in ("duration_sec", "throughput_ops_per_sec"):
        value = result.get(key)
        if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
            raise ValueError(f"Missing/invalid measurement: {key}")
    if workload in ("bank", "linear") and result.get("correctness") != "OK":
        raise ValueError(f"Incomplete/failed correctness check: {result.get('correctness')}")
    if workload == "bank":
        match = re.search(r"(\d+) audits, (\d+) violations, (\d+) aborted transfers", result.get("details", ""))
        if not match:
            raise ValueError("Missing bank audit counts")
        audits, violations, aborted = map(int, match.groups())
        if audits == 0 or violations or result["ok"] <= aborted:
            raise ValueError("No audited transfer activity or a balance violation")
    # Request errors are reported measurements, not proof of a correctness
    # violation. Fault scenarios may legitimately have transient errors.
    return result


if __name__ == "__main__":
    try:
        with open(sys.argv[1], encoding="utf-8") as stream:
            check(json.load(stream))
    except (ValueError, OSError, IndexError) as error:
        print(f"Invalid benchmark evidence: {error}", file=sys.stderr)
        sys.exit(1)
