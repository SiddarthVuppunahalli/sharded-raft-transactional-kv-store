"""Assemble a final Markdown evaluation only from complete, matching-code runs."""
import argparse
import csv
import json
import pathlib

from check_result import check

REQUIRED_GATES = {"baseline", "kv-leader-crash", "metadata-front-crash", "pending-owner-recovery",
                  "topology-fencing", "backup-restore", "coordinator-crash-windows", "kv-partition",
                  "metadata-peer-crash", "kv-persistence", "metadata-persistence"}
REQUIRED_RUNS = {"baseline-read95", "baseline-mixed50", "baseline-write95", "scaling-c1", "scaling-c4",
                 "scaling-c16", "scaling-c64", "failover-leader-crash", "failover-follower-crash",
                 "partition-leader-isolated", "partition-split-kv1", "delay-lan", "delay-wan", "delay-lossy",
                 "linearizability-clean", "linearizability-chaos", "txn-bank-clean", "txn-bank-chaos"}


def load(path):
    return json.loads(pathlib.Path(path).read_text(encoding="utf-8"))


def validate(provenance, validation, migration, runs):
    if validation.get("status") != "PASS" or migration.get("status") != "PASS":
        raise ValueError("Validation and maintenance must both pass")
    if validation.get("rebuilt") is not True:
        raise ValueError("Validation must rebuild the final source images (--rebuild)")
    gates = {t["name"] for t in validation.get("tests", []) if t.get("status") == "PASS"}
    if not REQUIRED_GATES.issubset(gates) or validation.get("go_checks") != "PASS" or validation.get("metadata_checks") != "PASS":
        raise ValueError("Missing final-build validation gates or Go/metadata checks")
    if not REQUIRED_RUNS.issubset({r.get("label") for r in runs}):
        raise ValueError("Incomplete final performance/correctness scenario set")
    for r in runs:
        check(r)
    identities = [provenance, validation.get("source", {}), migration.get("source", {})]
    # Database, fault and validation code must match. Evaluation-only fixes
    # (for example image-evidence collection) do not invalidate earlier database
    # gates. Each run still retains its complete harness fingerprint separately.
    hashes = [{name: digest for name, digest in identity.get("source_sha256", {}).items()
               if not name.startswith("eval/")} for identity in identities]
    if not all(hashes) or not (hashes[0] == hashes[1] == hashes[2]):
        raise ValueError("Runs do not identify the same code outside eval/; rerun affected validation after implementation edits")
    if provenance.get("deployment") != "transactions":
        raise ValueError("Final evaluation must use the transaction deployment")
    for key in ("import", "cross_range_probe", "verify_with_replica_down", "verify_after_restart"):
        if migration.get(key, {}).get("status") != "PASS":
            raise ValueError("Missing maintenance gate: " + key)
    if "bank_after_migration" not in migration:
        raise ValueError("Run maintenance with --verify-bank for the final report")
    check(migration["bank_after_migration"])


def md(value):
    return str(value).replace("|", "\\|").replace("\n", " ")


def render(provenance, validation, migration, runs, failover):
    validate(provenance, validation, migration, runs)
    if not failover or {r.get("fault") for r in failover} != {"crash", "isolate"}:
        raise ValueError("Missing observed crash/isolation failover trials")
    lines = ["# Distributed key-value store: evaluation report", "",
        "## Implementation and experiment scope", "",
        "The prototype uses independent range Raft groups with Pebble persistence, replicated metadata, "
        "MVCC snapshot reads and durable cross-range two-phase commit. Failure validation exercises container "
        "crashes, partitions, metadata endpoint loss, restart persistence and consistent cold restore.", "",
        "Maintenance resharding pauses clients and copies latest values into fresh groups with different boundaries "
        "and replica placement. Source volumes/history remain on the stopped source. The destination starts an "
        "independent transaction/snapshot epoch; old IDs and timestamps must not be replayed there. This is not "
        "online splitting or same-group membership replacement.", "",
        "## Reproducibility", "",
        f"- Evaluation revision: `{md(provenance.get('commit', 'unavailable'))}`.",
        f"- Platform: {md(provenance.get('platform', 'unavailable'))}.",
        "- Database, fault and validation code fingerprints match across all three runs. Each run records its evaluation harness fingerprints and dirty-tree state separately.",
        "- Three KV and three metadata source replicas; default split at `m`; Docker replicas share one host.",
        "- Transaction state/history persists between performance scenarios. Results include client retries.",
        "- Source/destination image identities and configuration are retained in raw evidence.", "",
        "## Throughput and latency", "",
        "Bank completions include aborts and no-ops; they are not committed transfers. No read samples is "
        "reported as N/A. These are individual trials; a scaling trend needs repetitions and uncertainty estimates.", "",
        "| Scenario | Workers | Completed/s | Completed | Errors | Read p50/p99 ms | Write p50/p99 ms | Correctness |",
        "|---|---:|---:|---:|---:|---:|---:|---|"]
    for r in runs:
        def latency(kind):
            v = r.get(kind, {})
            return f"{v['p50_ms']:.2f} / {v['p99_ms']:.2f}" if v.get("count") else "N/A"
        lines.append(f"| {md(r['label'])} | {r['concurrency']} | {r['throughput_ops_per_sec']:.2f} | {r['ok']} | {r['errors']} | {latency('read')} | {latency('write')} | {md(r.get('correctness', 'N/A'))} |")
    lines += ["", "## Observed failover", "",
        "Completion gaps are distinct from election-time measurements. These trials record fault-to-observed-leader "
        "and fault-to-first-write intervals, including observation/client overhead.", "",
        "| Fault | Trial | New leader | Fault to leader ms | Fault to first write ms |", "|---|---:|---:|---:|---:|"]
    for r in failover:
        for key in ("fault_to_leader_ms", "fault_to_first_write_ms"):
            if int(r[key]) < 0:
                raise ValueError("Negative failover measurement")
        lines.append(f"| {md(r['fault'])} | {md(r['trial'])} | {md(r['new_leader'])} | {int(r['fault_to_leader_ms'])} | {int(r['fault_to_first_write_ms'])} |")
    lines += ["", "## Recovery and correctness gates", "", "| Gate | Result |", "|---|---|"]
    for gate in sorted(REQUIRED_GATES):
        lines.append(f"| {gate} | PASS |")
    lines += ["", "The four coordinator hard-kill windows cover one prepare, all prepares, a durable decision "
        "before delivery, and partial commit delivery. Pre-decision cases require explicit expiry aborts; "
        "post-decision cases preserve the committed decision and timestamp. This is bounded fault evidence, "
        "not an exhaustive interleaving or isolation proof.", "",
        "## Maintenance split and replica movement", "",
        f"- Preserved latest keys: {migration['keys']}.",
        f"- Export snapshot bytes: {migration['snapshot_bytes']}.",
        f"- Read-only export: {migration['export_seconds']:.2f} s.",
        f"- Import plus value readback: {migration['import_and_readback_seconds']:.2f} s.",
        f"- Source-stop through all verification/fault gates: {migration['maintenance_seconds']:.2f} s.",
        "- All values, assigned/nonassigned placement, a cross-range transfer, one-replica loss and KV restart were verified.", "",
        "| Destination range | Live keys | Logical bytes | Replica nodes |", "|---|---:|---:|---|"]
    for rid, counts in migration["placement_after"]["ranges"].items():
        lines.append(f"| {md(rid)} | {counts['keys']} | {counts['logical_bytes']} | {md(counts['replicas'])} |")
    lines += ["", "Maintenance downtime includes verification, restart/fault tests and the post-migration bank gate; "
        "it is not pure data-copy time. Logical byte counts exclude storage-engine overhead. The bank gate resets "
        "the destination's benchmark accounts after preservation verification. Rollback after application writes "
        "requires another explicit migration because the retained source is then stale.", "",
        "## Limits and conclusions", "",
        "The sampled bank invariant and deterministic protocol tests support atomic cross-range updates under "
        "the exercised failures. Request errors during faults describe availability separately from correctness. "
        "The system targets snapshot isolation, not serializable cross-range transactions. It does not provide "
        "online migration, automatic split triggering, MVCC/journal garbage collection, transparent cross-epoch "
        "retries, host/zone failure evidence, or an exhaustive crash schedule.", "",
        f"Race-detector status in the validation record: {md(validation.get('race_checks', 'NOT_RUN'))}. "
        "A standard test pass is not a race-detector pass.", ""]
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evaluation", required=True, type=pathlib.Path)
    parser.add_argument("--validation", required=True, type=pathlib.Path, help="packaged runner summary.json")
    parser.add_argument("--maintenance", required=True, type=pathlib.Path, help="maintenance report.json")
    parser.add_argument("--out", default="docs/final-evaluation.md", type=pathlib.Path)
    args = parser.parse_args()
    runs = []
    for path in sorted(args.evaluation.glob("*.json")):
        value = load(path)
        if "workload" in value:
            runs.append(value)
    with (args.evaluation / "failover.csv").open(encoding="utf-8") as stream:
        failover = list(csv.DictReader(stream))
    text = render(load(args.evaluation / "provenance.json"), load(args.validation), load(args.maintenance), runs, failover)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(text, encoding="utf-8")
    print(args.out)


if __name__ == "__main__":
    main()
