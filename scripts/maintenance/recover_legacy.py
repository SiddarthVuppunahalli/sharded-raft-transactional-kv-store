"""Quiesced recovery of explicitly selected legacy PENDING transactions.

Pause all clients first. Uses only quorum reads and replicated Decide; never
edits storage, upgrades ownership, fabricates acknowledgments or deletes data.
The supported source is the same six-container deployment as migrate.py.
"""
import argparse
import json
import sys
import urllib.parse
import uuid
from types import SimpleNamespace

from migrate import KV, ROOT, Migration, validate_layout


def recover(run, txn_ids):
    run.discover()
    metadata = run.ids["metadata"]

    def records():
        return [run.api(metadata, "/internal/transactions/status?txnId=" +
                        urllib.parse.quote(tid, safe="")) for tid in txn_ids]

    before = records()
    run.report["records_before"] = before
    for record in before:
        if record.get("ownerToken") or "leaseExpiresAtTick" in record:
            raise ValueError("Owned records must use the lease protocol")
        if record["status"] not in ("PENDING", "ABORTED", "COMMITTED"):
            raise ValueError("Unknown decision")
    stopped = False
    try:
        # Set before stop: a partial stop must also request source recovery.
        stopped = True
        run.command(["docker", "stop"] + [run.ids[name] for name in KV], timeout=120)
        for name in KV:
            if run.inspect(run.ids[name])["State"]["Running"]:
                raise RuntimeError("Coordinator still running; no decisions submitted")
        current = records()  # quorum barrier after coordinator shutdown
        run.report["records_quiesced"] = current
        for old, record in zip(before, current):
            for field in ("txnId", "requestHash", "participants", "startTimestamp"):
                if record[field] != old[field]:
                    raise RuntimeError("Transaction identity changed")
            if record.get("ownerToken") or "leaseExpiresAtTick" in record:
                raise RuntimeError("Ownership changed; refusing recovery")
            if record["status"] == "PENDING":
                # No live coordinator can commit. Metadata serializes this abort
                # with any earlier in-flight decision and rejects any reversal.
                run.api(metadata, "/internal/transactions/decide",
                        dict(txnId=record["txnId"], status="ABORTED"))
        run.report["records_decided"] = records()
    finally:
        if stopped:
            run.command(["docker", "start"] + [run.ids[name] for name in KV], timeout=120)

    def delivered():
        final = records()
        run.report["records_after"] = final
        return all(r["status"] in ("ABORTED", "COMMITTED") and
                   r["acknowledged"] == r["participants"] for r in final)

    run.wait(delivered, "durable participant decisions and acknowledgments", timeout=100)
    run.report["outstanding_after"] = run.api(metadata, "/internal/transactions")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--txn-id", action="append", required=True)
    parser.add_argument("--run", action="store_true", help="clients are paused; stop coordinators and recover")
    args = parser.parse_args()
    if not args.run:
        print("Plan: pause clients, stop all source KV nodes, quorum-read selected legacy IDs, "
              "replicate aborts for PENDING only, restart and await durable acknowledgments.")
        return 0
    lock = ROOT / ".local-tests" / "maintenance.lock"
    lock.parent.mkdir(exist_ok=True)
    with lock.open("x", encoding="utf-8") as stream:
        stream.write("legacy recovery")
    run = None
    try:
        if (lock.parent / "active.lock").exists():
            raise RuntimeError("Validation/evaluation is active")
        layout = validate_layout(json.loads((ROOT / "deploy" / "maintenance-layout.json").read_text(encoding="utf-8")))
        run = Migration(SimpleNamespace(target="legacy-recovery-" + uuid.uuid4().hex[:8]), layout)
        run.report["operation"] = "quiesced legacy recovery"
        recover(run, list(dict.fromkeys(args.txn_id)))
        run.report["status"] = "PASS"
        return 0
    except Exception as error:
        if run:
            run.report.update(status="FAIL", error=str(error))
        print(str(error), file=sys.stderr)
        return 1
    finally:
        if run:
            (run.directory / "report.json").write_text(json.dumps(run.report, indent=2), encoding="utf-8")
            print("Evidence: " + str(run.directory))
        lock.unlink()


if __name__ == "__main__":
    sys.exit(main())
