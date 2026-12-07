"""Deterministic replay tests for the replicated transaction journal."""
import json
import tempfile
import unittest
from unittest.mock import patch

from backend.sharing.metadata import MetadataStore, OUTSTANDING_PREDICATE


class JournalTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.store = MetadataStore(self.directory.name)

    def tearDown(self):
        self.store.close()
        self.directory.cleanup()

    def apply(self, kind, **fields):
        index = self.store.append_local(1, {"kind": "command", "command": dict(type=kind, **fields)})
        self.store.set_commit_index(index)
        return self.store.apply_committed()[index]

    def begin(self, txn="t"):
        return self.apply("txn_begin", txnId=txn, participants=[2, 1], requestHash="a" * 64)

    def test_decision_survives_restart_and_is_immutable(self):
        begun = self.begin()
        committed = self.apply("txn_decide", txnId="t", status="COMMITTED")
        self.assertGreater(committed["commitTimestamp"], begun["startTimestamp"])
        self.store.close()
        self.store = MetadataStore(self.directory.name)
        self.assertEqual(self.store.transaction("t"), committed)
        self.assertEqual(self.apply("txn_decide", txnId="t", status="COMMITTED"), committed)
        self.assertIsInstance(self.apply("txn_decide", txnId="t", status="ABORTED"), str)
        self.assertEqual(self.store.transaction("t"), committed)

    def test_abort_fences_late_commit(self):
        self.begin()
        self.apply("txn_decide", txnId="t", status="ABORTED")
        self.assertIsInstance(self.apply("txn_decide", txnId="t", status="COMMITTED"), str)
        self.assertEqual(self.store.transaction("t")["status"], "ABORTED")

    def test_acknowledgments_control_recovery_list(self):
        self.begin()
        self.assertEqual(len(self.store.outstanding_transactions()), 1)
        self.assertIsInstance(self.apply("txn_ack", txnId="t", rangeId=1), str)
        self.apply("txn_decide", txnId="t", status="ABORTED")
        self.apply("txn_ack", txnId="t", rangeId=1)
        self.apply("txn_ack", txnId="t", rangeId=1)
        self.assertEqual(len(self.store.outstanding_transactions()), 1)
        self.assertIsInstance(self.apply("txn_ack", txnId="t", rangeId=3), str)
        self.apply("txn_ack", txnId="t", rangeId=2)
        self.assertEqual(self.store.outstanding_transactions(), [])
        self.assertEqual(self.store.transaction("t")["status"], "ABORTED")

    def test_begin_is_idempotent_and_participants_cannot_change(self):
        record = self.begin()
        self.assertEqual(self.begin(), record)
        self.assertIsInstance(self.apply("txn_begin", txnId="t", participants=[1], requestHash="a" * 64), str)
        self.assertIsInstance(self.apply("txn_begin", txnId="t", participants=[1, 2], requestHash="b" * 64), str)
        self.assertEqual(self.store.snapshot()["version"], 0)

    def test_recovery_cost_excludes_completed_history_and_upgrades_existing_db(self):
        completed = self.begin("history-template")
        completed = self.apply("txn_decide", txnId=completed["txnId"], status="COMMITTED")
        self.apply("txn_ack", txnId=completed["txnId"], rangeId=1)
        completed = self.apply("txn_ack", txnId=completed["txnId"], rangeId=2)
        # Emulate an existing deployment with thousands of retained decisions
        # and no new index. Startup must backfill without losing any history.
        with self.store.lock, self.store.db:
            self.store.db.execute("DROP INDEX transactions_outstanding")
            for i in range(3400):
                record = dict(completed, txnId=f"history-{i:04d}")
                self.store.db.execute("INSERT INTO transactions VALUES (?, ?)",
                                      (record["txnId"], json.dumps(record)))
        pending = self.begin("pending")
        self.begin("partial")
        self.apply("txn_decide", txnId="partial", status="ABORTED")
        partial = self.apply("txn_ack", txnId="partial", rangeId=1)
        self.store.close()
        self.store = MetadataStore(self.directory.name)
        with patch("backend.sharing.metadata.json.loads", wraps=json.loads) as decode:
            self.assertEqual(self.store.outstanding_transactions(), [partial, pending])
            self.assertEqual(decode.call_count, 2, "recovery decoded completed history")
        plan = self.store.db.execute("EXPLAIN QUERY PLAN SELECT record FROM transactions WHERE "
                                     + OUTSTANDING_PREDICATE + " ORDER BY txn_id").fetchall()
        self.assertTrue(any("transactions_outstanding" in row[3] for row in plan), plan)
        self.assertEqual(self.store.transaction("history-3399")["status"], "COMMITTED")
        self.apply("txn_ack", txnId="partial", rangeId=2)
        self.assertEqual(self.store.outstanding_transactions(), [pending])
        self.apply("txn_decide", txnId="pending", status="ABORTED")
        self.apply("txn_ack", txnId="pending", rangeId=1)
        self.apply("txn_ack", txnId="pending", rangeId=2)
        self.assertEqual(self.store.outstanding_transactions(), [])

    def test_replay_does_not_allocate_again(self):
        record = self.begin()
        self.assertEqual(self.store.apply_committed(), {})
        self.assertEqual(self.store.transaction("t"), record)
        later = self.apply("next_timestamp")
        self.assertEqual(later, record["startTimestamp"] + 1)

    def test_decision_timestamp_is_ordered_with_snapshots(self):
        self.begin()
        snapshot = self.apply("next_timestamp")
        decision = self.apply("txn_decide", txnId="t", status="COMMITTED")
        self.assertGreater(decision["commitTimestamp"], snapshot)
        self.assertGreater(self.apply("next_timestamp"), decision["commitTimestamp"])


if __name__ == "__main__":
    unittest.main()
