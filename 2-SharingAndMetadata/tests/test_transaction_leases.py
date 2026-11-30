"""Lease expiry is a deterministic, durable metadata decision, not a timeout."""
import tempfile
import unittest

from backend.sharing.metadata import MetadataStore


class LeaseTests(unittest.TestCase):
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

    def begin(self, txn="owned", owner="process-1"):
        fields = dict(txnId=txn, participants=[1, 2], requestHash="a" * 64)
        if owner is not None:
            fields["ownerToken"] = owner
        return self.apply("txn_begin", **fields)

    def ticks(self, count):
        for _ in range(count):
            self.apply("txn_lease_tick")

    def test_expiry_is_durable_abort_and_fences_late_commit(self):
        record = self.begin()
        self.assertEqual(record["leaseExpiresAtTick"], 30)
        self.ticks(29)
        self.assertEqual(self.store.transaction("owned")["status"], "PENDING")
        self.assertIsInstance(self.apply("txn_decide", txnId="owned", status="COMMITTED"), str)
        self.ticks(1)
        aborted = self.store.transaction("owned")
        self.assertEqual(aborted["status"], "ABORTED")
        self.assertEqual(aborted["commitTimestamp"], 0)
        self.assertIsInstance(self.apply("txn_decide", txnId="owned", ownerToken="process-1", status="COMMITTED"), str)
        self.assertEqual(self.apply("txn_renew", txnId="owned", ownerToken="process-1"), aborted)
        self.store.close()
        self.store = MetadataStore(self.directory.name)
        self.assertEqual(self.store.transaction("owned"), aborted)
        self.assertEqual(self.begin(owner="restarted-process"), aborted)

    def test_renewal_and_expiry_are_ordered_by_the_same_log(self):
        self.begin()
        self.ticks(20)
        self.assertIsInstance(self.apply("txn_renew", txnId="owned", ownerToken="other-process"), str)
        renewed = self.apply("txn_renew", txnId="owned", ownerToken="process-1")
        self.assertEqual(renewed["leaseExpiresAtTick"], 50)
        self.assertEqual(self.begin(owner="other-process"), renewed)
        self.ticks(29)
        self.assertEqual(self.store.transaction("owned")["status"], "PENDING")
        self.ticks(1)
        self.assertEqual(self.store.transaction("owned")["status"], "ABORTED")

    def test_commit_before_expiry_wins_and_legacy_records_are_not_reaped(self):
        self.begin()
        legacy = self.begin("legacy", None)
        self.ticks(29)
        committed = self.apply("txn_decide", txnId="owned", ownerToken="process-1", status="COMMITTED")
        self.assertGreater(committed["commitTimestamp"], committed["startTimestamp"])
        self.ticks(50)
        self.assertEqual(self.store.transaction("owned"), committed)
        self.assertEqual(self.store.transaction("legacy"), legacy)

    def test_clock_restart_and_snapshot_counter_are_independent(self):
        begun = self.begin()
        self.ticks(20)
        self.store.close()
        self.store = MetadataStore(self.directory.name)
        self.assertEqual(self.apply("next_timestamp"), begun["startTimestamp"] + 1)
        self.ticks(10)
        self.assertEqual(self.store.transaction("owned")["status"], "ABORTED")
        self.assertEqual(self.apply("next_timestamp"), begun["startTimestamp"] + 2)

    def test_an_uncommitted_tick_cannot_expire_a_transaction(self):
        self.begin()
        self.ticks(29)
        index = self.store.append_local(1, {"kind":"command", "command":{"type":"txn_lease_tick"}})
        self.store.apply_committed()
        self.assertEqual(self.store.transaction("owned")["status"], "PENDING")
        self.store.set_commit_index(index)
        self.store.apply_committed()
        self.assertEqual(self.store.transaction("owned")["status"], "ABORTED")


if __name__ == "__main__":
    unittest.main()
