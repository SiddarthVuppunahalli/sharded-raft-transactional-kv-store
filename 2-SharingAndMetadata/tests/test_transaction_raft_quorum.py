"""Deterministic Raft quorum regressions without sockets or real DNS."""
import tempfile
import threading
import unittest
from unittest.mock import patch

from backend.sharing.metadata import MetadataStore
from backend.sharing.raft import RaftNode


class TransactionQuorumTest(unittest.TestCase):
    def cluster(self):
        directories = [tempfile.TemporaryDirectory() for _ in range(2)]
        stores = [MetadataStore(directory.name) for directory in directories]
        peers = {1: "blocked.invalid:9090", 2: "node2:9090", 3: "node3:9090"}
        nodes = [RaftNode(i, peers, store) for i, store in zip((2, 3), stores)]
        release = threading.Event()
        def cleanup():
            for node in nodes:
                node.close()
            release.set()
            for node in nodes:
                node.peer_pool.shutdown(wait=True)
            for store in stores:
                store.close()
            for directory in directories:
                directory.cleanup()
        self.addCleanup(cleanup)
        return nodes, release

    def test_election_writes_and_reads_ignore_a_blocked_minority(self):
        (leader, follower), release = self.cluster()
        blocked = threading.Event()
        calls = []
        def rpc(peer, path, request):
            if peer == 1:
                calls.append(path)
                blocked.set()
                release.wait()
                return None
            return follower.handle_rpc(path, request)[1]
        leader._rpc = rpc
        done, errors = threading.Event(), []
        def exercise():
            try:
                leader._start_election()
                self.assertEqual(leader.role, "leader")
                for stamp in range(1, 7):
                    self.assertEqual(leader.propose({"type": "next_timestamp"}), stamp)
                    leader.read_barrier()
                record = leader.propose(dict(type="txn_begin", txnId="new-with-front-down",
                                             participants=[1, 2], requestHash="a" * 64))
                self.assertEqual(record["status"], "PENDING")
                committed = leader.propose(dict(type="txn_decide", txnId=record["txnId"], status="COMMITTED"))
                self.assertGreater(committed["commitTimestamp"], committed["startTimestamp"])
                leader.read_barrier() # also propagates the preceding commit
                self.assertEqual(follower.store.transaction(record["txnId"]), committed)
            except BaseException as error:
                errors.append(error)
            finally:
                done.set()
        thread = threading.Thread(target=exercise, daemon=True)
        thread.start()
        try:
            self.assertTrue(blocked.wait(1), "dead peer was not exercised")
            self.assertTrue(done.wait(2), "healthy quorum waited for the blocked minority")
        finally:
            release.set()
            thread.join(timeout=5)
        if errors:
            raise errors[0]
        self.assertEqual(len(calls), 1, "repeated rounds queued work behind a blocked peer")

    def test_old_inflight_reply_cannot_satisfy_a_new_read_barrier(self):
        (leader, follower), release = self.cluster()
        leader._rpc = lambda peer, path, req: None if peer == 1 else follower.handle_rpc(path, req)[1]
        leader._start_election()
        self.assertEqual(leader.role, "leader")
        leader.read_barrier()
        started = threading.Event()
        def delayed_old_round(peer):
            started.set()
            release.wait()
            return True
        # Install an earlier in-flight reply without reusing it as a fresh ack.
        old = leader.peer_pool.submit(delayed_old_round, 3)
        leader.peer_work[3] = old
        self.assertTrue(started.wait(1))
        leader._rpc = lambda *_args: None
        with self.assertRaisesRegex(RuntimeError, "majority"):
            leader.read_barrier()
        release.set()
        self.assertTrue(old.result(timeout=1))
        with self.assertRaisesRegex(RuntimeError, "majority"):
            leader.read_barrier()

    def test_late_higher_term_reply_still_fences_the_old_leader(self):
        (leader, follower), release = self.cluster()
        arrived = threading.Event()
        def rpc(peer, path, request):
            if peer == 1:
                arrived.set()
                release.wait()
                return {"term": 50, "voteGranted": False}
            return follower.handle_rpc(path, request)[1]
        leader._rpc = rpc
        leader._start_election()
        self.assertTrue(arrived.wait(1))
        self.assertEqual(leader.role, "leader")
        release.set()
        leader.peer_work[1].result(timeout=1)
        self.assertEqual(leader.role, "follower")
        self.assertEqual(leader.term, 50)
        with self.assertRaises(RuntimeError):
            leader.propose({"type": "next_timestamp"})

    def test_read_requires_current_term_commit_with_bounded_history_work(self):
        (leader, _follower), _release = self.cluster()
        # Fresh quorum contact alone is insufficient: a new leader still needs
        # a committed entry in its own term, however large its old history is.
        leader.role, leader.term, leader.commit_index = "leader", 7, 36000
        with patch.object(leader, "replicate_round", return_value=leader.majority):
            with patch.object(leader.store, "log_term", return_value=6) as lookup:
                with self.assertRaisesRegex(RuntimeError, "majority"):
                    leader.read_barrier()
                self.assertEqual(lookup.call_count, 1)
            with patch.object(leader.store, "log_term", return_value=7):
                leader.read_barrier()
            leader.commit_index = 0
            with patch.object(leader.store, "log_term") as lookup:
                with self.assertRaises(RuntimeError):
                    leader.read_barrier()
                lookup.assert_not_called()


if __name__ == "__main__":
    unittest.main()
