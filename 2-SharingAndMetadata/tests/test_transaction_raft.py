"""Exercise the journal over real metadata Raft HTTP transport."""
import tempfile
import time
import unittest
import json
import threading
import urllib.request
from http.server import ThreadingHTTPServer

from backend.cmd.metadata import make_api_handler, start_lease_clock
from backend.sharing.metadata import MetadataStore
from backend.sharing.raft import RaftNode, serve_raft


class TransactionRaftTest(unittest.TestCase):
    def test_http_journal_contract(self):
        with tempfile.TemporaryDirectory() as directory:
            store = MetadataStore(directory)
            node = RaftNode(1, {1: "127.0.0.1:1"}, store)
            server = ThreadingHTTPServer(("127.0.0.1", 0), make_api_handler(node, store, {}, {}))
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            tick = node.start()
            try:
                deadline = time.monotonic() + 5
                while node.role != "leader" and time.monotonic() < deadline:
                    time.sleep(0.03)
                base = f"http://127.0.0.1:{server.server_address[1]}/internal/transactions"

                def call(path, body=None):
                    request = urllib.request.Request(base + path,
                        data=None if body is None else json.dumps(body).encode(),
                        headers={"Content-Type": "application/json"})
                    with urllib.request.urlopen(request, timeout=3) as response:
                        return json.load(response)

                begun = call("/begin", dict(txnId="api", participants=[1, 2], requestHash="b" * 64))
                self.assertEqual(begun["status"], "PENDING")
                decided = call("/decide", dict(txnId="api", status="COMMITTED"))
                self.assertEqual(call("/status?txnId=api"), decided)
                self.assertEqual(len(call("")["transactions"]), 1)
                call("/ack", dict(txnId="api", rangeId=1))
                call("/ack", dict(txnId="api", rangeId=2))
                self.assertEqual(call("")["transactions"], [])
                self.assertEqual(call("/topology"),dict(pinnedRangeIds=[1,2],policy="retained-history",onlineChangesSupported=False))
                owned = call("/begin", dict(txnId="owned-api", participants=[1], requestHash="c" * 64, ownerToken="process-1"))
                self.assertEqual(owned["ownerToken"], "process-1")
                self.assertEqual(call("/renew", dict(txnId="owned-api", ownerToken="process-1")), owned)
                lease_tick = start_lease_clock(node, store, interval=0.01)
                try:
                    deadline = time.monotonic() + 5
                    while time.monotonic() < deadline:
                        expired = call("/status?txnId=owned-api")
                        if expired["status"] == "ABORTED":
                            break
                        time.sleep(0.01)
                    self.assertEqual(expired["status"], "ABORTED")
                    with self.assertRaises(urllib.error.HTTPError) as late:
                        call("/decide", dict(txnId="owned-api", status="COMMITTED", ownerToken="process-1"))
                    self.assertEqual(late.exception.code, 400)
                finally:
                    node.close()
                    lease_tick.join(timeout=5)
            finally:
                node.close()
                tick.join(timeout=5)
                server.shutdown()
                server.server_close()
                thread.join(timeout=5)
                store.close()

    def test_journal_survives_metadata_leader_failure(self):
        directories = [tempfile.TemporaryDirectory() for _ in range(3)]
        stores, nodes, servers, ticks = [], [], [], []
        try:
            # Reserve actual server sockets first, then install the final peer map.
            peers = {i: "127.0.0.1:1" for i in range(1, 4)}
            for i, directory in enumerate(directories, 1):
                store = MetadataStore(directory.name)
                stores.append(store)
                node = RaftNode(i, peers, store)
                nodes.append(node)
                server = serve_raft(node, ("127.0.0.1", 0))
                servers.append(server)
                peers[i] = f"127.0.0.1:{server.server_address[1]}"
            ticks = [node.start() for node in nodes]

            def leader(candidates):
                deadline = time.monotonic() + 8
                while time.monotonic() < deadline:
                    for node in candidates:
                        if node.role == "leader":
                            try:
                                node.read_barrier()
                                return node
                            except RuntimeError:
                                pass
                    time.sleep(0.03)
                self.fail("no majority-backed metadata leader")

            first = leader(nodes)
            first.propose(dict(type="txn_begin", txnId="cross-range", participants=[1, 2], requestHash="a" * 64))
            committed = first.propose(dict(type="txn_decide", txnId="cross-range", status="COMMITTED"))
            owned = first.propose(dict(type="txn_begin", txnId="abandoned", participants=[1,2], requestHash="d"*64, ownerToken="lost-process"))
            first.close()
            servers[first.id - 1].shutdown()
            remaining = [node for node in nodes if node is not first]
            second = leader(remaining)
            self.assertEqual(second.store.transaction("cross-range"), committed)
            with self.assertRaises(ValueError):
                second.propose(dict(type="txn_decide", txnId="cross-range", status="ABORTED"))
            second.propose(dict(type="txn_ack", txnId="cross-range", rangeId=1))
            for _ in range(30):
                second.propose(dict(type="txn_lease_tick"))
            expired = second.store.transaction("abandoned")
            self.assertEqual(expired["startTimestamp"], owned["startTimestamp"])
            self.assertEqual(expired["status"], "ABORTED")
            with self.assertRaises(ValueError):
                second.propose(dict(type="txn_decide", txnId="abandoned", status="COMMITTED", ownerToken="lost-process"))
            self.assertEqual(len(second.store.outstanding_transactions()), 2)
        finally:
            for node in nodes:
                node.close()
            for tick in ticks:
                tick.join(timeout=5)
            for server in servers:
                server.shutdown()
                server.server_close()
            for store in stores:
                store.close()
            for directory in directories:
                directory.cleanup()


if __name__ == "__main__":
    unittest.main()
