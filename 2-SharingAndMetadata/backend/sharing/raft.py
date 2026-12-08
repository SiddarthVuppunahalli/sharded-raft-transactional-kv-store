"""Small HTTP-transport Raft group for durable state machines."""

from __future__ import annotations

import json
import random
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .metadata import MetadataStore


def make_raft_handler(node: "RaftNode"):
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            try:
                size = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(size) or b"{}")
                status, response = node.handle_rpc(self.path, body)
            except Exception as exc:
                status, response = 400, {"error": str(exc)}
            payload = json.dumps(response).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *_args):
            return

    return Handler


class RaftNode:
    """Raft elections, log replication, and majority-backed read barriers."""

    def __init__(self, node_id: int, peers: dict[int, str], store: MetadataStore):
        self.id = node_id
        self.peers = peers
        self.store = store
        self.majority = len(peers) // 2 + 1
        self.lock = threading.RLock()
        self.round_lock = threading.Lock()
        # Rounds are numbered as they start; ok_round is the latest that a
        # majority acknowledged in ok_term. Read barriers reuse such a round
        # when it started after the read arrived (batched ReadIndex).
        self.round_seq = 0
        self.ok_round = 0
        self.ok_term = 0
        self.stop_event = threading.Event()
        # One outstanding RPC per peer. A blocked DNS/connect call must neither
        # hold up a healthy quorum nor accumulate unbounded background requests.
        self.peer_pool = ThreadPoolExecutor(max_workers=max(1, len(peers) - 1))
        self.peer_work_lock = threading.Lock()
        self.peer_work = {}
        term, voted_for, commit, last_index, _ = store.raft_state()
        self.term = term
        self.voted_for = voted_for
        self.commit_index = commit
        self.role = "follower"
        self.leader_id: int | None = None
        self.match_index = {peer_id: 0 for peer_id in peers}
        self.match_index[node_id] = last_index
        self.next_index = {peer_id: last_index + 1 for peer_id in peers if peer_id != node_id}
        self.election_deadline = 0.0
        self.last_heartbeat = 0.0
        self.results: dict[int, str | int | None] = {}
        self._reset_election_deadline()
        store.apply_committed()

    def start(self) -> threading.Thread:
        thread = threading.Thread(target=self._run, name=f"metadata-raft-{self.id}", daemon=True)
        thread.start()
        return thread

    def close(self) -> None:
        self.stop_event.set()
        with self.lock:
            pass # wait for any current storage mutation; workers check stop
        with self.peer_work_lock:
            self.peer_pool.shutdown(wait=False, cancel_futures=True)

    def _quorum_round(self, peers, operation) -> int:
        """Count only fresh replies for this round; never wait on a minority.

        An RPC left over from an earlier round can advance replication state,
        but cannot satisfy a later read barrier or vote. Skip busy peers rather
        than reusing their old replies or queueing another RPC behind them.
        """
        pending = set()
        with self.peer_work_lock:
            if self.stop_event.is_set():
                return 0
            for peer in peers:
                old = self.peer_work.get(peer)
                if old is not None and not old.done():
                    continue
                future = self.peer_pool.submit(operation, peer)
                self.peer_work[peer] = future
                pending.add(future)
        acknowledgments = 1
        deadline = time.monotonic() + 0.45
        while pending and acknowledgments < self.majority:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or self.stop_event.is_set():
                break
            done, pending = wait(pending, timeout=remaining, return_when=FIRST_COMPLETED)
            for future in done:
                acknowledgments += bool(future.result())
        return acknowledgments

    def _reset_election_deadline(self) -> None:
        # A stable per-node offset reduces simultaneous elections in local demos.
        self.election_deadline = time.monotonic() + 0.45 + (self.id % 7) * 0.075 + random.random() * 0.12

    def _run(self) -> None:
        while not self.stop_event.wait(0.05):
            with self.lock:
                role = self.role
                due = time.monotonic() >= self.election_deadline
                heartbeat_due = time.monotonic() - self.last_heartbeat >= 0.12
            if role == "leader":
                if heartbeat_due:
                    self.last_heartbeat = time.monotonic()
                    self.replicate_round()
            elif due:
                self._start_election()

    def _start_election(self) -> None:
        with self.lock:
            self.term += 1
            election_term = self.term
            self.role = "candidate"
            self.leader_id = None
            self.voted_for = self.id
            self.store.update_term_vote(self.term, self.id)
            self._reset_election_deadline()
            _, _, _, last_index, _ = self.store.raft_state()
            last_term = self.store.log_term(last_index) or 0

        request = {
            "term": election_term,
            "candidateId": self.id,
            "lastLogIndex": last_index,
            "lastLogTerm": last_term,
        }
        others = [peer for peer in self.peers if peer != self.id]
        def vote(peer):
            reply = self._rpc(peer, "/_raft/vote", request)
            if not reply or self.stop_event.is_set():
                return False
            reply_term = int(reply.get("term", 0))
            if reply_term > election_term:
                self._step_down(reply_term)
            return reply_term == election_term and bool(reply.get("voteGranted"))

        votes = self._quorum_round(others, vote)

        with self.lock:
            if self.stop_event.is_set() or self.role != "candidate" or self.term != election_term or votes < self.majority:
                return
            self.role = "leader"
            self.leader_id = self.id
            self.match_index = {peer_id: 0 for peer_id in self.peers}
            last_index = self.store.raft_state()[3]
            self.match_index[self.id] = last_index
            self.next_index = {peer_id: last_index + 1 for peer_id in self.peers if peer_id != self.id}
            self.store.append_local(self.term, {"kind": "noop"})
            self.match_index[self.id] = last_index + 1
            self.last_heartbeat = 0.0
        self.replicate_round()

    def _step_down(self, term: int) -> None:
        with self.lock:
            if self.stop_event.is_set() or term < self.term:
                return
            if term > self.term:
                self.term = term
                self.voted_for = None
                self.store.update_term_vote(term, None)
            self.role = "follower"
            self.leader_id = None
            self._reset_election_deadline()

    def handle_rpc(self, path: str, body: dict) -> tuple[int, dict]:
        if path == "/_raft/vote":
            return 200, self._request_vote(body)
        if path == "/_raft/append":
            return 200, self._append_entries(body)
        return 404, {"error": "unknown Raft RPC"}

    def _request_vote(self, request: dict) -> dict:
        candidate_term = int(request["term"])
        candidate_id = int(request["candidateId"])
        with self.lock:
            if candidate_term > self.term:
                self.term = candidate_term
                self.voted_for = None
                self.role = "follower"
                self.leader_id = None
                self.store.update_term_vote(self.term, None)
            if candidate_term < self.term:
                return {"term": self.term, "voteGranted": False}

            _, _, _, last_index, _ = self.store.raft_state()
            last_term = self.store.log_term(last_index) or 0
            up_to_date = (int(request["lastLogTerm"]), int(request["lastLogIndex"])) >= (last_term, last_index)
            can_vote = self.voted_for in (None, candidate_id)
            granted = can_vote and up_to_date
            if granted:
                self.voted_for = candidate_id
                self.store.update_term_vote(self.term, candidate_id)
                self._reset_election_deadline()
            return {"term": self.term, "voteGranted": granted}

    def _append_entries(self, request: dict) -> dict:
        leader_term = int(request["term"])
        leader_id = int(request["leaderId"])
        with self.lock:
            if leader_term < self.term:
                return {"term": self.term, "success": False, "matchIndex": 0}
            if leader_term > self.term:
                self.term = leader_term
                self.voted_for = None
                self.store.update_term_vote(self.term, None)
            self.role = "follower"
            self.leader_id = leader_id
            self._reset_election_deadline()

            success, match_index = self.store.append_from_leader(
                int(request["previousIndex"]),
                int(request["previousTerm"]),
                request.get("entries", []),
            )
            if success:
                commit = min(int(request.get("leaderCommit", 0)), match_index)
                self.store.set_commit_index(commit)
                self.commit_index = max(self.commit_index, commit)
        if success:
            self.store.apply_committed()
        return {"term": self.term, "success": success, "matchIndex": match_index}

    def _rpc(self, peer_id: int, path: str, request: dict) -> dict | None:
        address = self.peers.get(peer_id)
        if not address:
            return None
        url = f"http://{address}{path}"
        data = json.dumps(request, separators=(",", ":")).encode()
        call = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(call, timeout=0.45) as response:
                return json.loads(response.read())
        except (OSError, ValueError, urllib.error.URLError):
            return None

    def _replicate_peer(self, peer_id: int) -> bool:
        for _ in range(8):
            with self.lock:
                if self.stop_event.is_set() or self.role != "leader":
                    return False
                term = self.term
                next_index = self.next_index.get(peer_id, 1)
                previous_index = next_index - 1
                previous_term = self.store.log_term(previous_index)
                if previous_term is None:
                    self.next_index[peer_id] = max(1, next_index - 1)
                    continue
                entries = self.store.log_entries(next_index)
                request = {
                    "term": term,
                    "leaderId": self.id,
                    "previousIndex": previous_index,
                    "previousTerm": previous_term,
                    "entries": entries,
                    "leaderCommit": self.commit_index,
                }
            reply = self._rpc(peer_id, "/_raft/append", request)
            if not reply or self.stop_event.is_set():
                return False
            if int(reply.get("term", 0)) > term:
                self._step_down(int(reply["term"]))
                return False
            with self.lock:
                if self.stop_event.is_set() or self.role != "leader" or self.term != term:
                    return False
                if reply.get("success"):
                    matched = int(reply.get("matchIndex", previous_index + len(entries)))
                    self.match_index[peer_id] = max(self.match_index.get(peer_id, 0), matched)
                    self.next_index[peer_id] = matched + 1
                    return True
                conflict = int(reply.get("matchIndex", 0))
                self.next_index[peer_id] = max(1, min(next_index - 1, conflict + 1))
        return False

    def replicate_round(self, after: int | None = None) -> int:
        """Run one replication round. With `after` (a round number), reuse a
        majority-acknowledged round of the current term that started later."""
        if not self.round_lock.acquire(timeout=5):
            return 0
        try:
            if after is not None:
                with self.lock:
                    if self.ok_round > after and self.ok_term == self.term:
                        return self.majority
            return self._replicate_round_locked()
        finally:
            self.round_lock.release()

    def _replicate_round_locked(self) -> int:
        """One replication round; the caller holds round_lock."""
        with self.lock:
            if self.role != "leader":
                return 0
            round_term = self.term
            peers = [peer for peer in self.peers if peer != self.id]
            self.round_seq += 1
            seq = self.round_seq
        acknowledgments = self._quorum_round(peers, self._replicate_peer)
        with self.lock:
            if self.stop_event.is_set() or self.role != "leader" or self.term != round_term:
                return 0
            if acknowledgments >= self.majority:
                self.ok_round, self.ok_term = seq, round_term
            last_index = self.store.raft_state()[3]
            matches = {self.id: last_index, **self.match_index}
            new_commit = self.commit_index
            for index in range(last_index, self.commit_index, -1):
                if self.store.log_term(index) == self.term:
                    replicated = sum(1 for peer in self.peers if matches.get(peer, 0) >= index)
                    if replicated >= self.majority:
                        new_commit = index
                        break
            if new_commit > self.commit_index:
                self.commit_index = new_commit
                self.store.set_commit_index(new_commit)
        if new_commit > 0:
            self.results.update(self.store.apply_committed())
            # The next heartbeat/round propagates leaderCommit. A second
            # synchronous fan-out would again wait behind a dead minority.
        return acknowledgments

    def read_barrier(self) -> None:
        with self.lock:
            if self.role != "leader":
                raise RuntimeError("node is not the Raft leader")
            term = self.term
            ticket = self.round_seq
        acknowledgments = self.replicate_round(after=ticket)
        with self.lock:
            # Raft log terms are nondecreasing. If any committed entry is from
            # this term, the committed tip is too. Inspecting just the tip also
            # bounds work while a newly elected leader's no-op is uncommitted.
            current_term_committed = self.commit_index > 0 and self.store.log_term(self.commit_index) == term
            if self.role != "leader" or self.term != term:
                raise RuntimeError("Raft leadership changed during read")
            if acknowledgments < self.majority or not current_term_committed:
                raise RuntimeError("Raft majority is unavailable")

    def propose(self, command: dict) -> dict | int | None:
        # Group commit: proposals that arrive while a round is in flight are
        # appended to the log and all ride the next round together. A proposer
        # whose entry an earlier round already committed (and applied, since
        # rounds apply under round_lock) returns without another round.
        with self.lock:
            if self.role != "leader":
                raise RuntimeError("node is not the Raft leader")
            proposal_term = self.term
            index = self.store.append_local(self.term, {"kind": "command", "command": command})
            self.match_index[self.id] = index
        if not self.round_lock.acquire(timeout=5):
            raise RuntimeError("Raft majority is unavailable; write outcome is unknown")
        try:
            with self.lock:
                committed = self.role == "leader" and self.term == proposal_term and self.commit_index >= index
            acknowledgments = self.majority if committed else self._replicate_round_locked()
            with self.lock:
                if self.role != "leader" or self.term != proposal_term:
                    raise RuntimeError("Raft leadership changed; write outcome is unknown")
                if acknowledgments < self.majority or self.commit_index < index:
                    raise RuntimeError("Raft majority is unavailable; write outcome is unknown")
                result = self.results.pop(index, None)
        finally:
            self.round_lock.release()
        if isinstance(result, str):
            raise ValueError(result)
        return result


def serve_raft(node: RaftNode, address: tuple[str, int]) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer(address, make_raft_handler(node))
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, name=f"metadata-raft-http-{node.id}", daemon=True)
    thread.start()
    return server
