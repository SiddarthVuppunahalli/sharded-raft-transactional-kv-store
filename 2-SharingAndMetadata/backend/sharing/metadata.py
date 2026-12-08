"""Durable metadata state machine for the sharing service."""

from __future__ import annotations

import json
import re
import sqlite3
import threading
from pathlib import Path


# Records use canonical sorted participant/acknowledgment arrays. Keep completed
# history durable while indexing only the work recovery still needs to deliver.
OUTSTANDING_PREDICATE = (
    "json_extract(record, '$.status') = 'PENDING' OR "
    "json_extract(record, '$.acknowledged') != json_extract(record, '$.participants')"
)


class MetadataError(ValueError):
    """A metadata command is invalid or uses a stale version."""


class MetadataStore:
    """Stores the Raft log and applied metadata in a synchronous SQLite DB."""

    def __init__(self, directory: str | Path):
        path = Path(directory)
        path.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.db = sqlite3.connect(path / "metadata.sqlite3", check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript(
            """
            CREATE TABLE IF NOT EXISTS raft_meta (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                current_term INTEGER NOT NULL,
                voted_for INTEGER,
                commit_index INTEGER NOT NULL
            );
            INSERT OR IGNORE INTO raft_meta VALUES (1, 0, NULL, 0);
            CREATE TABLE IF NOT EXISTS raft_log (
                log_index INTEGER PRIMARY KEY,
                term INTEGER NOT NULL,
                entry TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS metadata_state (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                version INTEGER NOT NULL,
                last_applied INTEGER NOT NULL,
                ranges TEXT NOT NULL
            );
            INSERT OR IGNORE INTO metadata_state VALUES (1, 0, 0, '[]');
            CREATE TABLE IF NOT EXISTS metadata_clock (
                id INTEGER PRIMARY KEY CHECK (id = 1), timestamp INTEGER NOT NULL
            );
            INSERT OR IGNORE INTO metadata_clock VALUES (1, 0);
            CREATE TABLE IF NOT EXISTS transaction_lease_clock (
                id INTEGER PRIMARY KEY CHECK (id = 1), tick INTEGER NOT NULL
            );
            INSERT OR IGNORE INTO transaction_lease_clock VALUES (1, 0);
            CREATE TABLE IF NOT EXISTS transactions (
                txn_id TEXT PRIMARY KEY,
                record TEXT NOT NULL
            );
            """
        )
        self.db.execute(
            "CREATE INDEX IF NOT EXISTS transactions_outstanding ON transactions(txn_id) WHERE "
            + OUTSTANDING_PREDICATE
        )
        self.db.commit()

    def close(self) -> None:
        with self.lock:
            self.db.close()

    def raft_state(self) -> tuple[int, int | None, int, int, int]:
        with self.lock:
            term, voted_for, commit = self.db.execute(
                "SELECT current_term, voted_for, commit_index FROM raft_meta WHERE id=1"
            ).fetchone()
            row = self.db.execute(
                "SELECT log_index, term FROM raft_log ORDER BY log_index DESC LIMIT 1"
            ).fetchone()
            return term, voted_for, commit, row[0] if row else 0, row[1] if row else 0

    def update_term_vote(self, term: int, voted_for: int | None) -> None:
        with self.lock, self.db:
            self.db.execute(
                "UPDATE raft_meta SET current_term=?, voted_for=? WHERE id=1",
                (term, voted_for),
            )

    def log_term(self, index: int) -> int | None:
        if index == 0:
            return 0
        with self.lock:
            row = self.db.execute(
                "SELECT term FROM raft_log WHERE log_index=?", (index,)
            ).fetchone()
            return row[0] if row else None

    def log_entries(self, start: int, limit: int = 256) -> list[dict]:
        with self.lock:
            rows = self.db.execute(
                "SELECT log_index, term, entry FROM raft_log "
                "WHERE log_index>=? ORDER BY log_index LIMIT ?",
                (start, limit),
            ).fetchall()
        return [
            {"index": index, "term": term, "entry": json.loads(entry)}
            for index, term, entry in rows
        ]

    def append_local(self, term: int, entry: dict) -> int:
        with self.lock, self.db:
            index = self.db.execute(
                "SELECT COALESCE(MAX(log_index), 0)+1 FROM raft_log"
            ).fetchone()[0]
            self.db.execute(
                "INSERT INTO raft_log VALUES (?, ?, ?)",
                (index, term, json.dumps(entry, separators=(",", ":"))),
            )
            return index

    def append_from_leader(
        self, previous_index: int, previous_term: int, entries: list[dict]
    ) -> tuple[bool, int]:
        with self.lock, self.db:
            if previous_index:
                row = self.db.execute(
                    "SELECT term FROM raft_log WHERE log_index=?", (previous_index,)
                ).fetchone()
                if not row or row[0] != previous_term:
                    last = self.db.execute(
                        "SELECT COALESCE(MAX(log_index), 0) FROM raft_log"
                    ).fetchone()[0]
                    return False, last + 1

            for item in entries:
                index, term = int(item["index"]), int(item["term"])
                existing = self.db.execute(
                    "SELECT term FROM raft_log WHERE log_index=?", (index,)
                ).fetchone()
                if existing and existing[0] == term:
                    continue
                commit = self.db.execute(
                    "SELECT commit_index FROM raft_meta WHERE id=1"
                ).fetchone()[0]
                if index <= commit:
                    return False, commit + 1
                self.db.execute("DELETE FROM raft_log WHERE log_index>=?", (index,))
                self.db.execute(
                    "INSERT INTO raft_log VALUES (?, ?, ?)",
                    (
                        index,
                        term,
                        json.dumps(item["entry"], separators=(",", ":")),
                    ),
                )
            return True, previous_index + len(entries)

    def set_commit_index(self, index: int) -> None:
        with self.lock, self.db:
            self.db.execute(
                "UPDATE raft_meta SET commit_index=MAX(commit_index, ?) WHERE id=1",
                (index,),
            )

    def apply_committed(self) -> dict[int, str | int | None]:
        """Apply committed commands in order and persist each resulting snapshot."""
        results: dict[int, str | int | None] = {}
        with self.lock, self.db:
            commit = self.db.execute(
                "SELECT commit_index FROM raft_meta WHERE id=1"
            ).fetchone()[0]
            version, applied, ranges_json = self.db.execute(
                "SELECT version, last_applied, ranges FROM metadata_state WHERE id=1"
            ).fetchone()
            ranges = json.loads(ranges_json)
            for index in range(applied + 1, commit + 1):
                row = self.db.execute(
                    "SELECT entry FROM raft_log WHERE log_index=?", (index,)
                ).fetchone()
                if not row:
                    raise RuntimeError(f"committed Raft entry {index} is missing")
                entry = json.loads(row[0])
                result = None
                if entry.get("kind") == "command":
                    try:
                        if entry["command"].get("type") == "next_timestamp":
                            self.db.execute("UPDATE metadata_clock SET timestamp=timestamp+1 WHERE id=1")
                            result = self.db.execute("SELECT timestamp FROM metadata_clock WHERE id=1").fetchone()[0]
                        elif entry["command"].get("type", "").startswith("txn_"):
                            result = self.apply_transaction(entry["command"])
                        else:
                            updated = apply_command(ranges, version, entry["command"])
                            # Retained history pins physical range identity, even
                            # after all acks: old snapshots/retries still need it.
                            old = {r["id"]: range_binding(r) for r in ranges}
                            new = {r["id"]: range_binding(r) for r in updated}
                            records = [json.loads(row[0]) for row in self.db.execute("SELECT record FROM transactions")]
                            protected = {rid for record in records for rid in record["participants"]}
                            # Online splits are the one allowed change: once no
                            # transaction on the range is still open, the range
                            # keeps its lower half under the same ID and the
                            # upper half moves to new ranges on the same replicas.
                            open_ranges = {rid for record in records
                                           if record["status"] == "PENDING" or record["acknowledged"] != record["participants"]
                                           for rid in record["participants"]}
                            for rid in protected:
                                if old.get(rid) == new.get(rid):
                                    continue
                                if rid in open_ranges or not is_split(old, new, rid):
                                    raise MetadataError("transaction topology conflict: retained history pins range boundaries and replicas")
                            ranges = updated
                            version += 1
                    except MetadataError as exc:
                        result = str(exc)
                results[index] = result
                self.db.execute(
                    "UPDATE metadata_state SET version=?, last_applied=?, ranges=? "
                    "WHERE id=1",
                    (version, index, json.dumps(ranges, separators=(",", ":"))),
                )
        return results

    def transaction(self, txn_id: str) -> dict | None:
        with self.lock:
            row = self.db.execute("SELECT record FROM transactions WHERE txn_id=?", (txn_id,)).fetchone()
            return json.loads(row[0]) if row else None

    def outstanding_transactions(self) -> list[dict]:
        with self.lock:
            return [json.loads(row[0]) for row in self.db.execute(
                "SELECT record FROM transactions WHERE " + OUTSTANDING_PREDICATE + " ORDER BY txn_id"
            )]

    def topology_pins(self) -> dict:
        with self.lock:
            ids = sorted({rid for row in self.db.execute("SELECT record FROM transactions")
                          for rid in json.loads(row[0])["participants"]})
            return dict(pinnedRangeIds=ids, policy="retained-history", onlineChangesSupported=False)

    def apply_transaction(self, command: dict) -> dict:
        """Only called from apply_committed, in its SQLite transaction and lock.

        All checks precede mutations: a rejected command must have no effects.
        A final decision and its timestamp are one atomic replicated operation.
        """
        if command["type"] == "txn_lease_tick":
            # Replicated logical time, independent of MVCC timestamps and host
            # clocks. No quorum means no ticks and no inferred aborts.
            self.db.execute("UPDATE transaction_lease_clock SET tick=tick+1 WHERE id=1")
            tick = self.db.execute("SELECT tick FROM transaction_lease_clock WHERE id=1").fetchone()[0]
            expired = 0
            for record in self.outstanding_transactions():
                if record["status"] == "PENDING" and record.get("ownerToken") and record["leaseExpiresAtTick"] <= tick:
                    record["status"] = "ABORTED"
                    self.db.execute("UPDATE transactions SET record=? WHERE txn_id=?",
                                    (json.dumps(record, separators=(",", ":")), record["txnId"]))
                    expired += 1
            return {"tick": tick, "expired": expired}
        txn_id = command.get("txnId")
        if not isinstance(txn_id, str) or not txn_id or len(txn_id) > 128:
            raise MetadataError("transaction ID must be 1..128 characters")
        kind = command["type"]
        record = self.transaction(txn_id)
        if kind == "txn_begin":
            owner = command.get("ownerToken")
            if owner is not None and (not isinstance(owner, str) or not owner or len(owner) > 128):
                raise MetadataError("ownerToken must be 1..128 characters")
            request_hash = command.get("requestHash")
            if not isinstance(request_hash, str) or not re.fullmatch(r"[0-9a-f]{64}", request_hash):
                raise MetadataError("requestHash must be a lowercase SHA-256 digest")
            participants = command.get("participants")
            if not isinstance(participants, list) or not participants:
                raise MetadataError("participants must be a nonempty range ID list")
            participants = sorted(integer(p, "participant range ID") for p in participants)
            if len(set(participants)) != len(participants):
                raise MetadataError("duplicate participant range ID")
            if record:
                if record["participants"] != participants or record["requestHash"] != request_hash:
                    raise MetadataError("transaction request and participant set are immutable")
                if record.get("participantRanges") is not None and command.get("participantRanges") is not None:
                    if bindings(command["participantRanges"], participants) != record["participantRanges"]:
                        raise MetadataError("transaction participant ranges are immutable")
                # Begin never steals ownership or renews an abandoned lease.
                return record
            participant_ranges = None
            if "participantRanges" in command:
                participant_ranges = bindings(command["participantRanges"], participants)
                current = {r["id"]: range_binding(r) for r in self.snapshot()["ranges"]}
                if any(current.get(r["id"]) != r for r in participant_ranges):
                    raise MetadataError("transaction topology conflict: stale participant ranges")
            self.db.execute("UPDATE metadata_clock SET timestamp=timestamp+1 WHERE id=1")
            timestamp = self.db.execute("SELECT timestamp FROM metadata_clock WHERE id=1").fetchone()[0]
            record = dict(txnId=txn_id, requestHash=request_hash, participants=participants, acknowledged=[],
                          startTimestamp=timestamp, commitTimestamp=0, status="PENDING")
            if participant_ranges is not None:
                record["participantRanges"] = participant_ranges
            if owner is not None:
                tick = self.db.execute("SELECT tick FROM transaction_lease_clock WHERE id=1").fetchone()[0]
                record.update(ownerToken=owner, leaseExpiresAtTick=tick + 30)
        elif kind == "txn_renew":
            if record is None or not record.get("ownerToken") or command.get("ownerToken") != record["ownerToken"]:
                raise MetadataError("transaction owner is fenced")
            if record["status"] != "PENDING":
                return record # terminal retries cannot resurrect the lease
            tick = self.db.execute("SELECT tick FROM transaction_lease_clock WHERE id=1").fetchone()[0]
            record["leaseExpiresAtTick"] = tick + 30
        elif kind == "txn_decide":
            if record is None:
                raise MetadataError("transaction must be begun before deciding")
            decision = command.get("status")
            if decision not in ("COMMITTED", "ABORTED"):
                raise MetadataError("decision must be COMMITTED or ABORTED")
            if record["status"] != "PENDING":
                if record["status"] != decision:
                    raise MetadataError("transaction decision is immutable")
                return record
            if record.get("ownerToken") and command.get("ownerToken") != record["ownerToken"]:
                raise MetadataError("transaction owner is fenced")
            if decision == "COMMITTED":
                self.db.execute("UPDATE metadata_clock SET timestamp=timestamp+1 WHERE id=1")
                record["commitTimestamp"] = self.db.execute("SELECT timestamp FROM metadata_clock WHERE id=1").fetchone()[0]
            record["status"] = decision
        elif kind == "txn_ack":
            if record is None or record["status"] == "PENDING":
                raise MetadataError("cannot acknowledge an undecided transaction")
            participant = integer(command.get("rangeId"), "participant range ID")
            if participant not in record["participants"]:
                raise MetadataError("range is not a transaction participant")
            record["acknowledged"] = sorted(set(record["acknowledged"] + [participant]))
        else:
            raise MetadataError("unknown transaction command")
        self.db.execute("INSERT OR REPLACE INTO transactions VALUES (?, ?)",
                        (txn_id, json.dumps(record, separators=(",", ":"))))
        return record

    def snapshot(self) -> dict:
        with self.lock:
            version, ranges = self.db.execute(
                "SELECT version, ranges FROM metadata_state WHERE id=1"
            ).fetchone()
            return {"version": version, "ranges": json.loads(ranges)}


def boundary(value: str | None) -> str:
    if value is None:
        return ""
    if not isinstance(value, str):
        raise MetadataError("range boundaries must be text or null")
    value.encode("utf-8")
    return value


def integer(value, name: str, minimum: int = 1) -> int:
    if type(value) is not int or value < minimum:
        raise MetadataError(f"{name} must be an integer >= {minimum}")
    return value


def prepare_range(item: dict) -> dict:
    if not isinstance(item, dict):
        raise MetadataError("each range must be a JSON object")
    range_id = integer(item.get("id"), "range ID")
    start = boundary(item.get("startKey"))
    end = boundary(item.get("endKey"))
    replica_ids = item.get("replicaIds")
    if not isinstance(replica_ids, list) or not replica_ids:
        raise MetadataError("replicaIds must be a nonempty list")
    replica_ids = [integer(value, "replica ID") for value in replica_ids]
    leader_id = integer(item.get("leaderId", 0), "leader ID", 0)
    if len(set(replica_ids)) != len(replica_ids):
        raise MetadataError(f"range {range_id} has duplicate replica IDs")
    if leader_id and leader_id not in replica_ids:
        raise MetadataError(f"range {range_id} leader is not one of its replicas")
    if end and start >= end:
        raise MetadataError(f"range {range_id} has an invalid key interval")
    return {
        "id": range_id,
        "startKey": start or None,
        "endKey": end or None,
        "replicaIds": replica_ids,
        "leaderId": leader_id,
        "_start": start,
        "_end": end,
    }


def validate_ranges(ranges: list[dict]) -> list[dict]:
    if not ranges:
        raise MetadataError("range map must contain at least one range")
    prepared = [prepare_range(item) for item in ranges]
    if len({item["id"] for item in prepared}) != len(prepared):
        raise MetadataError("range IDs must be unique")
    prepared.sort(key=lambda item: item["_start"])
    if prepared[0]["_start"]:
        raise MetadataError("range map must start at the beginning of the keyspace")
    for left, right in zip(prepared, prepared[1:]):
        if not left["_end"] or left["_end"] != right["_start"]:
            raise MetadataError("ranges must meet exactly without gaps or overlaps")
    if prepared[-1]["_end"]:
        raise MetadataError("range map must extend to the end of the keyspace")
    return [public_range(item) for item in prepared]


def public_range(item: dict) -> dict:
    return {
        "id": item["id"],
        "startKey": item.get("startKey"),
        "endKey": item.get("endKey"),
        "replicaIds": item["replicaIds"],
        "leaderId": item["leaderId"],
    }


def range_binding(item: dict) -> dict:
    checked = prepare_range(item)
    return dict(id=checked["id"], startKey=checked["startKey"], endKey=checked["endKey"],
                replicaIds=sorted(checked["replicaIds"]))


def bindings(items, participants: list[int]) -> list[dict]:
    if not isinstance(items, list) or not items:
        raise MetadataError("participantRanges must be a nonempty descriptor list")
    result = sorted((range_binding(item) for item in items), key=lambda item: item["id"])
    if [r["id"] for r in result] != participants:
        raise MetadataError("participantRanges must match the complete participant set")
    return result


def apply_command(ranges: list[dict], version: int, command: dict) -> list[dict]:
    if not isinstance(command, dict):
        raise MetadataError("metadata command must be a JSON object")
    expected = integer(command.get("expectedVersion"), "expectedVersion", 0)
    if expected != version:
        raise MetadataError(f"metadata version conflict: expected {expected}, current {version}")

    kind = command.get("type")
    if kind not in ("replace_ranges", "set_leader", "set_replicas"):
        raise MetadataError(f"unknown metadata command type {kind!r}")
    if kind == "replace_ranges":
        remove_ids = command.get("removeRangeIds", [])
        additions = command.get("ranges", [])
        if not isinstance(remove_ids, list) or not isinstance(additions, list):
            raise MetadataError("removeRangeIds and ranges must be lists")
        remove_ids = [integer(value, "range ID to remove") for value in remove_ids]
        if len(remove_ids) != len(set(remove_ids)):
            raise MetadataError("removeRangeIds must contain unique positive IDs")
        if not remove_ids and not additions:
            raise MetadataError("replace_ranges must remove or add at least one range")
        remaining = {item["id"]: item for item in ranges}
        for range_id in remove_ids:
            if range_id not in remaining:
                raise MetadataError(f"range {range_id} does not exist")
            del remaining[range_id]
        for item in additions:
            descriptor = prepare_range(item)
            if descriptor["id"] in remaining:
                raise MetadataError(f"duplicate range ID {descriptor['id']}")
            remaining[descriptor["id"]] = public_range(descriptor)
        return validate_ranges(list(remaining.values()))

    range_id = integer(command.get("rangeId"), "rangeId")
    updated = [dict(item) for item in ranges]
    for index, item in enumerate(updated):
        if item["id"] != range_id:
            continue
        if kind == "set_leader":
            item["leaderId"] = command.get("leaderId", 0)
        elif kind == "set_replicas":
            item["replicaIds"] = command.get("replicaIds", [])
            item["leaderId"] = command.get("leaderId", 0)
        checked = prepare_range(item)
        updated[index] = public_range(checked)
        return updated
    raise MetadataError(f"range {range_id} does not exist")


def is_split(old: dict[int, dict], new: dict[int, dict], rid: int) -> bool:
    """Whether range rid kept its start and replicas and gave its upper keys
    only to brand-new ranges with the same replicas (bindings keyed by ID)."""
    before, after = old.get(rid), new.get(rid)
    if after is None or after["startKey"] != before["startKey"] or after["replicaIds"] != before["replicaIds"]:
        return False
    cut, old_end = boundary(after["endKey"]), boundary(before["endKey"])
    if not cut or (old_end and cut >= old_end):
        return False
    for other in new.values():
        start = boundary(other["startKey"])
        if start >= cut and (not old_end or start < old_end):
            if other["id"] in old or other["replicaIds"] != before["replicaIds"]:
                return False
    return True


def find_range(ranges: list[dict], key: str) -> dict | None:
    for item in ranges:
        start = boundary(item.get("startKey"))
        end = boundary(item.get("endKey"))
        if key >= start and (not end or key < end):
            return item
    return None
