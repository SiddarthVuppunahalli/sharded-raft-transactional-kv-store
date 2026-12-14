import copy
import json
import pathlib
import tempfile
import types
import unittest
from unittest.mock import patch

import recover_legacy
from recover_legacy import recover


class FakeRun:
    def __init__(self, status="PENDING", owner=False, running=False):
        self.ids = {name: name for name in ("metadata", "kv1", "kv2", "kv3")}
        self.report, self.calls = {}, []
        self.running = running
        self.record = dict(txnId="legacy", requestHash="a" * 64, participants=[1, 2],
                           acknowledged=[], startTimestamp=1, commitTimestamp=0, status=status)
        if owner:
            self.record.update(ownerToken="live", leaseExpiresAtTick=30)

    def discover(self):
        pass

    def command(self, args, **kwargs):
        self.calls.append(args[1])
        if args[1] == "start" and self.record["status"] != "PENDING":
            self.record["acknowledged"] = [1, 2]

    def inspect(self, cid):
        return {"State": {"Running": self.running}}

    def api(self, cid, path, body=None):
        if body:
            assert self.calls == ["stop"]
            self.calls.append("decide")
            self.record["status"] = body["status"]
        if path == "/internal/transactions":
            return {"transactions": []}
        return copy.deepcopy(self.record)

    def wait(self, fn, description, **kwargs):
        assert fn(), description


class RecoveryTests(unittest.TestCase):
    def test_cli_supplies_valid_discovery_layout_and_releases_lock(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            (root / "deploy").mkdir()
            layout = [dict(id=3, startKey="", endKey="g", replicaIds=[1, 2, 3]),
                      dict(id=4, startKey="g", endKey="m", replicaIds=[2, 3, 4]),
                      dict(id=2, startKey="m", endKey="", replicaIds=[1, 2, 3])]
            (root / "deploy" / "maintenance-layout.json").write_text(json.dumps(layout))
            run = types.SimpleNamespace(directory=root, report={})
            with patch.object(recover_legacy, "ROOT", root), \
                 patch.object(recover_legacy, "Migration", return_value=run) as constructor, \
                 patch.object(recover_legacy, "recover") as execute, \
                 patch("sys.argv", ["recover_legacy.py", "--txn-id", "legacy", "--run"]):
                self.assertEqual(recover_legacy.main(), 0)
                self.assertEqual(constructor.call_args.args[1], layout)
                execute.assert_called_once_with(run, ["legacy"])
            self.assertFalse((root / ".local-tests" / "maintenance.lock").exists())

    def test_abort_is_between_verified_shutdown_and_restart_then_acked(self):
        run = FakeRun()
        recover(run, ["legacy"])
        self.assertEqual(run.calls, ["stop", "decide", "start"])
        self.assertEqual(run.report["records_after"][0]["acknowledged"], [1, 2])

    def test_owned_records_are_rejected_before_stopping(self):
        run = FakeRun(owner=True)
        with self.assertRaises(ValueError):
            recover(run, ["legacy"])
        self.assertEqual(run.calls, [])

    def test_running_coordinator_prevents_decision(self):
        run = FakeRun(running=True)
        with self.assertRaises(RuntimeError):
            recover(run, ["legacy"])
        self.assertEqual(run.calls, ["stop", "start"])

    def test_existing_commit_is_preserved(self):
        run = FakeRun(status="COMMITTED")
        recover(run, ["legacy"])
        self.assertEqual(run.calls, ["stop", "start"])
        self.assertEqual(run.record["status"], "COMMITTED")

    def test_uncertain_decision_still_restarts_without_fabricating_ack(self):
        run = FakeRun()
        original = run.api

        def api(cid, path, body=None):
            if body:
                raise TimeoutError("unknown decision outcome")
            return original(cid, path, body)

        run.api = api
        with self.assertRaises(TimeoutError):
            recover(run, ["legacy"])
        self.assertEqual(run.calls, ["stop", "start"])
        self.assertEqual(run.record["acknowledged"], [])


if __name__ == "__main__":
    unittest.main()
