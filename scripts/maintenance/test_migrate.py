import base64
import copy
import contextlib
import io
import json
import pathlib
import tempfile
import types
import unittest
from unittest.mock import patch

import migrate

LAYOUT = [dict(id=3, startKey="", endKey="g", replicaIds=[1, 2, 3]),
          dict(id=4, startKey="g", endKey="m", replicaIds=[2, 3, 4]),
          dict(id=2, startKey="m", endKey="", replicaIds=[1, 2, 3])]


class PlanningTests(unittest.TestCase):
    def test_rejects_gaps_overlaps_duplicates_and_boolean_ids(self):
        self.assertEqual(migrate.validate_layout(LAYOUT), LAYOUT)
        for index, key, value in ((1, "startKey", "h"), (1, "startKey", "f"),
                                  (0, "id", True), (1, "id", 3), (0, "replicaIds", [1, 1]),
                                  (0, "replicaIds", [True])):
            bad = copy.deepcopy(LAYOUT)
            bad[index][key] = value
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                migrate.validate_layout(bad)

    def test_fresh_config_has_real_subset_membership_and_no_source_mounts(self):
        config = migrate.destination_config("fresh", LAYOUT, "sha256:kv", "sha256:metadata", True, "owner")
        for name, service in config["services"].items():
            self.assertNotIn("container_name", service)
            self.assertEqual(service["labels"], {"kvmaintenance.owner": "owner"})
            for port in service.get("ports", []):
                self.assertTrue(port.startswith("127.0.0.1:"))
            for mount in service.get("volumes", []):
                self.assertIn(mount.split(":")[0], config["volumes"])
        self.assertIn("kv4", config["services"])
        self.assertEqual(json.loads(config["services"]["kv4"]["environment"]["KV_RANGE_LAYOUT_JSON"])[1]["replicaIds"], [2, 3, 4])

    def test_replica_placement_counts_binary_values_without_inventing_balance(self):
        entries = [dict(key=k, value=base64.b64encode(bytes([0, 255])).decode()) for k in ("b-key", "h-key", "x-key")]
        counts = migrate.placement(LAYOUT, entries)
        self.assertEqual([counts["ranges"][str(i)]["keys"] for i in (3, 4, 2)], [1, 1, 1])
        self.assertEqual(counts["nodes"]["1"]["keys"], 2)
        self.assertEqual(counts["nodes"]["4"]["keys"], 1)
        self.assertEqual(counts["nodes"]["4"]["logical_bytes"], 7)

    def test_describes_actual_split_and_replaced_replica(self):
        source = [dict(id=1, startKey="", endKey="m", replicaIds=[1, 2, 3]),
                  dict(id=2, startKey="m", endKey="", replicaIds=[1, 2, 3])]
        change = migrate.describe_changes(source, LAYOUT)
        self.assertEqual(change["splits"], [dict(source_range=1, destination_ranges=[3, 4])])
        self.assertEqual(change["replica_changes"][0]["removed_nodes"], [1])
        self.assertEqual(change["replica_changes"][0]["added_nodes"], [4])
        with self.assertRaises(ValueError):
            migrate.describe_changes(source, source)

    def test_unlabelled_destination_volume_collision_is_rejected(self):
        fake = types.SimpleNamespace(args=types.SimpleNamespace(target="fresh"),
            config=migrate.destination_config("fresh", LAYOUT, "kv", "meta"),
            command=lambda args: "fresh_kv4-data" if "volume" in args else "")
        with self.assertRaisesRegex(ValueError, "unlabelled"):
            migrate.Migration.check_destination_names(fake)

    def test_cleanup_refuses_foreign_and_source_containers(self):
        for cid, owner in (("foreign", "other"), ("source-id", "owner")):
            calls = []
            fake = types.SimpleNamespace(owner="owner", ids={"kv1": "source-id"}, dest=["compose"],
                inspect=lambda value: dict(Config=dict(Labels={"kvmaintenance.owner": owner})),
                command=lambda args, **kwargs: calls.append(args) or cid)
            with self.assertRaises(RuntimeError):
                migrate.Migration.stop_destination(fake)
            self.assertFalse(any(args[:2] == ["docker", "stop"] for args in calls))


class FakeMigration(migrate.Migration):
    def __init__(self, args, layout, fail_import=False, fail_stop=False):
        super().__init__(args, layout)
        self.calls = []
        self.fail_import, self.fail_stop = fail_import, fail_stop

    def discover(self):
        self.ids = {name: "source-" + name for name in migrate.KV + migrate.META}
        self.source_volumes = {name: "source-volume-" + name for name in self.ids}
        self.source_layout = [dict(id=1, startKey="", endKey="m", replicaIds=[1, 2, 3]),
                              dict(id=2, startKey="m", endKey="", replicaIds=[1, 2, 3])]

    def command(self, args, **kwargs):
        self.calls.append(args)
        if args[:2] == ["docker", "stop"] and self.fail_stop:
            self.fail_stop = False
            raise RuntimeError("partial stop failure")
        if args[:3] == ["docker", "image", "inspect"]:
            return "sha256:image"
        if args[:2] == ["docker", "run"]:
            return json.dumps(dict(sha256="digest", entries=[dict(key=key, value="MQ==") for key in ("b-key", "h-key", "x-key")]))
        if "ps" in args and args[-1] in self.config["services"]:
            return "dest-" + args[-1]
        return ""

    def api(self, *args, **kwargs):
        return dict(transactions=[], version=0, ranges=[])

    def assert_stopped(self):
        pass

    def audit_destination(self, expected):
        return True

    def tool(self, action, data=None):
        if action == "import" and self.fail_import:
            raise RuntimeError("import rejected")
        return dict(status="PASS")

    def stop_destination(self):
        self.calls.append(["stop-owned-destination"])

    def stop_export(self):
        self.calls.append(["stop-owned-exporter"])


class OrderingTests(unittest.TestCase):
    def exercise(self, fail_import=False, fail_stop=False):
        with tempfile.TemporaryDirectory() as directory, patch.object(migrate, "ROOT", pathlib.Path(directory)):
            args = types.SimpleNamespace(target="fresh", publish=False)
            m = FakeMigration(args, LAYOUT, fail_import, fail_stop)
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                result = m.run()
            return result, m.calls, m.report

    def test_success_keeps_source_stopped_and_checks_destination_faults(self):
        result, calls, report = self.exercise()
        self.assertEqual(result, 0)
        self.assertEqual(report["status"], "PASS")
        self.assertFalse(any(args[:2] == ["docker", "start"] and any("source-" in x for x in args) for args in calls))
        self.assertTrue(any(args[:2] == ["docker", "kill"] and args[-1] == "dest-kv4" for args in calls))
        self.assertIn("verify_after_restart", report)

    def test_failure_stops_destination_before_source_restart(self):
        result, calls, report = self.exercise(fail_import=True)
        self.assertEqual(result, 1)
        stop = calls.index(["stop-owned-destination"])
        resume = next(i for i, args in enumerate(calls) if args[:2] == ["docker", "start"] and "source-kv1" in args)
        self.assertLess(stop, resume)
        self.assertEqual(report["status"], "FAIL")

    def test_partial_source_stop_failure_also_requests_recovery(self):
        result, calls, report = self.exercise(fail_stop=True)
        self.assertEqual(result, 1)
        self.assertTrue(any(args[:2] == ["docker", "start"] and "source-kv1" in args for args in calls))
        self.assertNotIn(["stop-owned-destination"], calls)


if __name__ == "__main__":
    unittest.main()
