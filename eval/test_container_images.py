import copy
import json
import subprocess
import unittest
from unittest.mock import Mock

from container_images import collect


class ContainerImageChecks(unittest.TestCase):
    def records(self):
        return [dict(Id="container-" + name, Image="sha256:old-image-without-local-tag",
                     Config=dict(Labels={"com.docker.compose.service": name,
                                         "com.docker.compose.project": "kvstore"}),
                     State=dict(Running=True)) for name in ("kv1", "metadata")]

    def test_uses_live_container_identity_without_image_lookup(self):
        run = Mock(return_value=json.dumps(self.records()))
        images = collect(["container-kv1", "container-metadata"], ["kv1", "metadata"], run)
        self.assertEqual(images["metadata"], "sha256:old-image-without-local-tag")
        self.assertEqual(run.call_args.args[0],
                         ["docker", "inspect", "--type", "container", "container-kv1", "container-metadata"])
        self.assertEqual(run.call_count, 1)

    def test_rejects_missing_stopped_duplicate_and_foreign_containers(self):
        for failure in ("missing", "stopped", "duplicate", "foreign"):
            records = copy.deepcopy(self.records())
            if failure == "missing":
                records.pop()
            elif failure == "stopped":
                records[1]["State"]["Running"] = False
            elif failure == "duplicate":
                records[1]["Config"]["Labels"]["com.docker.compose.service"] = "kv1"
            else:
                records[1]["Config"]["Labels"]["com.docker.compose.project"] = "other"
            with self.subTest(failure=failure), self.assertRaises(ValueError):
                collect(["one", "two"], ["kv1", "metadata"], Mock(return_value=json.dumps(records)))

    def test_docker_errors_are_not_replaced_with_missing_evidence(self):
        with self.assertRaises(subprocess.CalledProcessError):
            collect(["one"], ["kv1"], Mock(side_effect=subprocess.CalledProcessError(1, ["docker"])))
