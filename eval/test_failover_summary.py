import os
import pathlib
import subprocess
import sys
import tempfile
import unittest

from failover_summary import MARKER, update_summary


class FailoverSummaryTests(unittest.TestCase):
    def test_recovers_partial_section_and_is_idempotent_on_windows_console(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            (root / "summary.md").write_text("Existing measurements\n\n" + MARKER + "\n", encoding="utf-8")
            (root / "failover.csv").write_text(
                "trial,fault,fault_to_leader_ms,fault_to_first_write_ms\n"
                "1,crash,1000,2000\n2,crash,3000,4000\n1,isolate,5000,10000\n", encoding="utf-8")
            environment = dict(os.environ, PYTHONIOENCODING="cp1252")
            subprocess.run([sys.executable, str(pathlib.Path(__file__).with_name("failover_summary.py")), directory],
                           env=environment, capture_output=True, check=True, timeout=10)
            first = (root / "summary.md").read_text(encoding="utf-8")
            self.assertIn("| leader crash | 2 | 2000 (1000-3000) | 3000 (2000-4000) |", first)
            self.assertIn("| leader isolate | 1 | 5000 (5000-5000) | 10000 (10000-10000) |", first)
            self.assertTrue(first.startswith("Existing measurements"))
            update_summary(root)
            self.assertEqual((root / "summary.md").read_text(encoding="utf-8"), first)
            self.assertEqual(first.count(MARKER), 1)


if __name__ == "__main__":
    unittest.main()
