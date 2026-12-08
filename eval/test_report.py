import contextlib
import io
import json
import pathlib
import tempfile
import unittest

import report


class ReportTests(unittest.TestCase):
    def sample(self):
        return dict(label="bank-failover", workload="bank", concurrency=4,
                    ok=20, errors=1, duration_sec=30, throughput_ops_per_sec=0.67,
                    correctness="OK", details="5 audits, 0 violations, 4 aborted transfers",
                    read=dict(count=0, p50_ms=0, p99_ms=0),
                    write=dict(count=20, p50_ms=100, p99_ms=200), max_unavailability_ms=50,
                    timeline=[dict(t=i, ok=2, errors=0) for i in range(4)])

    def test_timeline_does_not_invent_fault_window(self):
        chart = report.timeline_chart(self.sample())
        self.assertNotIn('class="band"', chart)
        self.assertIn("completed attempts/s", chart)

    def test_report_handles_provenance_and_escapes_labels(self):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory)
            sample = self.sample()
            sample["label"] = "<script>failover</script>"
            (path / "bank.json").write_text(json.dumps(sample), encoding="utf-8")
            (path / "provenance.json").write_text(json.dumps(dict(
                deployment="transactions", commit="abc123", working_tree="M README.md")), encoding="utf-8")
            with contextlib.redirect_stdout(io.StringIO()):
                report.main(directory)
            page = (path / "report.html").read_text(encoding="utf-8")
            self.assertIn("abc123", page)
            self.assertIn("working tree: modified", page)
            self.assertNotIn("<script>", page)
            self.assertIn("&lt;script&gt;", page)
            self.assertIn("0.67", page)
            self.assertIn("not committed transfers", page)


if __name__ == "__main__":
    unittest.main()
