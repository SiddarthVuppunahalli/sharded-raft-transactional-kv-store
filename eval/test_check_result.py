import copy
import unittest

from check_result import check


class ResultChecks(unittest.TestCase):
    def sample(self, workload="bank"):
        return dict(workload=workload, ok=20, errors=0, duration_sec=30,
                    throughput_ops_per_sec=20/30, correctness="OK",
                    details="5 audits, 0 violations, 4 aborted transfers")

    def test_valid_fault_run_can_have_request_errors(self):
        result = dict(self.sample(), errors=3)
        self.assertEqual(check(result), result)

    def test_bank_requires_audits_and_activity(self):
        for details in ("", "0 audits, 0 violations, 4 aborted transfers",
                        "5 audits, 1 violations, 4 aborted transfers",
                        "5 audits, 0 violations, 20 aborted transfers"):
            with self.subTest(details=details), self.assertRaises(ValueError):
                check(dict(self.sample(), details=details))

    def test_skipped_unknown_and_violations_are_incomplete(self):
        for workload in ("bank", "linear"):
            for status in (None, "UNKNOWN", "SKIPPED", "VIOLATION"):
                with self.subTest(workload=workload, status=status), self.assertRaises(ValueError):
                    check(dict(self.sample(workload), correctness=status))

    def test_kv_performance_is_not_labeled_a_correctness_proof(self):
        check(dict(self.sample("kv"), correctness="N/A", details=""))

    def test_invalid_measurements_fail_closed(self):
        for key, values in (("ok", (0, -1, True, 1.5, None)),
                            ("errors", (-1, False, None)),
                            ("duration_sec", (0, -1, float("nan"), None)),
                            ("throughput_ops_per_sec", (0, float("inf"), True, None))):
            for value in values:
                with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                    check(dict(self.sample(), **{key: value}))

    def test_checker_does_not_change_reported_counts(self):
        result = self.sample()
        original = copy.deepcopy(result)
        check(result)
        self.assertEqual(result, original)

    def test_a_few_reads_cannot_validate_a_stalled_write_workload(self):
        for label in ("baseline-mixed50", "baseline-write95", "scaling-c16"):
            result = dict(self.sample("kv"), label=label, ok=5, errors=96, write={"count": 0})
            with self.subTest(label=label), self.assertRaisesRegex(ValueError, "No completed writes"):
                check(result)
            check(dict(result, write={"count": 1}))


if __name__ == "__main__":
    unittest.main()
