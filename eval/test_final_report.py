import copy
import unittest

import final_report


class FinalReportChecks(unittest.TestCase):
    def fixture(self):
        source = dict(source_sha256={"source.go": "hash"}, deployment="transactions")
        validation = dict(status="PASS", rebuilt=True, go_checks="PASS", metadata_checks="PASS", source=source,
                          tests=[dict(name=n, status="PASS") for n in final_report.REQUIRED_GATES])
        migration = dict(status="PASS", source=source)
        for key in ("import", "cross_range_probe", "verify_with_replica_down", "verify_after_restart"):
            migration[key] = dict(status="PASS")
        bank = dict(workload="bank", ok=20, errors=0, duration_sec=30, throughput_ops_per_sec=0.67,
                    correctness="OK", details="5 audits, 0 violations, 4 aborted transfers")
        migration["bank_after_migration"] = bank
        runs = [dict(bank, label=label) for label in final_report.REQUIRED_RUNS]
        return source, validation, migration, runs

    def test_complete_same_code_evidence_is_accepted(self):
        final_report.validate(*self.fixture())

    def test_mixed_builds_cannot_be_presented_as_a_final_evaluation(self):
        args = copy.deepcopy(self.fixture())
        args[2]["source"] = dict(source_sha256={"source.go": "changed"})
        with self.assertRaisesRegex(ValueError, "same code"):
            final_report.validate(*args)

    def test_evaluation_only_fixes_preserve_prior_database_validation(self):
        args = copy.deepcopy(self.fixture())
        args[0]["source_sha256"]["eval/run_eval.sh"] = "new collector"
        args[2]["source"] = dict(source_sha256={"source.go": "hash", "eval/run_eval.sh": "old collector"})
        final_report.validate(*args)

    def test_missing_and_skipped_gates_are_rejected(self):
        for index, key, value in ((1, "status", "FAIL"), (1, "tests", []),
                                  (2, "verify_after_restart", dict(status="SKIPPED"))):
            args = copy.deepcopy(self.fixture())
            args[index][key] = value
            with self.assertRaises(ValueError):
                final_report.validate(*args)
        args = self.fixture()
        args[3].pop()
        with self.assertRaisesRegex(ValueError, "scenario"):
            final_report.validate(*args)


if __name__ == "__main__":
    unittest.main()
