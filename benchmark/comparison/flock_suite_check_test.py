"""Unit tests for flock_suite_check report verification."""

from argparse import Namespace
import hashlib
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from contextlib import redirect_stdout

sys.path.insert(0, str(Path(__file__).resolve().parent))
import flock_suite_check


class FlockSuiteCheckReportTest(unittest.TestCase):
    def _run_verify_report(self, plan, report_strategy, rank0_extra=None):
        sql = "SELECT k, COUNT(*) FROM t GROUP BY k ORDER BY 2 DESC LIMIT 1"
        manifest = {
            "version": 1,
            "layout": "catalog",
            "catalog": [{"sql": sql, **plan}],
            "images": [{"rank": 0}, {"rank": 1}],
        }
        raw_manifest = json.dumps(manifest, separators=(",", ":")).encode()
        snapshot = hashlib.sha256(raw_manifest).hexdigest()
        rank0 = {"rank": 0, "map_rows": 2, "gather_rows": 3, **(rank0_extra or {})}
        rank1 = {"rank": 1, "map_rows": 1, "gather_rows": 0}
        report_entry = {
            "query": 1,
            "strategy": report_strategy,
            "snapshot": snapshot,
            "rows": [["a", 5]],
            "workers": [rank0, rank1],
        }
        cases = [["q1", sql, [["a", 5]]]]

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            image_dir = root / "image"
            image_dir.mkdir()
            (image_dir / "manifest.json").write_bytes(raw_manifest)
            cases_path = root / "cases.json"
            cases_path.write_text(json.dumps(cases))
            report_path = root / "report.jsonl"
            report_path.write_text(json.dumps(report_entry) + "\n")
            args = Namespace(
                image=image_dir,
                cases=cases_path,
                reference=root / "ref",
                worker="unused",
                report=report_path,
            )

            buf = io.StringIO()
            with redirect_stdout(buf):
                flock_suite_check.verify_report(args)
            return json.loads(buf.getvalue().strip())

    def test_accepts_count_threshold_top_k_runtime_strategy(self):
        plan = {"strategy": "partial-aggregate", "count_threshold_limit": 1}

        result = self._run_verify_report(
            plan, "count-threshold-top-k", {"count_fallback": False}
        )

        self.assertIsNone(result["error"])

    def test_accepts_count_threshold_gather_fallback_runtime_strategy(self):
        plan = {"strategy": "partial-aggregate", "count_threshold_limit": 1}

        result = self._run_verify_report(
            plan, "count-threshold-gather-fallback", {"count_fallback": True}
        )

        self.assertIsNone(result["error"])

    def test_accepts_hash_shuffle_final_top_k_runtime_strategy(self):
        plan = {"strategy": "partial-aggregate", "group_shuffle_limit": 1}

        result = self._run_verify_report(
            plan, "hash-shuffle-final-top-k", {"owned_rows": 2, "shuffle_rows": 2}
        )

        self.assertIsNone(result["error"])

    def test_accepts_base_strategy_when_runtime_override_absent(self):
        plan = {"strategy": "partial-aggregate", "count_threshold_limit": 1}

        result = self._run_verify_report(plan, "partial-aggregate")

        self.assertIsNone(result["error"])

    def test_rejects_mismatched_count_fallback_strategy(self):
        plan = {"strategy": "partial-aggregate", "count_threshold_limit": 1}

        with self.assertRaisesRegex(ValueError, "incomplete distributed map"):
            self._run_verify_report(
                plan, "count-threshold-top-k", {"count_fallback": True}
            )

    def test_rejects_runtime_rename_without_plan_capability(self):
        plan = {"strategy": "partial-aggregate"}

        with self.assertRaisesRegex(ValueError, "incomplete distributed map"):
            self._run_verify_report(
                plan, "count-threshold-top-k", {"count_fallback": False}
            )


if __name__ == "__main__":
    unittest.main()
