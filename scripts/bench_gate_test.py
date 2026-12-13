#!/usr/bin/env python3
"""Regression checks for benchmark measurement parsing."""
import tempfile
import unittest
from pathlib import Path

try:
    from scripts.bench_gate import (
        extract_baseline,
        is_higher_better,
        main,
        parse_results,
    )
except ModuleNotFoundError:
    from bench_gate import (
        extract_baseline,
        is_higher_better,
        main,
        parse_results,
    )


class BenchmarkResultsTest(unittest.TestCase):
    def test_whitespace_and_tsv_keep_full_metric_name(self):
        with tempfile.TemporaryDirectory() as directory:
            results = Path(directory) / "results.tsv"
            results.write_text("Query sum (Q1-Q22)  81.30\n"
                               "Load total\t126.39\n"
                               "single 7\n", encoding="utf-8")
            self.assertEqual(parse_results(results), {
                "query_sum_q1_q22": 81.30,
                "load_total": 126.39,
                "single": 7.0,
            })


class HigherIsBetterTest(unittest.TestCase):
    def test_compound_throughput_metrics(self):
        for key in ("tps", "tps_p95", "qps_avg", "tpm_total", "rps_peak",
                    "ops_total", "ops_1m"):
            with self.subTest(key=key):
                self.assertTrue(is_higher_better(key))

    def test_uppercase_and_mixed_case_throughput_metrics(self):
        for key in ("TPS", "QPS", "TPM_TOTAL", "Rps_Peak", "Ops_1m"):
            with self.subTest(key=key):
                self.assertTrue(is_higher_better(key))
        for key in ("TPS_ERRORS", "Ops_Fail", "QPS_DROP"):
            with self.subTest(key=key):
                self.assertFalse(is_higher_better(key))

    def test_error_and_substring_metrics_stay_lower_is_better(self):
        for key in ("ops_errors", "tps_error_count", "qps_failures",
                    "drops", "nops", "latency_p95", "p50"):
            with self.subTest(key=key):
                self.assertFalse(is_higher_better(key))


class BaselineAndMainTest(unittest.TestCase):
    def test_extract_baseline_prefers_newest_and_respects_disclaimer(self):
        with tempfile.TemporaryDirectory() as directory:
            history = Path(directory) / "BenchmarkHistory.md"
            history.write_text(
                "## 2026-12-01 Newest\n"
                "| `query_time` | 10.0 |\n"
                "**2026-12-02 correction:** retained as raw observations\n"
                "| `query_time` | 999.0 |\n"
                "| `retracted_metric` | 123.0 |\n"
                "\n"
                "## 2026-11-01 Older\n"
                "| `query_time` | 50.0 |\n"
                "| `tps` | 800.0 |\n"
                "- **Load:** 1200 ms total\n",
                encoding="utf-8",
            )
            baseline = extract_baseline(history)
            self.assertEqual(baseline["query_time"], 10.0)
            self.assertEqual(baseline["tps"], 800.0)
            self.assertAlmostEqual(baseline["load"], 1.2)
            self.assertNotIn("retracted_metric", baseline)

    def test_main_regression_pass_zero_baseline_and_malformed_json(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            history = root / "history.md"
            history.write_text(
                "## 2026-12-01\n"
                "| `query_time` | 100.0 |\n"
                "| `zero_metric` | 0.0 |\n",
                encoding="utf-8",
            )

            ok_res = root / "ok.json"
            ok_res.write_text('{"query_time": 105.0, "zero_metric": 1.0}', encoding="utf-8")
            self.assertEqual(main(["--history", str(history), "--results", str(ok_res)]), 0)

            reg_res = root / "reg.json"
            reg_res.write_text('{"query_time": 120.0}', encoding="utf-8")
            self.assertEqual(main(["--history", str(history), "--results", str(reg_res)]), 1)

            bad_json = root / "bad.json"
            bad_json.write_text('{"query_time":', encoding="utf-8")
            self.assertEqual(main(["--history", str(history), "--results", str(bad_json)]), 2)

            neg_tsv = root / "neg.tsv"
            neg_tsv.write_text("query_time\t-999\n", encoding="utf-8")
            self.assertEqual(main(["--history", str(history), "--results", str(neg_tsv)]), 1)

    def test_tpch_query_key_canonicalization_and_json_baseline(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            history = root / "BenchmarkHistory.md"
            history.write_text(
                "## 2026-12-01\n"
                "| Q01 | 10.0 |\n"
                "| Q2 | 20.0 |\n"
                "- **Query sum (Q1-Q22):** **0.220 s**\n",
                encoding="utf-8",
            )
            baseline = extract_baseline(history)
            self.assertEqual(baseline["q1_ms"], 10.0)
            self.assertEqual(baseline["q2_ms"], 20.0)

            res = root / "results.json"
            res.write_text(
                '{"q1_ms": 10.5, "q2_ms": 20.5, "query_sum_q1_q22": 0.225}\n',
                encoding="utf-8",
            )
            self.assertEqual(main(["--history", str(history), "--results", str(res)]), 0)

            # A regression on q1_ms must now be caught rather than skipped as an
            # unmatched key (BLD-10).
            reg = root / "reg.json"
            reg.write_text(
                '{"q1_ms": 15.0, "q2_ms": 20.0, "query_sum_q1_q22": 0.220}\n',
                encoding="utf-8",
            )
            self.assertEqual(main(["--history", str(history), "--results", str(reg)]), 1)

            # Structured JSON baselines are accepted directly.
            base_json = root / "baseline.json"
            base_json.write_text('{"q1_ms": 10.0, "geomean_ms": 12.0}\n', encoding="utf-8")
            self.assertEqual(main(["--history", str(base_json), "--results", str(res)]), 0)


if __name__ == "__main__":
    unittest.main()
