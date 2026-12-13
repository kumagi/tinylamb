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
        perturb_sql,
    )
except ModuleNotFoundError:
    from bench_gate import (
        extract_baseline,
        is_higher_better,
        main,
        parse_results,
        perturb_sql,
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

    def test_perturb_sql_renames_identifiers_preserves_literals_and_permutes_where(self):
        sql = (
            "SELECT o.o_custkey, COUNT(*) AS cnt -- lineitem comment\n"
            "FROM orders o JOIN lineitem l ON o.o_orderkey = l.l_orderkey\n"
            "WHERE o.o_orderstatus = 'lineitem' "
            "AND l.l_quantity BETWEEN 10 AND 20 "
            "AND l.l_shipmode = 'RAIL'\n"
            "GROUP BY o.o_custkey;"
        )
        p1 = perturb_sql(sql, seed=7)
        p2 = perturb_sql(sql, seed=7)
        self.assertEqual(p1, p2)
        self.assertIn("'lineitem'", p1)
        self.assertIn("-- lineitem comment", p1)
        self.assertIn("BETWEEN 10 AND 20", p1)
        self.assertNotIn("orders", p1)
        self.assertNotIn("o_custkey", p1)

    def test_perturbed_holdout_gate_blocks_nominal_only_overfit_gain(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            history = root / "history.md"
            history.write_text(
                "## 2026-12-01\n"
                "| `tpch_q72` | 100.0 |\n"
                "| `tps` | 1000.0 |\n",
                encoding="utf-8",
            )
            nominal = root / "nominal.json"
            nominal.write_text('{"tpch_q72": 50.0, "tps": 1500.0}',
                               encoding="utf-8")

            # Perturbed holdout gets almost no gain (98.0s vs 50.0s nominal ->
            # 50% nominal gain vs 2% perturbed gain -> 48% gap > 15%).
            overfit_pert = root / "overfit_pert.json"
            overfit_pert.write_text('{"tpch_q72": 98.0, "tps": 1480.0}',
                                    encoding="utf-8")
            self.assertEqual(
                main([
                    "--history", str(history),
                    "--results", str(nominal),
                    "--perturbed-results", str(overfit_pert),
                    "--max-perturbation-gap-pct", "15",
                ]),
                1,
            )

            # Genuine structural optimization transfers to perturbed holdout too.
            general_pert = root / "general_pert.json"
            general_pert.write_text('{"tpch_q72": 54.0, "tps": 1450.0}',
                                    encoding="utf-8")
            self.assertEqual(
                main([
                    "--history", str(history),
                    "--results", str(nominal),
                    "--perturbed-results", str(general_pert),
                    "--max-perturbation-gap-pct", "15",
                ]),
                0,
            )


if __name__ == "__main__":
    unittest.main()
