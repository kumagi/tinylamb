"""Unit tests for suite_metrics, ORDER BY detection, and BENCH-01/BENCH-02 invariants."""

import json
import math
from pathlib import Path
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import run_12suites_adbc as adbc_runner
import suite_metrics
import tpcds
from reports.lakeserve import run_lakeserve_12suites as ls_runner
from reports.lakeserve import run_tl_dd_32t as tl_dd_runner


class OrderByDetectionTest(unittest.TestCase):
    def test_detects_top_level_order_by_and_ignores_nested_and_comments(self):
        self.assertTrue(
            suite_metrics.has_top_level_order_by("SELECT a, b FROM t ORDER BY a DESC, b")
        )
        self.assertTrue(
            suite_metrics.has_top_level_order_by(
                "WITH cte AS (SELECT x FROM t) SELECT x FROM cte ORDER\nBY x LIMIT 10"
            )
        )
        self.assertFalse(
            suite_metrics.has_top_level_order_by(
                "SELECT ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) FROM t"
            )
        )
        self.assertFalse(
            suite_metrics.has_top_level_order_by(
                "SELECT * FROM (SELECT x FROM t ORDER BY x) sub"
            )
        )
        self.assertFalse(
            suite_metrics.has_top_level_order_by(
                "SELECT 'ORDER BY x' AS label -- ORDER BY y\n/* ORDER BY z */ FROM t"
            )
        )

    def test_summarize_rows_preserves_order_when_ordered(self):
        r1 = [[1, "a"], [2, "b"]]
        r2 = [[2, "b"], [1, "a"]]

        unordered_1 = suite_metrics.summarize_rows(r1, ordered=False)
        unordered_2 = suite_metrics.summarize_rows(r2, ordered=False)
        self.assertEqual(unordered_1["checksum"], unordered_2["checksum"])
        self.assertNotEqual(unordered_1["ordered_checksum"], unordered_2["ordered_checksum"])

        ordered_1 = suite_metrics.summarize_rows(r1, ordered=True)
        ordered_2 = suite_metrics.summarize_rows(r2, ordered=True)
        self.assertNotEqual(ordered_1["checksum"], ordered_2["checksum"])
        self.assertEqual(ordered_1["bag_checksum"], ordered_2["bag_checksum"])

    def test_compare_rows_and_tpcds_compare_detect_order_reversal(self):
        a = [[2, 20.0], [1, 10.0]]
        b = [[1, 10.0], [2, 20.0]]

        self.assertIsNone(suite_metrics.compare_result_rows(a, b, ordered=False))
        self.assertIsNotNone(suite_metrics.compare_result_rows(a, b, ordered=True))
        self.assertIsNone(tpcds.compare(a, b, ordered=False))
        self.assertIsNotNone(tpcds.compare(a, b, ordered=True))


class TimingAggregationTest(unittest.TestCase):
    def test_failed_none_query_never_produces_complete_total_s(self):
        agg = suite_metrics.summarize_engine_timings({"1": 100.0, "2": None, "3": 50.0})

        self.assertFalse(agg["complete"])
        self.assertIsNone(agg["total_s"])
        self.assertAlmostEqual(agg["partial_total_s"], 0.15)
        self.assertEqual(agg["ok"], 2)
        self.assertEqual(agg["failed"], 1)
        self.assertEqual(agg["total_q"], 3)

    def test_compare_suite_metrics_geomean_median_winrate_and_drop_best_1(self):
        # q1 is a massive outlier win (-900ms), while q2..q4 are 2x slower.
        cand = {"q1": 100.0, "q2": 200.0, "q3": 200.0, "q4": 200.0}
        base = {"q1": 1000.0, "q2": 100.0, "q3": 100.0, "q4": 100.0}

        stats = suite_metrics.compare_suite_timings(cand, base)

        self.assertTrue(stats["complete_common"])
        self.assertEqual(stats["common_queries"], 4)
        self.assertAlmostEqual(stats["sum_ratio"], 700.0 / 1300.0)
        self.assertAlmostEqual(stats["geomean_ratio"], (0.1 * 2.0 * 2.0 * 2.0) ** 0.25)
        self.assertAlmostEqual(stats["median_ratio"], 2.0)
        self.assertEqual(stats["wins"], 1)
        self.assertAlmostEqual(stats["win_rate"], 0.25)
        self.assertEqual(stats["slower_2x_count"], 3)
        self.assertEqual(stats["best_query"]["query"], "q1")
        self.assertAlmostEqual(stats["drop_best_1_sum_ratio"], 2.0)

    def test_compare_suite_tracks_missing_queries_explicitly(self):
        cand = {"q1": 50.0, "q2": None}
        base = {"q1": 100.0, "q2": 500.0}

        stats = suite_metrics.compare_suite_timings(cand, base)

        self.assertFalse(stats["complete_common"])
        self.assertEqual(stats["total_queries"], 2)
        self.assertEqual(stats["common_queries"], 1)
        self.assertEqual(stats["candidate_missing"], 1)
        self.assertEqual(stats["candidate_missing_queries"], ["q2"])
        self.assertIsNone(stats["drop_best_1_sum_ratio"])

    def test_sf100_32t_report_reproduces_audited_statistics(self):
        sf100_path = (
            Path(__file__).resolve().parent
            / "reports"
            / "lakeserve"
            / "per_query_sf100_32t.json"
        )
        suites = suite_metrics.load_per_query_suites(sf100_path)
        report = suite_metrics.compare_multi_suite(suites)

        tpch = report["suites"]["tpch"]
        self.assertEqual(tpch["common_queries"], 22)
        self.assertAlmostEqual(tpch["sum_ratio"], 0.99, places=2)
        self.assertAlmostEqual(tpch["geomean_ratio"], 1.33, places=2)
        self.assertAlmostEqual(tpch["median_ratio"], 1.51, places=2)
        self.assertEqual(tpch["wins"], 8)
        self.assertEqual(tpch["best_query"]["query"], "21")
        self.assertAlmostEqual(tpch["drop_best_1_sum_ratio"], 1.97, places=2)

        overall = report["overall"]
        self.assertEqual(overall["common_queries"], 190)
        self.assertEqual(overall["wins"], 63)
        self.assertEqual(overall["suites_winning_drop_best_1"], 0)
        md = suite_metrics.format_comparison_markdown(report)
        self.assertIn("Geomean", md)
        self.assertIn("Drop-Best-1", md)
        self.assertIn("Win Rate", md)


class RunnerValidationRegressionTest(unittest.TestCase):
    def test_lakeserve_run_sql_timed_rejects_order_by_inversion(self):
        class FakeServer:
            arrow = None

            def query(self, sql, timeout=180.0):
                return {"rows": [[2], [1]]}

        with self.assertRaisesRegex(RuntimeError, "Validation failed"):
            ls_runner.run_sql_timed(
                FakeServer(),
                "SELECT x FROM t ORDER BY x ASC",
                repeats=1,
                warmup=0,
                expected=[[1], [2]],
            )

    def test_tl_dd_worker_rejects_wrong_single_row_value_even_from_summary_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            q_dir = root / "queries"
            q_dir.mkdir()
            (q_dir / "q1.sql").write_text("SELECT SUM(x) FROM t\n")
            db = root / "db"
            db.touch()

            ref_summary = tl_dd_runner._summarize_rows([[42]], ordered=False)

            class FakeWorker:
                def __init__(self, *args, **kwargs):
                    pass

                def query(self, name):
                    return {"ms": 1.0, "rows": [[999]]}

                def close(self):
                    pass

            fake_adbc = SimpleNamespace(embedded_library=lambda _: None)
            fake_tpcds = SimpleNamespace(Worker=FakeWorker, compare=tpcds.compare)
            with (
                patch.object(tl_dd_runner, "adbc_support", fake_adbc),
                patch.object(tl_dd_runner, "tpcds", fake_tpcds),
            ):
                res, _, errors = tl_dd_runner.bench_tl_worker(
                    root / "tl.json",
                    db,
                    q_dir,
                    1,
                    10,
                    ref_rows=None,
                    ref_summaries={"1": ref_summary},
                )

            self.assertIsNone(res["1"])
            self.assertIn("checksum mismatch", errors["1"])

    def test_tl_dd_cache_persists_and_reloads_reference_rows(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cache = root / "dd.json"
            meta = {"validation_version": 2}
            tl_dd_runner._save_cache(
                cache,
                {"1": 10.0},
                meta,
                {"results": {"1": {"row_count": 1}}, "errors": {}},
                rows_data={"1": [[42]]},
            )
            loaded = tl_dd_runner._load_valid_cache(cache, meta, require_rows=True)
            self.assertIsNotNone(loaded)
            res, res_meta, rows_data = loaded
            self.assertEqual(res, {"1": 10.0})
            self.assertEqual(rows_data, {"1": [[42]]})

    def test_adbc_write_group_includes_extended_metrics_and_marks_incomplete(self):
        records = [
            dict(
                engine=engine,
                query=query,
                transport=f"adbc-{engine}",
                median_ms=20.0 if engine == "tinylamb" and query == "q2" else 10.0,
                samples_ms=[10.0],
            )
            for engine in adbc_runner.ENGINES
            for query in ("q1", "q2")
        ]
        records[-1]["validation_error"] = "mismatch"
        with tempfile.TemporaryDirectory() as tmp:
            summary = adbc_runner.write_group(Path(tmp), "tpch", 0.1, records)

        self.assertFalse(summary["complete"])
        self.assertIsNone(summary["complete_totals_seconds"]["tinylamb"])
        tl_cmp = summary["comparisons_vs_duckdb"]["tinylamb"]
        self.assertEqual(tl_cmp["common_queries"], 2)
        self.assertAlmostEqual(tl_cmp["geomean_ratio"], math.sqrt(2.0))
        self.assertAlmostEqual(tl_cmp["median_ratio"], 1.5)
        self.assertAlmostEqual(tl_cmp["drop_best_1_sum_ratio"], 2.0)


if __name__ == "__main__":
    unittest.main()
