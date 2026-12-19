from pathlib import Path
import json
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import cloud_bi_bench as cloud
import prepare_adbc_fixtures as fixtures
import run_12suites_adbc as runner
import tpcds
from reports.lakeserve import plot_12suites_adbc
from reports.lakeserve.run_lakeserve_12suites import adapt_sql_for_lakeserve


class StrictAdbcTest(unittest.TestCase):
    def test_large_scales_require_explicit_selection(self):
        prepare = fixtures.build_parser()
        measure = runner.build_parser()
        load_args = ["data", "--loader", "loader"]
        run_args = ["--output", "results", "--tinylamb-server", "server",
                    "--tinylamb-adbc-library", "library"]
        scales = ["--scales", "30", "100", "300"]

        requested = prepare.parse_args(load_args + scales).scales
        measured = measure.parse_args(run_args + scales).scales

        self.assertEqual(requested, [30, 100, 300])
        self.assertEqual(measured, requested)
        self.assertEqual(prepare.parse_args(load_args).scales, [.1, .3, 1, 3, 10])
        self.assertEqual(measure.parse_args(run_args).scales, [.1, .3, 1, 3, 10, 30, 100])
        self.assertEqual(runner.group_path(Path("results"), "tpch", measured[-1]),
                         Path("results/tpch-sf300.json"))

    def test_clickbench_regex_uses_postgres_literal_escaping_on_pgwire(self):
        tiny = r"SELECT REGEXP_REPLACE(Referer, '^https?://(?:www\\.)?([^/]+)/[\\s\\S]*$', '\\1') FROM hits"

        pgwire = adapt_sql_for_lakeserve(tiny, "clickbench", pgwire=True)
        spark = adapt_sql_for_lakeserve(tiny, "clickbench")

        self.assertEqual(pgwire,
                         r"SELECT REGEXP_REPLACE(Referer, '^https?://(?:www\.)?([^/]+)/[\s\S]*$', '\1', 'g') FROM hits")
        self.assertEqual(spark, tiny)

    def test_costbench_writer_uses_adbc_for_reads_and_writes(self):
        calls = []
        driver = SimpleNamespace(
            sample=lambda sql: (1, [(2,)], None),
            drain=lambda sql: calls.append(sql),
            close=lambda: None,
        )
        engine = SimpleNamespace(name="clickhouse", open_query_adbc=lambda: driver)

        with patch.object(cloud, "native_session", side_effect=AssertionError("native path")):
            with cloud.session(engine, writing=True, require_adbc=True) as (query, write):
                write("INSERT INTO tab VALUES (2)")
                self.assertEqual(query("SELECT * FROM tab"), (1, [(2,)]))

        self.assertEqual(calls, ["INSERT INTO tab VALUES (2)"])

    def test_costbench_writer_rejects_missing_driver(self):
        engine = SimpleNamespace(name="clickhouse", open_query_adbc=lambda: None)

        with self.assertRaisesRegex(RuntimeError, "requires an ADBC connection"):
            with cloud.session(engine, writing=True, require_adbc=True):
                self.fail("missing ADBC driver was accepted")

    def test_postgresql_numeric_is_normalized_by_type_metadata(self):
        field = SimpleNamespace(metadata={b"ADBC:postgresql:typname": b"numeric"})
        text_field = SimpleNamespace(metadata=None)
        driver = SimpleNamespace(sample=lambda _: (1, [("2.50", "2.50"), (None, None)],
                                                  [field, text_field]))

        result = tpcds.arrow_response(driver, "SELECT n, label FROM sample")

        self.assertEqual(result["rows"], [[2.5, "2.50"], [None, None]])

    def test_two_engine_run_only_requires_the_selected_fixtures(self):
        engines = ("duckdb", "tinylamb")
        records = [dict(engine=name, query="q1", median_ms=2, transport=f"adbc-{name}")
                   for name in engines]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fixture = runner.core_fixture(None, "tpch", 1.0, None, root)
            fixture.tiny.parent.mkdir(parents=True)
            fixture.tiny.with_suffix(".db").touch()
            fixture.duck.touch()

            fixture.check(engines)
            summary = runner.write_group(root, "tpch", 1.0, records, engines=engines)

            runner.write_json(root / "summary.json", {
                "transport": "adbc", "engines": engines, "suites": ["tpch"],
                "scales": [1], "threads": 8, "timing": "execute through Arrow EOF",
                "groups": [summary],
            })
            report = plot_12suites_adbc.read_results(root)
            point, = report["scalable"]["tpch"]
            self.assertEqual(point["verified_by_engine"], dict.fromkeys(engines, 1))
            self.assertEqual(plot_12suites_adbc.ratios(point, "s"), "TL / DuckDB  1.00×")
            self.assertEqual(fixture.tiny, root / "tpch/1/native/tinylamb")
            self.assertEqual(summary["complete_totals_seconds"], dict.fromkeys(engines, 0.002))
            with self.assertRaises(ValueError):
                runner.write_group(root, "tpch", 1.0, records[:1], engines=engines)

    def test_common_totals_exclude_wrong_answers_but_keep_raw_samples(self):
        records = [dict(engine=engine, query=query, transport=f"adbc-{engine}",
                        median_ms=10, samples_ms=[10])
                   for engine in runner.ENGINES for query in ("q1", "q2")]
        records[-1]["validation_error"] = "unexpected row"
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)

            summary = runner.write_group(output, "tpch", 0.1, records)

            self.assertEqual(summary["common"], 1)
            self.assertEqual(summary["totals_seconds"], dict.fromkeys(runner.ENGINES, 0.01))
            persisted = json.loads((output / "tpch-sf0_1.json").read_text())
            self.assertEqual(persisted["records"], records)

    def test_report_rejects_native_transport(self):
        records = [dict(engine=engine, query="q1", transport="adbc", median_ms=10)
                   for engine in runner.ENGINES]
        for record in records[:-1]:
            record["transport"] = f"adbc-{record['engine']}"
        records[-1]["transport"] = "native"

        with self.assertRaisesRegex(RuntimeError, "lakeserve used native"):
            runner.write_group(Path("."), "tpch", 0.1, records)

    def test_report_accepts_failures_without_samples(self):
        records = [dict(engine=engine, query=query, transport=f"adbc-{engine}", median_ms=10)
                   for engine in runner.ENGINES for query in ("q1", "q2")]
        del records[-1]["median_ms"]
        records[-1]["error"] = "query exceeded 300s"

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            group = runner.write_group(output, "tpch", 0.1, records)
            runner.write_json(output / "summary.json", {
                "transport": "adbc", "engines": runner.ENGINES, "suites": ["tpch"],
                "scales": [0.1], "threads": 32, "timing": "execute through Arrow EOF",
                "groups": [group],
            })
            point, = plot_12suites_adbc.read_results(output)["scalable"]["tpch"]

        self.assertEqual((point["common_q"], point["total_q"]), (1, 2))
        self.assertEqual(point["lakeserve_s"], 0.01)


class TrialLogTest(unittest.TestCase):
    def test_timeout_keeps_completed_queries_and_measured_samples(self):
        with tempfile.TemporaryDirectory() as root:
            output = Path(root)
            group = runner.group_path(output, "tpch", 300.0)
            answer = dict(rows=[[1]], ms=2.0)
            results = iter([answer] * 5)

            def sample(sql):
                try:
                    return next(results)
                except StopIteration:
                    raise TimeoutError("statement deadline exceeded")

            records = runner.timed_reads(
                "tpch", 300.0, "duckdb", "adbc-duckdb", [("q1", "a"), ("q2", "b")],
                sample, {}, lambda *_: None, 2, output)
            log = [json.loads(line) for line in group.with_suffix(".jsonl").read_text().splitlines()]

            self.assertFalse(group.exists())
            self.assertEqual([x["record"] for x in log if x["event"] == "result"], records)
            self.assertEqual(records[0]["median_ms"], 2.0)
            samples = [x["trial"] for x in log if x["event"] == "sample" and x["query"] == "q2"]
            self.assertEqual(samples, [0, 1])
            self.assertEqual(records[1]["failed_trial"], 2)
            self.assertEqual(records[1]["samples_ms"], [2.0])
            self.assertNotIn("median_ms", records[1])
            self.assertIn("TimeoutError", records[1]["error"])

    def test_interruption_leaves_active_trial_outside_completed_group(self):
        with tempfile.TemporaryDirectory() as root:
            output = Path(root)
            group = runner.group_path(output, "tpcds", 300.0)

            def sample(sql):
                if sql == "b":
                    raise KeyboardInterrupt
                return dict(rows=[[1]], ms=1.0)

            with self.assertRaises(KeyboardInterrupt):
                runner.timed_reads(
                    "tpcds", 300.0, "tinylamb", "adbc-tiny", [("q1", "a"), ("q2", "b")],
                    sample, {}, lambda *_: None, 1, output)
            log = [json.loads(line) for line in group.with_suffix(".jsonl").read_text().splitlines()]

            self.assertFalse(group.exists())
            self.assertEqual(log[-2]["query"], "q1")
            self.assertEqual(log[-2]["record"]["validation_error"], "DuckDB reference unavailable")
            self.assertEqual((log[-1]["event"], log[-1]["query"], log[-1]["trial"]), ("start", "q2", 0))


if __name__ == "__main__":
    unittest.main()
