from pathlib import Path
import hashlib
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
            self.assertEqual(summary["excluded"], [])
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

    def test_manifest_explains_exclusions_without_driver_or_result_text(self):
        engines = ("duckdb", "tinylamb")
        records = [dict(engine=name, query=q, mode=mode, transport=f"adbc-{name}",
                        sql="private SQL", samples_ms=[10], median_ms=10)
                   for name in engines for q in ("q1", "q2", "q3")
                   for mode in ("SELECT", "EXPLAIN")]
        records[0].update(error="private driver error", failed_trial=0, sqlstate="private")
        records[6].update(validation_error="DuckDB reference unavailable")
        records[7].update(validation_error="private row", error="private timeout",
                          failed_trial=2, timed_out=True, sqlstate="57014")
        for record, value in zip(records[8:11], (None, 0, float("inf"))):
            record["median_ms"] = value

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            group = runner.write_group(output, "pbench", None, records, engines=engines)
            runner.write_json(output / "summary.json", dict(groups=[group]))
            manifest = (output / "summary.json").read_text()
            saved, = json.loads(manifest)["groups"]
            self.assertEqual(saved, json.loads((output / "pbench.json").read_text())["summary"])

        self.assertNotIn("private", manifest)
        self.assertNotIn("samples_ms", manifest)
        self.assertEqual(saved["common"], 1)
        self.assertFalse(saved["complete"])
        self.assertEqual(saved["totals_seconds"], dict.fromkeys(engines, 0.01))
        self.assertEqual(saved["excluded"], [
            dict(engine="duckdb", query="q1", mode="SELECT", reasons=["execution_error"],
                 failed_trial=0),
            dict(engine="tinylamb", query="q1", mode="SELECT", reasons=["reference_unavailable"]),
            dict(engine="tinylamb", query="q1", mode="EXPLAIN", reasons=["timeout", "validation_error"],
                 failed_trial=2, sqlstate="57014"),
            *[dict(engine="tinylamb", query=q, mode=mode, reasons=["invalid_median"])
              for q, mode in (("q2", "SELECT"), ("q2", "EXPLAIN"), ("q3", "SELECT"))],
        ])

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
    def test_core_binary_identity_survives_worker_exit_without_leaking_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            args = SimpleNamespace(engines=["tinylamb"], output=root,
                                   tinylamb_adbc_library=root / "private.so",
                                   tinylamb_server=root / "wrong-server")
            args.tinylamb_adbc_library.write_bytes(b"embedded")
            digest = hashlib.sha256(b"embedded").hexdigest()
            checkpoint = runner.group_path(root, "tpch", 300)
            binaries = {}
            with patch.object(runner.multiprocessing, "get_context") as context:
                worker = context.return_value.Process.return_value
                worker.exitcode = -9
                worker.is_alive.return_value = False
                with self.assertRaisesRegex(RuntimeError, "exited with -9"):
                    list(runner.run_core("tpch", 300, args, None, root, {}, binaries))

            log = checkpoint.with_suffix(".jsonl").read_text()
            start, end = map(json.loads, log.splitlines())
            self.assertNotIn("private", log)
            self.assertEqual(start["binary_sha256"], digest)
            self.assertEqual(end["exitcode"], -9)
            self.assertFalse(checkpoint.exists())
            self.assertEqual(binaries, {"tinylamb": digest})

    def test_binary_identity_is_per_group_and_unavailable_stays_unknown(self):
        engines = ("duckdb", "tinylamb")
        records = [dict(engine=name, query="q1", median_ms=2, transport=f"adbc-{name}")
                   for name in engines]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            binary = root / "private.so"
            args = SimpleNamespace(tinylamb_adbc_library=root / "missing")
            binary.write_bytes(b"duck")
            with patch.object(runner.importlib.util, "find_spec",
                              return_value=SimpleNamespace(origin=str(binary))):
                ids = {name: runner.core_binary_sha256(name, args) for name in engines}
            group = runner.write_group(root, "tpch", 300, records, engines=engines, binaries=ids)
            binary.write_bytes(b"next version")
            ids["duckdb"] = hashlib.sha256(binary.read_bytes()).hexdigest()
            checkpoint = json.loads(runner.group_path(root, "tpch", 300).read_text())

            self.assertEqual(group, checkpoint["summary"])
            self.assertEqual(group["binary_sha256"],
                             {"duckdb": hashlib.sha256(b"duck").hexdigest(), "tinylamb": None})
            self.assertNotIn("private", json.dumps(group))
            self.assertNotIn("binary_sha256", runner.write_group(
                root, "pbench", None, records, engines=engines))

    def test_embedded_io_includes_failure_and_excludes_comparison(self):
        answer = dict(rows=[[1]], ms=2.0)
        timeout = TimeoutError("timeout")
        timeout.__cause__ = RuntimeError("cancelled")
        timeout.__cause__.sqlstate = "57014"
        samples = iter([answer, timeout])
        counters = iter([dict(read_bytes=11, write_bytes=20),
                         dict(read_bytes=11, write_bytes=40),
                         dict(read_bytes=99, write_bytes=40), dict(read_bytes=106, write_bytes=1)])

        def sample(sql):
            value = next(samples)
            if isinstance(value, Exception):
                raise value
            return value

        with tempfile.TemporaryDirectory() as root:
            output = Path(root)
            with patch.object(runner, "process_storage_io", side_effect=counters) as read, \
                    patch.object(runner, "available_bytes", side_effect=[40, 30, 30, 0]) as space:
                def compare(*_):
                    self.assertEqual(read.call_count, 2)
                    return None

                record, = runner.timed_reads(
                    "tpcds", 300.0, "tinylamb", "adbc-tinylamb-embedded", [("q1", "a")],
                    sample, {"q1": answer}, compare, 1, output)
            log = runner.group_path(output, "tpcds", 300.0).with_suffix(".jsonl")
            entries = [json.loads(line) for line in log.read_text().splitlines()]

            warmup, failed = record["trial_io"]
            self.assertEqual([c.args for c in space.call_args_list], [(output,)] * 4)
            self.assertEqual(entries[0]["io"]["spill_available_before"], 40)
            self.assertEqual(entries[1]["io"], warmup)
            self.assertEqual((warmup["process_read_bytes"], warmup["process_write_bytes"]), (0, 20))
            self.assertEqual(entries[-1]["record"]["trial_io"][1], failed)
            self.assertEqual((failed["trial"], failed["process_read_bytes"]), (1, 7))
            self.assertIsNone(failed["process_write_bytes"])
            self.assertEqual(failed["spill_available_after"], 0)
            self.assertIn("TimeoutError", record["error"])
            self.assertTrue(record["timed_out"])
            self.assertEqual(record["sqlstate"], "57014")

    def test_storage_counters_ignore_logical_bytes_and_missing_data(self):
        with patch.object(Path, "read_text", return_value="rchar: 70\nread_bytes: 12\nwrite_bytes: x\n"):
            self.assertEqual(runner.process_storage_io(), {"read_bytes": 12})
        with patch.object(Path, "read_text", side_effect=PermissionError):
            self.assertEqual(runner.process_storage_io(), {})
        with patch.object(runner.os, "statvfs", side_effect=OSError, create=True):
            self.assertIsNone(runner.available_bytes("."))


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
            self.assertNotIn("trial_io", records[0])
            self.assertEqual(records[0]["median_ms"], 2.0)
            samples = [x["trial"] for x in log if x["event"] == "sample" and x["query"] == "q2"]
            self.assertEqual(samples, [0, 1])
            self.assertEqual(records[1]["failed_trial"], 2)
            self.assertEqual(records[1]["samples_ms"], [2.0])
            self.assertNotIn("median_ms", records[1])
            self.assertTrue(records[1]["timed_out"])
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
