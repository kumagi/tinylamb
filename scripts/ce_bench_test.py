#!/usr/bin/env python3
"""Unit tests for scripts/ce_bench.py (pure stdlib, no tinylamb binary needed)."""

import io
import json
import math
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

try:
    from scripts import ce_bench
except ModuleNotFoundError:
    import ce_bench  # type: ignore[no-redef]


SAMPLE_TEXT_EXPLAIN = "\n".join(
    [
        '["Rule: projection"]',
        '["Physical operator: Project"]',
        '["Estimated rows: rows~12"]',
        '["Cost: local=3 cumulative=49.8"]',
        '["Search: groups=22 pruned=8 steps=540/16384 complexity=3 degraded=true"]',
        '["Plan nodes:"]',
        '["  Projection est_rows=12 cost=3/49.8 actual_rows=3 q_error=4.00"]',
        '["    HashJoin est_rows=12 cost=6/46.8 build_side=right join_keys=[b.a_id=a.id] actual_rows=3 q_error=4.00"]',
        '["      Selection est_rows=4 cost=19.9/19.9 actual_rows=n/a q_error=n/a"]',
        '["        FullScan est_rows=4 actual_rows=n/a q_error=n/a"]',
        '["Runtime: Projection: [a.id]"]',
        '["Planning Time: 12.5 ms"]',
        '["Actual Rows: 3"]',
        '["Q-Error: 4.00"]',
        '["Execution Time: 1.25 ms"]',
    ]
)

SAMPLE_JSON_PAYLOAD = {
    "format": "json",
    "planning_ms": 10.5,
    "execution_ms": 2.0,
    "actual_rows": 3,
    "physical_operator": "Project",
    "estimated_rows": 12,
    "q_error": "4.00",
    "search_incomplete": False,
    "nodes": [
        {
            "depth": 0,
            "operator": "Projection",
            "est_rows": 12,
            "local_cost": 3.0,
            "cumulative_cost": 49.8,
            "actual_rows": 3,
            "q_error": "4.00",
        },
        {
            "depth": 1,
            "operator": "HashJoin",
            "est_rows": 0,
            "build_side": "right",
            "join_keys": ["b.a_id=a.id"],
            "actual_rows": 3,
            "q_error": "zero_est(0/3)",
        },
        {
            "depth": 2,
            "operator": "FullScan",
            "est_rows": 5,
            "actual_rows": None,
            "q_error": None,
        },
    ],
}


class QErrorMathTest(unittest.TestCase):
    def test_compute_q_error_and_zero_clamping(self):
        self.assertEqual(ce_bench.compute_q_error(0, 0), 1.0)
        self.assertEqual(ce_bench.compute_q_error(0, 3), 3.0)
        self.assertEqual(ce_bench.compute_q_error(5, 0), 5.0)
        self.assertAlmostEqual(ce_bench.compute_q_error(2, 8), 4.0)
        self.assertAlmostEqual(ce_bench.compute_q_error(8, 2), 4.0)
        self.assertEqual(ce_bench.classify_zero(0, 0), "both")
        self.assertEqual(ce_bench.classify_zero(0, 1), "zero_est")
        self.assertEqual(ce_bench.classify_zero(1, 0), "zero_actual")
        self.assertEqual(ce_bench.classify_zero(1, 1), "none")
        for bad in ((math.nan, 1), (1, math.inf), (-1, 2), (2, -1)):
            with self.assertRaises(ValueError):
                ce_bench.compute_q_error(*bad)

    def test_parse_raw_q_error_variants(self):
        self.assertEqual(ce_bench.parse_raw_q_error("0/0"), 1.0)
        self.assertEqual(ce_bench.parse_raw_q_error("zero_est(0/7)"), 7.0)
        self.assertEqual(ce_bench.parse_raw_q_error("zero_actual(9/0)"), 9.0)
        self.assertAlmostEqual(ce_bench.parse_raw_q_error("2.50"), 2.5)
        self.assertIsNone(ce_bench.parse_raw_q_error("n/a"))
        self.assertIsNone(ce_bench.parse_raw_q_error("overflow"))
        self.assertIsNone(ce_bench.parse_raw_q_error("nan"))
        self.assertIsNone(ce_bench.parse_raw_q_error("0.5"))

    def test_summarize_q_errors_log_space_no_overflow(self):
        vals = [1e100, 1e100, 1e100, 1e100]

        summary = ce_bench.summarize_q_errors(
            vals,
            zero_kinds=["both", "zero_est", "none", "zero_actual"],
            directions=["exact", "under", "over", "over"],
        )

        self.assertEqual(summary["count"], 4)
        self.assertAlmostEqual(math.log10(summary["geomean"]), 100.0, places=6)
        self.assertEqual(summary["zero_counts"], {"both": 1, "zero_est": 1, "zero_actual": 1})
        self.assertEqual(summary["direction_counts"], {"exact": 1, "under": 1, "over": 2})

    def test_summarize_empty(self):
        summary = ce_bench.summarize_q_errors([])

        self.assertEqual(summary["count"], 0)
        self.assertIsNone(summary["geomean"])
        self.assertIsNone(summary["p50"])
        self.assertIsNone(summary["max"])


class ExplainParserTest(unittest.TestCase):
    def test_parse_cli_wrapped_json(self):
        wrapped = json.dumps([json.dumps(SAMPLE_JSON_PAYLOAD)])

        parsed = ce_bench.parse_explain_analyze(wrapped)

        self.assertEqual(parsed["format"], "json")
        self.assertEqual(parsed["estimated_rows"], 12.0)
        self.assertEqual(parsed["actual_rows"], 3.0)
        self.assertTrue(parsed["root_rows_exact"])
        self.assertAlmostEqual(parsed["q_error"], 4.0)
        self.assertEqual(parsed["direction"], "over")
        self.assertEqual(len(parsed["nodes"]), 3)
        self.assertEqual(parsed["nodes"][1]["q_error"], 3.0)
        self.assertEqual(parsed["nodes"][1]["zero_kind"], "zero_est")
        self.assertEqual(parsed["nodes"][1]["join_keys"], ["b.a_id=a.id"])
        self.assertIsNone(parsed["nodes"][2]["actual_rows"])
        self.assertIsNone(parsed["nodes"][2]["q_error"])

    def test_parse_json_missing_q_error_marks_inexact_root(self):
        payload = dict(SAMPLE_JSON_PAYLOAD)
        payload.pop("q_error")

        parsed = ce_bench.parse_explain_analyze(json.dumps(payload))

        self.assertFalse(parsed["root_rows_exact"])
        self.assertIsNone(parsed["q_error"])

    def test_parse_cli_wrapped_text_plan_nodes(self):
        parsed = ce_bench.parse_explain_analyze(SAMPLE_TEXT_EXPLAIN)

        self.assertEqual(parsed["format"], "text")
        self.assertEqual(parsed["estimated_rows"], 12.0)
        self.assertEqual(parsed["actual_rows"], 3.0)
        self.assertAlmostEqual(parsed["q_error"], 4.0)
        self.assertAlmostEqual(parsed["planning_ms"], 12.5)
        self.assertAlmostEqual(parsed["execution_ms"], 1.25)
        self.assertEqual(parsed["physical_operator"], "Project")
        self.assertTrue(parsed["search_incomplete"])
        self.assertEqual(
            [(n["depth"], n["operator"], n["actual_rows"]) for n in parsed["nodes"]],
            [
                (0, "Projection", 3.0),
                (1, "HashJoin", 3.0),
                (2, "Selection", None),
                (3, "FullScan", None),
            ],
        )
        self.assertEqual(parsed["nodes"][1]["build_side"], "right")
        self.assertEqual(parsed["nodes"][1]["join_keys"], ["b.a_id=a.id"])

    def test_parse_text_zero_q_error(self):
        raw = "\n".join(
            [
                "Estimated rows: rows~0",
                "Plan nodes:",
                "  Selection est_rows=0 actual_rows=0 q_error=0/0",
                "Actual Rows: 0",
                "Q-Error: 0/0",
            ]
        )

        parsed = ce_bench.parse_explain_analyze(raw)

        self.assertEqual(parsed["q_error"], 1.0)
        self.assertEqual(parsed["zero_kind"], "both")
        self.assertEqual(parsed["raw_q_error"], "0/0")


class SqlAndExternalLoaderTest(unittest.TestCase):
    def test_unwrap_count_star_respects_top_level_clauses(self):
        rew, ok = ce_bench.maybe_unwrap_count_star(
            "-- comment\nSELECT COUNT(*) FROM a JOIN b ON a.id = b.id "
            "WHERE a.x IN (SELECT x FROM c GROUP BY x);"
        )
        self.assertTrue(ok)
        self.assertTrue(rew.startswith("SELECT 1 FROM a"))

        for keep in (
            "SELECT COUNT(*) FROM a GROUP BY a.k",
            "SELECT COUNT(*) FROM a UNION ALL SELECT COUNT(*) FROM b",
            "SELECT COUNT(*) FROM a LIMIT 1",
            "SELECT COUNT(a.x) FROM a",
            "SELECT a.id FROM a",
        ):
            _, changed = ce_bench.maybe_unwrap_count_star(keep)
            self.assertFalse(changed, keep)

    def test_parse_create_tables_and_csv_inserts(self):
        schema = """
        -- parent table
        CREATE TABLE parent (
          id INT64 PRIMARY KEY,
          name VARCHAR(100),
          score DOUBLE PRECISION,
          active BOOL,
          created DATE,
          amt NUMERIC(10, 2),
          CHECK (id >= 0)
        );
        CREATE TABLE child (
          cid INTEGER NOT NULL,
          pid BIGINT,
          PRIMARY KEY (cid),
          FOREIGN KEY (pid) REFERENCES parent(id)
        );
        """

        tables = ce_bench.parse_create_tables(schema)

        self.assertEqual([t.name for t in tables], ["parent", "child"])
        self.assertEqual(
            tables[0].columns,
            (
                ("id", "INT"),
                ("name", "STRING"),
                ("score", "FLOAT"),
                ("active", "BOOL"),
                ("created", "DATE"),
                ("amt", "NUMERIC"),
            ),
        )

        with tempfile.TemporaryDirectory() as td:
            csv_path = Path(td) / "parent.csv"
            csv_path.write_text(
                "id,name,score,active,created,amt\n"
                "1,\"O'Brien\\n\",3.5,t,2021-02-03,12.34\n"
                "2,,,,,\n",
                encoding="utf-8",
            )

            stmts = list(
                ce_bench.iter_csv_insert_sql(
                    tables[0], csv_path, batch_rows=1, has_header=True
                )
            )

            self.assertEqual(len(stmts), 2)
            self.assertIn("'O\\'Brien\\\\n'", stmts[0])
            self.assertIn("TRUE", stmts[0])
            self.assertIn("DATE '2021-02-03'", stmts[0])
            self.assertIn("NUMERIC '12.34'", stmts[0])
            self.assertEqual(
                stmts[1].strip(),
                "INSERT INTO parent VALUES (2, NULL, NULL, NULL, NULL, NULL);",
            )

            bad_csv = Path(td) / "bad.csv"
            bad_csv.write_text("1,only_two\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                list(ce_bench.iter_csv_insert_sql(tables[0], bad_csv))

    def test_parse_create_tables_interval_quoted_parens_and_empty_escape(self):
        schema = """
        CREATE TABLE tricky (
          id INT64 PRIMARY KEY,
          note STRING DEFAULT ')',
          dur INTERVAL,
          tail STRING,
          CHECK (note != ')' AND tail != '\\')')
        );
        """

        tables = ce_bench.parse_create_tables(schema)

        self.assertEqual(len(tables), 1)
        self.assertEqual(
            tables[0].columns,
            (
                ("id", "INT"),
                ("note", "STRING"),
                ("dur", "INTERVAL"),
                ("tail", "STRING"),
            ),
        )

        with tempfile.TemporaryDirectory() as td:
            csv_path = Path(td) / "tricky.csv"
            csv_path.write_text(
                '1,"say ""hi""",1-2 3 04:05:06,ok\n',
                encoding="utf-8",
            )

            stmts = list(
                ce_bench.iter_csv_insert_sql(tables[0], csv_path, escapechar="")
            )

            self.assertEqual(
                stmts[0].strip(),
                "INSERT INTO tricky VALUES "
                "(1, 'say \"hi\"', CAST('1-2 3 04:05:06' AS INTERVAL), 'ok');",
            )

        heap_env = ce_bench._make_env(threads=2, analyze_mode="heap")
        self.assertEqual(heap_env["TINYLAMB_AUTO_TLCS"], "0")
        self.assertEqual(heap_env["TINYLAMB_ANALYZE_AUTO_TLCS"], "0")

    def test_discover_external_queries_and_stats_ceb_format(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "schema.sql").write_text("CREATE TABLE t (x INT64);", encoding="utf-8")
            (root / "fkindexes.sql").write_text("CREATE INDEX i ON t(x);", encoding="utf-8")
            qdir = root / "queries"
            qdir.mkdir()
            (qdir / "1a.sql").write_text("SELECT x FROM t WHERE x = 1;", encoding="utf-8")
            (qdir / "1b.sql").write_text("SELECT x FROM t WHERE x = 2;", encoding="utf-8")
            ceb = root / "stats_CEB.sql"
            ceb.write_text(
                "42||SELECT COUNT(*) FROM t WHERE x > 0;\n"
                "7||SELECT COUNT(*) FROM t WHERE x = 5;\n",
                encoding="utf-8",
            )

            dir_specs = ce_bench.discover_external_queries(root, category="job")
            ceb_specs = ce_bench.discover_external_queries(
                root, queries_file=ceb, category="stats_ceb"
            )

            self.assertEqual([s.name for s in dir_specs], ["1a", "1b"])
            self.assertEqual(
                [(s.name, s.expected_count) for s in ceb_specs],
                [("stats_CEB_q001", 42), ("stats_CEB_q002", 7)],
            )

    def test_synthetic_generator_is_deterministic_and_unique_names(self):
        a = "".join(ce_bench.iter_synthetic_load_sql(120, seed=7, batch_rows=50))
        b = "".join(ce_bench.iter_synthetic_load_sql(120, seed=7, batch_rows=50))
        c = "".join(ce_bench.iter_synthetic_load_sql(120, seed=8, batch_rows=50))

        self.assertEqual(a, b)
        self.assertNotEqual(a, c)
        names = [q.name for q in ce_bench.SYNTHETIC_QUERIES]
        self.assertEqual(len(names), len(set(names)))
        cats = {q.category for q in ce_bench.SYNTHETIC_QUERIES}
        self.assertTrue(
            {
                "single_skew_mcv",
                "single_range",
                "single_corr_fd",
                "single_or_in",
                "join_pk_fk",
                "join_composite",
                "join_semi_anti",
                "join_outer",
                "join_3way",
            }.issubset(cats)
        )


class CompareAndCliTest(unittest.TestCase):
    def _make_report(self, entries, sha="aaaa"):
        records = []
        for name, cat, est, act in entries:
            records.append(
                {
                    "name": name,
                    "category": cat,
                    "status": "ok",
                    "estimated_rows": float(est),
                    "actual_rows": float(act),
                    "q_error": ce_bench.compute_q_error(est, act),
                    "raw_q_error": "1.00",
                    "zero_kind": ce_bench.classify_zero(est, act),
                    "direction": ce_bench.classify_direction(est, act),
                    "search_incomplete": False,
                    "scalar_count_star_warning": False,
                    "nodes": [
                        {
                            "depth": 0,
                            "operator": "Projection",
                            "est_rows": float(est),
                            "actual_rows": float(act),
                            "q_error": ce_bench.compute_q_error(est, act),
                            "zero_kind": ce_bench.classify_zero(est, act),
                            "direction": ce_bench.classify_direction(est, act),
                        }
                    ],
                }
            )
        return ce_bench.build_report({"suite": "synthetic", "binary": "tinylamb", "binary_sha256": sha}, records)

    def test_compare_improvement_and_row_diff_gate(self):
        base = self._make_report([("q1", "c1", 100, 10), ("q2", "c2", 10, 10)], "base")
        cand = self._make_report([("q1", "c1", 20, 10), ("q2", "c2", 10, 10)], "cand")
        bad = self._make_report([("q1", "c1", 20, 11), ("q2", "c2", 10, 10)], "bad")

        comp = ce_bench.compare_reports(base, cand)
        self.assertEqual((comp["improved"], comp["unchanged"], comp["regressed"]), (1, 1, 0))
        self.assertLess(comp["root_q_error"]["geomean"]["ratio"], 1.0)
        md = ce_bench.render_compare_markdown(comp)
        self.assertIn("Top improvements", md)

        with tempfile.TemporaryDirectory() as td:
            bp = Path(td) / "base.json"
            cp = Path(td) / "cand.json"
            badp = Path(td) / "bad.json"
            bp.write_text(json.dumps(base), encoding="utf-8")
            cp.write_text(json.dumps(cand), encoding="utf-8")
            badp.write_text(json.dumps(bad), encoding="utf-8")

            with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                self.assertEqual(
                    ce_bench.main(["compare", "--base", str(bp), "--cand", str(cp), "--max-geomean-ratio", "1.0"]),
                    0,
                )
                self.assertEqual(
                    ce_bench.main(["compare", "--base", str(cp), "--cand", str(bp), "--max-geomean-ratio", "1.0"]),
                    1,
                )
                self.assertEqual(
                    ce_bench.main(["compare", "--base", str(bp), "--cand", str(badp)]),
                    1,
                )
                self.assertEqual(
                    ce_bench.main(["compare", "--base", str(bp), "--cand", str(badp), "--allow-row-diff"]),
                    0,
                )

    def test_list_queries_and_shared_session_split(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = ce_bench.main(["list-queries"])
        self.assertEqual(rc, 0)
        self.assertEqual(len(buf.getvalue().splitlines()), len(ce_bench.SYNTHETIC_QUERIES))

        sections = ce_bench._split_shared_session_output(
            '["__CE_BEGIN__0__"]\n["Actual Rows: 5"]\n["__CE_END__0__"]\n'
            '["__CE_BEGIN__1__"]\n["Actual Rows: 9"]\n["__CE_END__1__"]\n'
        )
        self.assertEqual(sections, {0: '["Actual Rows: 5"]', 1: '["Actual Rows: 9"]'})

    def test_load_external_db_streams_csv_and_load_sql_via_stdin(self):
        import argparse
        import subprocess
        from unittest import mock

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "csv_suite"
            data_dir.mkdir()
            (data_dir / "schema.sql").write_text(
                "CREATE TABLE t (id INT64, name STRING);\n", encoding="utf-8"
            )
            (data_dir / "t.csv").write_text("1,alpha\n2,beta\n", encoding="utf-8")

            calls = []

            def fake_run(cmd, **kwargs):
                stdin_obj = kwargs.get("stdin")
                calls.append(
                    {
                        "has_input": "input" in kwargs,
                        "stdin_is_file": stdin_obj is not None and hasattr(stdin_obj, "read"),
                        "body": stdin_obj.read() if stdin_obj is not None else kwargs.get("input"),
                    }
                )
                return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

            args = argparse.Namespace(
                data_dir=data_dir,
                schema_sql=None,
                timeout=30.0,
                batch_rows=1,
                csv_delimiter=",",
                csv_quote='"',
                csv_escape="",
                csv_header=False,
                csv_null="",
                apply_indexes=False,
            )
            with mock.patch.object(ce_bench.subprocess, "run", side_effect=fake_run):
                tables = ce_bench._load_external_db(
                    args, Path("/bin/true"), root / "db", root, {}
                )
            self.assertEqual(tables, ["t"])
            self.assertEqual(len(calls), 2)
            self.assertFalse(calls[1]["has_input"])
            self.assertTrue(calls[1]["stdin_is_file"])
            self.assertEqual(
                calls[1]["body"],
                "BEGIN;\n"
                "INSERT INTO t VALUES (1, 'alpha');\n"
                "INSERT INTO t VALUES (2, 'beta');\n"
                "COMMIT;\n",
            )

            sql_dir = root / "sql_suite"
            sql_dir.mkdir()
            (sql_dir / "schema.sql").write_text("CREATE TABLE u (x INT64);\n", encoding="utf-8")
            (sql_dir / "load.sql").write_text("INSERT INTO u VALUES (7);\n", encoding="utf-8")
            args.data_dir = sql_dir
            calls.clear()
            with mock.patch.object(ce_bench.subprocess, "run", side_effect=fake_run):
                tables = ce_bench._load_external_db(
                    args, Path("/bin/true"), root / "db2", root, {}
                )
            self.assertEqual(tables, ["u"])
            self.assertEqual(len(calls), 2)
            self.assertFalse(calls[1]["has_input"])
            self.assertTrue(calls[1]["stdin_is_file"])
            self.assertEqual(calls[1]["body"], "INSERT INTO u VALUES (7);\n")

    def test_enhanced_lanes_defaults_and_opt_in_block_sample(self):
        parser = ce_bench.build_parser()

        default_args = parser.parse_args(["run"])
        rl_args = parser.parse_args(["run-lanes", "--out-dir", "/tmp/ce_out"])

        self.assertEqual(default_args.rows, ce_bench.DEFAULT_ROWS)
        self.assertIsNone(default_args.lane)
        self.assertEqual(default_args.oor_append_rows, 0)
        self.assertFalse(default_args.reopen_check)
        self.assertFalse(rl_args.include_block_sample)
        self.assertNotIn("block_sample", ce_bench.DEFAULT_ENHANCED_LANES)
        self.assertTrue(ce_bench.SYNTHETIC_LANES["block_sample"].opt_in)
        self.assertGreater(ce_bench.SYNTHETIC_LANES["block_sample"].rows, 32768)
        self.assertEqual(ce_bench.SYNTHETIC_LANES["40k"].rows, 40000)
        self.assertEqual(ce_bench.SYNTHETIC_LANES["200k"].rows, 200000)

    def test_chunked_runner_splits_large_txn_below_max_bytes(self):
        import subprocess
        from unittest import mock

        chunks = [
            "BEGIN;\n",
            "INSERT INTO t VALUES (1, 'aaaaaaaaaa');\n",
            "INSERT INTO t VALUES (2, 'bbbbbbbbbb');\n",
            "INSERT INTO t VALUES (3, 'cccccccccc');\n",
            "COMMIT;\n",
        ]
        sent: list[str] = []

        def fake_run(binary, db, payload, **kwargs):
            sent.append("".join(payload))
            return subprocess.CompletedProcess([str(binary)], 0, "", "")

        with mock.patch.object(ce_bench, "_run_tinylamb", side_effect=fake_run):
            proc = ce_bench._run_tinylamb_chunked(
                Path("/bin/true"),
                Path("/tmp/db"),
                chunks,
                env={},
                timeout_s=10.0,
                cwd=Path("/tmp"),
                max_bytes=60,
            )

        self.assertEqual(proc.returncode, 0)
        self.assertEqual(len(sent), 3)
        for body in sent:
            self.assertTrue(body.startswith("BEGIN;\n"))
            self.assertTrue(body.endswith("COMMIT;\n"))

    def test_oor_append_block_sample_sql_and_reopen_compare(self):
        oor_sql = "".join(ce_bench.iter_oor_append_sql(4000, 5, batch_rows=2))
        oor_qs = ce_bench.build_oor_queries(4000, 500)
        bs_sql = list(ce_bench.iter_block_sample_load_sql(2500, pad_bytes=17000, batch_rows=1000))
        q1 = ce_bench.QuerySpec(name="q1", category="eq", sql="SELECT * FROM t")
        q2 = ce_bench.QuerySpec(name="q2", category="eq", sql="SELECT * FROM t")
        same_recs = [
            ce_bench._finalize_query_record(
                q1, q1.sql, False,
                {"estimated_rows": 100.0, "actual_rows": 100, "root_rows_exact": True, "physical_operator": "FullScan"},
                None,
            ),
            ce_bench._finalize_query_record(
                q2, q2.sql, False,
                {"estimated_rows": 10.0, "actual_rows": 10, "root_rows_exact": True, "physical_operator": "IndexScan"},
                None,
            ),
        ]
        reopen_recs = [
            ce_bench._finalize_query_record(
                q1, q1.sql, False,
                {"estimated_rows": 100.0, "actual_rows": 100, "root_rows_exact": True, "physical_operator": "FullScan"},
                None,
            ),
            ce_bench._finalize_query_record(
                q2, q2.sql, False,
                {"estimated_rows": 50.0, "actual_rows": 10, "root_rows_exact": True, "physical_operator": "BufferedSort"},
                None,
            ),
        ]
        cmp_res = ce_bench._compare_reopen_records(same_recs, reopen_recs)

        self.assertIn("(4000, 0, 0", oor_sql)
        self.assertIn("(4004, 0, 0", oor_sql)
        self.assertEqual(oor_qs[0].expected_count, 500)
        self.assertEqual(len(bs_sql), 4)
        self.assertIn("REPEAT('x', 17000)", bs_sql[1])
        self.assertEqual(cmp_res["compared_queries"], 2)
        self.assertEqual(cmp_res["drifted_count"], 1)
        self.assertEqual(cmp_res["max_est_ratio"], 5.0)


if __name__ == "__main__":
    unittest.main()
