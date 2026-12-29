"""Unit tests for scripts/roadmap_bench.py."""

import json
import math
from pathlib import Path
import stat
import sys
import tempfile
import unittest
from unittest import mock

from scripts import roadmap_bench as rb


class _StubGitInfoMixin:
    """Stub _git_info to avoid slow repo-wide git status calls in tests."""

    def setUp(self) -> None:
        super().setUp()
        patcher = mock.patch.object(
            rb,
            "_git_info",
            return_value={"commit": "test00000000", "branch": "test", "dirty": False},
        )
        patcher.start()
        self.addCleanup(patcher.stop)


def _write_exec_script(path: Path, body: str) -> None:
    """Write a mock executable script and mark it user-executable."""
    path.write_text(body)
    path.chmod(path.stat().st_mode | stat.S_IXUSR)


def _sh_session_cli(env_preamble: str, explain_body: str, select_body: str = "") -> str:
    """Build a zero-Python POSIX sh mock tinylamb CLI for session scripts."""
    select_branch = f"    SELECT*)\n{select_body}      ;;\n" if select_body else ""
    return (
        "#!/bin/sh\n"
        "set -f\n"
        "sql=$(cat)\n"
        'case "$sql" in *"CREATE TABLE"*) exit 0 ;; esac\n'
        f"{env_preamble}"
        "nl='\n'\n"
        "old_ifs=$IFS\n"
        "IFS=';'\n"
        "set -- $sql\n"
        "IFS=$old_ifs\n"
        'for s in "$@"; do\n'
        "  while :; do\n"
        '    case "$s" in\n'
        '      " "*|"\t"*|"$nl"*) s=${s#?} ;;\n'
        "      *) break ;;\n"
        "    esac\n"
        "  done\n"
        '  case "$s" in\n'
        '    "") continue ;;\n'
        "    *\\'__RM_*)\n"
        "      m=${s#*\\'__RM_}\n"
        "      m=${m%%\\'*}\n"
        "      printf '[__RM_%s]\\n' \"$m\"\n"
        "      ;;\n"
        '    "EXPLAIN ANALYZE"*)\n'
        f"{explain_body}"
        "      ;;\n"
        f"{select_branch}"
        "  esac\n"
        "done\n"
    )


class ByteSizeAndEnvTest(unittest.TestCase):
    def test_parse_byte_size_handles_units_and_raw_integers(self):
        self.assertEqual(rb.parse_byte_size("512M"), 512 * 1024 * 1024)
        self.assertEqual(rb.parse_byte_size("1G"), 1024**3)
        self.assertEqual(rb.parse_byte_size("256MiB"), 256 * 1024 * 1024)
        self.assertEqual(rb.parse_byte_size("4096"), 4096)
        with self.assertRaises(ValueError):
            rb.parse_byte_size("0")
        with self.assertRaises(ValueError):
            rb.parse_byte_size("512X")

    def test_build_ooc_env_emits_pure_decimal_integers(self):
        tmp = Path("/tmp/test-spill")

        env_512m = rb.build_ooc_env("512M", tmp)
        self.assertEqual(env_512m["TINYLAMB_MEMORY_LIMIT_BYTES"], str(1 << 30))
        self.assertEqual(env_512m["TINYLAMB_QUERY_MEMORY_BYTES"], str(512 << 20))
        self.assertNotIn("TINYLAMB_OP_MEMORY_BYTES", env_512m)
        self.assertEqual(env_512m["TINYLAMB_TEMP_DIR"], str(tmp))
        self.assertEqual(env_512m["TINYLAMB_TEMP"], str(tmp))

        env_64m = rb.build_ooc_env("64M", tmp)
        self.assertEqual(env_64m["TINYLAMB_QUERY_MEMORY_BYTES"], str(64 << 20))
        self.assertNotIn("TINYLAMB_OP_MEMORY_BYTES", env_64m)
        self.assertEqual(rb.DEFAULT_OOC_SPILL_BUDGETS, ("32M", "64M"))
        self.assertEqual(rb.DEFAULT_OOC_SPILL_QUICK_BUDGETS, ("8M", "16M"))

        env_2g = rb.build_ooc_env("2G", tmp)
        self.assertEqual(env_2g["TINYLAMB_MEMORY_LIMIT_BYTES"], str(2 << 30))
        self.assertEqual(env_2g["TINYLAMB_QUERY_MEMORY_BYTES"], str(1 << 30))

        env_always = rb.build_ooc_env("always-spill", tmp)
        self.assertEqual(env_always["TINYLAMB_ALWAYS_SPILL"], "1")

        env_pair = rb.build_ooc_env("32M/8M", tmp)
        self.assertEqual(env_pair["TINYLAMB_MEMORY_LIMIT_BYTES"], str(1 << 30))
        self.assertEqual(env_pair["TINYLAMB_QUERY_MEMORY_BYTES"], str(32 << 20))
        self.assertEqual(env_pair["TINYLAMB_OP_MEMORY_BYTES"], str(8 << 20))

    def test_resolve_thread_schedule_clamps_and_deduplicates(self):
        self.assertEqual(rb.resolve_thread_schedule([1, 4, 8, 16, 32], 12), [1, 4, 8, 12])
        self.assertEqual(rb.resolve_thread_schedule([1, 4, 8, 16, 32], 32), [1, 4, 8, 16, 32])


class OutputParsersTest(unittest.TestCase):
    def test_tpcds_rejects_interrupted_or_partial_runs_even_with_profile(self):
        profile = "TPCDS_PROFILE q1 1.0 ms plan=0.2 exec=0.8 rows=12\n"
        summary = "TPCDS_TOTAL 1.0 ms failed=0\n"
        for prefix, suffix, timeout, code, queries in [
            ("", summary, True, -9, ["q1"]),
            ("", summary, False, 1, ["q1"]),
            ("", "", False, 0, ["q1"]),
            ("", summary, False, 0, ["q1", "q2"]),
            ("TPCDS_TRIAL q1 run=1 OK rows=12\n", summary, False, 0, ["q1"]),
            ("TPCDS_TRIAL q1 run=1 OK rows=11\nTPCDS_TRIAL q1 run=2 OK rows=12\n",
             summary, False, 0, ["q1"]),
            ("TPCDS_TRIAL q1 run=2 START\n", summary, False, 0, ["q1"]),
            ("TPCDS_TRIAL q1 run=2 ERROR phase=drain\n", summary, False, 0, ["q1"]),
        ]:
            result = dict(stdout=prefix + profile + suffix, stderr="diagnostic",
                          timed_out=timeout, returncode=code, wall_ms=3, peak_rss_mib=4)
            with self.subTest(result=result), tempfile.TemporaryDirectory() as tmp, \
                    mock.patch.object(rb, "run_process_measured", return_value=result):
                lane = rb.run_tpcds_lane(Path("bench"), Path(tmp), scale=1, runs=2,
                                         threads_list=[1], only_queries=queries, timeout_s=1)

                self.assertEqual(lane["status"], "validation_error")
                parsed = lane["by_threads"]["1"]
                self.assertFalse(parsed["complete"])
                self.assertIsNone(parsed["total_s"])
                self.assertEqual(parsed["stderr_tail"], "diagnostic")
                self.assertEqual(parsed["rows"], {"q1": 12})

    def test_tpcds_compare_requires_equivalent_results(self):
        def report(count):
            parsed = rb.parse_tpcds_output(
                "TPCDS_TRIAL q1 run=1 START\n"
                f"TPCDS_TRIAL q1 run=1 OK rows={count}\n"
                f"TPCDS_PROFILE q1 1.0 ms plan=0.2 exec=0.8 rows={count}\n"
                "TPCDS_TOTAL 1.0 ms failed=0\n"
            )
            self.assertTrue(parsed["complete"])
            return {"lanes": {"tpcds": {"by_threads": {"1": parsed}}}}

        same = rb.compare_reports(report(5), report(5))
        different = rb.compare_reports(report(5), report(6))

        self.assertEqual(same["lanes"]["tpcds"]["1"]["sum_ratio"], 1)
        self.assertNotIn("sum_ratio", different["lanes"]["tpcds"]["1"])
        self.assertIn("row counts differ", rb.format_compare_markdown(different))

    def test_parse_tpcds_output_handles_success_and_error(self):
        sample = (
            "load_seconds=1.25\n"
            "TPCDS_PROFILE q1 12.5 ms plan=1.2 exec=11.3 rows=100\n"
            "TPCDS_PROFILE q2 ERROR timeout exceeded\n"
            "TPCDS_PROFILE q3 25.0 ms plan=2.0 exec=23.0 rows=42\n"
            "TPCDS_TOTAL 37.5 ms failed=1\n"
        )

        parsed = rb.parse_tpcds_output(sample)

        self.assertAlmostEqual(parsed["load_seconds"], 1.25)
        self.assertFalse(parsed["complete"])
        self.assertIsNone(parsed["total_s"])
        self.assertAlmostEqual(parsed["partial_total_s"], 0.0375)
        self.assertEqual(parsed["ok"], 2)
        self.assertEqual(parsed["failed"], 1)
        self.assertEqual(parsed["rows"], {"q1": 100, "q3": 42})
        self.assertIsNone(parsed["per_q_ms"]["q2"])

    def test_parse_tpcc_output(self):
        sample = (
            "tps=1234.567\n"
            "sql_qps=24691.340\n"
            "new_order_tpm=33000.000\n"
            "engine_aborted_transactions=2\n"
            "sql_path_gate=PASS\n"
            "wait.wal.total_ms=14.250\n"
            "wait.counter_deltas_valid=true\n"
        )

        parsed = rb.parse_tpcc_output(sample)

        self.assertAlmostEqual(parsed["tps"], 1234.567)
        self.assertEqual(parsed["engine_aborted_transactions"], 2)
        self.assertEqual(parsed["sql_path_gate"], "PASS")
        self.assertTrue(parsed["wait.counter_deltas_valid"])

    def test_parse_ooc_measure_output(self):
        sample = (
            "Page (incl. RowPage shell)           |    328 B |     33554432 |    10.25 GiB | note\n"
            "Startup RSS: 22.50 MiB\n"
            "After 50k load: RSS=80.00 MiB, tracked_total=60.00 MiB "
            "(storage=40.00 MiB, columnar=10.00 MiB, query=5.00 MiB, tx=5.00 MiB), unaccounted=20.00 MiB\n"
            "Peak after query: RSS=95.50 MiB, total_peak=72.00 MiB, unaccounted=23.50 MiB\n"
            "Post-commit EvictColdPagesForTest(0): status=0, ResidentBytes 40.00 -> 1.50 MiB, EvictedPageCount=512, RSS=45.00 MiB\n"
        )

        parsed = rb.parse_ooc_measure_output(sample)

        self.assertEqual(parsed["sizeof_bytes"]["Page (incl. RowPage shell)"], 328)
        self.assertAlmostEqual(parsed["startup_rss_mib"], 22.5)
        self.assertAlmostEqual(parsed["after_load"]["unaccounted_mib"], 20.0)
        self.assertAlmostEqual(parsed["after_query"]["rss_mib"], 95.5)
        self.assertEqual(parsed["post_commit_evict"]["evicted_pages"], 512)

    def test_parse_jit_output(self):
        sample = (
            "TPC-H Q6 (Filter+Sum)      | ForBp+Dict               |   12345 |  10.000 |   5.000 |   2.000 |  5.00x |  2.50x |   300.0 |  12.34 | 10/0/0/0\n"
        )

        rows = rb.parse_jit_output(sample)

        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["name"], "TPC-H Q6 (Filter+Sum)")
        self.assertAlmostEqual(rows[0]["jit_ms"], 2.0)
        self.assertAlmostEqual(rows[0]["vs_raw"], 5.0)

    def test_tpch_std_is_opt_in_and_parses_output(self):
        self.assertIn("tpch_std", rb.ALL_LANES)
        self.assertNotIn("tpch_std", rb.DEFAULT_LANES)

        sample = (
            "benchmark=tinylamb_tpch\n"
            "variant=standard\n"
            "load_seconds.total=2.5\n"
            "analyze_seconds=0.4\n"
            "TPCH_PROFILE Q19 10.0 ms rows=1 Pipeline(root)\n"
            "  Child(scan)\n"
            "TPCH_PROFILE Q21 40.0 ms rows=3 Pipeline(root)\n"
            "TPCH_SLOWEST_FIRST\n"
            "Q21 40.0 ms rows=3\n"
            "Q19 10.0 ms rows=1\n"
        )

        parsed = rb.parse_tpch_output(sample)

        self.assertEqual(parsed["variant"], "standard")
        self.assertTrue(parsed["complete"])
        self.assertAlmostEqual(parsed["load_seconds"], 2.5)
        self.assertAlmostEqual(parsed["analyze_seconds"], 0.4)
        self.assertAlmostEqual(parsed["total_s"], 0.05)
        self.assertAlmostEqual(parsed["geomean_ms"], 20.0)
        self.assertEqual(parsed["rows"], {"Q19": 1, "Q21": 3})

    def test_tpch_std_lane_passes_flag_and_validates_runs(self):
        ok_out = (
            "variant=standard\n"
            "load_seconds.total=0.1\n"
            "TPCH_PROFILE Q19 5.0 ms rows=1\n"
            "TPCH_SLOWEST_FIRST\n"
        )
        ok_res = dict(stdout=ok_out, stderr="", timed_out=False, returncode=0,
                      wall_ms=10, peak_rss_mib=12)
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.object(rb, "run_process_measured", return_value=ok_res) as run_mock:
            lane = rb.run_tpch_std_lane(
                Path("tinylamb_tpch_benchmark"), Path(tmp),
                scale_factor=0.01, threads_list=[1], data_dir=None, dbgen=None,
                only_query=19, timeout_s=5.0,
            )

            self.assertEqual(lane["status"], "ok")
            cmd = run_mock.call_args.args[0]
            self.assertIn("--standard-tpch", cmd)
            self.assertIn("--query", cmd)
            self.assertIn("19", cmd)
            md = rb.format_run_markdown({"lanes": {"tpch_std": lane}})
            self.assertIn("Standard TPC-H Scaling", md)

        for stdout, timeout, code, only_q in [
            (ok_out, True, -9, 19),
            (ok_out, False, 1, 19),
            (ok_out.replace("variant=standard\n", ""), False, 0, 19),
            (ok_out.replace("TPCH_SLOWEST_FIRST\n", ""), False, 0, 19),
            (ok_out, False, 0, None),
        ]:
            bad_res = dict(stdout=stdout, stderr="boom", timed_out=timeout,
                           returncode=code, wall_ms=10, peak_rss_mib=12)
            with self.subTest(timeout=timeout, code=code, only_q=only_q), \
                    tempfile.TemporaryDirectory() as tmp, \
                    mock.patch.object(rb, "run_process_measured", return_value=bad_res):
                bad = rb.run_tpch_std_lane(
                    Path("tinylamb_tpch_benchmark"), Path(tmp),
                    scale_factor=0.01, threads_list=[1], data_dir=None, dbgen=None,
                    only_query=only_q, timeout_s=5.0,
                )
                self.assertEqual(bad["status"], "validation_error")
                self.assertFalse(bad["by_threads"]["1"]["complete"])

    def test_tpch_std_compare_and_missing_binary_skip(self):
        def report(rows, sf=1.0):
            parsed = rb.parse_tpch_output(
                f"variant=standard\nTPCH_PROFILE Q21 8.0 ms rows={rows}\nTPCH_SLOWEST_FIRST\n"
            )
            return {"lanes": {"tpch_std": {"scale_factor": sf, "by_threads": {"1": parsed}}}}

        same = rb.compare_reports(report(4), report(4))
        diff_rows = rb.compare_reports(report(4), report(5))
        diff_sf = rb.compare_reports(report(4, 1.0), report(4, 0.01))

        self.assertEqual(same["lanes"]["tpch_std"]["1"]["sum_ratio"], 1.0)
        self.assertIn("Standard TPC-H", rb.format_compare_markdown(same))
        self.assertIn("row counts differ", rb.format_compare_markdown(diff_rows))
        self.assertIn("error", diff_sf["lanes"]["tpch_std"]["1"])

        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.object(rb, "_git_info", return_value={"commit": "t", "branch": "t", "dirty": False}):
            out = Path(tmp) / "out.json"
            rc = rb.main(["run", "--build-dir", tmp, "--lanes", "tpch_std", "--out", str(out)])
            self.assertEqual(rc, 0)
            rep = json.loads(out.read_text())
            self.assertEqual(rep["lanes"]["tpch_std"]["status"], "skipped")


class ComparisonAndCliTest(_StubGitInfoMixin, unittest.TestCase):
    def test_compare_timing_maps_geomean_median_winrate_and_drop_best_1(self):
        base = {"q1": 1000.0, "q2": 100.0, "q3": 100.0, "q4": 100.0}
        cand = {"q1": 100.0, "q2": 50.0, "q3": 50.0, "q4": 200.0}

        stats = rb.compare_timing_maps(base, cand)

        self.assertTrue(stats["complete_common"])
        self.assertEqual(stats["wins"], 3)
        self.assertAlmostEqual(stats["win_rate"], 0.75)
        self.assertAlmostEqual(stats["geomean_ratio"], (0.1 * 0.5 * 0.5 * 2.0) ** 0.25)
        self.assertAlmostEqual(stats["median_ratio"], 0.5)
        self.assertEqual(stats["best_query"]["query"], "q1")
        self.assertAlmostEqual(stats["drop_best_1_sum_ratio"], 300.0 / 300.0)

    def test_end_to_end_run_and_compare_with_mock_binaries(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            build_dir = root / "build"
            build_dir.mkdir()

            # Fake tinylamb CLI binary (echoes deterministic result + EXPLAIN telemetry).
            fake_cli = build_dir / "tinylamb"
            _write_exec_script(
                fake_cli,
                "#!/bin/sh\n"
                'case "$(cat)" in\n'
                '  *"EXPLAIN ANALYZE"*) printf \'Pipeline dop=4 spill_bytes=1048576 op_peak_bytes=4194304\\n\' ;;\n'
                "  *) printf '1 | 42\\n' ;;\n"
                "esac\n",
            )

            fake_ooc = build_dir / "tinylamb_ooc_baseline_measure"
            _write_exec_script(
                fake_ooc,
                "#!/bin/sh\n"
                "printf '%s\\n' \\\n"
                "  'Startup RSS: 10.00 MiB' \\\n"
                "  'After 50k load: RSS=50.00 MiB, tracked_total=40.00 MiB "
                "(storage=30.00 MiB, columnar=5.00 MiB, query=3.00 MiB, tx=2.00 MiB), unaccounted=10.00 MiB' \\\n"
                "  'Peak after query: RSS=60.00 MiB, total_peak=48.00 MiB, unaccounted=12.00 MiB' \\\n"
                "  'Post-commit EvictColdPagesForTest(0): status=0, ResidentBytes 30.00 -> 2.00 MiB, EvictedPageCount=100, RSS=32.00 MiB'\n",
            )

            out_a = root / "phase0.json"
            out_b = root / "phase1.json"
            diff_json = root / "diff.json"
            diff_md = root / "diff.md"

            rc_a = rb.main([
                "run",
                "--build-dir", str(build_dir),
                "--label", "phase0",
                "--lanes", "sql_micro,ooc_sql,ooc_measure",
                "--threads", "1,4",
                "--ooc-budgets", "512M",
                "--quick",
                "--out", str(out_a),
            ])
            self.assertEqual(rc_a, 0)
            rc_b = rb.main([
                "run",
                "--build-dir", str(build_dir),
                "--label", "phase1",
                "--lanes", "sql_micro,ooc_sql,ooc_measure",
                "--threads", "1,4",
                "--ooc-budgets", "512M",
                "--quick",
                "--out", str(out_b),
            ])
            self.assertEqual(rc_b, 0)

            rc_cmp = rb.main([
                "compare",
                str(out_a),
                str(out_b),
                "--json", str(diff_json),
                "--markdown", str(diff_md),
            ])
            self.assertEqual(rc_cmp, 0)
            diff = json.loads(diff_json.read_text())
            self.assertIn("sql_micro", diff["lanes"])
            self.assertIn("ooc_sql", diff["lanes"])
            self.assertIn("ooc_measure", diff["lanes"])
            md_text = diff_md.read_text()
            self.assertIn("Geomean", md_text)
            self.assertIn("Drop-Best-1", md_text)
            self.assertIn("OOC Memory Footprint Audit", md_text)


class SqlSessionLaneTest(_StubGitInfoMixin, unittest.TestCase):
    def test_build_sql_fixture_script_scales_digit_joins_to_row_count(self):
        script_20k = rb.build_sql_fixture_script(20000)
        script_500k = rb.build_sql_fixture_script(500000)
        script_2m = rb.build_sql_fixture_script(2000000)

        self.assertIn("d4.x * 10000", script_20k)
        self.assertNotIn("d5.x * 100000", script_20k)
        self.assertIn("d5.x * 100000", script_500k)
        self.assertNotIn("d6.x * 1000000", script_500k)
        self.assertIn("d6.x * 1000000", script_2m)
        self.assertIn("WHERE n < 2000000\nORDER BY n;", script_2m)

    def test_parse_explain_analyze_timing_and_cli_session_output(self):
        queries = rb.SQL_MICRO_QUERIES[:2]
        lines = []
        for q_name, _, _ in queries:
            lines.append(f"[__RM_RES_BEGIN__{q_name}__]")
            lines.append("[1, 42]")
            lines.append(f"[__RM_RES_END__{q_name}__]")
            for rep, ms in enumerate([99.0, 12.5, 10.5]):
                lines.append(f"[__RM_EA_BEGIN__{q_name}__{rep}__]")
                lines.append("[Pipeline dop=4 spill_bytes=0]")
                lines.append("[Planning Time: 0.75 ms]")
                lines.append("[Actual Rows: 16]")
                lines.append(f"[Execution Time: {ms} ms]")
                lines.append(f"[__RM_EA_END__{q_name}__{rep}__]")

        parsed = rb.parse_cli_session_output("\n".join(lines), queries, warmup=1, repeats=2)

        for q_name, _, _ in queries:
            item = parsed[q_name]
            self.assertIsNone(item["error"])
            self.assertIsNotNone(item["digest"])
            self.assertEqual(item["exec_samples_ms"], [12.5, 10.5])
            self.assertEqual(item["plan_samples_ms"], [0.75, 0.75])
            self.assertEqual(item["actual_rows"], 16)
            self.assertEqual(item["telemetry"]["dop"], 4)

    def test_sql_session_tpcds_compare_backend_scaling_and_compare(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            build_dir = root / "build"
            build_dir.mkdir()

            fake_cli = build_dir / "tinylamb"
            _write_exec_script(fake_cli, "#!/bin/sh\ncat >/dev/null\n")

            fake_cmp = build_dir / "tinylamb_tpcds_compare"
            fake_cmp.write_text(
                f"#!{sys.executable}\n"
                "import json, os, sys\n"
                "if len(sys.argv) >= 3 and sys.argv[2] == '--compact-all':\n"
                "    sys.exit(0)\n"
                "threads = int(sys.argv[4])\n"
                "scale = float(os.environ.get('MOCK_SPEED_SCALE', '1.0'))\n"
                "sys.stdout.write(json.dumps({'ready': True}) + '\\n')\n"
                "sys.stdout.flush()\n"
                "seen = {}\n"
                "for line in sys.stdin:\n"
                "    name = line.strip()\n"
                "    if not name:\n"
                "        continue\n"
                "    seen[name] = seen.get(name, 0) + 1\n"
                "    prep = 10.0 if seen[name] == 1 else 0.5\n"
                "    pure = (80.0 / threads) * scale\n"
                "    resp = {'ms': pure + prep, 'prepare_ms': prep, 'rows': [[1, name]]}\n"
                "    sys.stdout.write(json.dumps(resp) + '\\n')\n"
                "    sys.stdout.flush()\n"
            )
            fake_cmp.chmod(fake_cmp.stat().st_mode | stat.S_IXUSR)

            out_a = root / "base.json"
            out_b = root / "cand.json"
            diff_json = root / "diff.json"
            diff_md = root / "diff.md"

            rc_a = rb.main([
                "run",
                "--build-dir", str(build_dir),
                "--label", "phase0",
                "--lanes", "sql_session",
                "--threads", "1,4",
                "--session-rows", "5000",
                "--session-compact",
                "--quick",
                "--out", str(out_a),
            ])
            self.assertEqual(rc_a, 0)
            rep_a = json.loads(out_a.read_text())
            sess_a = rep_a["lanes"]["sql_session"]
            self.assertEqual(sess_a["status"], "ok")
            self.assertEqual(sess_a["backend"], "tpcds_compare")
            self.assertTrue(sess_a["compacted"])
            self.assertAlmostEqual(sess_a["by_threads"]["1"]["geomean_ms"], 80.0, places=3)
            self.assertAlmostEqual(sess_a["by_threads"]["4"]["geomean_ms"], 20.0, places=3)
            self.assertAlmostEqual(sess_a["scaling"]["4"]["speedup_geomean"], 4.0, places=3)
            self.assertAlmostEqual(sess_a["scaling"]["4"]["efficiency"], 1.0, places=3)

            old_scale = rb.os.environ.get("MOCK_SPEED_SCALE")
            rb.os.environ["MOCK_SPEED_SCALE"] = "0.5"
            try:
                rc_b = rb.main([
                    "run",
                    "--build-dir", str(build_dir),
                    "--label", "phase1",
                    "--lanes", "sql_session",
                    "--threads", "1,4",
                    "--session-rows", "5000",
                    "--session-compact",
                    "--quick",
                    "--out", str(out_b),
                ])
            finally:
                if old_scale is None:
                    rb.os.environ.pop("MOCK_SPEED_SCALE", None)
                else:
                    rb.os.environ["MOCK_SPEED_SCALE"] = old_scale
            self.assertEqual(rc_b, 0)

            rc_cmp = rb.main([
                "compare",
                str(out_a),
                str(out_b),
                "--json", str(diff_json),
                "--markdown", str(diff_md),
            ])
            self.assertEqual(rc_cmp, 0)
            diff = json.loads(diff_json.read_text())
            self.assertAlmostEqual(diff["lanes"]["sql_session"]["4"]["geomean_ratio"], 0.5, places=3)
            self.assertIn("Warm In-Process SQL Session", diff_md.read_text())

    def test_sql_session_cli_explain_fallback_and_mismatch_detection(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            build_dir = root / "build"
            build_dir.mkdir()

            fake_cli = build_dir / "tinylamb"
            _write_exec_script(
                fake_cli,
                _sh_session_cli(
                    env_preamble=(
                        "threads=${TINYLAMB_MAX_THREADS:-1}\n"
                        'if [ "${MOCK_BAD_4T:-0}" = "1" ] && [ "$threads" -gt 1 ]; then\n'
                        "  ans='[wrong]'\n"
                        "else\n"
                        "  ans='[42]'\n"
                        "fi\n"
                        "h=$((10000 / threads))\n"
                    ),
                    explain_body=(
                        "      printf '[Pipeline dop=%s]\\n' \"$threads\"\n"
                        "      printf '[Planning Time: 0.40 ms]\\n'\n"
                        "      printf '[Actual Rows: 10]\\n'\n"
                        "      printf '[Execution Time: %d.%02d ms]\\n' \"$((h / 100))\" \"$((h % 100))\"\n"
                    ),
                    select_body="      printf '%s\\n' \"$ans\"\n",
                ),
            )

            out_ok = root / "cli_ok.json"
            rc_ok = rb.main([
                "run",
                "--build-dir", str(build_dir),
                "--label", "cli-fallback",
                "--lanes", "sql_session",
                "--threads", "1,4",
                "--session-rows", "5000",
                "--quick",
                "--out", str(out_ok),
            ])
            self.assertEqual(rc_ok, 0)
            rep_ok = json.loads(out_ok.read_text())
            sess = rep_ok["lanes"]["sql_session"]
            self.assertEqual(sess["backend"], "cli_explain")
            self.assertAlmostEqual(sess["by_threads"]["1"]["geomean_ms"], 100.0, places=3)
            self.assertAlmostEqual(sess["by_threads"]["4"]["geomean_ms"], 25.0, places=3)
            self.assertAlmostEqual(sess["scaling"]["4"]["speedup_geomean"], 4.0, places=3)

            out_bad = root / "cli_bad.json"
            rb.os.environ["MOCK_BAD_4T"] = "1"
            try:
                rc_bad = rb.main([
                    "run",
                    "--build-dir", str(build_dir),
                    "--label", "cli-mismatch",
                    "--lanes", "sql_session",
                    "--threads", "1,4",
                    "--session-rows", "5000",
                    "--quick",
                    "--out", str(out_bad),
                ])
            finally:
                rb.os.environ.pop("MOCK_BAD_4T", None)
            self.assertEqual(rc_bad, 1)
            rep_bad = json.loads(out_bad.read_text())
            self.assertEqual(rep_bad["lanes"]["sql_session"]["status"], "validation_error")
            self.assertTrue(rep_bad["lanes"]["sql_session"]["validation_errors"])


class OocSpillLaneTest(_StubGitInfoMixin, unittest.TestCase):
    def test_parse_explain_analyze_ooc_does_not_double_count_pipeline_and_summary(self):
        sample = (
            "[Pipeline: Stage 0 -> Output dop=8 granted=33554432B op_budget=8388608B "
            "spill_bytes=16777216B grant_wait_ms=0.5 legacy_source_ms=0]\n"
            "[Memory: tracked=40000000B peak_tracked=50000000B rss=120000000B unaccounted_rss=70000000B]\n"
            "[OOC: op_peak=8388608B spill_bytes=16777216B spill_ops=12 max_depth=2 skew_fallbacks=0 reclaim_calls=3]\n"
        )

        parsed = rb.parse_explain_analyze_ooc(sample)

        self.assertEqual(parsed["spill_bytes"], 16777216)
        self.assertEqual(parsed["op_peak_bytes"], 8388608)
        self.assertEqual(parsed["spill_ops"], 12)
        self.assertEqual(parsed["max_depth"], 2)
        self.assertEqual(parsed["reclaim_calls"], 3)
        self.assertEqual(parsed["dop"], 8)
        self.assertEqual(parsed["explain_rss_bytes"], 120000000)

    def test_ooc_spill_run_compare_and_require_spill_validation(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            build_dir = root / "build"
            build_dir.mkdir()

            fake_cli = build_dir / "tinylamb"
            _write_exec_script(
                fake_cli,
                _sh_session_cli(
                    env_preamble=(
                        "op_cap=${TINYLAMB_OP_MEMORY_BYTES:-0}\n"
                        'case "${MOCK_SPILL_SPEED:-1.0}" in\n'
                        "  0.5) spill=8388608; ms=60.00 ;;\n"
                        "  *) spill=16777216; ms=120.00 ;;\n"
                        "esac\n"
                        'if [ "$op_cap" = "0" ] || [ "${MOCK_ZERO_SPILL:-0}" = "1" ]; then\n'
                        "  spill=0\n"
                        "fi\n"
                        "op_peak=$op_cap\n"
                        'if [ "$op_peak" = "0" ]; then op_peak=33554432; fi\n'
                        'if [ "${MOCK_BAD_SPILL_ANS:-0}" = "1" ] && [ "$op_cap" -gt 0 ]; then\n'
                        "  ans='[corrupted]'\n"
                        "else\n"
                        "  ans='[100, 200, 300]'\n"
                        "fi\n"
                    ),
                    explain_body=(
                        "      printf '[Pipeline: Stage 0 dop=4 spill_bytes=%sB]\\n' \"$spill\"\n"
                        "      printf '[Planning Time: 0.50 ms]\\n'\n"
                        "      printf '[Actual Rows: 1]\\n'\n"
                        "      printf '[Execution Time: %s ms]\\n' \"$ms\"\n"
                        "      printf '[OOC: op_peak=%sB spill_bytes=%sB spill_ops=4 max_depth=1 skew_fallbacks=0 reclaim_calls=2]\\n' \"$op_peak\" \"$spill\"\n"
                    ),
                    select_body="      printf '%s\\n' \"$ans\"\n",
                ),
            )

            out_a = root / "p1.json"
            out_b = root / "p2.json"
            diff_json = root / "diff.json"
            diff_md = root / "diff.md"

            rc_a = rb.main([
                "run",
                "--build-dir", str(build_dir),
                "--label", "phase1",
                "--lanes", "ooc_spill",
                "--ooc-spill-budgets", "32M/8M,64M/8M",
                "--ooc-spill-rows", "5000",
                "--ooc-spill-threads", "4",
                "--require-spill",
                "--quick",
                "--out", str(out_a),
            ])
            self.assertEqual(rc_a, 0)
            rep_a = json.loads(out_a.read_text())
            lane_a = rep_a["lanes"]["ooc_spill"]
            self.assertEqual(lane_a["status"], "ok")
            b32 = lane_a["by_budget"]["32M/8M"]
            self.assertTrue(b32["spill_verified"])
            self.assertEqual(b32["spilled_queries"], len(rb.OOC_SPILL_QUERIES))
            self.assertEqual(b32["total_spill_bytes"], len(rb.OOC_SPILL_QUERIES) * 16 * 1024 * 1024)
            self.assertEqual(b32["max_op_peak_bytes"], 8 * 1024 * 1024)
            self.assertAlmostEqual(b32["geomean_ms"], 120.0, places=3)

            rb.os.environ["MOCK_SPILL_SPEED"] = "0.5"
            try:
                rc_b = rb.main([
                    "run",
                    "--build-dir", str(build_dir),
                    "--label", "phase2",
                    "--lanes", "ooc_spill",
                    "--ooc-spill-budgets", "32M/8M,64M/8M",
                    "--ooc-spill-rows", "5000",
                    "--ooc-spill-threads", "4",
                    "--require-spill",
                    "--quick",
                    "--out", str(out_b),
                ])
            finally:
                rb.os.environ.pop("MOCK_SPILL_SPEED", None)
            self.assertEqual(rc_b, 0)

            rc_cmp = rb.main([
                "compare",
                str(out_a),
                str(out_b),
                "--json", str(diff_json),
                "--markdown", str(diff_md),
            ])
            self.assertEqual(rc_cmp, 0)
            diff = json.loads(diff_json.read_text())
            self.assertAlmostEqual(diff["lanes"]["ooc_spill"]["32M/8M"]["geomean_ratio"], 0.5, places=3)
            self.assertAlmostEqual(diff["lanes"]["ooc_spill"]["32M/8M"]["spill_bytes_ratio"], 0.5, places=3)
            md_text = diff_md.read_text()
            self.assertIn("True OOC Spill Lane", md_text)
            self.assertIn("OOC Spill Bytes & Peak RSS Delta", md_text)

            # --require-spill rejects budgets that never spilled.
            out_zero = root / "zero.json"
            rb.os.environ["MOCK_ZERO_SPILL"] = "1"
            try:
                rc_zero = rb.main([
                    "run",
                    "--build-dir", str(build_dir),
                    "--label", "no-spill",
                    "--lanes", "ooc_spill",
                    "--ooc-spill-budgets", "32M/8M",
                    "--ooc-spill-rows", "5000",
                    "--require-spill",
                    "--quick",
                    "--out", str(out_zero),
                ])
            finally:
                rb.os.environ.pop("MOCK_ZERO_SPILL", None)
            self.assertEqual(rc_zero, 1)
            self.assertEqual(json.loads(out_zero.read_text())["lanes"]["ooc_spill"]["status"], "validation_error")

            # Mismatched spilled answer vs unconstrained ground truth fails validation.
            out_bad = root / "bad.json"
            rb.os.environ["MOCK_BAD_SPILL_ANS"] = "1"
            try:
                rc_bad = rb.main([
                    "run",
                    "--build-dir", str(build_dir),
                    "--label", "bad-spill",
                    "--lanes", "ooc_spill",
                    "--ooc-spill-budgets", "32M/8M",
                    "--ooc-spill-rows", "5000",
                    "--quick",
                    "--out", str(out_bad),
                ])
            finally:
                rb.os.environ.pop("MOCK_BAD_SPILL_ANS", None)
            self.assertEqual(rc_bad, 1)
            self.assertEqual(json.loads(out_bad.read_text())["lanes"]["ooc_spill"]["status"], "validation_error")

    def test_ooc_spill_queries_are_flat_and_large_fixture_validates_row_count(self):
        for q_name, _, sql in rb.OOC_SPILL_QUERIES:
            self.assertNotIn("FROM (", sql.upper(), f"{q_name} must not wrap in subquery")

        script_no_res = rb._build_cli_session_script(
            rb.OOC_SPILL_QUERIES[:1], warmup=0, repeats=1, include_results=False
        )
        self.assertNotIn("__RM_RES_BEGIN__", script_no_res)
        self.assertIn("__RM_EA_BEGIN__", script_no_res)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            build_dir = root / "build"
            build_dir.mkdir()
            fake_cli = build_dir / "tinylamb"
            _write_exec_script(
                fake_cli,
                _sh_session_cli(
                    env_preamble=(
                        "q_cap=${TINYLAMB_QUERY_MEMORY_BYTES:-0}\n"
                        'if [ "$q_cap" = "0" ]; then\n'
                        "  rows=20000; spill=0; op_peak=33554432\n"
                        "else\n"
                        "  rows=19999; spill=8388608; op_peak=$q_cap\n"
                        "fi\n"
                    ),
                    explain_body=(
                        "      printf '[Pipeline: Stage 0 dop=4 spill_bytes=%sB]\\n' \"$spill\"\n"
                        "      printf '[Planning Time: 0.50 ms]\\n'\n"
                        "      printf '[Actual Rows: %s]\\n' \"$rows\"\n"
                        "      printf '[Execution Time: 50.00 ms]\\n'\n"
                        "      printf '[OOC: op_peak=%sB spill_bytes=%sB spill_ops=4 max_depth=1 skew_fallbacks=0 reclaim_calls=0]\\n' \"$op_peak\" \"$spill\"\n"
                    ),
                ),
            )

            out_rc_bad = root / "rc_bad.json"
            rc = rb.main([
                "run",
                "--build-dir", str(build_dir),
                "--label", "row-count-mismatch",
                "--lanes", "ooc_spill",
                "--ooc-spill-rows", "20000",
                "--require-spill",
                "--quick",
                "--out", str(out_rc_bad),
            ])

            self.assertEqual(rc, 1)
            rep = json.loads(out_rc_bad.read_text())
            self.assertEqual(rep["lanes"]["ooc_spill"]["status"], "validation_error")
            self.assertEqual(rep["lanes"]["ooc_spill"]["budgets"], list(rb.DEFAULT_OOC_SPILL_QUICK_BUDGETS))
            self.assertTrue(
                any("row count mismatch" in err for err in rep["lanes"]["ooc_spill"]["validation_errors"]),
                rep["lanes"]["ooc_spill"]["validation_errors"],
            )

    def test_tpcds_s10_lane_is_opt_in_isolated_and_comparable(self):
        self.assertIn("tpcds_s10", rb.ALL_LANES)
        self.assertNotIn("tpcds_s10", rb.DEFAULT_LANES)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            build_dir = root / "build"
            build_dir.mkdir()
            calls_log = root / "calls.log"
            fake_tpcds = build_dir / "tinylamb_tpcds_benchmark"
            _write_exec_script(
                fake_tpcds,
                "#!/bin/sh\n"
                f'printf "%s\\n" "$*" >> "{calls_log}"\n'
                'scale=1; runs=1\n'
                'while [ "$#" -gt 0 ]; do\n'
                '  case "$1" in\n'
                '    --scale) scale="$2"; shift 2 ;;\n'
                '    --runs) runs="$2"; shift 2 ;;\n'
                '    *) shift ;;\n'
                '  esac\n'
                'done\n'
                'rows=$((scale * 7))\n'
                'printf "load_seconds=0.50\\n"\n'
                'i=1\n'
                'while [ "$i" -le "$runs" ]; do\n'
                '  printf "TPCDS_TRIAL q3 run=%s START\\n" "$i"\n'
                '  printf "TPCDS_TRIAL q3 run=%s OK rows=%s\\n" "$i" "$rows"\n'
                '  i=$((i + 1))\n'
                'done\n'
                'printf "TPCDS_PROFILE q3 10.0 ms plan=1.0 exec=9.0 rows=%s\\n" "$rows"\n'
                'printf "TPCDS_TOTAL 10.0 ms failed=0\\n"\n',
            )

            out_s10 = root / "s10.json"
            rc = rb.main([
                "run",
                "--build-dir", str(build_dir),
                "--label", "s10",
                "--lanes", "tpcds,tpcds_s10",
                "--threads", "1",
                "--tpcds-queries", "q3",
                "--quick",
                "--out", str(out_s10),
            ])
            out_s30 = root / "s30.json"
            rc30 = rb.main([
                "run",
                "--build-dir", str(build_dir),
                "--label", "s30",
                "--lanes", "tpcds_s10",
                "--threads", "1",
                "--tpcds-queries", "q3",
                "--tpcds-s10-scale", "30",
                "--tpcds-s10-runs", "2",
                "--out", str(out_s30),
            ])

            self.assertEqual(rc, 0)
            self.assertEqual(rc30, 0)
            calls = calls_log.read_text().splitlines()
            self.assertEqual(len(calls), 3)
            self.assertIn("tpcds_1t --scale 1 --runs 1", calls[0])
            self.assertIn("tpcds_s10_1t --scale 10 --runs 1", calls[1])
            self.assertIn("tpcds_s10_1t --scale 30 --runs 2", calls[2])

            rep10 = json.loads(out_s10.read_text())
            rep30 = json.loads(out_s30.read_text())
            self.assertEqual(rep10["lanes"]["tpcds"]["scale"], 1)
            self.assertEqual(rep10["lanes"]["tpcds_s10"]["scale"], 10)
            self.assertEqual(rep30["lanes"]["tpcds_s10"]["scale"], 30)
            md = rb.format_run_markdown(rep10)
            self.assertIn("## TPC-DS Subset Scaling (scale=1, runs=1)", md)
            self.assertIn("## TPC-DS Scale-10 Subset Scaling (scale=10, runs=1)", md)

            same = rb.compare_reports(rep10, rep10)
            self.assertEqual(same["lanes"]["tpcds_s10"]["1"]["sum_ratio"], 1.0)
            self.assertIn("## TPC-DS Scale-10 Subset", rb.format_compare_markdown(same))

            mismatch_scale = rb.compare_reports(rep10, rep30)
            self.assertIn("error", mismatch_scale["lanes"]["tpcds_s10"]["1"])

            rep10_bad_rows = json.loads(out_s10.read_text())
            rep10_bad_rows["lanes"]["tpcds_s10"]["by_threads"]["1"]["rows"]["q3"] = 999
            mismatch_rows = rb.compare_reports(rep10, rep10_bad_rows)
            self.assertIn("error", mismatch_rows["lanes"]["tpcds_s10"]["1"])

    def test_tpcds_load_only_and_reopen_existing_flags(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "preloaded_tpcds"
            load_res = dict(
                stdout="load_seconds=1.25\nTPCDS_LOAD_SUMMARY database=x scale=1 numeric=0 rows=100 load_seconds=1.25\n",
                stderr="", timed_out=False, returncode=0, wall_ms=50, peak_rss_mib=64,
            )
            with mock.patch.object(rb, "run_process_measured", return_value=load_res) as run_mock:
                lane = rb.run_tpcds_lane(
                    Path("bench"), root, scale=1, runs=1, threads_list=[1],
                    only_queries=["q3"], timeout_s=5.0, db_path=db_path, load_only=True,
                )
            self.assertEqual(lane["status"], "ok")
            self.assertTrue(lane["by_threads"]["1"]["complete"])
            cmd = run_mock.call_args.args[0]
            self.assertEqual(cmd[1], str(db_path))
            self.assertIn("--load-only", cmd)
            self.assertIn("--force", cmd)
            self.assertNotIn("--reopen-existing", cmd)
            self.assertNotIn("--query", cmd)

            # Missing load summary fails closed.
            bad_load_res = dict(
                stdout="load_seconds=1.25\n",
                stderr="", timed_out=False, returncode=0, wall_ms=50, peak_rss_mib=64,
            )
            with mock.patch.object(rb, "run_process_measured", return_value=bad_load_res):
                bad_lane = rb.run_tpcds_lane(
                    Path("bench"), root, scale=1, runs=1, threads_list=[1],
                    only_queries=[], timeout_s=5.0, db_path=db_path, load_only=True,
                )
            self.assertEqual(bad_lane["status"], "validation_error")
            self.assertFalse(bad_lane["by_threads"]["1"]["complete"])

            # Reopen existing omits --force and preserves explicit db_path sidecars.
            sentinel = root / "preloaded_tpcds.db"
            sentinel.write_text("keep")
            reopen_res = dict(
                stdout=(
                    "reopen_existing=1\n"
                    "reopen_seconds=0.10\n"
                    "TPCDS_TRIAL q3 run=1 START\n"
                    "TPCDS_TRIAL q3 run=1 OK rows=7\n"
                    "TPCDS_PROFILE q3 10.0 ms plan=1.0 exec=9.0 rows=7\n"
                    "TPCDS_TOTAL 10.0 ms failed=0\n"
                ),
                stderr="", timed_out=False, returncode=0, wall_ms=20, peak_rss_mib=32,
            )
            with mock.patch.object(rb, "run_process_measured", return_value=reopen_res) as run_mock:
                reopen_lane = rb.run_tpcds_lane(
                    Path("bench"), root, scale=1, runs=1, threads_list=[1, 2],
                    only_queries=["q3"], timeout_s=5.0, db_path=db_path, reopen_existing=True,
                )
            self.assertEqual(reopen_lane["status"], "ok")
            self.assertTrue(sentinel.exists())
            self.assertEqual(run_mock.call_count, 2)
            for call in run_mock.call_args_list:
                cmd = call.args[0]
                self.assertEqual(cmd[1], str(db_path))
                self.assertIn("--reopen-existing", cmd)
                self.assertNotIn("--force", cmd)
                self.assertNotIn("--load-only", cmd)

            # Invalid combinations fail closed.
            with self.assertRaises(ValueError):
                rb.run_tpcds_lane(
                    Path("bench"), root, scale=1, runs=1, threads_list=[1],
                    only_queries=[], timeout_s=5.0, db_path=db_path,
                    load_only=True, reopen_existing=True,
                )
            with self.assertRaises(ValueError):
                rb.run_tpcds_lane(
                    Path("bench"), root, scale=1, runs=1, threads_list=[1],
                    only_queries=[], timeout_s=5.0, reopen_existing=True,
                )
            with self.assertRaises(ValueError):
                rb.run_tpcds_lane(
                    Path("bench"), root, scale=1, runs=1, threads_list=[1, 2],
                    only_queries=[], timeout_s=5.0, db_path=db_path, load_only=True,
                )


if __name__ == "__main__":
    unittest.main()
