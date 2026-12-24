#!/usr/bin/env python3
"""Unit tests for `scripts/p6_stress_bench.py` (pure Python, no DB CLI)."""

from __future__ import annotations

import contextlib
import io
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))

import p6_stress_bench as p6  # noqa: E402


class P6StressBenchTest(unittest.TestCase):
  def test_catalog_covers_all_five_areas_and_unique_names(self):
    cases = p6.build_cases()
    names = [c.name for c in cases]
    areas = {c.area for c in cases}

    self.assertEqual(len(cases), 37)
    self.assertEqual(len(names), len(set(names)))
    self.assertEqual(areas, set(p6.AREAS))
    self.assertGreaterEqual(sum(1 for c in cases if c.require_spill), 5)
    self.assertGreaterEqual(sum(1 for c in cases if c.needs_compact), 6)

  def test_oracles_and_setups_are_deterministic_and_non_empty(self):
    for case in p6.build_cases():
      o1 = case.build_oracle(1)
      o2 = case.build_oracle(1)
      stmts = list(case.build_setup(1))

      self.assertEqual(o1.expected_output, o2.expected_output, case.name)
      self.assertEqual(o1.expected_rows, len(o1.expected_output), case.name)
      self.assertGreater(len(stmts), 0, case.name)
      self.assertTrue(any(s.startswith("ANALYZE TABLE ") for s in stmts), case.name)

  def test_parse_stress_explain_extracts_p6_fields(self):
    lines = [
        '["HighIR %1 op=filter downgrade=StreamAgg:has_finalizers"]',
        '["HashAggregate [compact_merge_width=16]"]',
        '["Pipeline: Stage 0: Scan -> Agg lamb_dict_jit_batches=12 lamb_agg_batches=7 lamb_group_jit_batches=9 legacy_source_ms=0.25 spill_bytes=4096B"]',
        '["Memory: tracked=1048576B peak_tracked=2097152B rss=5242880B unaccounted_rss=4194304B pools(storage=100B, columnar=200B, query=300B, tx=400B)"]',
        '["OOC: op_peak=1024B spill_bytes=8192B spill_ops=3 max_depth=2 skew_fallbacks=1 reclaim_calls=4"]',
        '["Execution Time: 3.5 ms"]',
        '["Planning Time: 1.2 ms"]',
    ]

    parsed = p6.parse_stress_explain(lines)

    self.assertEqual(parsed["downgrades"], ["StreamAgg:has_finalizers"])
    self.assertEqual(parsed["compact_merge_width"], 16)
    self.assertEqual(parsed["lamb_dict_jit_batches"], 12)
    self.assertEqual(parsed["lamb_agg_batches"], 7)
    self.assertEqual(parsed["lamb_group_jit_batches"], 9)
    self.assertAlmostEqual(parsed["legacy_source_ms"], 0.25)
    self.assertEqual(parsed["unaccounted_rss_bytes"], 4194304)
    self.assertEqual(
        parsed["pools"],
        {"storage": 100, "columnar": 200, "query": 300, "tx": 400},
    )
    self.assertEqual(parsed["spill_bytes"], 8192)
    self.assertEqual(parsed["max_depth"], 2)
    self.assertEqual(parsed["skew_fallbacks"], 1)
    self.assertEqual(parsed["reclaim_calls"], 4)

  def test_evaluate_results_and_compare_reports(self):
    ok = {
        "name": "agg_skew_forced_spill",
        "area": "agg",
        "status": "ok",
        "require_spill": True,
        "spill_bytes": 4096,
        "forbid_downgrade": True,
        "downgrades": [],
        "marker_fired": True,
        "result_rows": 1,
        "result_digest": "abc",
        "exec_ms_median": 2.0,
        "rss_bytes": 1024,
        "unaccounted_rss_bytes": 512,
    }
    bad = {
        **ok,
        "name": "mem_tight_concurrent_blocking",
        "area": "mem",
        "spill_bytes": 0,
        "downgrades": ["Foo:bar"],
        "marker_fired": False,
    }

    fails, summary = p6.evaluate_results([ok, bad])
    cmp_ok = p6.compare_reports(
        {"scale": 1, "cases": [ok]},
        {"scale": 1, "cases": [{**ok, "exec_ms_median": 4.0}]},
        max_ratio=1.5,
    )
    cmp_diff = p6.compare_reports(
        {"scale": 1, "cases": [ok]},
        {"scale": 1, "cases": [{**ok, "result_digest": "zzz"}]},
    )

    self.assertEqual(summary["ok"], 2)
    self.assertEqual(summary["max_unaccounted_rss_bytes"], 512)
    self.assertTrue(any("spill_bytes > 0" in f for f in fails))
    self.assertTrue(any("unexpected downgrade" in f for f in fails))
    self.assertTrue(any("plan marker" in f for f in fails))
    self.assertEqual(cmp_ok["geomean_ratio"], 2.0)
    self.assertEqual(len(cmp_ok["regressions"]), 1)
    self.assertEqual(len(cmp_diff["diffs"]), 1)

  def test_list_cases_cli_and_markdown(self):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      rc = p6.main(["list-cases"])

    md = p6.format_markdown({
        "scale": 1,
        "threads": 4,
        "warmup": 1,
        "runs": 3,
        "summary": {
            "ok": 1,
            "total": 1,
            "errors": 0,
            "mismatches": 0,
            "unsupported": 0,
            "exec_ms_geomean": 1.0,
            "total_spill_bytes": 0,
            "max_unaccounted_rss_bytes": 1048576,
        },
        "failures": [],
        "cases": [{
            "name": "subq_not_in_null_trap",
            "area": "subq",
            "status": "ok",
            "exec_ms_median": 1.0,
            "plan_ms_median": 0.5,
            "result_rows": 1,
            "spill_bytes": 0,
            "unaccounted_rss_bytes": 1048576,
            "lamb_dict_jit_batches": 0,
            "lamb_agg_batches": 0,
            "downgrades": [],
        }],
    })

    self.assertEqual(rc, 0)
    self.assertEqual(len(buf.getvalue().strip().splitlines()), 37)
    self.assertIn("subq_not_in_null_trap", md)
    self.assertIn("1.0", md)

  def test_forbid_downgrade_uses_explain_ir_and_dict_e2e_has_window_cte(self):
    by_name = {c.name: c for c in p6.build_cases()}
    dict_case = by_name["dict_pipeline_e2e"]
    dg_case = p6.StressCase(
        name="dg_check",
        area="subq",
        description="test",
        fixture_group="subq",
        sql="SELECT 1",
        build_setup=dict_case.build_setup,
        build_oracle=dict_case.build_oracle,
        forbid_downgrade=True,
    )

    script = p6._build_stress_session_script(dg_case, warmup=0, runs=1)
    plain = p6._build_stress_session_script(dict_case, warmup=0, runs=1)

    self.assertIn("OVER (", dict_case.sql)
    self.assertEqual(dict_case.sql.count("FROM c"), 2)
    self.assertIn("EXPLAIN (ANALYZE, IR) SELECT 1;", script)
    self.assertIn("EXPLAIN ANALYZE ", plain)
    self.assertNotIn("EXPLAIN (ANALYZE, IR)", plain)
    s5 = by_name["subq_s5_corr_in_hash"]
    s5_script = p6._build_stress_session_script(s5, warmup=1, runs=1)
    self.assertEqual(s5.marker_pattern, r"HashJoin\b")
    self.assertIn(r"\bcall=%", s5.forbid_pattern or "")
    self.assertIn("SCALAR_SUBQUERY", s5.forbid_pattern or "")
    self.assertIn("EXPLAIN (ANALYZE, IR) ", s5_script)


if __name__ == "__main__":
  unittest.main()
