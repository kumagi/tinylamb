#!/usr/bin/env python3
#
# Copyright 2026 KUMAZAKI Hiroki
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
"""Unit tests for scripts/optimizer_probes.py."""

from __future__ import annotations

from pathlib import Path
import sys
import unittest

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
  sys.path.insert(0, str(SCRIPT_DIR))

import optimizer_probes as op  # noqa: E402


class OptimizerProbesTest(unittest.TestCase):

  def test_catalog_has_49_plus_4_probes_and_q49_is_last(self):
    probes = op.build_probes()

    names = [p.name for p in probes]
    self.assertEqual(len(probes), 53)
    self.assertEqual(len(set(names)), 53)
    for i in range(1, 50):
      self.assertTrue(any(n.startswith(f"Q{i:02d}_") for n in names), f"missing Q{i:02d}")
    for extra in (
        "P50_in_order_by_desc",
        "P51_alias_order_by_limit",
        "P52_min_distinct",
        "P53_in_20_3way_join",
    ):
      self.assertIn(extra, names)
    self.assertEqual(probes[-1].name, "Q49_ce_oor_after_insert")
    self.assertIsNotNone(probes[-1].pre_sql)

  def test_parse_explain_output_extracts_metrics_and_observability(self):
    raw = "\n".join([
        '["Rule: projection"]',
        '["Applied rules: join_commutativity,join_enumeration,rbo:unused_join_elim"]',
        '["Estimated rows: rows~4"]',
        '["Search: groups=31 pruned=52 steps=170/50000"]',
        '["Plan nodes:"]',
        '["  Projection est_rows=4 cost=4/100 actual_rows=200 q_error=50.00"]',
        '["    HashJoin est_rows=4 actual_rows=n/a q_error=n/a"]',
        '["    FullScan est_rows=50 actual_rows=n/a q_error=n/a"]',
        '["Pipeline: Stage 0 (HashBuild): A | Stage 1 (Output): B dop=4 granted=1077936128B op_budget=100B spill_bytes=67000B"]',
        '["Planning Time: 12.5 ms"]',
        '["Actual Rows: 200"]',
        '["Execution Time: 3.25 ms"]',
        '["Memory: tracked=100B peak_tracked=1090520565B rss=116756480B"]',
        '["OOC: op_peak=262144B spill_bytes=67000B spill_ops=21 max_depth=1"]',
    ])

    rec = op.parse_explain_output(raw)

    self.assertEqual(rec["est_rows"], 4.0)
    self.assertEqual(rec["actual_rows"], 200)
    self.assertAlmostEqual(rec["q_error"], 50.0)
    self.assertEqual(rec["stage_count"], 2)
    self.assertEqual(rec["granted_bytes"], 1077936128)
    self.assertEqual(rec["spill_bytes"], 67000)
    self.assertEqual(rec["spill_ops"], 21)
    self.assertEqual(rec["peak_tracked_bytes"], 1090520565)
    self.assertEqual(rec["nodes_total"], 3)
    self.assertEqual(rec["nodes_observed"], 1)
    self.assertTrue(rec["has_search"])
    self.assertIn("join_enumeration", rec["applied_rules"])

  def test_evaluate_probes_g0_and_g2_gates(self):
    results = [
        {
            "name": "Q07_left_reorder_inner",
            "q_error": 50.0,
            "granted_bytes": 1077936128,
            "spill_bytes": 0,
            "nodes_total": 10,
            "nodes_observed": 4,
            "has_df_unsupported": True,
        },
        {
            "name": "Q16_window_multi_sched",
            "q_error": 1.0,
            "granted_bytes": 4096,
            "spill_bytes": 114000,
            "spill_ops": 2,
            "nodes_total": 0,
            "nodes_observed": 0,
        },
        {
            "name": "P50_in_order_by_desc",
            "result_mismatch": "got ['[1]'] != expected ['[3]']",
            "nodes_total": 0,
            "nodes_observed": 0,
        },
        {
            "name": "P53_in_20_3way_join",
            "applied_rules": ["join_commutativity"],
            "nodes_total": 0,
            "nodes_observed": 0,
        },
    ]

    f_g0, summary = op.evaluate_probes(results, gate="G0")
    f_g2, _ = op.evaluate_probes(results, gate="G2")

    self.assertEqual(summary["node_observability_pct"], 40.0)
    self.assertEqual(summary["wrong_results"], 1)
    joined = "\n".join(f_g0)
    self.assertIn("Q07_left_reorder_inner: q_error=50.0", joined)
    self.assertIn("granted_bytes=1077936128", joined)
    self.assertIn("unsupported_key_type", joined)
    self.assertIn("Q16_window_multi_sched: spurious spill_bytes", joined)
    self.assertIn("P50_in_order_by_desc: wrong result", joined)
    self.assertIn("P53_in_20_3way_join: join_enumeration", joined)
    self.assertTrue(any("node observability=40.0%" in e for e in f_g2))

  def test_fail_closed_empty_and_missing_granted_and_q19_expected(self):
    f_empty, _ = op.evaluate_probes([], gate="G0")
    f_missing, _ = op.evaluate_probes(
        [
            {
                "name": "Q01_star_join",
                "granted_bytes": None,
                "peak_tracked_bytes": op.G0_MAX_GRANTED_BYTES + 1,
                "nodes_total": 1,
                "nodes_observed": 1,
            },
        ],
        gate="G0",
    )
    q19 = next(p for p in op.build_probes() if p.name == "Q19_corr_or_exists")

    self.assertTrue(any("0 probes evaluated" in e for e in f_empty))
    self.assertTrue(any("missing granted_bytes" in e for e in f_missing))
    self.assertTrue(any("peak_tracked_bytes=" in e and "exceeds" in e for e in f_missing))
    self.assertEqual(q19.expected_rows, 67)

  def test_scale_join_catalog_and_g1_gate(self):
    sprobes = op.build_scale_join_probes()
    setup = op.build_scale_join_setup_sql()
    ok_scale = [
        {
            "name": "S1_star_15way",
            "has_search": True,
            "applied_rules": ["join_enumeration"],
            "has_step_budget_exhausted": False,
            "has_bnlj": False,
            "deepest_join_keys": "f.k14=d14.id",
        },
        {
            "name": "S2_join_100way",
            "has_search": True,
            "applied_rules": ["join_enumeration"],
            "has_step_budget_exhausted": False,
            "has_bnlj": False,
            "plan_ms": 42.0,
            "search_complexity": 199,
        },
    ]
    bad_scale = [
        {
            "name": "S1_star_15way",
            "has_search": True,
            "applied_rules": ["join_enumeration"],
            "has_step_budget_exhausted": True,
            "has_bnlj": False,
            "deepest_join_keys": "f.k7=d07.id",
        },
        {
            "name": "S2_join_100way",
            "has_search": False,
            "applied_rules": [],
            "has_bnlj": True,
            "plan_ms": None,
            "search_complexity": 10,
        },
    ]

    f_ok, sum_ok = op.evaluate_probes(
        [], gate="G1", scale_results=ok_scale, require_scale_joins=True
    )
    f_bad, _ = op.evaluate_probes(
        [], gate="G1", scale_results=bad_scale, require_scale_joins=True
    )
    f_missing, _ = op.evaluate_probes(
        [{"name": "Q01_star_join", "granted_bytes": 4096}],
        gate="G1",
        scale_results=[],
        require_scale_joins=True,
    )

    self.assertEqual([p.name for p in sprobes], ["S1_star_15way", "S2_join_100way"])
    self.assertEqual(sprobes[0].expected_rows, 10)
    self.assertTrue(sprobes[1].explain_only)
    self.assertIn("CREATE TABLE s_d14", setup)
    self.assertIn("ANALYZE TABLE j_node;", setup)
    self.assertEqual(f_ok, [])
    self.assertEqual(sum_ok["scale_joins_ok"], 2)
    joined = "\n".join(f_bad)
    self.assertIn("step_budget_exhausted", joined)
    self.assertIn("d14 (1/100) not joined first", joined)
    self.assertIn("S2_join_100way: missing Search:", joined)

    none_scale = [
        {**ok_scale[0], "deepest_join_keys": None},
        {**ok_scale[1], "search_complexity": None},
    ]
    f_none, _ = op.evaluate_probes(
        [], gate="G1", scale_results=none_scale, require_scale_joins=True
    )
    none_joined = "\n".join(f_none)
    self.assertIn("deepest_join_keys=None", none_joined)
    self.assertIn("search complexity=None", none_joined)
    self.assertIn("S2_join_100way: join_enumeration did not fire", joined)
    self.assertIn("BatchNestedLoopJoin", joined)
    self.assertIn("missing Planning Time", joined)
    self.assertIn("complexity=10 < 100", joined)
    self.assertEqual(len(f_missing), 2)

  def test_parse_and_evaluate_g2_g3_g4_g5_markers(self):
    raw_corr = "\n".join([
        '["HighIR %2 live=1/5 op=filter call=%8 capture=[0]"]',
        '["PipelineIR %2 call=%8 stages=1 captures=1"]',
        '["  Selection: ((d.cat = 0) OR EXISTS(...))"]',
        '["Search: groups=3 pruned=0 steps=5/4096 complexity=1 truncated=step_budget_exhausted,pattern_match_truncated"]',
        '["Plan nodes:"]',
        '["  HashJoin est_rows=10 join_keys=[f.k1=d01.id] actual_rows=10"]',
        '["    HashJoin est_rows=4 join_keys=[f.k14=d14.id] actual_rows=4"]',
        '["      DerivedInput est_rows=4 actual_rows=4"]',
    ])
    raw_skip_distinct = '["Pipeline: Stage 0 (Output): SkipScanDistinct -> Output"]\n'
    raw_skip_scan = '["Pipeline: Stage 0 (Output): IndexSkipScan: idx_fact_ab -> Output"]\n'
    raw_ie = '["Plan nodes:"]\n["  IEJoin est_rows=120 actual_rows=120"]\n'
    raw_union = (
        '["  Selection: (u.a = 0)"]\n'
        '["Pipeline: Stage 0 (Output): SetOperation -> Rename -> Selection -> Output"]\n'
    )
    raw_rollup = (
        '["Pipeline: Stage 0: FullScan: fact(x) | Stage 1: FullScan: fact(y)"]\n'
    )

    p_corr = op.parse_explain_output(raw_corr)
    p_sd = op.parse_explain_output(raw_skip_distinct)
    p_ss = op.parse_explain_output(raw_skip_scan)
    p_ie = op.parse_explain_output(raw_ie)
    p_u = op.parse_explain_output(raw_union)
    p_r = op.parse_explain_output(raw_rollup)

    bad_results = [
        {"name": "Q12_multi_count_distinct", "has_search": True, "has_grouped_pipeline_fallback": True, "nodes_total": 10, "nodes_observed": 9},
        {"name": "Q15_window_unpart_topn", "has_search": True, "q_error": 666.6},
        {"name": "Q17_groupby_plus_window", "has_search": True, "has_legacy_wg_wrapper": True},
        {"name": "Q19_corr_or_exists", "has_search": True, "has_correlated_subquery": True},
        {"name": "Q28_intersect_except", "has_search": False},
        {"name": "Q32_idx_skip_nonlead", "has_index_skip_scan": False, "has_full_scan_fact": True},
        {"name": "Q45_rollup", "has_search": True, "pipeline_fact_scans": 3},
        {"name": "Q46_ineq_join", "has_ie_join": False, "has_bnlj": True},
        {"name": "Q48_union_filter_push", "has_search": True, "q_error": 1.5, "has_derived_input": True, "has_outer_union_filter": True},
        {"name": "Q49_ce_oor_after_insert", "q_error": 500.0},
        {"name": "Q02_left_join_elim", "spill_bytes": 128, "granted_bytes": op.G0_MAX_GRANTED_BYTES + 10},
    ]
    good_results = [
        {"name": "Q12_multi_count_distinct", "has_search": True, "nodes_total": 10, "nodes_observed": 9},
        {"name": "Q15_window_unpart_topn", "has_search": True, "q_error": 1.0},
        {"name": "Q17_groupby_plus_window", "has_search": True},
        {"name": "Q19_corr_or_exists", "has_search": True},
        {"name": "Q28_intersect_except", "has_search": True},
        {"name": "Q32_idx_skip_nonlead", "has_index_skip_scan": True, "has_full_scan_fact": False},
        {"name": "Q45_rollup", "has_search": True, "pipeline_fact_scans": 1},
        {"name": "Q46_ineq_join", "has_ie_join": True, "has_bnlj": False},
        {"name": "Q48_union_filter_push", "has_search": True, "q_error": 1.0},
        {"name": "Q49_ce_oor_after_insert", "q_error": 2.0},
        {"name": "Q02_left_join_elim", "spill_bytes": 0, "granted_bytes": 4096},
    ]

    f_g2, _ = op.evaluate_probes(bad_results, gate="G2")
    f_g3, _ = op.evaluate_probes(bad_results, gate="G3")
    f_g4, _ = op.evaluate_probes(bad_results, gate="G4")
    f_g5, _ = op.evaluate_probes(bad_results, gate="G5")
    f_good, _ = op.evaluate_probes(good_results, gate="G5")

    self.assertTrue(p_corr["has_correlated_subquery"])
    self.assertTrue(p_corr["has_derived_input"])
    self.assertTrue(p_corr["has_step_budget_exhausted"])
    self.assertEqual(p_corr["deepest_join_keys"], "f.k14=d14.id")
    self.assertFalse(p_sd["has_index_skip_scan"])
    self.assertTrue(p_ss["has_index_skip_scan"])
    self.assertTrue(p_ie["has_ie_join"])
    self.assertTrue(p_u["has_outer_union_filter"])
    self.assertEqual(p_r["pipeline_fact_scans"], 2)
    self.assertEqual(len(f_g2), 2)
    self.assertEqual(len(f_g3), 9)
    self.assertEqual(len(f_g4), 11)
    self.assertEqual(len(f_g5), 13)
    self.assertEqual(f_good, [])


if __name__ == "__main__":
  unittest.main()
