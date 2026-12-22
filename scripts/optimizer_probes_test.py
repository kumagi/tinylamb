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


if __name__ == "__main__":
  unittest.main()
