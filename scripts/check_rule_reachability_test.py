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
"""Unit tests for scripts/check_rule_reachability.py."""

from __future__ import annotations

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
  sys.path.insert(0, str(SCRIPT_DIR))

import check_rule_reachability as rr  # noqa: E402


class CheckRuleReachabilityTest(unittest.TestCase):

  def test_parse_explain_block_cli_wrapped_and_no_double_count(self):
    block = "\n".join([
        '["HighIR %1 live=2/2 op=reduce downgrade=StreamAgg:has_distinct R3=removed R7b=bounded"]',
        '["LambIR rules: R1=3,R3=1"]',
        '["Rules fired: cbo:join_commutativity=2,expr:fold_const=4,phys:hash_join=1"]',
        '["Rule: hash_join"]',
        '["Applied rules: join_commutativity,rbo:unused_join_elim"]',
    ])

    parsed = rr.parse_explain_block(block)

    self.assertTrue(parsed["has_high_ir"])
    self.assertEqual(parsed["counts"]["cbo"], {"join_commutativity": 2})
    self.assertEqual(parsed["counts"]["rbo"], {"unused_join_elim": 1})
    self.assertEqual(parsed["counts"]["phys"], {"hash_join": 1})
    self.assertEqual(parsed["counts"]["expr"], {"fold_const": 4})
    self.assertEqual(parsed["counts"]["lamb"], {"R1": 3, "R3": 1})
    self.assertEqual(parsed["downgrades"], {"StreamAgg:has_distinct": 1})
    self.assertEqual(parsed["legacy_markers"]["R3"], 1)
    self.assertEqual(parsed["legacy_markers"]["R7b"], 1)

  def test_parse_live_rules_doc_excludes_reserved_parents(self):
    rules, has_status = rr.parse_rules_doc(rr.DEFAULT_DOC)

    self.assertGreaterEqual(len(rules), 127)
    self.assertTrue(has_status)
    self.assertTrue(rr.RESERVED_PARENT_IDS.isdisjoint(rules.keys()))
    self.assertIn("R4a", rules)
    self.assertIn("K11", rules)

  def test_doc_status_cross_check_and_downgrade_gate(self):
    with tempfile.TemporaryDirectory() as td:
      doc = Path(td) / "77.md"
      doc.write_text(
          "\n".join([
              "| 予約親 ID | 旧名称 | 分割先 |",
              "|---|---|---|",
              "| `R4` | `Old` | `R4a` |",
              "",
              "| ID | 区分 | 規則名 | 主 Phase | 実態 | 変換 |",
              "|---|---|---|---|---|---|",
              "| `R1` | 維持 | `DemandTypedDce` | P1 | 実SQL発火済 | x |",
              "| `R2` | 維持 | `ConstElide` | P1 | 実SQL発火済 | x |",
              "| `R3` | 維持 | `FilterSimp` | P1 | 未接続 | x |",
              "| `R4a` | 分割 | `EmptyFold` | P1 | 部分 (narrow) | x |",
              "| `R5` | 維持 | `OrderDrop` | P1 | 未着手 | x |",
          ]),
          encoding="utf-8",
      )
      blocks = {
          "q1": "LambIR rules: R1=2,R3=1,R99=1\nHighIR %0 downgrade=BitmapScan:param\n",
      }

      rep = rr.evaluate_reachability(blocks, doc_path=doc, check_doc=True)

      self.assertFalse(rep["ok"])
      joined = "\n".join(rep["failures"])
      self.assertIn("R2", joined)
      self.assertIn("R3", joined)
      self.assertIn("R99", joined)
      self.assertIn("downgrade=BitmapScan:param", joined)
      self.assertNotIn("R4a", joined)
      self.assertEqual(rep["doc_check"]["partial_unfired"], ["R4a"])

  def test_reserved_parent_id_and_baseline_regression(self):
    blocks = {"q1": "LambIR rules: R7=1\nApplied rules: rbo:unused_join_elim\n"}
    base = {"counts": {"rbo": {"unused_join_elim": 1, "outer_join_reduce": 2}}}

    rep = rr.evaluate_reachability(blocks, baseline=base)

    self.assertFalse(rep["ok"])
    self.assertTrue(any("reserved parent" in f and "R7" in f for f in rep["failures"]))
    self.assertTrue(any("rbo:outer_join_reduce" in f for f in rep["failures"]))

  def test_parse_representative_sql_suite(self):
    text = rr.DEFAULT_SUITE.read_text(encoding="utf-8")

    setup, queries = rr.parse_sql_suite(text)

    self.assertIn("CREATE TABLE t", setup)
    self.assertIn("ANALYZE TABLE t", setup)
    names = {q.name for q in queries}
    self.assertGreaterEqual(len(queries), 59)
    for expected in (
        "q1_scan_filter_agg",
        "q2_low_ndv_group_agg",
        "q3_arith_const_div_case",
        "q4_join_group_agg",
        "q5_like_conditional_agg",
        "q6_in_list_groupby_topn",
        "numeric_arith_agg",
        "timestamp_extract_range",
        "wavef_k8_surrogate_dim_noncompact",
        "wavef_k11_group_join_int",
        "wavef_l12_partition_chain",
        "wavef_c3_c4_c5_pax_pred_minmax",
        "wavef_r8a_window_sort_share",
        "wavef_r8b_distinct_on_top1",
        "wavef_r4a_singleton_reduce",
        "r7b_derived_order_limit",
        "r7b_union_all_branch_limit",
        "rollup_lattice_sum_avg_numeric",
        "timestamp_interval_arith",
        "window_sliding_frame_and_lag",
        "setop_union_all_outer_filter",
        "like_escape_and_prefix_suffix",
        "in_string_and_dense_int_nullable",
    ):
      self.assertIn(expected, names)
    const_div = [q for q in queries if "const_div" in q.tags]
    self.assertGreaterEqual(len(const_div), 2)

  def test_empty_evaluation_fails_closed_and_summary_shows_mode(self):
    rep = rr.evaluate_reachability({})
    rep["explain_mode"] = "ir"
    summary = rr.format_summary(rep)

    self.assertFalse(rep["ok"])
    self.assertTrue(any("0 EXPLAIN blocks" in f for f in rep["failures"]))
    self.assertIn("mode=ir ", summary)

  def test_run_suite_catches_inline_and_stderr_batch_errors(self):
    with tempfile.TemporaryDirectory() as td:
      suite = Path(td) / "s.sql"
      suite.write_text(
          "-- @query q1\nSELECT 1;\n-- @query q2\nSELECT 2;\n",
          encoding="utf-8",
      )
      inline_proc = subprocess.CompletedProcess(
          ["tl"],
          0,
          stdout=(
              '["__RR_BEGIN__q1__"]\nSQL error: boom\n["__RR_END__q1__"]\n'
              '["__RR_BEGIN__q2__"]\n["Rule: scan"]\n["__RR_END__q2__"]\n'
          ),
          stderr="",
      )
      stderr_batch = subprocess.CompletedProcess(
          ["tl"],
          0,
          stdout=(
              '["__RR_BEGIN__q1__"]\n["Rule: scan"]\n["__RR_END__q1__"]\n'
              '["__RR_BEGIN__q2__"]\n["Rule: scan"]\n["__RR_END__q2__"]\n'
          ),
          stderr="SQL error: batch failure\n",
      )
      q1_ok = subprocess.CompletedProcess(["tl"], 0, stdout='["Rule: scan"]\n', stderr="")
      q2_err = subprocess.CompletedProcess(["tl"], 1, stdout="", stderr="SQL error: bad q2\n")

      with mock.patch.object(rr.subprocess, "run", return_value=inline_proc):
        out1, err1, _ = rr.run_suite(Path("/bin/true"), suite, explain_mode="explain")
      with mock.patch.object(rr.subprocess, "run", side_effect=[stderr_batch, q1_ok, q2_err]):
        out2, err2, _ = rr.run_suite(Path("/bin/true"), suite, explain_mode="explain")

    self.assertEqual(list(out1.keys()), ["q2"])
    self.assertEqual([e["query"] for e in err1], ["q1"])
    self.assertEqual(list(out2.keys()), ["q1"])
    self.assertEqual([e["query"] for e in err2], ["q2"])

  def test_expected_shadowed_rules_strict_stale_and_expiry(self):
    shadowed = {
        "cbo:old_assoc": rr.ShadowedRule(
            due_phase=3,
            source_file="plan/rules.cpp",
            reason="shadowed by join_enumeration; remove in 3-C",
        ),
    }
    base = {"counts": {"cbo": {"old_assoc": 1, "join_enumeration": 2}}}
    blocks_ok = {"q1": "Applied rules: join_enumeration\n"}
    blocks_refired = {"q1": "Applied rules: join_enumeration,old_assoc\n"}
    base_unlisted = {"counts": {"cbo": {"old_assoc": 1, "other_rule": 1}}}

    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      src = root / "plan" / "rules.cpp"
      src.parent.mkdir(parents=True)
      src.write_text('void Reg() { add("old_assoc", fn); }\n', encoding="utf-8")

      rep_ok = rr.evaluate_reachability(
          blocks_ok,
          baseline=base,
          expected_shadowed=shadowed,
          moved_rules={},
          strict_stale=True,
          phase=0,
          root=root,
      )
      rep_unlisted = rr.evaluate_reachability(
          blocks_ok,
          baseline=base_unlisted,
          expected_shadowed=shadowed,
          moved_rules={},
          strict_stale=True,
          phase=0,
          root=root,
      )
      rep_refired_note = rr.evaluate_reachability(
          blocks_refired,
          baseline=base,
          expected_shadowed=shadowed,
          moved_rules={},
          strict_stale=False,
          root=root,
      )
      rep_refired_strict = rr.evaluate_reachability(
          blocks_refired,
          baseline=base,
          expected_shadowed=shadowed,
          moved_rules={},
          strict_stale=True,
          root=root,
      )
      rep_expired = rr.evaluate_reachability(
          blocks_ok,
          baseline=base,
          expected_shadowed=shadowed,
          moved_rules={},
          strict_stale=True,
          phase=3,
          root=root,
      )

      src.write_text(
          '// removed add("old_assoc", fn);\n/* "old_assoc" */\n',
          encoding="utf-8",
      )
      rep_deleted_strict = rr.evaluate_reachability(
          blocks_ok,
          baseline=base,
          expected_shadowed=shadowed,
          moved_rules={},
          strict_stale=True,
          phase=0,
          root=root,
      )
      src.unlink()
      rep_missing_file = rr.evaluate_reachability(
          blocks_ok,
          expected_shadowed=shadowed,
          moved_rules={},
          strict_stale=True,
          root=root,
      )

    self.assertTrue(rep_ok["ok"], rep_ok["failures"])
    self.assertEqual([s["rule"] for s in rep_ok["shadowed_suppressed"]], ["cbo:old_assoc"])
    self.assertEqual(rep_ok["stale_shadowed"], [])
    self.assertTrue(any("expected shadowed rule: cbo:old_assoc" in n for n in rep_ok["notes"]))

    self.assertFalse(rep_unlisted["ok"])
    self.assertEqual(
        rep_unlisted["failures"],
        ["rule reachability regressed: cbo:other_rule (1 -> 0)"],
    )

    self.assertTrue(rep_refired_note["ok"])
    self.assertEqual(rep_refired_note["stale_shadowed"], ["cbo:old_assoc"])
    self.assertFalse(rep_refired_strict["ok"])
    self.assertTrue(any("re-fired 1x" in f for f in rep_refired_strict["failures"]))

    self.assertFalse(rep_expired["ok"])
    self.assertEqual(rep_expired["expired_shadowed"], ["cbo:old_assoc"])
    self.assertEqual(rep_expired["shadowed_suppressed"], [])
    self.assertTrue(any("expired EXPECTED_SHADOWED_RULES" in f for f in rep_expired["failures"]))
    self.assertTrue(any("regressed: cbo:old_assoc" in f for f in rep_expired["failures"]))

    self.assertFalse(rep_deleted_strict["ok"])
    self.assertEqual(rep_deleted_strict["stale_shadowed"], ["cbo:old_assoc"])
    self.assertTrue(any("deleted" in f for f in rep_deleted_strict["failures"]))

    self.assertFalse(rep_missing_file["ok"])
    self.assertEqual(rep_missing_file["stale_shadowed"], ["cbo:old_assoc"])

  def test_live_expected_shadowed_rules_are_annotated_and_present(self):
    blocks = {"q1": "Applied rules: join_enumeration\n"}
    base_counts: dict[str, dict[str, int]] = {}
    for key in rr.EXPECTED_SHADOWED_RULES:
      cat, rname = key.split(":", 1)
      base_counts.setdefault(cat, {})[rname] = 1

    rep = rr.evaluate_reachability(
        blocks,
        baseline={"counts": base_counts},
        strict_stale=True,
        phase=0,
        root=rr.ROOT,
    )

    self.assertTrue(rep["ok"], rep["failures"])
    self.assertEqual(rep["stale_shadowed"], [])
    self.assertEqual(
        len(rep["shadowed_suppressed"]), len(rr.EXPECTED_SHADOWED_RULES)
    )
    for key, entry in rr.EXPECTED_SHADOWED_RULES.items():
      cat, rname = key.split(":", 1)
      self.assertIn(cat, rr.CATEGORIES)
      self.assertTrue(rname)
      self.assertTrue(entry.reason.strip())
      self.assertTrue(0 <= entry.due_phase <= 5)

  def test_moved_rules_require_target_firing_and_detect_stale(self):
    with tempfile.TemporaryDirectory() as tmp:
      root = Path(tmp)
      old_src = root / "old.cpp"
      new_src = root / "new.cpp"
      old_src.write_text("// old_rule deleted\n", encoding="utf-8")
      new_src.write_text('add("new_rule", []{});\n', encoding="utf-8")
      moved = {
          "cbo:old_rule": rr.MovedRule(
              target="rbo:new_rule",
              old_source_file="old.cpp",
              target_source_file="new.cpp",
              reason="moved to stage 1b",
          )
      }
      base = {"counts": {"cbo": {"old_rule": 1}}}

      rep_ok = rr.evaluate_reachability(
          {"q1": "Applied rules: rbo:new_rule\n"},
          baseline=base,
          expected_shadowed={},
          moved_rules=moved,
          strict_stale=True,
          root=root,
      )
      rep_target_zero = rr.evaluate_reachability(
          {"q1": "Applied rules: join_enumeration\n"},
          baseline=base,
          expected_shadowed={},
          moved_rules=moved,
          strict_stale=True,
          root=root,
      )
      rep_refired = rr.evaluate_reachability(
          {"q1": "Applied rules: cbo:old_rule, rbo:new_rule\n"},
          baseline=base,
          expected_shadowed={},
          moved_rules=moved,
          strict_stale=True,
          root=root,
      )
      old_src.write_text('add("old_rule", []{});\n', encoding="utf-8")
      rep_old_present = rr.evaluate_reachability(
          {"q1": "Applied rules: rbo:new_rule\n"},
          baseline=base,
          expected_shadowed={},
          moved_rules=moved,
          strict_stale=True,
          root=root,
      )
      old_src.write_text("// deleted\n", encoding="utf-8")
      new_src.write_text("// missing\n", encoding="utf-8")
      rep_target_missing = rr.evaluate_reachability(
          {"q1": "Applied rules: rbo:new_rule\n"},
          baseline=base,
          expected_shadowed={},
          moved_rules=moved,
          strict_stale=True,
          root=root,
      )

    self.assertTrue(rep_ok["ok"], rep_ok["failures"])
    self.assertEqual(len(rep_ok["moved_verified"]), 1)
    self.assertEqual(rep_ok["moved_verified"][0]["to"], "rbo:new_rule")
    self.assertEqual(rep_ok["stale_moved"], [])

    self.assertFalse(rep_target_zero["ok"])
    self.assertTrue(any("also fired 0x" in f for f in rep_target_zero["failures"]))

    self.assertFalse(rep_refired["ok"])
    self.assertEqual(rep_refired["stale_moved"], ["cbo:old_rule"])

    self.assertFalse(rep_old_present["ok"])
    self.assertTrue(any("still defined" in f for f in rep_old_present["failures"]))

    self.assertFalse(rep_target_missing["ok"])
    self.assertTrue(any("not found" in f for f in rep_target_missing["failures"]))

  def test_live_moved_rules_are_valid_against_repo(self):
    rep = rr.evaluate_reachability(
        {"q1": "Applied rules: rbo:normalize_right_outer_join\n"},
        baseline={"counts": {"cbo": {"right_to_left_outer_join": 1}}},
        strict_stale=True,
        phase=3,
        root=rr.ROOT,
    )

    self.assertTrue(rep["ok"], rep["failures"])
    self.assertEqual(rep["stale_moved"], [])
    self.assertEqual(len(rep["moved_verified"]), len(rr.MOVED_RULES))


if __name__ == "__main__":
  unittest.main()
