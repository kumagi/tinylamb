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
"""Unit tests for scripts/frontier_bench.py."""

from __future__ import annotations

import contextlib
import io
import json
from pathlib import Path
import re
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import frontier_bench as fb  # noqa: E402


class FrontierBenchTest(unittest.TestCase):

  def test_catalog_uniqueness_and_family_coverage(self):
    cases = fb.build_cases()
    names = [c.name for c in cases]
    families = {c.family for c in cases}

    self.assertEqual(len(cases), 14)
    self.assertEqual(len(names), len(set(names)))
    self.assertEqual(
        families,
        {
            "IndexSkipScan",
            "IEJoin",
            "VECTOR_SEARCH",
            "MERGE",
            "M12AsyncTierUp",
            "DHJ",
            "Yannakakis+",
            "Parachute",
            "FreeJoin",
            "L1a",
            "MV",
        },
    )
    for c in cases:
      self.assertIn(c.gate, fb.GATES)
      re.compile(c.marker_pattern)
      if c.forbid_pattern is not None:
        re.compile(c.forbid_pattern)

  def test_oracles_are_deterministic_and_nonempty(self):
    by_name = {c.name: c for c in fb.build_cases()}

    ss = by_name["skip_scan_q32"].build_oracle(1)
    self.assertEqual(ss.expected_rows, 20)
    self.assertEqual(ss.expected_output[0], "[210]")
    self.assertEqual(ss.expected_output[-1], "[15214]")

    pf = by_name["parachute_fk"].build_oracle(1)
    self.assertTrue(pf.expected_output[0].startswith("[25, "))

    tri = by_name["free_join_triangle"].build_oracle(1)
    self.assertTrue(tri.expected_output[0].startswith("[330, "))

    fc = by_name["free_join_4clique"].build_oracle(1)
    self.assertTrue(fc.expected_output[0].startswith("[45, "))

    dhj = by_name["dhj_diamond"].build_oracle(1)
    self.assertTrue(dhj.expected_output[0].startswith("[256, "))

    yan = by_name["yannakakis_acyclic"].build_oracle(1)
    self.assertTrue(yan.expected_output[0].startswith("[128, "))

    l1a = by_name["l1a_skew"].build_oracle(1)
    self.assertTrue(l1a.expected_output[0].startswith("[1000, "))

    vs1 = by_name["vector_search_exact"].build_oracle(1)
    vs2 = by_name["vector_search_exact"].build_oracle(1)
    self.assertEqual(vs1.expected_output, vs2.expected_output)
    self.assertEqual(len(vs1.expected_output), 10)

    mv = by_name["mv_spjg"].build_oracle(1)
    self.assertEqual(mv.expected_rows, 15)
    self.assertEqual(len(mv.mv_rollup_output), 3)
    self.assertNotEqual(mv.expected_output, mv.mv_post_mutate_output)

    mg = by_name["merge_forced_spill"].build_oracle(1)
    self.assertEqual(mg.expected_rows, 1)
    self.assertEqual(mg.expected_output, ("[3000, 2099500]",))

    at = by_name["async_tier_up_parity"].build_oracle(1)
    self.assertEqual(at.expected_rows, 1)
    self.assertTrue(at.expected_output[0].startswith("["))

  def test_chunk_sql_statements_respects_byte_budget(self):
    stmts = [f"INSERT INTO t VALUES ({i}, '{'x' * 40}');" for i in range(10)]

    chunks = list(fb.chunk_sql_statements(stmts, max_bytes=200))

    self.assertGreater(len(chunks), 1)
    for ch in chunks:
      self.assertLessEqual(len(ch.encode("utf-8")), 200)
    self.assertEqual("".join(chunks), "".join(s + "\n" for s in stmts))

  def test_session_sentinel_and_explain_parsing(self):
    script = fb.build_session_script("iejoin_q46", "SELECT 1;", warmup=1, runs=1)
    self.assertIn("BEGIN READ ONLY;", script)
    self.assertIn("__FB_RES_BEGIN__iejoin_q46__", script)
    self.assertIn("__FB_EA_BEGIN__iejoin_q46__1__", script)

    stdout = "\n".join([
        '["__FB_RES_BEGIN__iejoin_q46__"]',
        "[42, 900]",
        '["__FB_RES_END__iejoin_q46__"]',
        '["__FB_EA_BEGIN__iejoin_q46__0__"]',
        '["Execution Time: 9.5 ms"]',
        '["__FB_EA_END__iejoin_q46__0__"]',
        '["__FB_EA_BEGIN__iejoin_q46__1__"]',
        '["  IEJoin (t1 >= s1 AND t2 <= s2)"]',
        '["Estimated rows: rows~20"]',
        '["Pipeline: Stage 0 (Build): FullScan | Stage 1 (Output): IEJoin '
        'dop=4 granted=1048576B spill_bytes=2048B"]',
        '["Planning Time: 1.25 ms"]',
        '["Actual Rows: 1"]',
        '["Execution Time: 2.50 ms"]',
        '["Memory: tracked=100B peak_tracked=4096B rss=104857600B"]',
        '["OOC: op_peak=512B spill_bytes=4096B spill_ops=2"]',
        '["__FB_EA_END__iejoin_q46__1__"]',
    ])

    secs = fb.parse_session_sections(stdout)
    ea = fb.parse_explain_block(secs["EA:iejoin_q46:1"])
    fired, req, forbid = fb.check_plan_marker(
        ea["text"], r"\b(?:IEJoin|InequalityJoin)\b", r"\bBatchNestedLoopJoin\b"
    )
    skip_fired, _, _ = fb.check_plan_marker(
        "SkipScanDistinct: ss_fact", r"\b(?:IndexSkipScan|SkipScan)\b"
    )

    self.assertEqual(secs["RES:iejoin_q46"], ["[42, 900]"])
    self.assertEqual(ea["est_rows"], 20.0)
    self.assertEqual(ea["actual_rows"], 1)
    self.assertEqual(ea["q_error"], 20.0)
    self.assertEqual(ea["plan_ms"], 1.25)
    self.assertEqual(ea["exec_ms"], 2.5)
    self.assertEqual(ea["granted_bytes"], 1048576)
    self.assertEqual(ea["spill_bytes"], 4096)
    self.assertEqual(ea["spill_ops"], 2)
    self.assertEqual(ea["peak_tracked_bytes"], 4096)
    self.assertEqual(ea["rss_bytes"], 104857600)
    self.assertEqual(ea["stage_count"], 2)
    self.assertEqual((fired, req, forbid), (True, True, False))
    self.assertFalse(skip_fired)

  def test_verify_ann_and_mv_stale_detection(self):
    ann_oracle = fb.CaseOracle(
        ann_top_k=4,
        ann_exact_ids=(0, 100, 200, 300),
        ann_valid_predicate=lambda rid: rid % 100 == 0,
    )

    good = fb.verify_case_rows(["[0]", "[100]", "[200]", "[400]"], ann_oracle)
    bad_pred = fb.verify_case_rows(["[0]", "[7]"], ann_oracle)
    stale = fb.classify_mv_post_mutate(
        ["[1, 0, 10, 1]"],
        "FullScan: mv_sales",
        pre_output=("[1, 0, 10, 1]",),
        post_output=("[1, 0, 10010, 2]",),
        marker_pattern=r"\bmv_sales\b",
    )
    fresh = fb.classify_mv_post_mutate(
        ["[1, 0, 10010, 2]"],
        "FullScan: mv_fact",
        pre_output=("[1, 0, 10, 1]",),
        post_output=("[1, 0, 10010, 2]",),
        marker_pattern=r"\bmv_sales\b",
    )

    self.assertTrue(good["ok"])
    self.assertEqual(good["recall_at_k"], 0.75)
    self.assertFalse(bad_pred["ok"])
    self.assertEqual(bad_pred["predicate_violations"], 1)
    self.assertTrue(stale["stale_leak"])
    self.assertTrue(stale["stale_used_mv"])
    self.assertEqual(fresh["stale_check"], "ok")
    self.assertFalse(fresh["stale_used_mv"])
    self.assertTrue(
        fb.is_unsupported_error(
            'SQL error: ERROR: INVALID_ARGUMENT: Syntax error: Unexpected identifier "REFRESH"'
        )
    )
    self.assertFalse(
        fb.is_unsupported_error(
            "SQL error: ERROR: INVALID_ARGUMENT: unsupported column cast in runtime"
        )
    )

  def test_evaluate_gate_g4_g5_and_empty_fail_closed(self):
    empty_fail, _ = fb.evaluate_gate([], gate="G4")
    self.assertEqual(len(empty_fail), 1)

    g4_ok = {
        "name": "skip_scan_q32",
        "gate": "G4",
        "status": "ok",
        "marker_fired": True,
        "exec_ms_median": 1.0,
    }
    g5_mv_unsup = {
        "name": "mv_spjg",
        "gate": "G5",
        "status": "ok",
        "is_mv_lifecycle": True,
        "marker_fired": False,
        "unsupported_features": ["REFRESH MATERIALIZED VIEW"],
        "refresh_status": "unsupported",
        "mv": {
            "mv_rollup_ok": True,
            "stale_leak": False,
            "stale_used_mv": False,
            "refresh_status": "unsupported",
            "post_refresh_marker_fired": None,
            "mv_rollup_rewritten": False,
            "drop_status": "ok",
        },
        "exec_ms_median": 2.0,
    }
    g5_mv_missing = {
        "name": "mv_spjg",
        "gate": "G5",
        "status": "ok",
        "is_mv_lifecycle": True,
        "marker_fired": True,
        "exec_ms_median": 2.0,
    }
    g5_mv_bad_lifecycle = {
        **g5_mv_missing,
        "mv": {
            "mv_rollup_ok": False,
            "stale_leak": True,
            "stale_used_mv": None,
            "refresh_status": "ok",
            "post_refresh_marker_fired": True,
            "mv_rollup_rewritten": True,
            "drop_status": "error",
        },
    }

    f_none, summary = fb.evaluate_gate([g4_ok, g5_mv_unsup])
    f_g4, _ = fb.evaluate_gate([g4_ok, g5_mv_unsup], gate="G4")
    f_req, _ = fb.evaluate_gate([g4_ok, g5_mv_unsup], require_supported=True)
    f_g5, _ = fb.evaluate_gate([g4_ok, g5_mv_unsup], gate="G5")
    f_g5_mv_miss, _ = fb.evaluate_gate([g5_mv_missing], gate="G5")
    f_g5_mv_bad, _ = fb.evaluate_gate([g5_mv_bad_lifecycle], gate="G5")
    f_g4_only_g5, _ = fb.evaluate_gate([g5_mv_unsup], gate="G4")
    g5_uncompacted = {
        "name": "parachute_fk",
        "gate": "G5",
        "status": "ok",
        "marker_fired": True,
        "needs_compact": True,
        "compacted": False,
        "exec_ms_median": 1.0,
    }
    f_g5_uncomp, _ = fb.evaluate_gate([g5_uncompacted], gate="G5")

    self.assertEqual(f_none, [])
    self.assertEqual(summary["unsupported_count"], 1)
    self.assertEqual(f_g4, [])
    self.assertEqual(len(f_req), 1)
    self.assertGreaterEqual(len(f_g5), 2)
    self.assertTrue(any("missing MV lifecycle" in m for m in f_g5_mv_miss))
    self.assertTrue(any("mv_rollup_ok" in m for m in f_g5_mv_bad))
    self.assertTrue(any("stale MV" in m for m in f_g5_mv_bad))
    self.assertTrue(any("drop_status" in m for m in f_g5_mv_bad))
    self.assertTrue(any("0 cases applicable to G4" in m for m in f_g4_only_g5))
    self.assertTrue(any("TLCS compaction" in m for m in f_g5_uncomp))

  def test_compare_reports_metrics_diffs_and_scale_mismatch(self):
    def _case(name, ms, digest="aaa", rows=1, fired=False, approx=False, recall=None):
      return {
          "name": name,
          "family": "F",
          "gate": "G5",
          "status": "ok",
          "approximate": approx,
          "result_rows": rows,
          "result_digest": digest,
          "recall_at_k": recall,
          "min_recall": 0.8 if approx else None,
          "predicate_violations": 0,
          "exec_ms_median": ms,
          "marker_fired": fired,
          "spill_bytes": 100,
          "rss_bytes": 10 * 1024 * 1024,
      }

    base = {
        "scale": 1,
        "cases": [
            _case("c1", 10.0),
            _case("c2", 10.0),
            _case("c3", 10.0, approx=True, digest="d1", recall=0.6),
        ],
    }
    cand = {
        "scale": 1,
        "cases": [
            _case("c1", 2.5, fired=True),
            _case("c2", 10.0),
            _case("c3", 5.0, fired=True, approx=True, digest="d2", recall=1.0),
        ],
    }
    diff = fb.compare_reports(base, cand)

    self.assertTrue(diff["ok"])
    self.assertEqual(diff["compared_cases"], 3)
    self.assertAlmostEqual(diff["geomean_ratio"], 0.5, places=4)
    self.assertAlmostEqual(diff["median_ratio"], 0.5, places=4)
    self.assertAlmostEqual(diff["p90_ratio"], 0.9, places=4)
    self.assertAlmostEqual(diff["win_rate"], 2 / 3, places=4)
    self.assertEqual(diff["best_case"], "c1")
    self.assertAlmostEqual(diff["drop_best_1_sum_ratio"], 0.75, places=4)
    self.assertEqual(diff["marker_gained"], ["c1", "c3"])
    self.assertTrue(diff["cases"]["c3"]["ann_digest_changed"])

    bad_digest = {
        "scale": 1,
        "cases": [_case("c1", 2.5, digest="bbb"), _case("c2", 10.0), _case("c3", 5.0, approx=True, recall=1.0)],
    }
    bad_scale = {"scale": 2, "cases": cand["cases"]}
    missing_recall = {
        "scale": 1,
        "cases": [
            _case("c1", 2.5, fired=True),
            _case("c2", 10.0),
            _case("c3", 5.0, fired=True, approx=True, digest="d2", recall=None),
        ],
    }
    self.assertFalse(fb.compare_reports(base, bad_digest)["ok"])
    self.assertFalse(fb.compare_reports(base, bad_scale)["ok"])
    self.assertFalse(fb.compare_reports(base, missing_recall)["ok"])

    with tempfile.TemporaryDirectory() as tmp:
      bp = Path(tmp) / "b.json"
      cp = Path(tmp) / "c.json"
      bp.write_text(json.dumps(base))
      cp.write_text(json.dumps(bad_digest))
      with contextlib.redirect_stdout(io.StringIO()):
        self.assertEqual(fb.main(["compare", str(bp), str(cp)]), 1)
        self.assertEqual(
            fb.main(["compare", "--no-fail-on-diff", str(bp), str(cp)]), 0
        )

  def test_cli_help_and_list_cases(self):
    parser = fb.build_parser()
    self.assertIn("frontier_bench", parser.format_help())
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      rc = fb.main(["list-cases"])
    self.assertEqual(rc, 0)
    self.assertEqual(len(buf.getvalue().strip().splitlines()), 14)

  def test_dml_copy_result_last_and_g4_gates(self):
    with tempfile.TemporaryDirectory() as td:
      src = Path(td) / "src" / "db_mg"
      src.parent.mkdir()
      for fname in ("db_mg", "db_mg.db", "db_mg.log", "db_mg2.db"):
        (src.parent / fname).write_text(fname)
      dst = Path(td) / "dst" / "db_mg"

      fb._copy_db_files(src, dst)

      copied = sorted(p.name for p in dst.parent.iterdir())
      self.assertEqual(copied, ["db_mg", "db_mg.db", "db_mg.log"])

    default_script = fb.build_session_script("q", "SELECT 1", warmup=0, runs=1)
    cold_first = fb.build_session_script(
        "q", "SELECT 1", warmup=0, runs=1, result_last=True
    )
    self.assertLess(
        default_script.index("FB_RES_BEGIN"),
        default_script.index("FB_EA_BEGIN"),
    )
    self.assertLess(
        cold_first.index("FB_EA_BEGIN"),
        cold_first.index("FB_RES_BEGIN"),
    )

    at_case = {c.name: c for c in fb.build_cases()}["async_tier_up_parity"]
    self.assertRegex("lamb_agg_fused_batches=20", at_case.marker_pattern)
    self.assertRegex("jit_compiles=1", at_case.marker_pattern)
    self.assertNotRegex(
        "lamb_agg_fused_batches=0 jit_compiles=0", at_case.marker_pattern
    )

    parsed_sub = fb.parse_explain_block([
        '["Pipeline: Stage 0 (Output): Scan -> Output jit_compiles=1'
        ' jit_compile_ms=0.04 async_tier_submits=2"]'
    ])
    parsed_no_sub = fb.parse_explain_block([
        '["Pipeline: Stage 0 (Output): Scan -> Output jit_compiles=0"]'
    ])
    self.assertEqual(parsed_sub["async_tier_submits"], 2)
    self.assertIsNone(parsed_no_sub["async_tier_submits"])

    no_spill = {
        "name": "merge_forced_spill",
        "gate": "G4",
        "status": "ok",
        "marker_fired": True,
        "require_spill": True,
        "spill_bytes": 0,
        "exec_ms_median": 5.0,
    }
    bad_async = {
        "name": "async_tier_up_parity",
        "gate": "G4",
        "status": "ok",
        "marker_fired": True,
        "compare_sync_env": True,
        "async_tier_up": {
            "async_cold_ms": 1.0,
            "sync_cold_ms": None,
            "async_tier_submits": 0,
            "sync_tier_submits": 1,
            "digest_match": False,
        },
        "exec_ms_median": 1.0,
    }
    missing_sub = {
        **bad_async,
        "async_tier_up": {
            "async_cold_ms": 1.2,
            "sync_cold_ms": 8.5,
            "async_tier_submits": None,
            "sync_tier_submits": None,
            "digest_match": True,
        },
    }
    good_g4 = [
        {**no_spill, "spill_bytes": 65536},
        {
            **bad_async,
            "async_tier_up": {
                "async_cold_ms": 1.2,
                "sync_cold_ms": 8.5,
                "async_tier_submits": 1,
                "sync_tier_submits": 0,
                "digest_match": True,
            },
        },
    ]

    f_bad, _ = fb.evaluate_gate([no_spill, bad_async], gate="G4")
    f_miss, _ = fb.evaluate_gate([missing_sub], gate="G4")
    f_good, _ = fb.evaluate_gate(good_g4, gate="G4")

    self.assertTrue(any("spill_bytes > 0" in m for m in f_bad))
    self.assertTrue(any("digest mismatch" in m for m in f_bad))
    self.assertTrue(any("cold execution timing" in m for m in f_bad))
    self.assertTrue(any("async_tier_submits > 0" in m for m in f_bad))
    self.assertTrue(any("async_tier_submits == 0" in m for m in f_bad))
    self.assertTrue(any("missing async_tier_submits" in m for m in f_miss))
    self.assertEqual(f_good, [])


if __name__ == "__main__":
  unittest.main()
