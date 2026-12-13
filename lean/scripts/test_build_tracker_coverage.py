#!/usr/bin/env python3
"""Regression tests for lean/scripts/build_tracker_coverage.py."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import build_tracker_coverage as btc


class BuildTrackerCoverageTest(unittest.TestCase):
    def test_untagged_lean_dup_issue_contributes_pairs_and_sigs(self):
        issues = [
            {
                "id": 18024,
                "title": (
                    "Lean Atlas proofs duplicate private helper lemmas "
                    "(rsum, rsum_add, …) across 86 files"
                ),
                "body": (
                    "Duplicated across `TinylambOpt/Atlas/A.lean:42` — `rsum_add` "
                    "and `TinylambOpt/Atlas/B.lean`.\n\n"
                    "```lean\n"
                    "private theorem rsum_add (xs ys : List Int) : rsum (xs ++ ys) = rsum xs + rsum ys := by\n"
                    "  induction xs with\n"
                    "  | nil => simp\n"
                    "```\n"
                ),
            },
            {
                "id": 99999,
                "title": "[bug] SQL DISTINCT drops duplicate rows in executor",
                "body": "Repro in executor/relational_distinct.cpp:120.",
            },
            {
                "id": 88888,
                "title": "[refactor] deduplicate helper lemmas",
                "body": "See `TinylambOpt/Foo.lean:10` — `foo_helper`.",
            },
        ]

        self.assertTrue(btc.is_lean_dup_issue(issues[0]))
        self.assertFalse(btc.is_lean_dup_issue(issues[1]))
        self.assertTrue(btc.is_lean_dup_issue(issues[2]))

        pair_index, canon_payload, n_issues = btc.build_coverage(issues)

        self.assertEqual(n_issues, 2)
        self.assertEqual(pair_index.get("TinylambOpt/Atlas/A.lean|rsum_add"), [0])
        self.assertEqual(pair_index.get("TinylambOpt/Atlas/B.lean|rsum_add"), [0])
        self.assertEqual(pair_index.get("TinylambOpt/Atlas/B.lean|rsum"), [0])
        self.assertNotIn("TinylambOpt/Atlas/B.lean|lemmas", pair_index)
        self.assertEqual(pair_index.get("TinylambOpt/Foo.lean|foo_helper"), [2])
        self.assertTrue(
            any(0 in idxs for idxs in canon_payload["canon_issue"].values()),
            "expected canonical signature from untagged Lean dup issue #18024",
        )

    def test_fullwidth_parens_and_japanese_lemma_slash_pairs(self):
        # Pattern from #27284: full-width parens in LOC_NAME + `補題` with slash pair.
        issues = [
            {
                "id": 27284,
                "title": "[lean] 補題 foo_eq / bar_eq? が重複",
                "body": (
                    "- `TinylambOpt/A.lean:12`（`foo_eq`）\n"
                    "- `TinylambOpt/B.lean:34`（bar_eq?）\n"
                    "- `TinylambOpt/C.lean:56`\n"
                ),
            }
        ]

        self.assertEqual(btc.title_names(issues[0]["title"]), ["foo_eq", "bar_eq?"])
        pair_index, _, n_issues = btc.build_coverage(issues)

        self.assertEqual(n_issues, 1)
        self.assertEqual(pair_index.get("TinylambOpt/A.lean|foo_eq"), [0])
        self.assertEqual(pair_index.get("TinylambOpt/B.lean|bar_eq?"), [0])
        self.assertEqual(pair_index.get("TinylambOpt/C.lean|foo_eq"), [0])
        self.assertEqual(pair_index.get("TinylambOpt/C.lean|bar_eq?"), [0])

    def test_parenthesized_slash_joined_title_names(self):
        # Pattern from #17905: slash-joined names inside ASCII/full-width parens.
        self.assertEqual(
            btc.title_names("[lean] 重複ヘルパー (eval_add / eval_mul)"),
            ["eval_add", "eval_mul"],
        )
        self.assertEqual(
            btc.title_names("[lean] 重複補題（eval_add/eval_mul）"),
            ["eval_add", "eval_mul"],
        )

    def test_helper_lemmas_does_not_extract_lemmas_stopword(self):
        # Pattern from #17825: `helper lemmas` must not capture `lemmas`.
        self.assertEqual(
            btc.title_names("Lean proofs duplicate private helper lemmas"),
            [],
        )
        self.assertEqual(
            btc.title_names("Lean proofs duplicate private helper lemma my_aux"),
            ["my_aux"],
        )

    def test_fallback_uses_body_names_when_title_has_no_names(self):
        # Pattern from #17824: title has no backtick/parens/decl name, body has bare file:line.
        issues = [
            {
                "id": 17824,
                "title": "[lean] 重複証明の整理",
                "body": (
                    "Duplicate across:\n"
                    "- TinylambOpt/X.lean:10\n"
                    "- TinylambOpt/Y.lean:20\n\n"
                    "```lean\n"
                    "private theorem shared_bound (n : Nat) : n <= n := by omega\n"
                    "```\n"
                ),
            },
            {
                "id": 17825,
                "title": "[lean] duplicate helper lemmas",
                "body": (
                    "Seen in TinylambOpt/P.lean:5 and TinylambOpt/Q.lean:9.\n"
                    "Both define `range_clip_idem`.\n"
                ),
            },
        ]

        pair_index, _, n_issues = btc.build_coverage(issues)

        self.assertEqual(n_issues, 2)
        self.assertEqual(pair_index.get("TinylambOpt/X.lean|shared_bound"), [0])
        self.assertEqual(pair_index.get("TinylambOpt/Y.lean|shared_bound"), [0])
        self.assertEqual(pair_index.get("TinylambOpt/P.lean|range_clip_idem"), [1])
        self.assertEqual(pair_index.get("TinylambOpt/Q.lean|range_clip_idem"), [1])
        self.assertNotIn("TinylambOpt/P.lean|lemmas", pair_index)

    def test_norm_path_strips_repeated_lean_and_absolute_prefixes(self):
        self.assertEqual(
            btc.norm_path("lean/lean/TinylambOpt/Foo.lean"),
            "TinylambOpt/Foo.lean",
        )
        self.assertEqual(
            btc.norm_path("./lean/lean/TinylambOpt/Bar.lean"),
            "TinylambOpt/Bar.lean",
        )
        self.assertEqual(
            btc.norm_path("/home/user/tinylamb/lean/TinylambOpt/Baz.lean"),
            "TinylambOpt/Baz.lean",
        )
        self.assertEqual(
            btc.norm_path("~/develop/tinylamb/lean/TinylambOpt/Qux.lean"),
            "TinylambOpt/Qux.lean",
        )

    def test_is_lean_dup_issue_matches_reproved_identical_and_japanese_terms(self):
        # Pattern from #17827
        issue_17827 = {
            "id": 17827,
            "title": "Lean zipIdx helper lemmas are repeatedly re-proved privately across files",
            "body": "See `lean/lean/TinylambOpt/A.lean:10` — `zipIdx_add` and `TinylambOpt/B.lean:20`.",
        }
        issue_identical = {
            "id": 20001,
            "title": "[lean] identical helper lemmas in two modules",
            "body": "See TinylambOpt/C.lean:5.",
        }
        issue_jp = {
            "id": 20002,
            "title": "[lean] 同一補題の整理",
            "body": "See TinylambOpt/D.lean:5.",
        }
        self.assertTrue(btc.is_lean_dup_issue(issue_17827))
        self.assertTrue(btc.is_lean_dup_issue(issue_identical))
        self.assertTrue(btc.is_lean_dup_issue(issue_jp))

        pair_index, _, n_issues = btc.build_coverage([issue_17827])
        self.assertEqual(n_issues, 1)
        self.assertEqual(pair_index.get("TinylambOpt/A.lean|zipIdx_add"), [0])

    def test_extract_issue_sigs_keeps_long_multiline_signature(self):
        lines = [f"  (x{i} : Nat)" for i in range(12)]
        body = "```lean\ntheorem long_sig\n" + "\n".join(lines) + "\n  : x0 = x0 := by\n  rfl\n```\n"

        sigs = btc.extract_issue_sigs(body)

        self.assertEqual(len(sigs), 1)
        self.assertIn("x11 : Nat", sigs[0])
        self.assertIn("x0 = x0", sigs[0])

    def test_build_coverage_outputs_sorted_keys(self):
        issues = [
            {
                "id": 1,
                "title": "[lean][重複] `z_lem` and `a_lem`",
                "body": "See TinylambOpt/Z.lean:1 — `z_lem` and TinylambOpt/A.lean:2 — `a_lem`.",
            }
        ]

        pi_out, canon_payload, _ = btc.build_coverage(issues)

        self.assertEqual(list(pi_out.keys()), sorted(pi_out.keys()))
        self.assertEqual(list(canon_payload["canon_issue"].keys()), sorted(canon_payload["canon_issue"].keys()))

    def test_kernel_dup_scan_pair_and_trunc_and_freshness(self):
        import os
        import tempfile
        import kernel_dup_scan as kds

        # #39308: 2-member group with only 1 covered must NOT be suppressed.
        pair_base = {("A.lean", "foo"): {"A.lean|foo"}}
        self.assertFalse(kds.is_pair_covered([("A.lean", "foo"), ("B.lean", "bar")], pair_base))
        pair_base[("B.lean", "bar")] = {"B.lean|bar"}
        self.assertTrue(kds.is_pair_covered([("A.lean", "foo"), ("B.lean", "bar")], pair_base))

        # #39309: binder-only prefix and reverse prefix must NOT suppress.
        binder_tp = "∀ (b0 : List Nat) (b1 : List Nat) (b2 : List Nat),"
        self.assertFalse(kds.trunc_covered(binder_tp + " b0.length = b1.length", [binder_tp]))
        long_tp = "∀ (b0 : List Nat), b0.length + 1 = 1 + b0.length ∧ True"
        self.assertFalse(kds.trunc_covered("∀ (b0 : List Nat), b0.length", [long_tp]))
        self.assertTrue(kds.trunc_covered(long_tp + " ∧ True", [long_tp]))

        # #39310 & #40029: skewed pair/canon/decls inputs and stale/skewed index raise ValueError.
        with tempfile.TemporaryDirectory() as td:
            p1 = Path(td) / "pair.json"
            p2 = Path(td) / "canon.json"
            p3 = Path(td) / "decls.json"
            idx = Path(td) / "index.sqlite"
            for p in (p1, p2, p3, idx):
                p.write_text("{}")
            now = 1_700_000_000.0
            os.utime(p1, (now, now))
            os.utime(p2, (now - 1000, now - 1000))
            os.utime(p3, (now, now))
            with self.assertRaises(ValueError):
                kds.validate_coverage_inputs(p1, p2, p3, now=now)
            kds.validate_coverage_inputs(p1, p2, p3, allow_stale=True, now=now)

            # decls skewed from pair/canon by > max_skew_sec.
            os.utime(p1, (now, now))
            os.utime(p2, (now, now))
            os.utime(p3, (now - 36000, now - 36000))
            with self.assertRaises(ValueError):
                kds.validate_coverage_inputs(p1, p2, p3, now=now)

            # index.sqlite older than max_age_sec (30 days) even when JSON inputs are fresh.
            os.utime(p3, (now, now))
            os.utime(idx, (now - 30 * 86400, now - 30 * 86400))
            with self.assertRaises(ValueError):
                kds.validate_coverage_inputs(p1, p2, p3, index_path=idx, now=now)

            # index.sqlite older than decls by > max_skew_sec (within max_age_sec).
            os.utime(idx, (now - 1000, now - 1000))
            with self.assertRaises(ValueError):
                kds.validate_coverage_inputs(p1, p2, p3, index_path=idx, now=now)

            # decls older than index.sqlite by > max_skew_sec.
            os.utime(p1, (now - 1000, now - 1000))
            os.utime(p2, (now - 1000, now - 1000))
            os.utime(p3, (now - 1000, now - 1000))
            os.utime(idx, (now, now))
            with self.assertRaises(ValueError):
                kds.validate_coverage_inputs(p1, p2, p3, index_path=idx, now=now)

            # All inputs fresh and aligned pass.
            os.utime(p1, (now, now))
            os.utime(p2, (now, now))
            os.utime(p3, (now, now))
            os.utime(idx, (now, now))
            kds.validate_coverage_inputs(p1, p2, p3, index_path=idx, now=now)

    def test_dump_source_decls_matches_anonymous_instance_and_partial_def(self):
        import dump_source_decls as dsd

        src = (
            "instance : DecidableEq Nat := inferInstance\n"
            "private instance (z : Int) : ToString Int := inferInstance\n"
            "partial def loop (n : Nat) : Nat := loop n\n"
        )
        matches = list(dsd.DECL_RE.finditer(src))

        self.assertEqual(len(matches), 3)
        self.assertEqual(matches[0].group("anon_kind"), "instance")
        self.assertEqual(matches[1].group("anon_kind"), "instance")
        self.assertEqual(matches[2].group("kind"), "def")
        self.assertEqual(matches[2].group("name"), "loop")

    def test_check_unimported_proofs_rejects_axioms_and_checks_opaque_induct(self):
        import check_unimported_proofs as cup

        src = cup.build_audit_lean_source(["ModA"], ["ModA"])

        self.assertIn(".axiomInfo", src)
        self.assertIn(".opaqueInfo", src)
        self.assertIn(".inductInfo", src)

    def test_storage_execution_multiline_goal_and_section(self):
        import tempfile
        import check_storage_execution_results as cser

        with tempfile.TemporaryDirectory() as td:
            tmp_dir = Path(td)
            (tmp_dir / "Boundaries.lean").write_text(
                "namespace TinylambOpt.ResearchGoals.StorageExecution\n"
                "section Helper\n"
                "def Foo.Goal :\n"
                "  Prop := True\n"
                "end Helper\n"
                "end\n"
            )
            orig = cser.GOAL_DIR
            try:
                cser.GOAL_DIR = tmp_dir
                goals = cser.goal_inventory()
            finally:
                cser.GOAL_DIR = orig

        self.assertEqual(goals, {"TinylambOpt.ResearchGoals.StorageExecution.Foo.Goal"})


if __name__ == "__main__":
    unittest.main()
