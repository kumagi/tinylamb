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


if __name__ == "__main__":
    unittest.main()
