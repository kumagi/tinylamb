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
        self.assertEqual(pair_index.get("TinylambOpt/Foo.lean|foo_helper"), [2])
        self.assertTrue(
            any(0 in idxs for idxs in canon_payload["canon_issue"].values()),
            "expected canonical signature from untagged Lean dup issue #18024",
        )


if __name__ == "__main__":
    unittest.main()
