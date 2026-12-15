"""Unit tests for scripts/check_code_budget.py."""

from pathlib import Path
import tempfile
import unittest

from scripts import check_code_budget as ccb


class CheckCodeBudgetTest(unittest.TestCase):
  def test_repo_passes(self):
    violations, _, actual = ccb.check_repo(ccb.ROOT)

    self.assertEqual(violations, [], "\n".join(violations))
    self.assertEqual(len(actual), len(ccb.DEFAULT_BASELINE))

  def test_rejects_growth_and_new_frozen_files(self):
    with tempfile.TemporaryDirectory() as tmp:
      root = Path(tmp)
      (root / "executor" / "detail").mkdir(parents=True)
      (root / "query").mkdir(parents=True)
      (root / "executor" / "detail" / "fused_demo.cpp").write_text("a\nb\nc\n")
      (root / "query" / "extra_rewrites.cpp").write_text("x\n")
      (root / "query" / "extra_rewrites_test.cpp").write_text("ignored\n" * 10)
      baseline = {"executor/detail/fused_demo.cpp": 2}

      violations, advisories, actual = ccb.check_repo(root, baseline=baseline)

      self.assertEqual(advisories, [])
      self.assertEqual(sorted(actual), [
          "executor/detail/fused_demo.cpp",
          "query/extra_rewrites.cpp",
      ])
      self.assertTrue(any("GROWTH executor/detail/fused_demo.cpp" in v for v in violations), violations)
      self.assertTrue(any("NEW FROZEN FILE query/extra_rewrites.cpp" in v for v in violations), violations)

  def test_shrink_and_removal_pass_by_default_and_fail_under_strict_stale(self):
    with tempfile.TemporaryDirectory() as tmp:
      root = Path(tmp)
      (root / "executor" / "detail").mkdir(parents=True)
      (root / "executor" / "detail" / "typed_stream_aggregate.cpp").write_text("a\n")
      baseline = {
          "executor/detail/typed_stream_aggregate.cpp": 5,
          "executor/relational_deleted.cpp": 100,
      }

      ok_violations, advisories, _ = ccb.check_repo(root, baseline=baseline)
      strict_violations, strict_advisories, _ = ccb.check_repo(
          root, baseline=baseline, strict_stale=True
      )

      self.assertEqual(ok_violations, [])
      self.assertEqual(len(advisories), 2, advisories)
      self.assertEqual(len(strict_violations), 2, strict_violations)
      self.assertEqual(strict_advisories, [])


if __name__ == "__main__":
  unittest.main()
