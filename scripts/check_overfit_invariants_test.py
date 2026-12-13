#!/usr/bin/env python3
"""Unit tests for scripts/check_overfit_invariants.py."""

import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import check_overfit_invariants  # noqa: E402


class CheckOverfitInvariantsTest(unittest.TestCase):

  def test_repo_passes(self):
    errors = check_overfit_invariants.check_repo(check_overfit_invariants.ROOT)
    self.assertEqual(errors, [])

  def test_detects_all_four_overfit_categories_and_skips_tests(self):
    with tempfile.TemporaryDirectory() as tmp:
      root = pathlib.Path(tmp)
      (root / "executor").mkdir(parents=True)
      (root / "plan").mkdir(parents=True)
      (root / "query").mkdir(parents=True)

      (root / "executor" / "bad_fastpath.cpp").write_text(
          '#include "query/tpch_select_rewrites.hpp"\n'
          "// Mentioning TPC-DS store_sales or TryExecuteFoo() in comments is fine.\n"
          "bool f(const SelectStatement& s, size_t est_rows) {\n"
          '  if (s.Sources().size() != 11) return false;\n'
          "  if (est_rows > 100'000) return TryExecuteCustomFastPath(s);\n"
          '  return s.Table() == "store_sales" || s.Alias() == "__tpcds_tmp";\n'
          "}\n",
          encoding="utf-8",
      )
      # Binary/unary arity (0, 1, 2) and test files must not be flagged.
      (root / "plan" / "binary_ok.cpp").write_text(
          "bool ok(const Vec& children) {\n"
          "  return children.size() == 2 || children.size() == 1;\n"
          "}\n",
          encoding="utf-8",
      )
      (root / "query" / "overfit_guard_test.cpp").write_text(
          "void t() {\n"
          '  const char* s = "__tpcds_test_only";\n'
          "  if (sources.size() == 11 && est_rows > 250000) TryExecuteTest();\n"
          "}\n",
          encoding="utf-8",
      )

      errors = check_overfit_invariants.check_repo(root, allowlist={})
      self.assertEqual(len(errors), 4, errors)
      joined = "\n".join(errors)
      self.assertIn("try_execute_dispatch count 1", joined)
      self.assertIn("benchmark_vocab count 2", joined)
      self.assertIn("exact_shape_arity count 1", joined)
      self.assertIn("raw_row_threshold count 1", joined)
      self.assertNotIn("binary_ok.cpp", joined)
      self.assertNotIn("overfit_guard_test.cpp", joined)

  def test_detects_stale_allowlist_entries(self):
    with tempfile.TemporaryDirectory() as tmp:
      root = pathlib.Path(tmp)
      (root / "plan").mkdir(parents=True)
      (root / "plan" / "clean.cpp").write_text("int x = 1;\n", encoding="utf-8")
      errors = check_overfit_invariants.check_repo(
          root,
          allowlist={
              ("plan/clean.cpp", "exact_shape_arity"): 1,
              ("plan/missing.cpp", "benchmark_vocab"): 1,
          },
      )
      self.assertEqual(len(errors), 2)
      self.assertTrue(any("actual 0" in e for e in errors))
      self.assertTrue(any("file is missing" in e for e in errors))

  def test_tokenize_handles_raw_strings_quotes_and_line_splices(self):
    src = (
        '#include "query/tpch_select_rewrites.hpp"\n'
        'char q = \'"\';\n'
        'const char* r = R"sql(SELECT * FROM lineitem)sql";\n'
        "size_t n = 250'000;\n"
        "TryExe\\\ncuteSpliced(n);\n"
    )
    code, literals = check_overfit_invariants.tokenize_cpp(src)
    self.assertIn("TryExecuteSpliced", code)
    self.assertEqual(literals, ["SELECT * FROM lineitem"])


if __name__ == "__main__":
  unittest.main()
