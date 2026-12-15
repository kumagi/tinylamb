#!/usr/bin/env python3
"""Unit tests for scripts/check_perf_antipatterns.py."""

import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import check_perf_antipatterns as cpa  # noqa: E402


class CheckPerfAntipatternsTest(unittest.TestCase):

  def test_repo_passes(self):
    errors, _, _ = cpa.check_repo(cpa.ROOT)
    self.assertEqual(errors, [])

  def test_detects_all_five_antipatterns(self):
    with tempfile.TemporaryDirectory() as tmp:
      root = pathlib.Path(tmp)
      (root / "docs").mkdir(parents=True)
      (root / "docs" / "environment_variables.md").write_text(
          "| `TINYLAMB_KNOWN_FLAG` | documented |\n", encoding="utf-8"
      )
      (root / "executor").mkdir(parents=True)
      (root / "executor" / "bad.cpp").write_text(
          "void f(std::vector<int>& v) {\n"
          "  v.reserve(v.size() + 1);\n"
          "  const char* a = std::getenv(\"TINYLAMB_KNOWN_FLAG\");\n"
          "  const char* b = platform::GetEnv(\"TINYLAMB_SECRET_UNDOC\");\n"
          "  std::thread t([]{});\n"
          "  auto hw = std::thread::hardware_concurrency();\n"
          "  const char* lit = \"TESTENUM\";\n"
          "}\n",
          encoding="utf-8",
      )
      # Allowed files & non-thread std::thread::id must not trigger.
      (root / "common" / "platform").mkdir(parents=True)
      (root / "common" / "platform" / "process.cpp").write_text(
          "const char* g() { return std::getenv(\"TINYLAMB_KNOWN_FLAG\"); }\n",
          encoding="utf-8",
      )
      (root / "common" / "parallel_work.cpp").write_text(
          "void p() { std::thread t([]{}); auto n = std::thread::hardware_concurrency(); }\n",
          encoding="utf-8",
      )
      (root / "executor" / "ok.cpp").write_text(
          "std::thread::id tid() { return std::this_thread::get_id(); }\n",
          encoding="utf-8",
      )

      errors, _, _ = cpa.check_repo(root, allowlist={})
      joined = "\n".join(errors)

      self.assertIn("executor/bad.cpp: quadratic_reserve", joined)
      self.assertIn("executor/bad.cpp: raw_getenv", joined)
      self.assertIn("executor/bad.cpp: raw_thread", joined)
      self.assertIn("executor/bad.cpp: raw_hardware_concurrency", joined)
      self.assertIn("executor/bad.cpp: test_literal", joined)
      self.assertIn("TINYLAMB_SECRET_UNDOC", joined)
      self.assertNotIn("process.cpp", joined)
      self.assertNotIn("parallel_work.cpp", joined)
      self.assertNotIn("ok.cpp", joined)

  def test_paydown_passes_by_default_and_flags_under_strict_stale(self):
    with tempfile.TemporaryDirectory() as tmp:
      root = pathlib.Path(tmp)
      (root / "executor").mkdir(parents=True)
      (root / "executor" / "cleaned.cpp").write_text("void f() {}\n", encoding="utf-8")
      allow = {("executor/cleaned.cpp", "quadratic_reserve"): 2}

      errors, stale, _ = cpa.check_repo(root, allowlist=allow, strict_stale=False)
      self.assertEqual(errors, [])
      self.assertEqual(len(stale), 1)

      strict_errors, _, _ = cpa.check_repo(root, allowlist=allow, strict_stale=True)
      self.assertEqual(len(strict_errors), 1)

  def test_detects_undocumented_env_var_in_python_scripts(self):
    with tempfile.TemporaryDirectory() as tmp:
      root = pathlib.Path(tmp)
      (root / "docs").mkdir(parents=True)
      (root / "docs" / "environment_variables.md").write_text(
          "| `TINYLAMB_DOC_OK` | ok |\n", encoding="utf-8"
      )
      (root / "scripts").mkdir(parents=True)
      (root / "scripts" / "tool.py").write_text(
          'import os\nx = os.getenv("TINYLAMB_UNDOC_PY_VAR")\n', encoding="utf-8"
      )
      (root / "scripts" / "tool_test.py").write_text(
          'x = "TINYLAMB_TEST_ONLY_VAR"\n', encoding="utf-8"
      )

      errors, _, _ = cpa.check_repo(root, allowlist={})
      joined = "\n".join(errors)

      self.assertIn("scripts/tool.py: undocumented_env_var", joined)
      self.assertIn("TINYLAMB_UNDOC_PY_VAR", joined)
      self.assertNotIn("tool_test.py", joined)


if __name__ == "__main__":
  unittest.main()
