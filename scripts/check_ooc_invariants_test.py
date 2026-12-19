#!/usr/bin/env python3
"""Unit tests for scripts/check_ooc_invariants.py."""

import pathlib
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import check_ooc_invariants  # noqa: E402


class CheckOocInvariantsTest(unittest.TestCase):

  def test_only_registered_nested_worktrees_are_separate_lint_roots(self):
    with tempfile.TemporaryDirectory() as tmp:
      root = pathlib.Path(tmp)
      nested = root / ".local" / "other checkout"
      nested.mkdir(parents=True)
      (root / ".git").mkdir()
      for directory in (root, nested, nested.parent):
        (directory / "source.cpp").write_text("void f() {}", encoding="utf-8")
      for directory in (nested, nested.parent):
        (directory / ".git").write_text("gitdir: elsewhere", encoding="utf-8")
      records = f"worktree {root}\0\0worktree {nested}\0\0".encode()

      with mock.patch.object(check_ooc_invariants.subprocess, "check_output",
                             return_value=records):
        files = set(check_ooc_invariants.production_files(root))
        own_files = list(check_ooc_invariants.production_files(nested))

      self.assertEqual(files, {root / "source.cpp", nested.parent / "source.cpp"})
      self.assertEqual(own_files, [nested / "source.cpp"])

  def test_repo_passes(self):
    errors = check_ooc_invariants.check_repo(
        check_ooc_invariants.ROOT, strict_stale=True)
    self.assertEqual(errors, [])

  def test_strict_stale_detects_slack_allowlist_entry(self):
    with tempfile.TemporaryDirectory() as tmp:
      root = pathlib.Path(tmp)
      (root / "executor").mkdir(parents=True)
      (root / "executor" / "shrunk.cpp").write_text(
          "void f() { ReserveForced(1); }\n",
          encoding="utf-8",
      )
      allow = {("executor/shrunk.cpp", "forced_reserve"): 3}

      self.assertEqual(
          check_ooc_invariants.check_repo(root, allowlist=allow), [])
      strict = check_ooc_invariants.check_repo(
          root, allowlist=allow, strict_stale=True)
      self.assertEqual(len(strict), 1)
      self.assertIn("tightened", strict[0])

  def test_detects_new_forced_reserve_and_collect_and_read_all(self):
    with tempfile.TemporaryDirectory() as tmp:
      root = pathlib.Path(tmp)
      (root / "executor").mkdir(parents=True)
      (root / "executor" / "bad.cpp").write_text(
          'void f() { ReserveForced(10); x.Collect(); s.ReadAllRows(); }\n',
          encoding="utf-8",
      )
      (root / "executor" / "good_test.cpp").write_text(
          'void t() { ReserveForced(10); x.Collect(); s.ReadAllRows(); }\n',
          encoding="utf-8",
      )
      errors = check_ooc_invariants.check_repo(root, allowlist={})
      self.assertEqual(len(errors), 3)
      joined = "\n".join(errors)
      self.assertIn("forced_reserve", joined)
      self.assertIn("collect", joined)
      self.assertIn("read_all_rows", joined)
      self.assertNotIn("good_test.cpp", joined)

  def test_grant_blind_rows_and_container_shapes(self):
    with tempfile.TemporaryDirectory() as tmp:
      root = pathlib.Path(tmp)
      pipe = root / "executor" / "detail" / "pipeline"
      pipe.mkdir(parents=True)
      (pipe / "blind.cpp").write_text(
          "void f(int budget);\n"
          "using RowVec = std::vector<Row>;\n"
          "RowVec a_;\n"
          "std::deque<Row> b_;\n"
          "std::vector<std::vector<Row>> c_;\n"
          "DataChunk d_[4];\n",
          encoding="utf-8",
      )
      errors = check_ooc_invariants.check_repo(root, allowlist={})
      self.assertEqual(len(errors), 1)
      self.assertIn("grant_blind_rows", errors[0])
      self.assertIn("4", errors[0])

  def test_vector_and_chunk_reserve_do_not_bypass_grant_blind_rows(self):
    with tempfile.TemporaryDirectory() as tmp:
      root = pathlib.Path(tmp)
      pipe = root / "executor" / "detail" / "pipeline"
      pipe.mkdir(parents=True)
      (pipe / "sneaky.cpp").write_text(
          "void f(DataChunk& out) {\n"
          "  std::vector<Row> rows;\n"
          "  rows.reserve(1024);\n"
          "  out.Reserve(1024);\n"
          "}\n",
          encoding="utf-8",
      )
      (pipe / "budgeted.cpp").write_text(
          "void g(QueryMemoryGrant* grant) {\n"
          "  std::vector<Row> rows;\n"
          "  grant->TryReserve(64);\n"
          "}\n",
          encoding="utf-8",
      )

      errors = check_ooc_invariants.check_repo(root, allowlist={})

      self.assertEqual(len(errors), 1)
      self.assertIn("sneaky.cpp", errors[0])
      self.assertIn("grant_blind_rows", errors[0])

  def test_detects_query_memory_charge_add_variants(self):
    with tempfile.TemporaryDirectory() as tmp:
      root = pathlib.Path(tmp)
      (root / "executor").mkdir(parents=True)
      (root / "executor" / "bypass.cpp").write_text(
          "void f(QueryMemoryCharge* ptr) {\n"
          "  QueryMemoryCharge charge;\n"
          "  charge.Add(16);\n"
          "  ptr->Add(32);\n"
          "  QueryMemoryCharge::Add(64);\n"
          "  other_vec.Add(1);\n"
          "}\n",
          encoding="utf-8",
      )

      errors = check_ooc_invariants.check_repo(root, allowlist={})

      self.assertEqual(len(errors), 1)
      self.assertIn("charge_add", errors[0])
      self.assertIn("count 3", errors[0])

  def test_strip_comments_strings_and_line_splices(self):
    src = (
        '// ReserveForced(1)\n'
        '/* x.Collect() */\n'
        'const char* s = "ReserveForced(2)";\n'
        "char q = '\"';\n"
        'const char* r = R"tag(ReserveForced(3))tag";\n'
        'int sep = 1\'000;\n'
        'ReserveFor\\\nced(4);\n'
    )
    stripped = check_ooc_invariants.strip_comments_and_strings(src)
    self.assertNotIn("ReserveForced(1)", stripped)
    self.assertNotIn("Collect", stripped)
    self.assertNotIn("ReserveForced(2)", stripped)
    self.assertNotIn("ReserveForced(3)", stripped)
    self.assertIn("ReserveForced(4)", stripped)


if __name__ == "__main__":
  unittest.main()
