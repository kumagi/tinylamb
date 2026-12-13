"""Unit tests for scripts/check_docs_links.py."""

from pathlib import Path
import tempfile
import unittest

from scripts import check_docs_links as cdl


class CheckDocsLinksTest(unittest.TestCase):
  def test_repo_passes(self):
    errors, scanned = cdl.check_repo(cdl.ROOT)

    self.assertEqual(errors, [], "\n".join(errors))
    self.assertGreater(scanned, 200)

  def test_detects_broken_link_build_link_and_loopback_url(self):
    with tempfile.TemporaryDirectory() as tmp:
      root = Path(tmp)
      (root / "docs").mkdir()
      (root / "build").mkdir()
      (root / "build" / "artifact.json").write_text("{}\n")
      (root / "docs" / "real.md").write_text("# Real\n")
      (root / "executor").mkdir()
      (root / "executor" / "build_input.cpp").write_text("")
      (root / "docs" / "guide.md").write_text(
          "# Guide\n"
          "- [ok](real.md#section)\n"
          "- [source starting with build_](../executor/build_input.cpp)\n"
          "- [`code label`](missing.md)\n"
          "- [build file](../build/artifact.json)\n"
          "- [tracker](http://127.0.0.1:3000/#123)\n"
          "- `[ignored inline](nope.md)`\n"
          "```md\n"
          "[ignored fence](nope2.md)\n"
          "```\n"
      )

      errors, scanned = cdl.check_repo(root)

      self.assertEqual(scanned, 2)
      self.assertEqual(len(errors), 3, errors)
      self.assertTrue(any("missing.md" in e for e in errors), errors)
      self.assertTrue(any("../build/artifact.json" in e for e in errors), errors)
      self.assertTrue(any("127.0.0.1:3000" in e for e in errors), errors)

  def test_detects_unannotated_missing_backtick_path_and_allows_retired_note(self):
    with tempfile.TemporaryDirectory() as tmp:
      root = Path(tmp)
      (root / "docs").mkdir()
      (root / "common").mkdir()
      (root / "common" / "ok.hpp").write_text("")
      (root / "docs" / "spec.md").write_text(
          "# Spec\n"
          "- Live header: `common/ok.hpp`\n"
          "- Retired header: `page/old_pool.cpp` (deleted)\n"
          "- Broken reference: `common/does_not_exist.hpp`\n"
      )

      errors, _ = cdl.check_repo(root)

      self.assertEqual(len(errors), 1, errors)
      self.assertIn("common/does_not_exist.hpp", errors[0])


if __name__ == "__main__":
  unittest.main()
