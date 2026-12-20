"""Tests for the Lean reference lint."""
from pathlib import Path
import tempfile
import unittest

from scripts import check_lean_refs


class LeanReferencesTest(unittest.TestCase):
  def test_wrapped_names_and_stale_references(self):
    with tempfile.TemporaryDirectory() as temp:
      root = Path(temp)
      module = root / "lean/TinylambOpt/Execution/Foo.lean"
      module.parent.mkdir(parents=True)
      module.write_text("theorem sound : True := trivial\n"
                        "private lemma bounds : True := trivial\n"
                        "-- theorem renamed : True := trivial\n")
      (root / "test.cpp").write_text(
          "// lean/TinylambOpt/Execution/Foo.lean\n"
          "//   (sound, bounds)\n"
          "/* TinylambOpt/Execution/Foo.lean (sound,\n"
          " *   renamed) */\n"
          "// lean/TinylambOpt/Foo.lean\n")

      errors, count = check_lean_refs.check(root, ["test.cpp"])

      self.assertEqual(count, 3)
      self.assertEqual(len(errors), 2)
      self.assertIn("test.cpp:3: missing declaration renamed", errors[0])
      self.assertIn("test.cpp:5: missing lean/TinylambOpt/Foo.lean", errors[1])
