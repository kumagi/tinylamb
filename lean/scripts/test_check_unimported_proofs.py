#!/usr/bin/env python3
"""Unit tests for check_unimported_proofs.py."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import check_unimported_proofs as cup


class CheckUnimportedProofsTest(unittest.TestCase):
    def test_mask_code_ignores_comments_and_strings(self) -> None:
        src = (
            '-- sorry native_decide\n'
            '/- nested /- sorry -/ admit -/\n'
            'def s := "sorry native_decide set_option maxHeartbeats 0"\n'
            'theorem ok : True := trivial\n'
        )
        masked = cup.mask_code(src)
        self.assertNotIn("sorry", masked)
        self.assertNotIn("admit", masked)
        self.assertNotIn("native_decide", masked)
        self.assertIn("theorem ok", masked)

    def test_collect_modules_covers_tinylamb_and_flock(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "TinylambOpt" / "Algebra").mkdir(parents=True)
            (root / "flock").mkdir(parents=True)
            (root / "TinylambOpt.lean").write_text("import TinylambOpt.Algebra.A\n")
            (root / "TinylambOpt" / "Algebra" / "A.lean").write_text("theorem a : True := trivial\n")
            (root / "flock" / "F.lean").write_text("theorem f : True := trivial\n")
            (root / "CheckProofs.lean").write_text("import TinylambOpt\nimport flock.F\n")

            mods = cup.collect_modules(root)
            self.assertEqual(
                set(mods.keys()),
                {"TinylambOpt", "TinylambOpt.Algebra.A", "flock.F"},
            )
            covered = cup.import_closure([root / "CheckProofs.lean"], mods, {})
            self.assertEqual(set(mods.keys()) - covered, set())
            self.assertEqual(cup.check_hygiene(mods), [])

    def test_detects_unimported_flock_and_forbidden_tokens_and_duplicates(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "TinylambOpt" / "Algebra").mkdir(parents=True)
            (root / "flock").mkdir(parents=True)
            (root / "TinylambOpt" / "Algebra" / "A.lean").write_text(
                "set_option maxHeartbeats 0\ntheorem a : True := by native_decide\n"
            )
            (root / "TinylambOpt" / "Algebra" / "B.lean").write_text(
                "namespace X\ntheorem dup : True := trivial\nend X\n"
            )
            (root / "flock" / "F.lean").write_text(
                "namespace Y\ntheorem dup : True := trivial\nend Y\n"
            )
            (root / "CheckProofs.lean").write_text("import TinylambOpt.Algebra.A\n")

            mods = cup.collect_modules(root)
            covered = cup.import_closure([root / "CheckProofs.lean"], mods, {})
            self.assertEqual(set(mods.keys()) - covered, {"TinylambOpt.Algebra.B", "flock.F"})

            errs = cup.check_hygiene(mods)
            joined = "\n".join(errs)
            self.assertIn("maxHeartbeats 0", joined)
            self.assertIn("native_decide", joined)
            self.assertIn("exact duplicate module bodies", joined)


    def test_library_policy(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "test.lean"
            modules = {"TinylambOpt.JitSimd.Test": path}
            for token in ("unsafe", "axiom", "sorry", "admit", "set_option maxRecDepth 0 in",
                          "set_option maxRecDepth 300", "import TinylambOpt.Execution.Foo",
                          "public import flock.BuildPrepare", "import TinylambOpt"):
                with self.subTest(token=token):
                    path.write_text(token)
                    self.assertTrue(cup.check_hygiene(modules))
            path.write_text("import TinylambOpt.Algebra.KeyGrouping\n"
                            "set_option maxRecDepth 300 in\n"
                            "theorem ok : True := trivial -- unsafe axiom\n")
            self.assertEqual(cup.check_hygiene(modules), [])


if __name__ == "__main__":
    unittest.main()
