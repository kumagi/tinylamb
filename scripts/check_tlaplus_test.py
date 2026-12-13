"""Unit tests for scripts/check_tlaplus.py."""

from pathlib import Path
import tempfile
import unittest

from scripts import check_tlaplus as ct


class CheckTlaPlusTest(unittest.TestCase):
  def test_repo_passes_static_checks(self):
    errors, stats = ct.check_static(ct.ROOT / "tlaplus")

    self.assertEqual(errors, [], "\n".join(errors))
    self.assertGreaterEqual(stats["modules"], 11)
    self.assertGreaterEqual(stats["configs"], 63)
    self.assertEqual(stats["configs"], stats["order"])

  def test_detects_missing_cfg_registration_and_undefined_invariant(self):
    with tempfile.TemporaryDirectory() as tmp:
      tla_dir = Path(tmp) / "tlaplus"
      (tla_dir / "cfg").mkdir(parents=True)
      (tla_dir / "Demo.tla").write_text(
          "---- MODULE Demo ----\n"
          "Init == TRUE\n"
          "Next == TRUE\n"
          "Safe == TRUE\n"
          "====\n"
      )
      (tla_dir / "cfg" / "demo_ok.cfg").write_text(
          "INIT Init\n"
          "NEXT Next\n"
          "INVARIANT Safe\n"
      )
      (tla_dir / "cfg" / "demo_bad.cfg").write_text(
          "INIT Init\n"
          "NEXT Next\n"
          "INVARIANT MissingInv\n"
      )
      (tla_dir / "cfg" / "demo_orphan.cfg").write_text(
          "INIT Init\n"
          "NEXT Next\n"
      )
      (tla_dir / "run.sh").write_text(
          "declare -A EXPECT=(\n"
          "  [demo_ok]=pass\n"
          "  [demo_bad]=fail\n"
          ")\n"
          "declare -A EXPECT_INV=(\n"
          "  [demo_bad]=MissingInv\n"
          ")\n"
          "module_for() {\n"
          "  case \"$1\" in\n"
          "    *) echo Demo.tla ;;\n"
          "  esac\n"
          "}\n"
          "ORDER=(demo_ok demo_bad)\n"
      )

      errors, _ = ct.check_static(tla_dir)

      self.assertTrue(any("demo_orphan.cfg: not registered in run.sh EXPECT" in e for e in errors), errors)
      self.assertTrue(any("demo_orphan.cfg: not listed in run.sh ORDER" in e for e in errors), errors)
      self.assertTrue(any("MissingInv" in e for e in errors), errors)


if __name__ == "__main__":
  unittest.main()
