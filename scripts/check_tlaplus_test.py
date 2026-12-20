"""Unit tests for scripts/check_tlaplus.py."""

import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

from scripts import check_tlaplus as ct


class CheckTlaPlusTest(unittest.TestCase):
  def test_repo_passes_static_checks(self):
    errors, stats = ct.check_static(ct.ROOT / "tlaplus")

    self.assertEqual(errors, [], "\n".join(errors))
    expect, _, order, rules = ct._parse_run_sh(ct.ROOT / "tlaplus/run.sh")
    self.assertEqual(set(expect), set(order))
    self.assertLessEqual(ct.SLOW_CONFIGS, set(order))
    modules = {ct._module_for(k, rules) for k in order}
    self.assertEqual(modules, {p.name for p in (ct.ROOT / "tlaplus").glob("*.tla")})
    self.assertEqual(modules, {ct._module_for(k, rules) for k in order
                               if k not in ct.SLOW_CONFIGS})
    self.assertEqual(stats["configs"], stats["order"])

  def test_inherited_spec_and_negative_target(self):
    with tempfile.TemporaryDirectory() as tmp:
      root = Path(tmp)
      (root / "cfg").mkdir()
      (root / "Base.tla").write_text("---- MODULE Base ----\nSpec == TRUE\nSafe == TRUE\n====\n")
      (root / "Middle.tla").write_text("---- MODULE Middle ----\nEXTENDS Base\n====\n")
      (root / "App.tla").write_text("---- MODULE App ----\nEXTENDS Naturals,\n Middle\n====\n")
      (root / "cfg/bug.cfg").write_text("SPECIFICATION Spec\nINVARIANT Safe\n")
      runner = root / "run.sh"
      runner.write_text("declare -A EXPECT=(\n [bug]=fail\n)\n"
                        "declare -A EXPECT_INV=(\n [bug]=Safe\n)\n"
                        "ORDER=(bug)\nmodule_for() {\n *) echo App.tla ;;\n}\n")

      self.assertEqual(ct.check_static(root)[0], [])
      (root / "Base.tla").write_text("---- MODULE Base ----\nSpec == TRUE\n====\n")
      errors, _ = ct.check_static(root)
      self.assertTrue(any("INVARIANT symbol 'Safe' not defined" in e for e in errors))
      self.assertTrue(any("EXPECT_INV" in e and "not defined" in e for e in errors))

  def test_unnamed_temporal_diagnostic_requires_one_property(self):
    with tempfile.TemporaryDirectory() as tmp:
      config = Path(tmp) / "example.cfg"
      config.write_text("PROPERTIES\n  Progress\n  FinalRead\n")
      self.assertEqual(ct.main(["--sole-property", str(config)]), 1)

  def test_runner_rejects_unrelated_failures(self):
    with tempfile.TemporaryDirectory() as tmp:
      root = Path(tmp)
      shutil.copy(ct.ROOT / "tlaplus/run.sh", root)
      (root / "cfg").mkdir()
      (root / "cfg/hashbuild_bug_worker_error.cfg").write_text("PROPERTY FinalRead\n")
      java = root / "java"
      java.write_text('#!/bin/sh\nprintf "%s\\n" "$OUTPUT"\nexit "$RC"\n')
      java.chmod(0o755)
      trace = "Error: Temporal property FinalRead was violated.\nState 1: <Initial predicate>"
      for rc, log, result in [(13, trace, "got=fail"),
                              (13, trace.replace("Temporal property FinalRead was",
                                                 "Action property FinalRead is"), "got=fail"),
                              (13, trace.splitlines()[0], "got=temporal"),
                              (13, trace.replace("FinalRead", "Wrong"), "got=temporal"),
                              (12, trace, "got=safety"),
                              (11, trace, "got=deadlock"),
                              (124, trace, "got=timeout"),
                              (150, trace, "got=syntax"),
                              (151, trace, "got=config")]:
        with self.subTest(rc=rc, log=log):
          env = dict(os.environ, PATH=f"{root}:{os.environ['PATH']}",
                     RC=str(rc), OUTPUT=log, TLA2TOOLS_JAR=str(java))
          run = subprocess.run(["bash", "run.sh", "hashbuild_bug_worker_error"],
                               cwd=root, env=env, capture_output=True, text=True)
          self.assertIn(result, run.stdout)
          self.assertEqual(run.returncode, int(result != "got=fail"))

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
