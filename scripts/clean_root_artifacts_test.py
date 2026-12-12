"""Unit tests for scripts/clean_root_artifacts.py."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

if __package__:
    from . import clean_root_artifacts as mod
else:
    import clean_root_artifacts as mod

SCRIPT = Path(__file__).resolve().parent / "clean_root_artifacts.py"


class CleanRootArtifactsTest(unittest.TestCase):
    def test_sidecars_accept_raw_and_db_names(self):
        for base in ("x", "x.db"):
            for suffix in ("blob.1", "vsplit.t.1", "blocks.1", "lsm.1",
                           "tlcs", "tlcs.123", "vsplit.a.b.0.tmp"):
                name = f"{base}.{suffix}"
                with self.subTest(name=name):
                    self.assertTrue(mod.is_artifact(name, False))
        for name in ("x.blob.png", "x.vsplit.t.md", "x.lsm.1.txt", "x.blocks.py"):
            with self.subTest(name=name):
                self.assertFalse(mod.is_artifact(name, False))

    def test_include_temp_sweeps_tinylamb_temp_and_temp_dir(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sweep_dir = root / "empty_target"
            sweep_dir.mkdir()
            custom_temp = root / "custom_temp"
            custom_temp.mkdir()
            custom_temp_dir = root / "custom_temp_dir"
            custom_temp_dir.mkdir()

            spill1 = custom_temp / "tinylamb-spill-12345.bin"
            spill1.write_bytes(b"stale")
            keep1 = custom_temp / "unrelated.txt"
            keep1.write_text("keep")

            spill2 = custom_temp_dir / "tinylamb-spill-67890.bin"
            spill2.write_bytes(b"stale")

            env = dict(
                os.environ,
                TMPDIR=str(root),
                TINYLAMB_TEMP=str(custom_temp),
                TINYLAMB_TEMP_DIR=str(custom_temp_dir),
            )
            proc = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT),
                    "--include-temp",
                    "--temp-min-age",
                    "0",
                    str(sweep_dir),
                ],
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )

            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertFalse(spill1.exists())
            self.assertFalse(spill2.exists())
            self.assertTrue(keep1.exists())

    def test_removal_failure_exits_nonzero_and_does_not_print_removed(self):
        import io
        from unittest import mock

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            spill = root / "tinylamb-spill-99999.bin"
            spill.write_bytes(b"locked")

            stdout = io.StringIO()
            stderr = io.StringIO()
            with mock.patch.object(sys, "argv", [
                    "clean_root_artifacts.py",
                    "--include-temp",
                    "--temp-min-age",
                    "0",
                    str(root),
                ]), \
                mock.patch.object(mod, "resolve_temp_dirs", return_value=[root]), \
                mock.patch.object(os, "remove", side_effect=PermissionError("denied")), \
                mock.patch.object(sys, "stdout", stdout), \
                mock.patch.object(sys, "stderr", stderr):
                rc = mod.main()

            self.assertEqual(rc, 1)
            self.assertNotIn("removed:", stdout.getvalue())
            self.assertIn("failed to remove", stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
