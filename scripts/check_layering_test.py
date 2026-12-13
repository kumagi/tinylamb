#!/usr/bin/env python3
"""Regression checks for selecting an independent include-lint root."""
import pathlib
import subprocess
import sys
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).with_name("check_layering.py")

# Each test builds its fixture in a fresh tempfile.TemporaryDirectory(), so a
# parallel `ctest -j` run never shares a scratch path between cases (AGENTS.md
# "tests must be safe to run concurrently" contract). Do not replace these
# with fixed-name directories.


class LayeringRootTest(unittest.TestCase):
    def test_include_outside_layer_graph_does_not_crash(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            (root / "common").mkdir()
            (root / "unknown").mkdir()
            (root / "common" / "source.cpp").write_text(
                '#include "unknown/header.hpp"\n')
            (root / "unknown" / "header.hpp").write_text("")
            result = subprocess.run(
                [sys.executable, str(SCRIPT), "--root", directory],
                capture_output=True, text=True, check=False)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("0 upward edge(s)", result.stdout)

    def test_root_is_the_source_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            (root / "common").mkdir()
            source = root / "common" / "only_in_selected_tree.cpp"
            source.write_text('#include "server/only_in_selected_tree.hpp"\n')
            result = subprocess.run(
                [sys.executable, str(SCRIPT), "--root", directory],
                capture_output=True, text=True, check=False)
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertIn("common/only_in_selected_tree.cpp", result.stdout)
            source.write_text('#include "common/status_or.hpp"\n')
            result = subprocess.run(
                [sys.executable, str(SCRIPT), "--root", directory],
                capture_output=True, text=True, check=False)
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_split_test_parts_classified_as_top(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            (root / "executor").mkdir()
            source = root / "executor" / "relational_regression_test_part1.cpp"
            source.write_text('#include "query/sql_engine.hpp"\n')
            header = root / "executor" / "relational_regression_test.hpp"
            header.write_text('#include "query/sql_engine.hpp"\n')
            result = subprocess.run(
                [sys.executable, str(SCRIPT), "--root", directory],
                capture_output=True, text=True, check=False)
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_forbidden_pattern_cannot_be_allowlisted(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            (root / "expression").mkdir()
            (root / "database").mkdir()
            (root / "database" / "db.hpp").write_text("")
            (root / "expression" / "expr.cpp").write_text(
                '#include "database/db.hpp"\n')
            allow = root / "allow.txt"
            allow.write_text("expression/expr.cpp -> database/db.hpp\n")
            result = subprocess.run(
                [sys.executable, str(SCRIPT), "--root", directory,
                 "--allowlist", str(allow)],
                capture_output=True, text=True, check=False)
            self.assertEqual(result.returncode, 1)
            self.assertIn("VIOLATION expression/expr.cpp", result.stdout)

    def test_stale_allowlist_entry_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            (root / "common").mkdir()
            (root / "common" / "a.cpp").write_text("")
            allow = root / "allow.txt"
            allow.write_text("common/a.cpp -> server/missing.hpp\n")
            result = subprocess.run(
                [sys.executable, str(SCRIPT), "--root", directory,
                 "--allowlist", str(allow)],
                capture_output=True, text=True, check=False)
            self.assertEqual(result.returncode, 1)
            self.assertIn("STALE ALLOWLIST", result.stdout)

    def test_lexical_includes_computed_ambiguous_and_fuzzer_header(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            for d in ("common", "query", "server"):
                (root / d).mkdir()
            (root / "query" / "dup.hpp").write_text("")
            (root / "server" / "dup.hpp").write_text("")
            (root / "server" / "x.hpp").write_text("")
            (root / "common" / "lex.cpp").write_text(
                '#include <query/dup.hpp>\n'
                '#/*c*/include /*c*/ "server/x.hpp"\n'
                '#incl\\\nude "dup.hpp"\n'
                '#define H "server/x.hpp"\n'
                '#include H\n'
            )
            (root / "query" / "sql_oracle_fuzzer.hpp").write_text(
                '#include "server/x.hpp"\n')
            result = subprocess.run(
                [sys.executable, str(SCRIPT), "--root", directory],
                capture_output=True, text=True, check=False)
            self.assertEqual(result.returncode, 1)
            self.assertIn("common/lex.cpp [common] -> query/dup.hpp", result.stdout)
            self.assertIn("common/lex.cpp [common] -> server/x.hpp", result.stdout)
            self.assertIn("<computed-include:H>", result.stdout)
            self.assertIn("query/sql_oracle_fuzzer.hpp [sql] -> server/x.hpp", result.stdout)

    def test_cloud_and_tools_registered_above_server(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            for d in ("common", "server", "cloud", "tools", "lean", "tlaplus"):
                (root / d).mkdir()
            (root / "common" / "ok.hpp").write_text("")
            (root / "server" / "srv.hpp").write_text("")
            (root / "cloud" / "node.hpp").write_text('#include "server/srv.hpp"\n')
            (root / "tools" / "util.hpp").write_text('#include "cloud/node.hpp"\n')
            # Ignored formal-verification trees do not pollute layering checks.
            (root / "lean" / "ignored.cpp").write_text('#include "tools/util.hpp"\n')
            (root / "tlaplus" / "ignored.cpp").write_text('#include "tools/util.hpp"\n')

            ok = subprocess.run(
                [sys.executable, str(SCRIPT), "--root", directory],
                capture_output=True, text=True, check=False)

            self.assertEqual(ok.returncode, 0, ok.stdout + ok.stderr)

            (root / "server" / "bad.cpp").write_text('#include "cloud/node.hpp"\n')
            (root / "cloud" / "bad.cpp").write_text('#include "tools/util.hpp"\n')

            bad = subprocess.run(
                [sys.executable, str(SCRIPT), "--root", directory],
                capture_output=True, text=True, check=False)

            self.assertEqual(bad.returncode, 1)
            self.assertIn("server/bad.cpp [server] -> cloud/node.hpp [cloud]", bad.stdout)
            self.assertIn("cloud/bad.cpp [cloud] -> tools/util.hpp [tools]", bad.stdout)


if __name__ == "__main__":
    unittest.main()
