"""Offline checks for the generated SQL, dataset semantics and reference results."""
import bz2
import sqlite3
import tempfile
import unittest
from pathlib import Path

import cloud_bi_bench as bench


class CloudBIQueriesTest(unittest.TestCase):
    def check_fixture(self, fixture):
        tables, cases = fixture
        conn = sqlite3.connect(":memory:")
        try:
            for schema, rows in tables:
                cols = ", ".join(c.name + (" TEXT" if c.kind == "S" else " INTEGER")
                                 for c in schema.columns)
                conn.execute(f"CREATE TABLE {schema.name} ({cols})")
                slots = ", ".join("?" for _ in schema.columns)
                conn.executemany(f"INSERT INTO {schema.name} VALUES ({slots})", rows)
            for name, sql, expected in cases:
                with self.subTest(case=name):
                    bench.validate(conn.execute(sql).fetchall(), expected)
        finally:
            conn.close()

    def test_iceberg_delete_shapes(self):
        tables, cases = bench.iceberg_fixture()
        self.check_fixture((tables, cases))
        counts = {name: expected[0][0] for name, _, expected in cases}
        self.assertEqual(counts["position"], 96 * 45)  # 3 live target positions per file
        self.assertLess(counts["equality"], counts["base"])
        self.assertGreater(counts["both / part 0"], 0)

    def test_branch_factorization_including_join_free_and_join_only_shapes(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "trace.csv"
            for freq in ("0", "1", "0.125"):
                path.write_text(f"join\n{freq}\n")
                with self.subTest(join_fraction=freq):
                    self.check_fixture(bench.pbench_fixture(path))

    def test_mlb_duplicate_group_key_and_nullable_extrema(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "MLB.csv.bz2"
            with bz2.open(path, "wt") as data:
                for pos in ("Center Fielder", "Center Fielder", "Pitcher"):
                    row = ["null"] * 40
                    row[28], row[30], row[37], row[12] = "PCL", pos, "2015", "-0.125"
                    data.write("|".join(row) + "\n")
            tables, cases = bench.mlb_fixture(path)
            self.check_fixture((tables, cases))
            result = next(values for name, _, values in cases if name == "MLB Q108")
            self.assertEqual(result[0][:6], (None, None, None, None, -125, -125))

    def test_mlb_no_matching_q108_group(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "MLB.csv.bz2"
            row = ["null"] * 40
            row[28], row[30], row[37] = "IL", "Pitcher", "2015"
            path.write_bytes(bz2.compress(("|".join(row) + "\n").encode()))
            self.check_fixture(bench.mlb_fixture(path))

    def test_validate_distinguishes_null_and_text(self):
        with self.assertRaises(ValueError):
            bench.validate([(None,)], [("None",)])

    def test_validate_measurements_complete(self):
        with self.assertRaises(ValueError):
            bench.validate_measurements_complete({"complete": False, "records": []})
        with self.assertRaises(ValueError):
            bench.validate_measurements_complete({
                "complete": False, "error": "FileNotFoundError: missing",
                "records": [{"suite": "PBench"}],
            })
        with self.assertRaises(ValueError):
            bench.validate_measurements_complete({
                "complete": True, "engines_requested": ["tinylamb", "duckdb"],
                "engines_completed": ["tinylamb"], "records": [{"suite": "PBench"}],
            })
        with self.assertRaises(ValueError):
            bench.validate_measurements_complete({"complete": True, "records": []})
        bench.validate_measurements_complete({
            "complete": True,
            "engines_requested": ["tinylamb"],
            "engines_completed": ["tinylamb"],
            "records": [{"suite": "PBench"}],
        })
        # Missing `complete` key or `engines_requested` must be rejected.
        with self.assertRaises(ValueError):
            bench.validate_measurements_complete({"records": [{"suite": "PBench"}]})
        # Committed report measurements.json must pass --plot-only validation.
        import json
        committed = Path(__file__).parent / "reports" / "cloud-bi" / "measurements.json"
        if committed.exists():
            bench.validate_measurements_complete(json.loads(committed.read_text()))

    def test_duplicate_engines_rejected_in_run_and_cli(self):
        import argparse
        import io
        import sys
        from unittest import mock

        with tempfile.TemporaryDirectory() as tmp:
            args = argparse.Namespace(
                cache=Path(tmp) / "cache",
                output=Path(tmp) / "out",
                engines=["tinylamb", "tinylamb"],
                server=Path("build/tinylamb_server"),
                clickhouse_binary=None,
                threads=1,
                repeats=1,
                plot_only=False,
            )
            with self.assertRaisesRegex(ValueError, "duplicate engine"):
                bench.run(args)
            self.assertFalse((args.output / "measurements.json").exists())

            argv = [
                "cloud_bi_bench.py",
                "--output", str(Path(tmp) / "out2"),
                "--engines", "tinylamb", "tinylamb",
            ]
            with mock.patch.object(sys, "argv", argv), mock.patch("sys.stderr", io.StringIO()):
                with self.assertRaises(SystemExit) as ctx:
                    bench.main()
                self.assertEqual(ctx.exception.code, 2)

    def test_native_fixture_does_not_cache_bad_blob_and_retries(self):
        import hashlib
        import io
        import json
        import urllib.request

        good_blob = b"PAR1good-parquet-payload"
        bad_blob = b"PAR1truncated"
        good_sha = hashlib.sha1(f"blob {len(good_blob)}\0".encode() + good_blob).hexdigest()
        blob_rel = bench.ICE_PREFIX + "data/sample.parquet"
        tree_payload = json.dumps({
            "sha": bench.ICE_REV,
            "truncated": False,
            "tree": [{"type": "blob", "path": blob_rel, "sha": good_sha}],
        }).encode()

        calls = {"tree": 0, "blob": 0}

        class FakeResp(io.BytesIO):
            def __enter__(self):
                return self
            def __exit__(self, *args):
                self.close()
                return False

        def fake_urlopen(url, timeout=None):
            if "git/trees/" in url:
                calls["tree"] += 1
                return FakeResp(tree_payload)
            calls["blob"] += 1
            return FakeResp(bad_blob if calls["blob"] == 1 else good_blob)

        with tempfile.TemporaryDirectory() as tmp:
            cache = Path(tmp)
            original = urllib.request.urlopen
            urllib.request.urlopen = fake_urlopen
            try:
                with self.assertRaisesRegex(ValueError, "bad fixture blob"):
                    bench.native_fixture(cache)
                target_file = cache / "native-iceberg" / blob_rel
                self.assertFalse(target_file.exists())

                base = bench.native_fixture(cache)
                self.assertEqual(calls["tree"], 1)
                self.assertEqual(calls["blob"], 2)
                self.assertEqual((base / "data" / "sample.parquet").read_bytes(), good_blob)
            finally:
                urllib.request.urlopen = original


if __name__ == "__main__":
    unittest.main()
