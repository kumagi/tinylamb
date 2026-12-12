import importlib.util
import os
from pathlib import Path
import tempfile
import unittest
from contextlib import closing
from unittest.mock import patch

import adbc_support
import tpcds


class AdbcSupportTest(unittest.TestCase):
    def test_native_mode_does_not_open_a_driver(self):
        with patch.dict(os.environ, {"TINYLAMB_BENCH_QUERY_DRIVER": "native"}):
            def unexpected(_):
                self.fail("the connection factory was called")

            self.assertIsNone(adbc_support.open_adbc("adbc-test", unexpected))

    @unittest.skipUnless(all(importlib.util.find_spec(package) for package in
                             ("duckdb", "pyarrow", "adbc_driver_manager")),
                         "DuckDB and ADBC are required")
    def test_duckdb_drains_batches_then_converts_rows_by_position(self):
        import duckdb

        with tempfile.TemporaryDirectory() as workspace:
            database = Path(workspace) / "sample.duckdb"
            with duckdb.connect(str(database)) as connection:
                connection.execute("CREATE TABLE sample AS SELECT i FROM range(100000) AS s(i)")

            with patch.dict(os.environ, {"TINYLAMB_BENCH_QUERY_DRIVER": "adbc"}):
                with closing(adbc_support.duckdb(database, threads=1, read_only=True)) as client:
                    elapsed, rows, schema = client.sample(
                        "SELECT i AS n, NULLIF(i, 0) AS n FROM sample ORDER BY i")
                    self.assertGreater(elapsed, 0)
                    self.assertEqual(client.transport, "adbc-duckdb")
                    self.assertEqual(schema.names, ["n", "n"])
                    self.assertEqual(len(rows), 100000)
                    self.assertEqual(rows[0], (0, None))
                    self.assertEqual(rows[-1], (99999, 99999))
                    elapsed, count = client.drain("SELECT i FROM sample")
                    self.assertGreater(elapsed, 0)
                    self.assertEqual(count, 100000)
                    empty = tpcds.arrow_response(client, "SELECT i FROM sample WHERE FALSE")
                    self.assertEqual(empty["rows"], [])
                    with self.assertRaisesRegex(Exception, "missing_table"):
                        client.sample("SELECT * FROM missing_table")
                    self.assertEqual(client.sample("SELECT COUNT(*) FROM sample")[1], [(100000,)])

    @unittest.skipUnless(all(importlib.util.find_spec(package) for package in
                             ("pyarrow", "adbc_driver_manager")), "ADBC is required")
    def test_missing_driver_falls_back_only_in_auto_mode(self):
        driver_name = "nonexistent-tinylamb-benchmark-driver-for-tests"
        with patch.dict(os.environ, {"TINYLAMB_BENCH_QUERY_DRIVER": "auto"}):
            self.assertIsNone(adbc_support.named(driver_name, "invalid:"))
        with patch.dict(os.environ, {"TINYLAMB_BENCH_QUERY_DRIVER": "adbc"}):
            with self.assertRaisesRegex(Exception, "Could not load"):
                adbc_support.named(driver_name, "invalid:")

    @unittest.skipUnless(all(importlib.util.find_spec(package) for package in
                             ("duckdb", "pyarrow", "adbc_driver_manager")),
                         "DuckDB and ADBC are required")
    def test_duckdb_cloned_reader_sees_each_committed_write(self):
        with tempfile.TemporaryDirectory() as workspace:
            database = Path(workspace) / "mixed.duckdb"
            with patch.dict(os.environ, {"TINYLAMB_BENCH_QUERY_DRIVER": "adbc"}):
                with closing(adbc_support.duckdb(database, threads=1)) as writer:
                    writer.command("CREATE TABLE sample (i INT)")
                    with closing(writer.clone()) as reader:
                        self.assertEqual(reader.sample("SELECT i FROM sample")[1], [])
                        writer.command("INSERT INTO sample VALUES (2)")
                        self.assertEqual(reader.sample("SELECT i FROM sample")[1], [(2,)])


if __name__ == "__main__":
    unittest.main()
