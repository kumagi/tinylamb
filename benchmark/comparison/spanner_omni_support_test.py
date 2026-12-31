from pathlib import Path
import unittest
from unittest.mock import patch

import spanner_omni_support as spanner_omni


class SpannerOmniSupportTest(unittest.TestCase):
    def test_free_tier_thread_limit(self):
        for threads in (1, 2, 4):
            spanner_omni.validate_free_tier_threads(threads)

        with self.assertRaisesRegex(ValueError, "at most 4 threads"):
            spanner_omni.validate_free_tier_threads(5)

        spanner_omni.validate_free_tier_threads(8, license_file=Path("/tmp/license.txt"))

    def test_duckdb_type_mapping(self):
        self.assertEqual(spanner_omni.duckdb_type_to_spanner_pg("BIGINT"), "bigint")
        self.assertEqual(spanner_omni.duckdb_type_to_spanner_pg("INTEGER"), "bigint")
        self.assertEqual(spanner_omni.duckdb_type_to_spanner_pg("DOUBLE"), "double precision")
        self.assertEqual(spanner_omni.duckdb_type_to_spanner_pg("DECIMAL(15,2)"), "numeric")
        self.assertEqual(spanner_omni.duckdb_type_to_spanner_pg("VARCHAR"), "varchar")
        self.assertEqual(spanner_omni.duckdb_type_to_spanner_pg("DATE"), "date")
        self.assertEqual(spanner_omni.duckdb_type_to_spanner_pg("TIMESTAMP"), "timestamptz")
        self.assertEqual(spanner_omni.duckdb_type_to_spanner_pg("BOOLEAN"), "boolean")
        with self.assertRaises(ValueError):
            spanner_omni.duckdb_type_to_spanner_pg("STRUCT(a INT)")

    def test_create_table_ddl_appends_bit_reversed_pk(self):
        ddl = spanner_omni.create_table_ddl(
            "quotes", [("batch_id", "bigint"), ("sym", "bigint"), ("bid", "bigint")]
        )

        self.assertEqual(
            ddl,
            'CREATE TABLE "quotes" ("batch_id" bigint, "sym" bigint, "bid" bigint, '
            "spanner_row_id bigint NOT NULL DEFAULT nextval('spanner_row_id_seq') PRIMARY KEY)",
        )

    def test_adapt_clickbench_sql(self):
        sql = (
            "SELECT TIMESTAMP_TRUNC(EventTime, MINUTE) AS M, "
            r"BYTE_LENGTH(Referer), REGEXP_REPLACE(Referer, '^https?://(?:www\\.)?([^/]+)/[\\s\\S]*$', '\\1') "
            "FROM hits GROUP BY M;"
        )

        adapted = spanner_omni.adapt_sql_for_spanner_omni(sql, "clickbench")

        self.assertIn("DATE_TRUNC('minute', EventTime)", adapted)
        self.assertIn("OCTET_LENGTH(Referer)", adapted)
        self.assertIn("GROUP BY DATE_TRUNC('minute', EventTime)", adapted)
        self.assertIn(r"REGEXP_REPLACE(Referer, '^https?://(?:www\.)?([^/]+)/[\s\S]*$', '\1', 'g')", adapted)
        self.assertFalse(adapted.endswith(";"))

    def test_image_sha256_strips_prefix(self):
        with patch("spanner_omni_support.subprocess.check_output", return_value="sha256:abcdef0123\n"):
            digest = spanner_omni.image_sha256("example:latest")

        self.assertEqual(digest, "abcdef0123")


if __name__ == "__main__":
    unittest.main()
