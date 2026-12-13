# Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.

from datetime import date
from pathlib import Path
import subprocess
import sys
import tempfile

from adbc_driver_manager import dbapi
import pyarrow as pa


def test_embedded_select(driver: Path, cli: Path) -> None:
    with tempfile.TemporaryDirectory(prefix="tinylamb-adbc-") as workspace:
        database = Path(workspace) / "warehouse.db"
        subprocess.run(
            [cli, database],
            input="""
CREATE TABLE sample (id INT64, label STRING, score FLOAT64, active BOOL,
                     day DATE, payload BYTES);
INSERT INTO sample
SELECT id, IF(MOD(id, 7) = 0, NULL, CONCAT('行', CAST(id AS STRING))),
       id + 0.5, MOD(id, 2) = 0, DATE '2026-12-12', b'abc'
FROM UNNEST(GENERATE_ARRAY(1, 2300)) AS id;
CREATE TABLE unsigned_sample (v UINT64);
INSERT INTO unsigned_sample VALUES (1), (18446744073709551615);
""",
            cwd=workspace,
            check=True,
            encoding="utf-8",
            timeout=30,
        )
        schema = pa.schema(
            [
                ("id", pa.int64()),
                ("label", pa.string()),
                ("score", pa.float64()),
                ("active", pa.bool_()),
                ("day", pa.date32()),
                ("payload", pa.binary()),
            ]
        )
        expected = [
            {
                "id": row_id,
                "label": f"行{row_id}" if row_id % 7 else None,
                "score": row_id + 0.5,
                "active": row_id % 2 == 0,
                "day": date(2026, 12, 12),
                "payload": b"abc",
            }
            for row_id in range(1, 2301)
        ]

        with dbapi.connect(driver=driver, uri=str(database), autocommit=True,
                           db_kwargs={"tinylamb.threads": "2"}) as conn:
            with conn.cursor() as cursor:
                cursor.execute("SELECT * FROM sample ORDER BY id")
                with cursor.fetch_record_batch() as reader:
                    assert reader.schema == schema, reader.schema
                    batches = list(reader)

                assert len(batches) > 1
                assert all(isinstance(batch, pa.RecordBatch) for batch in batches)
                assert pa.Table.from_batches(batches).to_pylist() == expected

                cursor.execute("SELECT * FROM sample WHERE FALSE")
                with cursor.fetch_record_batch() as reader:
                    assert reader.schema == schema, reader.schema
                    assert list(reader) == []

                cursor.execute("SELECT * FROM sample ORDER BY id")
                with cursor.fetch_record_batch() as reader:
                    first_batch = reader.read_next_batch()

                try:
                    cursor.execute("DELETE FROM sample")
                except dbapi.NotSupportedError:
                    pass
                else:
                    raise AssertionError("The read-only driver accepted DELETE")

                try:
                    cursor.execute("SELECT 1 AS one; SELECT 2 AS two")
                except dbapi.NotSupportedError as err:
                    assert "malformed AST" not in str(err), str(err)
                else:
                    raise AssertionError("The driver accepted multi-statement SQL")

                cursor.execute("SELECT COUNT(*) AS count FROM sample")
                assert cursor.fetch_arrow_table().to_pylist() == [{"count": 2300}]

                cursor.execute("SELECT TIMESTAMP_TRUNC('2000-01-02 03:04:05+00', DAY) AS day")
                assert cursor.fetch_arrow_table().to_pylist() == [{"day": "2000-01-02 00:00:00+00"}]

                cursor.execute(
                    "SELECT * FROM (SELECT id AS n, label FROM sample WHERE id = 1) AS s")
                assert cursor.fetch_arrow_table().to_pylist() == [{"n": 1, "label": "行1"}]

                cursor.execute(
                    "SELECT CAST(18446744073709551615 AS UINT64) AS u FROM sample LIMIT 1")
                cast_u64 = cursor.fetch_arrow_table()
                assert cast_u64.schema == pa.schema([("u", pa.uint64())]), cast_u64.schema
                assert cast_u64.to_pylist() == [{"u": 18446744073709551615}]

                cursor.execute("SELECT MAX(v) AS m FROM unsigned_sample")
                max_u64 = cursor.fetch_arrow_table()
                assert max_u64.schema == pa.schema([("m", pa.uint64())]), max_u64.schema
                assert max_u64.to_pylist() == [{"m": 18446744073709551615}]

                # Queries without plan-level column types must infer types from
                # the first batch (or fall back to Arrow null when empty/NULL).
                cursor.execute("SELECT 1 AS one")
                assert cursor.fetch_arrow_table().to_pylist() == [{"one": 1}]

                cursor.execute("SELECT TRUE AS b, DATE '2026-01-02' AS d")
                lit_row = cursor.fetch_arrow_table().to_pylist()
                assert lit_row == [{"b": 1, "d": date(2026, 1, 2)}] or lit_row == [
                    {"b": True, "d": date(2026, 1, 2)}
                ], lit_row

                cursor.execute(
                    "SELECT COUNT(*) AS c FROM sample WHERE id <= 3 GROUP BY id"
                )
                assert cursor.fetch_arrow_table().to_pylist() == [
                    {"c": 1},
                    {"c": 1},
                    {"c": 1},
                ]

                cursor.execute("SELECT NULL AS x")
                null_tbl = cursor.fetch_arrow_table()
                assert null_tbl.schema == pa.schema([("x", pa.null())]), null_tbl.schema
                assert null_tbl.to_pylist() == [{"x": None}]

                cursor.execute("SELECT 1 AS one WHERE FALSE")
                empty_lit = cursor.fetch_arrow_table()
                assert empty_lit.num_rows == 0
                assert empty_lit.schema == pa.schema([("one", pa.null())]), empty_lit.schema

        assert first_batch.to_pylist() == expected[: first_batch.num_rows]
        print(f"Read {len(expected)} rows in batches of {[b.num_rows for b in batches]}")


if __name__ == "__main__":
    test_embedded_select(Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve())
