# Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.

import ctypes
from datetime import date, datetime, timezone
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
                except dbapi.NotSupportedError as exc:
                    assert getattr(exc, "sqlstate", None) == "0A000", getattr(
                        exc, "sqlstate", None
                    )
                else:
                    raise AssertionError("The read-only driver accepted DELETE")

                cursor.execute(
                    "SELECT NUMERIC '12.34' AS dec_v, "
                    "ARRAY[1, 2] AS arr_v, "
                    "STRUCT(1 AS a, 'x' AS b) AS struct_v"
                )
                assert cursor.fetch_arrow_table().to_pylist() == [
                    {
                        "dec_v": "12.34",
                        "arr_v": "ARRAY<INT64>[1, 2]",
                        "struct_v": '{"a":1,"b":"x"}',
                    }
                ]

                cursor.execute("SELECT COUNT(*) AS count FROM sample")
                assert cursor.fetch_arrow_table().to_pylist() == [{"count": 2300}]

                cursor.execute("SELECT TIMESTAMP_TRUNC('2000-01-02 03:04:05+00', DAY) AS day")
                day_table = cursor.fetch_arrow_table()
                assert day_table.schema.field("day").type == pa.timestamp("ns", tz="UTC")
                assert day_table.to_pylist() == [
                    {"day": datetime(2000, 1, 2, 0, 0, 0, tzinfo=timezone.utc)}
                ]

                cursor.execute(
                    "SELECT * FROM (SELECT id AS n, label FROM sample WHERE id = 1) AS s")
                assert cursor.fetch_arrow_table().to_pylist() == [{"n": 1, "label": "行1"}]

        assert first_batch.to_pylist() == expected[: first_batch.num_rows]
        print(f"Read {len(expected)} rows in batches of {[b.num_rows for b in batches]}")


def test_null_driver_rejected(driver: Path) -> None:
    adbc_status_invalid_argument = 5

    class AdbcError(ctypes.Structure):
        pass

    release_fn = ctypes.CFUNCTYPE(None, ctypes.POINTER(AdbcError))
    AdbcError._fields_ = [
        ("message", ctypes.c_char_p),
        ("vendor_code", ctypes.c_int32),
        ("sqlstate", ctypes.c_char * 5),
        ("release", release_fn),
        ("private_data", ctypes.c_void_p),
        ("private_driver", ctypes.c_void_p),
    ]
    lib = ctypes.CDLL(str(driver))
    init = lib.AdbcDriverInit
    init.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.POINTER(AdbcError)]
    init.restype = ctypes.c_uint8
    err = AdbcError()

    rc_no_err = init(1_000_000, None, None)
    rc_with_err = init(1_000_001, None, ctypes.byref(err))
    msg = err.message.decode("utf-8") if err.message else ""
    if bool(err.release):
        err.release(ctypes.byref(err))

    assert rc_no_err == adbc_status_invalid_argument, rc_no_err
    assert rc_with_err == adbc_status_invalid_argument, rc_with_err
    assert "non-null" in msg, msg


if __name__ == "__main__":
    driver_path = Path(sys.argv[1]).resolve()
    test_null_driver_rejected(driver_path)
    test_embedded_select(driver_path, Path(sys.argv[2]).resolve())
