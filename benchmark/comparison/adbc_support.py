"""ADBC transport for read queries in the cross-engine benchmarks."""

from contextlib import suppress
from decimal import Decimal
from pathlib import Path
import os
import sys
import threading
import time
from urllib.parse import urlencode


def mode():
    value = os.getenv("TINYLAMB_BENCH_QUERY_DRIVER", "auto")
    if value not in ("auto", "adbc", "native"):
        raise ValueError("TINYLAMB_BENCH_QUERY_DRIVER must be auto, adbc, or native")
    return value


def unavailable(message):
    if mode() == "adbc":
        raise RuntimeError(message)
    return None


def manager():
    if mode() == "native":
        return None
    try:
        import pyarrow  # noqa: F401
        from adbc_driver_manager import dbapi
    except ModuleNotFoundError as exc:
        if exc.name not in ("pyarrow", "adbc_driver_manager"):
            raise
        return unavailable("Install benchmark/comparison/requirements-adbc.txt")
    return dbapi


def open_adbc(transport, connect, timeout=None):
    dbapi = manager()
    if dbapi is None:
        return None
    try:
        connection = connect(dbapi)
    except dbapi.Error as exc:
        # The driver manager reports missing drivers as NOT_FOUND. Errors from
        # a loaded driver (including connection/authentication) must surface.
        if exc.status_code.name == "NOT_FOUND" and "[Driver Manager] Could not load" in str(exc):
            if mode() == "auto":
                return None
        raise
    return AdbcClient(connection, transport, timeout)


class AdbcClient:
    def __init__(self, connection, transport, timeout=None):
        self.connection, self.transport, self.timeout = connection, transport, timeout

    def command(self, sql):
        with self.connection.cursor() as cursor:
            cursor.executemany(sql, None)

    def clone(self):
        connection = self.connection.adbc_clone()
        try:
            connection.adbc_connection.set_autocommit(True)
        except BaseException:
            connection.close()
            raise
        return AdbcClient(connection, self.transport, self.timeout)

    def _read(self, sql, consume):
        with self.connection.cursor() as cursor:
            timer = None
            expired = threading.Event()

            def cancel():
                expired.set()
                with suppress(Exception):
                    cursor.adbc_cancel()

            if self.timeout and self.timeout > 0:
                timer = threading.Timer(self.timeout, cancel)
                timer.daemon = True
                timer.start()
            try:
                start = time.perf_counter_ns()
                cursor.execute(sql)
                with cursor.fetch_record_batch() as reader:
                    schema = reader.schema
                    result = consume(reader)
                elapsed = (time.perf_counter_ns() - start) / 1e6
            except Exception as exc:
                if expired.is_set():
                    raise TimeoutError(f"query exceeded {self.timeout}s") from exc
                raise
            finally:
                if timer is not None:
                    timer.cancel()
                    timer.join()
            if expired.is_set():
                raise TimeoutError(f"query exceeded {self.timeout}s")
        return elapsed, result, schema

    def drain(self, sql):
        """Measure through Arrow EOF, retaining only the number of rows."""
        elapsed, count, _ = self._read(sql, lambda reader: sum(batch.num_rows for batch in reader))
        return elapsed, count

    def sample(self, sql):
        elapsed, batches, schema = self._read(sql, list)
        # Convert each column by position. Arrow permits duplicate column names.
        rows = [row for batch in batches
                for row in zip(*(column.to_pylist() for column in batch.columns))]
        if schema is not None:
            numeric = {i for i, field in enumerate(schema)
                       if (field.metadata or {}).get(b"ADBC:postgresql:typname") == b"numeric"}
            if numeric:
                rows = [tuple(Decimal(value) if i in numeric and isinstance(value, str) else value
                              for i, value in enumerate(row)) for row in rows]
        return elapsed, rows, schema

    def close(self):
        self.connection.close()


def duckdb(database, *, threads, read_only=False, timezone=None, timeout=None):
    def connect(dbapi):
        import _duckdb
        return dbapi.connect(
            driver=_duckdb.__file__, entrypoint="duckdb_adbc_init", autocommit=True,
            db_kwargs={"path": str(database), "threads": str(threads),
                       "access_mode": "read_only" if read_only else "read_write"})

    client = open_adbc("adbc-duckdb", connect, timeout)
    if client is not None and timezone is not None:
        try:
            client.command(f"SET TimeZone='{timezone}'")
        except BaseException:
            client.close()
            raise
    return client


def named(driver, uri, timeout=None):
    return open_adbc("adbc-" + driver, lambda dbapi: dbapi.connect(
        driver=driver, uri=uri, autocommit=True), timeout)


def postgresql(dsn, *, engine="postgresql", timeout=None):
    def connect(dbapi):
        from adbc_driver_postgresql import dbapi as pg
        options = {}
        if engine != "postgresql":
            options = {"adbc.postgresql.type_resolver_mode": "builtin",
                       "adbc.postgresql.use_copy": "false"}
        return pg.connect(dsn, db_kwargs=options, autocommit=True)

    try:
        transport = "adbc-postgresql" if engine == "postgresql" else f"adbc-{engine}-pgwire"
        return open_adbc(transport, connect, timeout)
    except ModuleNotFoundError as exc:
        if exc.name != "adbc_driver_postgresql":
            raise
        return unavailable("Install adbc-driver-postgresql from requirements-adbc.txt")


def clickhouse(url, database, timeout, **settings):
    uri = url.rstrip("/") + "/?" + urlencode({"database": database, **settings})
    return named("clickhouse", uri, timeout)


def embedded_library(binary):
    if manager() is None:
        return None
    configured = os.getenv("TINYLAMB_BENCH_ADBC_LIBRARY")
    suffix = ".dylib" if sys.platform == "darwin" else ".so"
    driver = Path(configured).resolve() if configured else (
        binary.resolve().parent / ("libadbc_driver_tinylamb" + suffix))
    if not driver.is_file():
        if configured:
            raise FileNotFoundError(driver)
        return unavailable("Build adbc_driver_tinylamb or set TINYLAMB_BENCH_ADBC_LIBRARY")
    return driver


def embedded(driver, database, threads):
    return open_adbc("adbc-tinylamb-embedded", lambda dbapi: dbapi.connect(
        driver=driver, uri=str(database), db_kwargs={"tinylamb.threads": str(threads)},
        autocommit=True))
