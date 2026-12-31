"""Spanner Omni (single-server container + PGAdapter) support for 12-suite ADBC benchmarks."""

from __future__ import annotations

import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import time

import adbc_support as adbc

DEFAULT_IMAGE = "us-docker.pkg.dev/spanner-omni/images/spanner-omni:2026.r6.3"
DEFAULT_PGADAPTER_IMAGE = "gcr.io/cloud-spanner-pg-adapter/pgadapter-distroless:latest"
FREE_TIER_MAX_CPUS = 4
ROW_ID_SEQUENCE = "spanner_row_id_seq"
ROW_ID_COLUMN = "spanner_row_id"
DEFAULT_PROJECT = "default"
DEFAULT_INSTANCE = "default"
DEFAULT_DATABASE = "benchdb"
SPANNER_GRPC_ENDPOINT = "localhost:15000"

KIND_TO_PG_TYPE = {
    "I": "bigint",
    "F": "double precision",
    "S": "varchar",
    "D": "date",
}


def validate_free_tier_threads(threads: int, license_file: Path | None = None) -> None:
    if license_file is None and threads > FREE_TIER_MAX_CPUS:
        raise ValueError(
            f"Spanner Omni single-server free tier supports at most {FREE_TIER_MAX_CPUS} "
            f"threads (got --threads {threads}); pass --threads <= {FREE_TIER_MAX_CPUS} "
            "for an apples-to-apples comparison or provide --spanner-omni-license"
        )


def duckdb_type_to_spanner_pg(duck_type: str) -> str:
    normalized = duck_type.strip().upper()
    base = normalized.split("(", 1)[0].strip()
    if base in ("BIGINT", "INTEGER", "INT", "INT4", "INT8", "SMALLINT", "TINYINT",
                "HUGEINT", "UBIGINT", "UINTEGER", "USMALLINT", "UTINYINT"):
        return "bigint"
    if base in ("DOUBLE", "FLOAT", "REAL", "FLOAT4", "FLOAT8"):
        return "double precision"
    if base in ("DECIMAL", "NUMERIC"):
        return "numeric"
    if base in ("BOOLEAN", "BOOL"):
        return "boolean"
    if base == "DATE":
        return "date"
    if base in ("TIMESTAMP", "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE",
                "TIMESTAMP WITHOUT TIME ZONE"):
        return "timestamptz"
    if base in ("VARCHAR", "TEXT", "STRING", "CHAR", "BPCHAR"):
        return "varchar"
    if base in ("BLOB", "BYTEA"):
        return "bytea"
    raise ValueError(f"unsupported DuckDB column type for Spanner Omni: {duck_type!r}")


def create_table_ddl(table_name: str, columns: list[tuple[str, str]]) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", table_name):
        raise ValueError(f"unexpected table name {table_name!r}")
    col_defs = []
    for name, pg_type in columns:
        if not re.fullmatch(r"[A-Za-z][A-Za-z_0-9]*", name):
            raise ValueError(f"unexpected column name {name!r}")
        col_defs.append(f'"{name}" {pg_type}')
    col_defs.append(
        f"{ROW_ID_COLUMN} bigint NOT NULL DEFAULT nextval('{ROW_ID_SEQUENCE}') PRIMARY KEY"
    )
    return f'CREATE TABLE "{table_name}" ({", ".join(col_defs)})'


def adapt_sql_for_spanner_omni(sql: str, suite: str = "") -> str:
    s = sql.strip().rstrip(";")
    if suite == "clickbench":
        s = re.sub(r"\bBYTE_LENGTH\s*\(", "OCTET_LENGTH(", s, flags=re.IGNORECASE)
        s = re.sub(
            r"TIMESTAMP_TRUNC\s*\(\s*([^,]+?)\s*,\s*(?:MINUTE|'MINUTE')\s*\)",
            r"DATE_TRUNC('minute', \1)",
            s,
            flags=re.IGNORECASE,
        )
        if "GROUP BY M" in s and "DATE_TRUNC('minute', EventTime)" in s:
            s = s.replace("GROUP BY M", "GROUP BY DATE_TRUNC('minute', EventTime)")
        s = re.sub(
            r"(\bREGEXP_REPLACE\(Referer,\s*'(?:''|[^'])*',\s*'(?:''|[^'])*')\s*\)",
            lambda m: m.group(1).replace(r"\\", "\\") + ", 'g')",
            s,
            flags=re.IGNORECASE,
        )
    return s


def image_sha256(image: str) -> str | None:
    try:
        out = subprocess.check_output(
            ["docker", "image", "inspect", "--format", "{{.Id}}", image],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
    except (OSError, subprocess.CalledProcessError):
        return None
    if out.startswith("sha256:"):
        out = out.split(":", 1)[1]
    return out or None


def _sql_string(value) -> str:
    return "'" + str(value).replace("'", "''") + "'"


class SpannerOmniEngine:
    """Single-server Spanner Omni container fronted by PGAdapter and ADBC PostgreSQL."""

    name = "spanner_omni"

    def __init__(
        self,
        work: Path,
        pg_port: int,
        *,
        threads: int,
        cpus: list[int] | tuple[int, ...] | None = None,
        memory_mib: int,
        timeout: float = 300.0,
        image: str = DEFAULT_IMAGE,
        pgadapter_image: str = DEFAULT_PGADAPTER_IMAGE,
        license_file: Path | None = None,
        database: str = DEFAULT_DATABASE,
    ):
        validate_free_tier_threads(threads, license_file)
        self.work = Path(work)
        self.pg_port = int(pg_port)
        self.threads = int(threads)
        self.cpus = list(cpus) if cpus is not None else sorted(os.sched_getaffinity(0))[: self.threads]
        self.memory_mib = int(memory_mib)
        self.timeout = float(timeout)
        self.image = image
        self.pgadapter_image = pgadapter_image
        self.license_file = license_file
        self.database = database

        token = f"{os.getpid()}-{secrets.token_hex(4)}"
        self.volume_name = f"tinylamb-spanner-omni-vol-{token}"
        self.omni_container = f"tinylamb-spanner-omni-{token}"
        self.pgadapter_container = f"tinylamb-pgadapter-{token}"
        self.arrow = None
        self.transport = "adbc-spanner_omni-pgwire"
        self._started = False

    def dsn(self) -> str:
        return (
            f"postgresql://127.0.0.1:{self.pg_port}/{self.database}"
            "?sslmode=disable&connect_timeout=10"
        )

    def _psql_conninfo(self) -> str:
        return f"host=127.0.0.1 port={self.pg_port} dbname={self.database} sslmode=disable"

    def _run(self, cmd: list[str], *, check: bool = True, input_file=None, timeout: float | None = None):
        return subprocess.run(
            cmd,
            stdin=input_file,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=check,
            timeout=timeout,
        )

    def _docker_logs(self, container: str) -> str:
        res = subprocess.run(
            ["docker", "logs", "--tail", "40", container],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        return res.stdout.strip()

    def _psql(self, sql: str, *, timeout: float | None = None) -> str:
        res = self._run(
            ["psql", self._psql_conninfo(), "-v", "ON_ERROR_STOP=1", "-q", "-c", sql],
            check=False,
            timeout=timeout,
        )
        if res.returncode != 0:
            raise RuntimeError(f"psql failed ({res.returncode}): {res.stderr.strip() or res.stdout.strip()}")
        return res.stdout

    def open_query_adbc(self):
        client = adbc.postgresql(self.dsn(), engine=self.name, timeout=self.timeout)
        if client is None:
            raise RuntimeError("Spanner Omni requires adbc-driver-postgresql (see requirements-adbc.txt)")
        return client

    def __enter__(self):
        for tool in ("docker", "psql"):
            if shutil.which(tool) is None:
                raise RuntimeError(f"Spanner Omni requires `{tool}` on PATH")
        try:
            self._start_containers()
            self._psql(f"CREATE SEQUENCE {ROW_ID_SEQUENCE} BIT_REVERSED_POSITIVE", timeout=60)
            self.arrow = self.open_query_adbc()
            self.transport = self.arrow.transport
            self._started = True
            return self
        except BaseException:
            self.__exit__(None, None, None)
            raise

    def _start_containers(self) -> None:
        self._run(["docker", "volume", "create", self.volume_name], timeout=30)
        cpuset = ",".join(str(c) for c in self.cpus)
        omni_cmd = [
            "docker", "run", "-d",
            "--name", self.omni_container,
            "--network", "host",
            f"--cpus={self.threads}",
            f"--cpuset-cpus={cpuset}",
            f"--memory={self.memory_mib}m",
            "-v", f"{self.volume_name}:/spanner",
        ]
        server_args = ["start-single-server", "--stop-delay=5s"]
        if self.license_file is not None:
            omni_cmd.extend(["-v", f"{self.license_file.resolve()}:/etc/spanner-license:ro"])
            server_args.extend(["--license-file-path=/etc/spanner-license"])
        omni_cmd.append(self.image)
        omni_cmd.extend(server_args)
        self._run(omni_cmd, timeout=60)

        deadline = time.monotonic() + 90.0
        while time.monotonic() < deadline:
            probe = self._run(
                ["docker", "exec", self.omni_container,
                 "/google/spanner/bin/spanner", "deployment", "describe"],
                check=False,
                timeout=15,
            )
            if probe.returncode == 0:
                break
            time.sleep(0.5)
        else:
            raise RuntimeError(
                f"Spanner Omni failed to start within 90s:\n{self._docker_logs(self.omni_container)}"
            )

        self._run(
            ["docker", "exec", self.omni_container,
             "/google/spanner/bin/spanner", "databases", "create", self.database,
             "--database-dialect", "POSTGRESQL"],
            timeout=120,
        )

        pg_cmd = [
            "docker", "run", "-d",
            "--name", self.pgadapter_container,
            "--network", "host",
            f"--cpuset-cpus={cpuset}",
            self.pgadapter_image,
            "-p", DEFAULT_PROJECT,
            "-i", DEFAULT_INSTANCE,
            "-d", self.database,
            "-e", SPANNER_GRPC_ENDPOINT,
            "-c", "",
            "-r", "usePlainText=true;useVirtualThreads=true",
            "-s", str(self.pg_port),
            "-z", "UTC",
        ]
        self._run(pg_cmd, timeout=60)

        deadline = time.monotonic() + 45.0
        while time.monotonic() < deadline:
            probe = self._run(
                ["psql", self._psql_conninfo(), "-c", "SELECT 1"],
                check=False,
                timeout=10,
            )
            if probe.returncode == 0:
                break
            time.sleep(0.5)
        else:
            raise RuntimeError(
                f"PGAdapter failed to become ready within 45s:\n{self._docker_logs(self.pgadapter_container)}"
            )

    def __exit__(self, *exc):
        if self.arrow is not None:
            try:
                self.arrow.close()
            finally:
                self.arrow = None
        for container in (self.pgadapter_container, self.omni_container):
            subprocess.run(
                ["docker", "rm", "-f", container],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        subprocess.run(
            ["docker", "volume", "rm", "-f", self.volume_name],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self._started = False

    def create_table(self, table) -> None:
        columns = [(col.name, KIND_TO_PG_TYPE[col.kind]) for col in table.columns]
        ddl = create_table_ddl(table.name, columns)
        self._psql(ddl, timeout=120)

    def copy_csv(self, table_name: str, column_names: list[str], csv_path: Path, *, timeout: float = 1800.0) -> None:
        cols = ", ".join(f'"{name}"' for name in column_names)
        # PGAdapter requires PARTITIONED_NON_ATOMIC to exceed Spanner's 80k mutations/txn limit.
        copy_sql = (
            f'COPY "{table_name}" ({cols}) FROM STDIN '
            r"WITH (FORMAT csv, HEADER true, NULL '\N')"
        )
        with Path(csv_path).open("rb") as handle:
            res = subprocess.run(
                [
                    "psql", self._psql_conninfo(),
                    "-v", "ON_ERROR_STOP=1", "-q",
                    "-c", "SET SPANNER.AUTOCOMMIT_DML_MODE = 'PARTITIONED_NON_ATOMIC'",
                    "-c", copy_sql,
                ],
                stdin=handle,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=timeout,
            )
        if res.returncode != 0:
            err = res.stderr.decode("utf-8", errors="replace").strip()
            raise RuntimeError(f"COPY {table_name} failed ({res.returncode}): {err}")

    def load(self, table, csv_path: Path) -> None:
        self.copy_csv(table.name, [col.name for col in table.columns], Path(csv_path))

    def analyze(self) -> None:
        self._psql("ANALYZE", timeout=300)

    def load_core_duckdb(self, duck_path: Path, work: Path, threads: int, memory_mib: int) -> None:
        import duckdb

        with duckdb.connect(
            str(duck_path),
            read_only=True,
            config={
                "threads": str(threads),
                "temp_directory": str(work / "duck-spill"),
                "memory_limit": f"{memory_mib}MiB",
            },
        ) as conn:
            for (table_name,) in conn.execute("SHOW TABLES").fetchall():
                if not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", table_name):
                    raise ValueError(f"unexpected table name {table_name!r}")
                described = conn.execute(f'DESCRIBE "{table_name}"').fetchall()
                columns = [(row[0], duckdb_type_to_spanner_pg(row[1])) for row in described]
                self._psql(create_table_ddl(table_name, columns), timeout=120)
                csv_path = work / f"{table_name}.csv"
                try:
                    conn.execute(
                        f'COPY "{table_name}" TO {_sql_string(csv_path)} '
                        r"(FORMAT CSV, HEADER true, NULL '\N')"
                    )
                    self.copy_csv(table_name, [name for name, _ in columns], csv_path)
                finally:
                    csv_path.unlink(missing_ok=True)
        self.analyze()

    def storage_bytes(self) -> int:
        res = self._run(
            ["docker", "exec", self.omni_container, "du", "-sb", "/spanner/data", "/spanner/ls"],
            check=False,
            timeout=30,
        )
        if res.returncode != 0:
            return 0
        total = 0
        for line in res.stdout.splitlines():
            parts = line.split(None, 1)
            if parts and parts[0].isdigit():
                total += int(parts[0])
        return total
