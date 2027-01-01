#!/usr/bin/env python3
"""Run the 12-suite ADBC benchmark against DuckDB."""

import argparse
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
import importlib.util
import json
import math
import multiprocessing
import os
from pathlib import Path
import pickle
import platform
import re
import socket
import statistics
import struct
import subprocess
from tempfile import TemporaryDirectory
import time

import adbc_support as adbc
import analytics_bench as analytics
import clickbench
import cloud_bi_bench as cloud
from run import file_sha256
import spanner_omni_support as spanner_omni
import suite_metrics
import tpcds
import workloads
from reports.lakeserve import run_lakeserve_12suites as lakeserve

ENGINES = ("duckdb", "tinylamb", "clickhouse", "lakeserve")
ALL_ENGINES = (*ENGINES, "spanner_omni")
CORE_SUITES = {"tpch": 22, "tpcds": 99, "clickbench": 43}
BI_SUITES = ("costbench", "pbench", "iceberg", "public_bi")
SUITES = (*CORE_SUITES, *analytics.ALL_FAMILIES, *BI_SUITES)
DEFAULT_MEMORY_MIB = 24 * 1024
CANCEL_GRACE_SECONDS = 5.0
NO_REFERENCE = "DuckDB reference unavailable"


def ports(count):
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(count)]
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]


def require_adbc(client, name):
    if client is None or not client.transport.startswith("adbc-"):
        raise RuntimeError(f"{name} requires an ADBC driver")
    return client


def sql_string(value):
    return "'" + str(value).replace("'", "''") + "'"


@dataclass(frozen=True)
class CoreFixture:
    tiny: Path
    duck: Path
    click: Path
    queries: dict

    def check(self, engines=ENGINES):
        paths = {"tinylamb": Path(str(self.tiny) + ".db"), "duckdb": self.duck,
                 "clickhouse": self.click}
        for name in engines:
            if name not in paths:
                continue
            path = paths[name]
            if not path.exists():
                raise FileNotFoundError(path)

    def sql(self, engine, suite, query):
        source = self.queries["duckdb" if engine in ("lakeserve", "spanner_omni") else engine]
        sql = (source / (query + ".sql")).read_text().strip()
        if suite == "clickbench" and engine == "tinylamb":
            # Old fixtures predate the quoted unit needed in grouped queries.
            sql = re.sub(r"(TIMESTAMP_TRUNC\([^,]+,\s*)(MINUTE)(\s*\))",
                         r"\1'\2'\3", sql, flags=re.IGNORECASE)
        elif suite == "clickbench" and engine == "duckdb":
            sql = clickbench.duckdb_sql(sql)
        elif suite == "tpcds" and engine == "clickhouse" and query in ("q36", "q66"):
            # These prepared queries use aggregate aliases equal to input
            # column names. Resolve the input reference within the aggregate.
            sql = sql.rstrip(";") + " SETTINGS prefer_column_name_to_alias = 1"
        elif engine == "lakeserve":
            if suite == "clickbench":
                sql = (self.queries["tinylamb"] / (query + ".sql")).read_text()
            if suite == "tpcds" and query == "q83":
                # DuckDB uses floating division here. Spark's DECIMAL
                # division rounds the reported averages to six places.
                sql = re.sub(r"\b(1\.0000|3\.0+)\b", r"CAST(\1 AS DOUBLE)", sql)
            sql = lakeserve.adapt_sql_for_lakeserve(sql, suite, pgwire=True)
        elif engine == "spanner_omni":
            if suite == "clickbench":
                sql = (self.queries["tinylamb"] / (query + ".sql")).read_text()
            sql = spanner_omni.adapt_sql_for_spanner_omni(sql, suite)
        return sql


def core_fixture(base, suite, scale, clickbench_sf100, dataset_root=None):
    if dataset_root is not None:
        root = dataset_root / suite / f"{scale:g}"
        return CoreFixture(root / "native/tinylamb", root / "reference.duckdb",
                           root / "ch-server", {
                               "tinylamb": root / "tinylamb",
                               "duckdb": root / ("clickhouse" if suite == "clickbench" else "duckdb"),
                               "clickhouse": root / "clickhouse",
                           })
    tag = lakeserve.sf_tag(scale)
    sources = base / "fixtures" / suite
    if suite == "clickbench":
        root = sources if scale == 100 else base / "sf_scaling_12/clickbench" / tag
        tiny_name = "native" if scale == 100 else "tinylamb"
        click = clickbench_sf100 if scale == 100 else root / "ch-server"
        queries = {"tinylamb": sources / "queries-tinylamb/tinylamb",
                   "duckdb": sources / "queries-clickhouse/clickhouse",
                   "clickhouse": sources / "queries-clickhouse/clickhouse"}
    else:
        tiny_name = "native" if suite == "tpch" else "tinylamb"
        if scale < 10:
            root = base / "sf_scaling" / tag / suite
            click = base / "sf_scaling_12/tpc" / suite / tag / "ch-server"
        else:
            root = sources if scale == 10 else base / tag / suite
            click = root / "ch-server"
        queries = ({name: sources / "queries" / name for name in ENGINES[:3]}
                   if suite == "tpch" else
                   {"tinylamb": sources / "queries-tinylamb/tinylamb",
                    "duckdb": sources / "queries-duckdb/duckdb",
                    "clickhouse": sources / "queries-clickhouse"})
    duck = root / "reference.duckdb"
    if scale == 10 and suite == "tpch" and not duck.exists():
        duck = base / "sf_scaling/sf10/tpch/reference.duckdb"
    data = click / "data"
    return CoreFixture(root / "tlcs" / tiny_name, duck, data if data.is_dir() else click, queries)


class LakeEngine:
    name = "lakeserve"

    def __init__(self, server, work, args):
        self.server, self.work, self.args = server, work, args
        self.arrow = require_adbc(server.arrow, self.name)
        self.transport = self.arrow.transport
        self.arrow.timeout = args.timeout

    def open_query_adbc(self):
        client = require_adbc(self.server.open_query_adbc(), self.name)
        client.timeout = self.arrow.timeout
        return client

    def create_table(self, table):
        types = {"I": "BIGINT", "F": "DOUBLE", "S": "STRING", "D": "DATE"}
        columns = ", ".join(f"{col.name} {types[col.kind]}" for col in table.columns)
        self.server.query(f"CREATE TABLE {table.name} ({columns})")

    def load(self, table, csv):
        import duckdb
        parquet = self.work / f"{table.name}.parquet"
        try:
            with duckdb.connect(config={"threads": str(self.args.threads),
                                        "memory_limit": f"{self.args.memory_mib}MiB"}) as conn:
                conn.execute(table.ddl("duckdb"))
                conn.execute(f"COPY {table.name} FROM {sql_string(csv)} (FORMAT CSV, HEADER, NULL '\\N')")
                conn.execute(f"COPY {table.name} TO {sql_string(parquet)} (FORMAT PARQUET)")
            self.server.query(f"INSERT INTO {table.name} SELECT * FROM {sql_string(parquet)}",
                              timeout=1800)
        finally:
            parquet.unlink(missing_ok=True)


@contextmanager
def server_engine(name, suite, args, work, snapshot=None):
    with ExitStack() as stack:
        if name == "lakeserve":
            http, spark, pg = ports(3)
            server = stack.enter_context(lakeserve.LakeserveServer(
                work / "lakeserve", http, spark, pg_port=pg, binary=args.lakeserve,
                threads=args.threads, memory_bytes=args.memory_mib << 20))
            yield LakeEngine(server, work, args)
            return
        if name == "spanner_omni":
            pg, = ports(1)
            cpus = sorted(os.sched_getaffinity(0))[:args.threads]
            engine = stack.enter_context(spanner_omni.SpannerOmniEngine(
                work / "spanner_omni", pg, threads=args.threads, cpus=cpus,
                memory_mib=args.memory_mib, timeout=args.timeout,
                image=args.spanner_omni_image, pgadapter_image=args.pgadapter_image,
                license_file=args.spanner_omni_license))
            yield engine
            return
        cfg = analytics.build_parser().parse_args([])
        cfg.threads = cfg.read_workers = args.threads
        cfg.timeout = args.timeout
        cfg.server = args.tinylamb_server
        cfg.clickhouse_binary = args.clickhouse
        cfg.clickhouse_http_port, cfg.clickhouse_native_port, cfg.tinylamb_port = ports(3)
        cfg.clickhouse_url = f"http://127.0.0.1:{cfg.clickhouse_http_port}"
        cfg.clickhouse_database = suite if snapshot else "benchmark"
        cfg.clickhouse_adbc_settings = {"max_memory_usage": args.memory_mib << 20}
        if suite == "tpcds":
            # SQL ROLLUP fills absent dimension keys with NULL.
            cfg.clickhouse_adbc_settings["group_by_use_nulls"] = 1
        if snapshot:
            root = work / "clickhouse"
            root.mkdir()
            # Start on a private copy so background tasks cannot change the
            # original ClickHouse fixture. Reflink where the filesystem allows.
            subprocess.run(["cp", "-a", "--reflink=auto", snapshot, root / "data"], check=True)
        engine = analytics.make_engine(name, cfg, work)
        stack.callback(engine.close)
        engine.available()
        if snapshot is None:
            engine.setup()
        engine.prepare_queries()
        require_adbc(engine.arrow, name)
        if name == "duckdb":
            configure_duck(engine.arrow, work, args.memory_mib)
        elif name == "clickhouse":
            engine._request("SYSTEM STOP MERGES")
        yield engine


class DuckOracle:
    sql_dialect = "duckdb"

    def __init__(self, fixture, args, work):
        self.fixture, self.args, self.work = fixture, args, work

    def query(self, sql):
        with closing(open_duck(self.fixture, self.args, self.work)) as client:
            return tpcds.arrow_response(client, sql, tpcds.duckdb_column_type)


def configure_duck(client, work, memory_mib):
    client.command(f"SET memory_limit='{memory_mib}MiB'")
    client.command(f"SET temp_directory={sql_string(work / 'duck-spill')}")


def open_duck(fixture, args, work):
    client = require_adbc(adbc.duckdb(fixture.duck, threads=args.threads, read_only=True,
                                     timezone="UTC", timeout=args.timeout), "duckdb")
    try:
        configure_duck(client, work, args.memory_mib)
    except BaseException:
        client.close()
        raise
    return client


def load_core_lake(engine, fixture, work, args):
    # Export one table at a time so the full-size run can reuse scratch space.
    import duckdb
    with duckdb.connect(str(fixture.duck), read_only=True,
                        config={"threads": str(args.threads),
                                "temp_directory": str(work / "duck-spill"),
                                "memory_limit": f"{args.memory_mib}MiB"}) as conn:
        for (table,) in conn.execute("SHOW TABLES").fetchall():
            if not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", table):
                raise ValueError(f"unexpected table name {table!r}")
            parquet = work / f"{table}.parquet"
            try:
                conn.execute(f'COPY "{table}" TO {sql_string(parquet)} (FORMAT PARQUET)')
                engine.server.query(f"CREATE TABLE {table} AS SELECT * FROM {sql_string(parquet)}",
                                    timeout=1800)
            finally:
                parquet.unlink(missing_ok=True)


_WAL_TAIL_MAGIC = 0x544C4632
_WAL_TAIL_SLOT_STRUCT = struct.Struct(">IQQQI")
_WAL_TAIL_BYTES = 64


def tiny_wal_logical_size(path):
    size = path.stat().st_size
    if size < _WAL_TAIL_BYTES:
        return size
    data_limit = size - _WAL_TAIL_BYTES
    with path.open("rb") as handle:
        handle.seek(data_limit)
        tail = handle.read(_WAL_TAIL_BYTES)
    if len(tail) != _WAL_TAIL_BYTES:
        return size
    best = None
    for offset in (0, _WAL_TAIL_SLOT_STRUCT.size):
        magic, _idx, gen, end, _crc = _WAL_TAIL_SLOT_STRUCT.unpack_from(tail, offset)
        if magic == _WAL_TAIL_MAGIC and end <= data_limit:
            if best is None or gen >= best[0]:
                best = (gen, end)
    return best[1] if best is not None else size


def tiny_storage(prefix, *, wal=False):
    total = sum(path.stat().st_size for pattern in (prefix.name + ".db", prefix.name + ".db.*")
                for path in prefix.parent.glob(pattern) if path.is_file())
    if wal:
        for pattern in (prefix.name + ".log", prefix.name + ".log.*"):
            for path in prefix.parent.glob(pattern):
                if path.is_file():
                    total += tiny_wal_logical_size(path)
    return total


def storage_bytes(engine, work):
    if engine.name == "tinylamb":
        return tiny_storage(work / "tinylamb", wal=True)
    if engine.name == "duckdb":
        engine.arrow.command("CHECKPOINT")
        return engine.path.stat().st_size
    if engine.name == "clickhouse":
        return lakeserve.dir_size_bytes(engine.root / "data" / "store")
    if engine.name == "spanner_omni":
        return engine.storage_bytes()
    return engine.server.warehouse_bytes()


@contextmanager
def core_reader(name, suite, fixture, args, work, sizes):
    with ExitStack() as stack:
        if name == "duckdb":
            client = stack.enter_context(closing(open_duck(fixture, args, work)))
            sizes[name] = fixture.duck.stat().st_size
        elif name == "tinylamb":
            client = stack.enter_context(closing(require_adbc(
                adbc.embedded(args.tinylamb_adbc_library, fixture.tiny, args.threads), name)))
            client.timeout = args.timeout
            sizes[name] = tiny_storage(fixture.tiny)
        else:
            engine = stack.enter_context(server_engine(
                name, suite, args, work, fixture.click if name == "clickhouse" else None))
            client = engine.arrow
            client.timeout = args.timeout
            if name == "lakeserve":
                load_core_lake(engine, fixture, work, args)
            elif name == "spanner_omni":
                engine.load_core_duckdb(fixture.duck, work, args.threads, args.memory_mib)
            sizes[name] = storage_bytes(engine, work)
            if name == "clickhouse" and suite == "clickbench":
                # The ClickBench adapter resolves DateTime columns exported
                # as UInt32 and keeps DESCRIBE outside the sample timer.
                click = stack.enter_context(closing(clickbench.ClickHouse(
                    engine.url, engine.database, args.threads, args.timeout,
                    adbc_settings=engine.adbc_settings)))
                yield click.transport, click.query
                return
        metadata = tpcds.duckdb_column_type if suite == "clickbench" and name == "duckdb" else None
        yield client.transport, lambda sql: tpcds.arrow_response(client, sql, metadata)


def log_trial(output, suite, scale, name, event, **fields):
    # Keep the log outside the worker's temporary directory. A .jsonl file
    # never satisfies --resume's check for an atomically completed .json group.
    path = group_path(output, suite, scale).with_suffix(".jsonl")
    entry = dict(time_ns=time.time_ns(), suite=suite, scale=scale, engine=name,
                 event=event, **fields)
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(entry, allow_nan=False) + "\n")


def process_storage_io():
    # Linux accounts all threads and waited-for children, across all files.
    try:
        lines = Path("/proc/self/io").read_text(encoding="ascii").splitlines()
        counters = {}
        for line in lines:
            key, _, value = line.partition(":")
            if key in ("read_bytes", "write_bytes") and value.strip().isdigit():
                counters[key] = int(value)
        return counters
    except (OSError, ValueError):
        return {}


def available_bytes(path):
    try:
        stat = os.statvfs(path)
        return stat.f_bavail * stat.f_frsize
    except (AttributeError, OSError):
        return None


def timed_reads(suite, scale, name, transport, queries, sample, answers, compare, repeats, output,
                *, watchdog=None):
    """Use one untimed warmup, then validate every measured Arrow result."""
    records = []
    for query, sql in queries:
        record = dict(suite=suite, scale=scale, engine=name, query=query, sql=sql,
                      transport=transport, samples_ms=[])
        first = None
        for i in range(repeats + 1):
            diagnostics = {}
            if transport == "adbc-tinylamb-embedded":
                # main sets both TinyLamb temp directory variables to output.
                io = dict(trial=i, pid=os.getpid(), start_ns=time.time_ns(), spill_dir=str(output),
                          spill_available_before=available_bytes(output))
                record.setdefault("trial_io", []).append(io)
                diagnostics["io"] = io
            log_trial(output, suite, scale, name, "start", query=query, trial=i, **diagnostics)
            if watchdog is not None:
                watchdog.send(("start", record, i, time.monotonic()))
            if diagnostics:
                before = process_storage_io()
            start = time.monotonic()
            try:
                try:
                    answer = sample(sql)
                finally:
                    if diagnostics:
                        after = process_storage_io()
                        for key in ("read_bytes", "write_bytes"):
                            valid = key in before and key in after and after[key] >= before[key]
                            io["process_" + key] = after[key] - before[key] if valid else None
                        io["spill_available_after"] = available_bytes(output)
                    if watchdog is not None:
                        watchdog.send(None)
                        # Do not publish, log, or start another trial until the
                        # parent has disarmed this deadline.
                        watchdog.recv()
                if "error" in answer:
                    raise RuntimeError(answer["error"])
                reference = answers.get(query, first)
                if reference is not None:
                    mismatch = compare(answer, reference, query)
                    if mismatch:
                        record.setdefault("validation_error", mismatch)
                if first is None:
                    if name != "duckdb" and query not in answers:
                        record["validation_error"] = NO_REFERENCE
                    first = answer
                    if name == "duckdb":
                        answers[query] = answer
                    record["rows"] = len(answer["rows"])
                    record["warmup_ms"] = answer["ms"]
                else:
                    record["samples_ms"].append(answer["ms"])
            except Exception as exc:
                record["error"] = f"{type(exc).__name__}: {exc}"
                record["failed_trial"] = i
                record["timed_out"] = isinstance(exc, TimeoutError)
                # ADBC cancellation can wrap the driver error in TimeoutError.
                state = getattr(exc, "sqlstate", None) or getattr(exc.__cause__, "sqlstate", None)
                record["sqlstate"] = state if isinstance(state, str) else None
                record["failed_elapsed_ms"] = (time.monotonic() - start) * 1000
                break
            log_trial(output, suite, scale, name, "sample", query=query, trial=i,
                      ms=answer["ms"], rows=len(answer["rows"]),
                      validation_error=record.get("validation_error"), **diagnostics)
        else:
            record["median_ms"] = statistics.median(record["samples_ms"])
        log_trial(output, suite, scale, name, "result", query=query, record=record)
        records.append(record)
        outcome = record.get("error") or record.get("validation_error") or f"{record['median_ms']:.3f} ms"
        print(f"  {suite} {scale} {name} {query} {outcome}", flush=True)
    return records


def run_core_engine(name, suite, scale, args, fixture, scratch, work, first, channel):
    sizes = {}
    # External servers own additional processes and need their normal teardown.
    watchdog = channel if name in ("duckdb", "tinylamb") else None
    with channel, core_reader(name, suite, fixture, args, work, sizes) as (transport, sample):
        channel.send(("sizes", sizes))
        for index in range(first, CORE_SUITES[suite] + 1):
            query = f"q{index}"
            sql = fixture.sql(name, suite, query)
            oracle_sql = fixture.sql("duckdb", suite, query)

            def compare(answer, reference, _):
                if suite == "clickbench":
                    return clickbench.verify(answer, reference, oracle_sql,
                                             DuckOracle(fixture, args, work))
                return tpcds.compare(answer["rows"], reference["rows"])

            # Only completed DuckDB queries publish reference data. Preserve
            # earlier references across restarts without sending rows over IPC.
            path = scratch / f"{query}.pickle"
            answers = {}
            if name != "duckdb" and path.exists():
                with path.open("rb") as handle:
                    answers[query] = pickle.load(handle)
            record, = timed_reads(suite, scale, name, transport, [(query, sql)], sample,
                                  answers, compare, args.repeats, args.output, watchdog=watchdog)
            if name == "duckdb" and query in answers:
                with path.open("wb") as handle:
                    pickle.dump(answers[query], handle)
            channel.send(("result", record))


def core_binary_sha256(name, args):
    # Hash the selected engine, not the server CLI for embedded ADBC reads.
    # Never include a local executable path or a diagnostic in the manifest.
    try:
        if name == "duckdb":
            spec = importlib.util.find_spec("_duckdb")
            if not spec or not spec.origin:
                return None
            path = spec.origin
        elif name == "tinylamb":
            path = args.tinylamb_adbc_library
        elif name == "spanner_omni":
            return spanner_omni.image_sha256(args.spanner_omni_image)
        else:
            path = getattr(args, name)
        return file_sha256(path)
    except (ImportError, OSError, ValueError):
        return None


def stop_worker(worker):
    if worker.is_alive():
        worker.terminate()
        worker.join(2)
        if worker.is_alive():
            worker.kill()
            worker.join(2)
        if worker.is_alive():
            raise RuntimeError("worker still alive, cannot reopen fixture")


def collect_core(worker, channel, args, sizes, records):
    # Setup, comparison and reference storage are outside the per-sample
    # timeout. The driver still gets the first chance to cancel.
    try:
        while True:
            kind, *data = channel.recv()
            if kind == "sizes":
                sizes.update(data[0])
            elif kind == "result":
                records.append(data[0])
            elif kind == "start":
                record, trial, start = data
                deadline = start + args.timeout + CANCEL_GRACE_SECONDS
                if not channel.poll(max(0, deadline - time.monotonic())):
                    if not worker.is_alive():
                        return False
                    elapsed = (time.monotonic() - start) * 1000
                    stop_worker(worker)
                    if "trial_io" in record:
                        record["trial_io"][-1].update(
                            process_read_bytes=None, process_write_bytes=None,
                            spill_available_after=None)
                    record.update(error="TimeoutError: worker exceeded cancellation grace",
                                  timed_out=True, worker_timeout=True, failed_trial=trial,
                                  failed_elapsed_ms=elapsed, sqlstate=None)
                    log_trial(args.output, record["suite"], record["scale"], record["engine"],
                              "result", query=record["query"], record=record)
                    records.append(record)
                    print(f"  {record['suite']} {record['scale']} {record['engine']} "
                          f"{record['query']} {record['error']}", flush=True)
                    return True
                if channel.recv() is not None:
                    raise RuntimeError("invalid trial completion")
                channel.send(None)
            else:
                raise RuntimeError("invalid worker event")
    except EOFError:
        return False


def run_core(suite, scale, args, fixture, scratch, sizes, binaries):
    context = multiprocessing.get_context("spawn")
    for name in args.engines:
        print(f"{suite} SF {scale:g} — {name}", flush=True)
        records = []
        while len(records) < CORE_SUITES[suite]:
            digest = core_binary_sha256(name, args)
            if name in binaries and digest != binaries[name]:
                raise RuntimeError(f"{name} binary changed during restart")
            binaries[name] = digest
            first = len(records) + 1
            log_trial(args.output, suite, scale, name, "worker_start",
                      binary_sha256=digest, first_query=f"q{first}")
            # The parent owns cleanup even when the worker cannot unwind.
            with TemporaryDirectory(dir=scratch, prefix=f"{suite}-{name}-") as path:
                parent, child = context.Pipe()
                with parent, child:
                    worker = context.Process(target=run_core_engine, args=(
                        name, suite, scale, args, fixture, scratch, Path(path), first, child))
                    worker.start()
                    child.close()
                    try:
                        expired = collect_core(worker, parent, args, sizes, records)
                        worker.join()
                        log_trial(args.output, suite, scale, name, "worker_exit",
                                  exitcode=worker.exitcode, worker_timeout=expired)
                        if not expired and worker.exitcode != 0:
                            raise RuntimeError(f"{suite} SF {scale:g} {name} worker exited with {worker.exitcode}")
                        if not expired and len(records) != CORE_SUITES[suite]:
                            raise RuntimeError(f"{suite} SF {scale:g} {name} incomplete worker output")
                    finally:
                        stop_worker(worker)
                        worker.close()
        yield from records


def run_family(family, scale, args, work, sizes):
    analytics.load_families(work, [family], scale, args.seed)
    answers = {}
    queries = [(q.name, q.sql) for q in family.queries]
    for name in args.engines:
        print(f"{family.key} SF {scale:g} — {name}", flush=True)
        engine_work = work / name
        engine_work.mkdir()
        with server_engine(name, family.key, args, engine_work) as engine:
            for table in family.tables:
                engine.create_table(table)
                engine.load(table, work / family.key / (table.name + ".csv"))
            if hasattr(engine, "analyze"):
                engine.analyze()
            if hasattr(engine, "switch_to_embedded_adbc"):
                engine.switch_to_embedded_adbc()
            yield from timed_reads(
                family.key, scale, name, engine.transport, queries,
                lambda sql: tpcds.arrow_response(engine.arrow, sql), answers,
                lambda actual, expected, _: analytics.compare_rows(actual["rows"], expected["rows"]),
                args.repeats, args.output)
            sizes[name] = storage_bytes(engine, engine_work)


def run_bi(suite, args, work, sizes):
    if suite == "public_bi":
        tables, cases = cloud.mlb_fixture(cloud.source(args.bi_cache, cloud.MLB))
    elif suite == "pbench":
        tables, cases = cloud.pbench_fixture(cloud.source(args.bi_cache, cloud.TRACE))
    elif suite == "iceberg":
        tables, cases = cloud.iceberg_fixture()
    else:
        tables = ()
    for table, rows in tables:
        analytics.write_csv(work / (table.name + ".csv"), table, rows)
    for name in args.engines:
        print(f"{suite} — {name}", flush=True)
        engine_work = work / name
        engine_work.mkdir()
        with server_engine(name, suite, args, engine_work) as engine:
            if suite == "costbench":
                records = cloud.mixed(engine, require_adbc=True)
            else:
                for table, _ in tables:
                    engine.create_table(table)
                    engine.load(table, work / (table.name + ".csv"))
                if hasattr(engine, "analyze"):
                    engine.analyze()
                if suite != "pbench" and hasattr(engine, "switch_to_embedded_adbc"):
                    engine.switch_to_embedded_adbc()
                records = []
                label = {"public_bi": "Public BI", "iceberg": "Iceberg SQL", "pbench": "PBench"}[suite]
                cloud.measure(engine, label, cases, args.repeats, records)
            for record in records:
                samples = record.pop("ms")
                record.update(suite=suite, scale=None, query=record.pop("case"),
                              samples_ms=samples, median_ms=statistics.median(samples) if samples else None)
                yield record
            sizes[name] = storage_bytes(engine, engine_work)


def write_json(path, value):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(value, indent=2) + "\n")
    tmp.replace(path)


def group_path(output, suite, scale):
    suffix = f"-{lakeserve.sf_tag(scale)}" if scale is not None else ""
    return output / (suite + suffix + ".json")


def write_group(output, suite, scale, records, sizes=None, engines=ENGINES, *, binaries=None):
    measures = {(r["query"], r.get("mode")) for r in records}
    observed = {(r["engine"], r["query"], r.get("mode")) for r in records}
    expected = {(name, query, mode) for name in engines for query, mode in measures}
    if not measures or len(observed) != len(records) or observed != expected:
        raise ValueError(f"{suite} has missing or duplicate engine measurements")
    medians = {name: {} for name in engines}
    excluded = []
    for record in records:
        if not record["transport"].startswith("adbc-"):
            raise RuntimeError(f"{record['engine']} used {record['transport']} in {suite}")
        key = record["query"], record.get("mode")
        reasons = []
        if "error" in record:
            reasons.append("timeout" if record.get("timed_out") else "execution_error")
        # An earlier trial may have failed validation before a later error.
        if "validation_error" in record:
            reasons.append("reference_unavailable" if record["validation_error"] == NO_REFERENCE
                           else "validation_error")
        if not reasons:
            value = record["median_ms"]
            if value is not None and math.isfinite(value) and value > 0:
                medians[record["engine"]][key] = value
                continue
            reasons.append("invalid_median")
        # Keep SQL, driver messages, answer differences and samples out of the manifest.
        item = dict(engine=record["engine"], query=key[0], mode=key[1], reasons=reasons)
        if "failed_trial" in record:
            item["failed_trial"] = record["failed_trial"]
        state = record.get("sqlstate")
        if isinstance(state, str) and re.fullmatch("[A-Z0-9]{5}", state):
            item["sqlstate"] = state
        excluded.append(item)
    common = set.intersection(*(set(m) for m in medians.values()))
    all_keys = sorted(measures, key=lambda item: (str(item[0]), "" if item[1] is None else str(item[1])))
    per_engine_ms = {
        name: {
            (f"{q}:{mode}" if mode else str(q)): medians[name].get((q, mode))
            for q, mode in all_keys
        }
        for name in engines
    }
    comparisons = {
        name: suite_metrics.compare_suite_timings(
            per_engine_ms[name],
            per_engine_ms["duckdb"],
            candidate_name=name,
            baseline_name="duckdb",
        )
        for name in engines
        if name != "duckdb"
    }
    complete = bool(measures) and len(common) == len(measures)
    summary = dict(suite=suite, scale=scale, measured=len(measures), common=len(common),
                   complete=complete, excluded=excluded,
                   totals_seconds={name: math.fsum(m[q] for q in common) / 1000 if common else None
                                   for name, m in medians.items()},
                   complete_totals_seconds={
                       name: math.fsum(m[q] for q in common) / 1000 if complete else None
                       for name, m in medians.items()
                   },
                   comparisons_vs_duckdb=comparisons,
                   storage_bytes=sizes or {})
    # A resumed run may retain groups measured with different binaries.
    # Keep identities with their results, outside the resume settings.
    if binaries:
        summary["binary_sha256"] = dict(binaries)
    path = group_path(output, suite, scale)
    write_json(path, dict(summary=summary, records=records))
    print(f"{path.stem}: {len(common)}/{len(measures)} results verified on all {len(engines)} engines", flush=True)
    return summary


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", type=Path, default=Path.home() / "evo-bench-12suites")
    parser.add_argument("--engines", nargs="+", choices=ALL_ENGINES, default=ENGINES)
    parser.add_argument("--dataset-root", type=Path,
                        help="Use SUITE/SCALE directories with native/tinylamb and reference.duckdb")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--resume", action="store_true",
                        help="continue an existing run with the same configuration")
    parser.add_argument("--threads", type=int, default=32)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--timeout", type=float, default=300)
    parser.add_argument("--memory-mib", type=int, default=DEFAULT_MEMORY_MIB,
                        help="set engine memory budgets in MiB")
    parser.add_argument("--scales", type=float, nargs="+", choices=workloads.ADBC_SCALES,
                        default=lakeserve.ALL_SFS)
    parser.add_argument("--suites", nargs="+", choices=SUITES, default=SUITES)
    parser.add_argument("--seed", type=int, default=analytics.build_parser().parse_args([]).seed)
    parser.add_argument("--tinylamb-server", type=Path, required=True)
    parser.add_argument("--tinylamb-adbc-library", type=Path, required=True)
    parser.add_argument("--clickhouse", type=Path)
    parser.add_argument("--lakeserve", type=Path)
    parser.add_argument("--spanner-omni-image", default=spanner_omni.DEFAULT_IMAGE,
                        help="Docker image for opt-in spanner_omni engine")
    parser.add_argument("--pgadapter-image", default=spanner_omni.DEFAULT_PGADAPTER_IMAGE,
                        help="Docker image for PGAdapter fronting spanner_omni")
    parser.add_argument("--spanner-omni-license", type=Path,
                        help="optional license file for spanner_omni above 4 threads")
    parser.add_argument("--clickbench-sf100", type=Path,
                        default=Path.home() / "tinylamb-bench/ch-server-100m")
    parser.add_argument("--bi-cache", type=Path, default=Path.home() / ".cache/tinylamb-cloud-bi")
    return parser


def main():
    parser = build_parser()
    args = parser.parse_args()
    if args.threads < 1 or args.repeats < 1 or not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("threads, repeats and timeout must be positive")
    if args.memory_mib < 1:
        parser.error("memory budget must be positive")
    if len(set(args.suites)) != len(args.suites) or len(set(args.scales)) != len(args.scales):
        parser.error("suites and scales must be distinct")
    if (len(set(args.engines)) != len(args.engines) or args.engines[0] != "duckdb"
            or "tinylamb" not in args.engines):
        parser.error("select DuckDB first, include TinyLamb and select each engine once")
    if "spanner_omni" in args.engines:
        if args.spanner_omni_license is not None:
            args.spanner_omni_license = args.spanner_omni_license.resolve(strict=True)
        try:
            spanner_omni.validate_free_tier_threads(args.threads, args.spanner_omni_license)
        except ValueError as exc:
            parser.error(str(exc))
    if args.dataset_root is not None:
        args.dataset_root = args.dataset_root.resolve(strict=True)
    for option in ("tinylamb_server", "tinylamb_adbc_library", "clickhouse", "lakeserve"):
        if option in ENGINES and option not in args.engines:
            continue
        if getattr(args, option) is None:
            parser.error(f"--{option} is required for the selected engines")
        path = getattr(args, option).resolve(strict=True)
        setattr(args, option, path)
    args.output = args.output.resolve()
    os.environ.update(TINYLAMB_BENCH_QUERY_DRIVER="adbc", TZ="UTC",
                      TINYLAMB_TEMP=str(args.output),
                      TINYLAMB_TEMP_DIR=str(args.output),
                      TINYLAMB_MEMORY_LIMIT_BYTES=str(args.memory_mib << 20),
                      TINYLAMB_COLUMNAR_CACHE_BYTES=str(args.memory_mib << 20))
    time.tzset()
    cpus = sorted(os.sched_getaffinity(0))[:args.threads]
    os.sched_setaffinity(0, cpus)
    adbc.manager()
    if "lakeserve" in args.engines and "--pg-address" not in subprocess.check_output([args.lakeserve, "start", "--help"], text=True):
        parser.error("Lakeserve 0.2.1 or later is required for ADBC")
    fixtures = {(suite, scale): core_fixture(args.base, suite, scale, args.clickbench_sf100, args.dataset_root)
                for suite in args.suites if suite in CORE_SUITES for scale in args.scales}
    for fixture in fixtures.values():
        fixture.check(args.engines)

    manifest = dict(engines=args.engines, suites=args.suites, scales=args.scales, threads=args.threads,
                    cpus=cpus, seed=args.seed, transport="adbc", warmup=1, repeats=args.repeats,
                    timing="execute through Arrow EOF", timeout_seconds=args.timeout,
                    host=platform.node(), memory_mib=args.memory_mib,
                    base=str(args.dataset_root or args.base.resolve()), groups=[])
    path = args.output / "summary.json"
    if args.resume:
        previous = json.loads(path.read_text())
        if previous | {"groups": []} != json.loads(json.dumps(manifest)):
            parser.error("resume requires matching run settings")
    else:
        args.output.mkdir(parents=True, exist_ok=False)
        write_json(path, manifest)
    args.bi_cache.mkdir(parents=True, exist_ok=True)
    for suite in args.suites:
        for scale in ([None] if suite in BI_SUITES else args.scales):
            checkpoint = group_path(args.output, suite, scale)
            if args.resume and checkpoint.is_file():
                manifest["groups"].append(json.loads(checkpoint.read_text())["summary"])
                write_json(path, manifest)
                continue
            with TemporaryDirectory(dir=args.output, prefix="work-") as work:
                work = Path(work)
                sizes = {}
                binaries = {}
                if suite in CORE_SUITES:
                    records = run_core(suite, scale, args, fixtures[suite, scale], work, sizes, binaries)
                elif suite in BI_SUITES:
                    records = run_bi(suite, args, work, sizes)
                else:
                    records = run_family(analytics.FAMILY_BY_KEY[suite], scale, args, work, sizes)
                manifest["groups"].append(write_group(
                    args.output, suite, scale, list(records), sizes, args.engines, binaries=binaries))
                write_json(path, manifest)
    return 0 if all(g["common"] == g["measured"] for g in manifest["groups"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
