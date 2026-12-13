#!/usr/bin/env python3
"""Benchmark Lakeserve across all 12 suites (8 scalable SF=0.1..100 + 4 fixed Cloud/BI) on evo-x2."""
import argparse
import datetime
import hashlib
import http.client
import importlib.util
import json
import math
import os
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from decimal import Decimal

BASE = Path(os.environ.get("BENCH_BASE", str(Path.home() / "evo-bench-12suites")))
LS_ROOT = Path(os.environ.get("LAKESERVE_BENCH_ROOT", str(Path.home() / "lakeserve-bench")))
LS_BIN = Path(os.environ.get("LAKESERVE_BIN", str(LS_ROOT / "lakeserve/target/release/lakeserve")))
OUT_DIR = LS_ROOT / "results"
WORK_ROOT = LS_ROOT / "work"

COMPARISON_DIR = Path(os.environ.get("COMPARISON_DIR", str(Path(__file__).resolve().parents[2])))
if str(COMPARISON_DIR) not in sys.path:
    sys.path.insert(0, str(COMPARISON_DIR))
import suite_metrics

duckdb = None
ab = None
cbi = None
adbc_support = None
FAMILIES_BY_KEY = {}

ALL_SFS = [0.1, 0.3, 1.0, 3.0, 10.0, 30.0, 100.0]
THREADS = 8
HTTP_PORT = 15280
SC_PORT = 15202
PG_PORT = 15632
TRANSPORT = "http-json"


def _init_runtime(threads: int):
    global duckdb, ab, cbi, adbc_support, FAMILIES_BY_KEY, TRANSPORT
    os.environ["TZ"] = "UTC"
    if hasattr(time, "tzset"):
        time.tzset()
    if hasattr(os, "sched_getaffinity") and hasattr(os, "sched_setaffinity"):
        try:
            avail = sorted(os.sched_getaffinity(0))
            if avail:
                os.sched_setaffinity(0, set(avail[: max(1, min(threads, len(avail)))]))
        except OSError:
            pass
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    WORK_ROOT.mkdir(parents=True, exist_ok=True)
    if str(COMPARISON_DIR) not in sys.path:
        sys.path.insert(0, str(COMPARISON_DIR))
    if str(BASE / "comparison") not in sys.path:
        sys.path.insert(0, str(BASE / "comparison"))
    import duckdb as _duckdb
    import analytics_bench as _ab
    import cloud_bi_bench as _cbi
    import adbc_support as _adbc_support
    duckdb = _duckdb
    ab = _ab
    cbi = _cbi
    adbc_support = _adbc_support
    TRANSPORT = "http-json"
    if adbc_support.manager() is not None and importlib.util.find_spec("adbc_driver_postgresql"):
        help_text = subprocess.check_output([str(LS_BIN), "start", "--help"], text=True)
        if "--pg-address" in help_text:
            TRANSPORT = "adbc-lakeserve-pgwire"
        else:
            adbc_support.unavailable("Lakeserve PostgreSQL ADBC requires Lakeserve 0.2.1 or later")
    elif adbc_support.mode() == "adbc":
        adbc_support.unavailable("Install adbc-driver-postgresql from requirements-adbc.txt")
    FAMILIES_BY_KEY = {f.key: f for f in ab.FAMILIES}


def sf_tag(sf: float) -> str:
    s = str(int(sf)) if float(sf).is_integer() else str(sf)
    return "sf" + s.replace(".", "_")


def sf_label(sf: float) -> str:
    return str(int(sf)) if float(sf).is_integer() else str(sf)


def dir_size_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    total = 0
    for root, _, files in os.walk(path):
        for fn in files:
            try:
                total += os.path.getsize(os.path.join(root, fn))
            except OSError:
                pass
    return total


def duck_tpc_db(suite: str, sf: float) -> Path:
    if sf in (0.1, 0.3, 1.0, 3.0):
        return BASE / "sf_scaling" / sf_tag(sf) / suite / "reference.duckdb"
    if sf == 10.0:
        if suite == "tpch":
            return BASE / "sf_scaling/sf10/tpch/reference.duckdb"
        return BASE / "fixtures/tpcds/reference.duckdb"
    if sf == 30.0:
        return BASE / "sf30" / suite / "reference.duckdb"
    if sf == 100.0:
        return BASE / "sf100" / suite / "reference.duckdb"
    raise ValueError(sf)


def duck_cb_db(sf: float) -> Path:
    if sf == 100.0:
        return BASE / "fixtures/clickbench/reference.duckdb"
    return BASE / "sf_scaling_12/clickbench" / sf_tag(sf) / "reference.duckdb"


class LakeserveServer:
    def __init__(self, data_dir: Path, http_port: int = HTTP_PORT, sc_port: int = SC_PORT,
                 *, pg_port=None, binary=None, threads=None, memory_bytes=24 << 30):
        self.data_dir = data_dir
        self.http_port = http_port
        self.sc_port = sc_port
        self.pg_port = pg_port if pg_port is not None else (
            PG_PORT if TRANSPORT == "adbc-lakeserve-pgwire" else None)
        self.binary = binary if binary is not None else LS_BIN
        self.threads = threads if threads is not None else THREADS
        self.memory_bytes = memory_bytes
        self.proc = None
        self.log_f = None
        self.session = None
        self.arrow = None

    def open_query_adbc(self):
        if self.pg_port is not None:
            from adbc_support import postgresql
            return postgresql(
                f"postgresql://lakeserve@127.0.0.1:{self.pg_port}/default"
                "?sslmode=disable&connect_timeout=5",
                engine="lakeserve", timeout=300.0)
        return None

    def __enter__(self):
        if self.data_dir.exists():
            shutil.rmtree(self.data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        cfg = self.data_dir / "lakeserve.toml"
        cfg.write_text(
            "[execution]\n"
            f"default_parallelism = {self.threads}\n\n"
            "[memory]\n"
            f"limit = {self.memory_bytes}\n"
            "reuse_fraction = 0\n\n"
            "[session.lakeserve.reuse]\n"
            "enabled = false\n"
        )
        self.log_f = (self.data_dir / "server.log").open("w")
        try:
            command = [
                str(self.binary), "start",
                "--config", str(cfg),
                "--data-dir", str(self.data_dir),
                "--address", f"127.0.0.1:{self.sc_port}",
                "--http-address", f"127.0.0.1:{self.http_port}",
            ]
            if self.pg_port is not None:
                command.extend(["--pg-address", f"127.0.0.1:{self.pg_port}"])
            self.proc = subprocess.Popen(
                command,
                stdout=self.log_f,
                stderr=subprocess.STDOUT,
            )
            deadline = time.monotonic() + 30.0
            while time.monotonic() < deadline:
                try:
                    res = self.query("SELECT 1", timeout=5.0)
                    if "rows" in res:
                        break
                except Exception:
                    time.sleep(0.15)
            else:
                raise RuntimeError(f"Lakeserve failed to start; see {self.data_dir / 'server.log'}")
            self.arrow = self.open_query_adbc()
            if self.pg_port is not None and self.arrow is None:
                raise RuntimeError("Install adbc-driver-postgresql from requirements-adbc.txt")
            return self
        except BaseException:
            self.__exit__(None, None, None)
            raise

    def __exit__(self, *exc):
        if self.arrow is not None:
            self.arrow.close()
            self.arrow = None
        if self.proc is not None:
            if self.proc.poll() is None:
                self.proc.terminate()
                try:
                    self.proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    self.proc.wait()
            self.proc = None
        if self.log_f is not None:
            self.log_f.close()
            self.log_f = None

    def query(self, sql: str, timeout: float = 300.0) -> dict:
        payload = {"sql": sql}
        if self.session is not None:
            payload["session"] = self.session
        body = json.dumps(payload).encode("utf-8")
        conn = http.client.HTTPConnection("127.0.0.1", self.http_port, timeout=timeout)
        try:
            conn.request("POST", "/v1/query", body=body, headers={"Content-Type": "application/json"})
            resp = conn.getresponse()
            raw = resp.read().decode("utf-8", errors="replace")
            if resp.status != 200:
                raise RuntimeError(f"HTTP {resp.status}: {raw[:400]}")
            data = json.loads(raw)
            if not isinstance(data, dict):
                raise RuntimeError(f"Unexpected JSON response type: {type(data).__name__}")
            if data.get("error"):
                raise RuntimeError(f"Query error: {str(data['error'])[:400]}")
            if "session" in data and self.session is None:
                self.session = data["session"]
            return data
        finally:
            conn.close()

    def warehouse_bytes(self) -> int:
        return dir_size_bytes(self.data_dir / "warehouse")


def export_duckdb_to_parquet(db_path: Path, pq_dir: Path) -> list[str]:
    if pq_dir.exists():
        shutil.rmtree(pq_dir)
    pq_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(db_path), read_only=True)
    con.execute(f"SET threads={THREADS}")
    con.execute("SET memory_limit='24GB'")
    tables = [r[0] for r in con.execute("SHOW TABLES").fetchall()]
    for t in tables:
        out_pq = pq_dir / f"{t}.parquet"
        con.execute(f'COPY "{t}" TO \'{out_pq}\' (FORMAT PARQUET)')
    con.close()
    return tables


def adapt_sql_for_lakeserve(sql: str, suite: str = "", *, pgwire=False) -> str:
    s = sql.strip().rstrip(";")
    if suite == "tpcds":
        # Spark/Lakeserve uses backticks for quoted column aliases instead of double quotes
        s = re.sub(r'"([^"]+)"', r'`\1`', s)
    elif suite == "clickbench":
        s = re.sub(r'\bBYTE_LENGTH\s*\(', 'OCTET_LENGTH(', s, flags=re.IGNORECASE)
        s = re.sub(
            r"TIMESTAMP_TRUNC\s*\(\s*([^,]+?)\s*,\s*(?:MINUTE|'MINUTE')\s*\)",
            r"DATE_TRUNC('MINUTE', \1)",
            s,
            flags=re.IGNORECASE,
        )
        if "GROUP BY M" in s and "DATE_TRUNC('MINUTE', EventTime)" in s:
            s = s.replace("GROUP BY M", "GROUP BY DATE_TRUNC('MINUTE', EventTime)")
        if pgwire:
            # Q29 starts with GoogleSQL literals, where a literal backslash
            # is doubled. Use PostgreSQL literals and global replacement.
            s = re.sub(r"(\bREGEXP_REPLACE\(Referer,\s*'(?:''|[^'])*',\s*'(?:''|[^'])*')\s*\)",
                       lambda match: match.group(1).replace(r"\\", "\\") + ", 'g')",
                       s, flags=re.IGNORECASE)
    return s


def _normalize_value(value):
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, float) and not math.isfinite(value):
        return {"nonfinite": "nan" if math.isnan(value) else "inf" if value > 0 else "-inf"}
    if isinstance(value, (datetime.date, datetime.datetime)):
        return value.isoformat()
    if isinstance(value, (tuple, list)):
        return [_normalize_value(v) for v in value]
    return value


def _summarize_rows(rows: list, *, ordered: bool = False) -> dict:
    return suite_metrics.summarize_rows(rows, ordered=ordered)


def _cells_equal(a, b) -> bool:
    return suite_metrics.cells_equal(a, b)


def _validate_expected_rows(rows: list, expected: list, *, ordered: bool = True) -> str | None:
    return suite_metrics.compare_result_rows(rows, expected, ordered=ordered, cell_eq=_cells_equal)


def _fmt_total_s(rec: dict) -> str:
    if rec.get("total_s") is not None:
        return f"{rec['total_s']:.3f}s"
    return f"INCOMPLETE(partial={rec.get('partial_total_s', 0.0):.3f}s,failed={rec.get('failed', '?')})"


def run_sql_timed(
    srv: LakeserveServer,
    sql: str,
    suite: str = "",
    repeats: int = 3,
    warmup: int = 1,
    timeout: float = 180.0,
    expected=None,
    ordered: bool | None = None,
):
    is_ordered = suite_metrics.has_top_level_order_by(sql) if ordered is None else bool(ordered)
    s = adapt_sql_for_lakeserve(sql, suite, pgwire=srv.arrow is not None)
    samples = []
    first_summary = None
    for rep in range(warmup + repeats):
        if srv.arrow is not None:
            srv.arrow.timeout = timeout
            ms, rows, _ = srv.arrow.sample(s)
        else:
            t0 = time.perf_counter()
            res = srv.query(s, timeout=timeout)
            ms = (time.perf_counter() - t0) * 1000.0
            rows = res.get("rows")
            if not isinstance(rows, list):
                raise RuntimeError("Missing or invalid 'rows' in Lakeserve response")
        summary = _summarize_rows(rows, ordered=is_ordered)
        if first_summary is None:
            first_summary = summary
            if expected is not None:
                mismatch = _validate_expected_rows(rows, expected, ordered=is_ordered)
                if mismatch is not None:
                    raise RuntimeError(f"Validation failed: {mismatch}")
        elif (
            summary["row_count"] != first_summary["row_count"]
            or summary["checksum"] != first_summary["checksum"]
        ):
            raise RuntimeError(
                f"Inconsistent results across repeats: rep {rep} "
                f"(rows={summary['row_count']}, sha={summary['checksum'][:12]}) != "
                f"rep 0 (rows={first_summary['row_count']}, sha={first_summary['checksum'][:12]})"
            )
        if rep >= warmup:
            samples.append(ms)
    return statistics.median(samples), first_summary


def _duckdb_reference_rows(db_path: Path, q_dir: Path, n_q: int, suite: str) -> dict[str, list]:
    expected_by_q: dict[str, list] = {}
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        con.execute(f"SET threads={THREADS}")
        con.execute("SET memory_limit='24GB'")
        for q in range(1, n_q + 1):
            sql = (q_dir / f"q{q}.sql").read_text().strip()
            if suite == "clickbench":
                sql = re.sub(r"\bFLOAT64\b", "DOUBLE", sql)
                sql = re.sub(r"\bBYTE_LENGTH\s*\(", "STRLEN(", sql, flags=re.IGNORECASE)
                sql = re.sub(
                    r"TIMESTAMP_TRUNC\s*\(\s*([^,]+?)\s*,\s*(?:MINUTE|'MINUTE')\s*\)",
                    r"DATE_TRUNC('minute', \1)",
                    sql,
                    flags=re.IGNORECASE,
                )
            try:
                expected_by_q[str(q)] = con.execute(sql).fetchall()
            except Exception as exc:
                print(f"    [oracle WARN] {suite} q{q}: {exc}", flush=True)
    finally:
        con.close()
    return expected_by_q


def bench_tpc_or_cb(suite: str, sfs: list[float], n_q: int, q_dir: Path):
    suite_dir = OUT_DIR / suite
    suite_dir.mkdir(parents=True, exist_ok=True)
    for sf in sfs:
        tag = sf_tag(sf)
        out_path = suite_dir / f"{tag}.json"
        if out_path.exists():
            d = json.loads(out_path.read_text())
            if d.get("threads", 8) == THREADS and d.get("transport", "http-json") == TRANSPORT and d.get("validation_version", 1) >= 2:
                print(f"[ls:{suite}] SF={sf_label(sf):4s} (cached): {_fmt_total_s(d)} ({d['ok']}/{n_q}), size={d['bytes']/1024**2:.2f}MiB", flush=True)
                continue
        db_path = duck_cb_db(sf) if suite == "clickbench" else duck_tpc_db(suite, sf)
        pq_dir = WORK_ROOT / f"pq_{suite}_{tag}"
        ls_dir = WORK_ROOT / f"ls_{suite}_{tag}"
        t_load0 = time.monotonic()
        tables = export_duckdb_to_parquet(db_path, pq_dir)
        expected_by_q = _duckdb_reference_rows(db_path, q_dir, n_q, suite)
        per_q = {}
        q_results = {}
        errors = {}
        wh_bytes = 0
        try:
            with LakeserveServer(ls_dir) as srv:
                for t in tables:
                    pq_file = pq_dir / f"{t}.parquet"
                    srv.query(f"CREATE TABLE {t} AS SELECT * FROM '{pq_file}'", timeout=1800.0)
                shutil.rmtree(pq_dir, ignore_errors=True)
                wh_bytes = srv.warehouse_bytes()
                load_s = time.monotonic() - t_load0
                print(f"[ls:{suite}] SF={sf_label(sf):4s} loaded {len(tables)} tbls in {load_s:.1f}s, wh={wh_bytes/1024**2:.2f}MiB", flush=True)
                timeout = 300.0 if sf >= 30 else 120.0
                for q in range(1, n_q + 1):
                    q_sql = (q_dir / f"q{q}.sql").read_text()
                    try:
                        ms, summary = run_sql_timed(
                            srv,
                            q_sql,
                            suite=suite,
                            repeats=3,
                            warmup=1,
                            timeout=timeout,
                            expected=expected_by_q.get(str(q)),
                        )
                        per_q[str(q)] = ms
                        q_results[str(q)] = summary
                    except Exception as e:
                        per_q[str(q)] = None
                        errors[str(q)] = str(e)[:200]
        finally:
            shutil.rmtree(pq_dir, ignore_errors=True)
            shutil.rmtree(ls_dir, ignore_errors=True)
        agg = suite_metrics.summarize_engine_timings(per_q, total_q=n_q)
        rec = {
            "sf": sf,
            "threads": THREADS,
            "transport": TRANSPORT,
            "validation_version": 2,
            **agg,
            "bytes": wh_bytes,
            "per_q": per_q,
            "results": q_results,
            "errors": errors,
        }
        out_path.write_text(json.dumps(rec, indent=2))
        print(f"[ls:{suite}] SF={sf_label(sf):4s}: {_fmt_total_s(rec)} ({agg['ok']}/{n_q}), size={wh_bytes/1024**2:.2f}MiB", flush=True)
        if errors:
            for k, v in list(errors.items())[:5]:
                print(f"    ERR q{k}: {v}", flush=True)


def duckdb_ddl_for_table(tbl) -> str:
    cols = ", ".join(f"{c.name} {c.ddl('duckdb')}" for c in tbl.columns)
    return f"CREATE TABLE {tbl.name} ({cols})"


def bench_analytics(sfs: list[float]):
    ana_dir = OUT_DIR / "analytics"
    ana_dir.mkdir(parents=True, exist_ok=True)
    fams = ["job", "stats_ceb", "h2o", "ldbc_snb", "bigbench"]
    for sf in sfs:
        tag = sf_tag(sf)
        out_path = ana_dir / f"{tag}.json"
        if out_path.exists():
            d = json.loads(out_path.read_text())
            first = d.get(fams[0], {})
            if first.get("threads", 8) == THREADS and first.get("transport", "http-json") == TRANSPORT and first.get("validation_version", 1) >= 2:
                print(f"[ls:analytics] SF={sf_label(sf):4s} (cached): " + " | ".join(f"{f}={_fmt_total_s(d[f])}({d[f]['ok']})" for f in fams), flush=True)
                continue
        ds_root = BASE / "sf_scaling_12/analytics" / tag / "dataset"
        tmp_gen = None
        if not ds_root.exists():
            tmp_gen = WORK_ROOT / f"gen_ana_{tag}"
            if tmp_gen.exists():
                shutil.rmtree(tmp_gen)
            subprocess.run(
                [sys.executable, str(COMPARISON_DIR / "analytics_bench.py"),
                 "--output", str(tmp_gen), "--generate-only", "--scale", str(sf)],
                check=True,
            )
            ds_root = tmp_gen / "dataset"

        sf_res = {}
        try:
            for fam in fams:
                spec = FAMILIES_BY_KEY[fam]
                pq_dir = WORK_ROOT / f"pq_ana_{tag}_{fam}"
                ls_dir = WORK_ROOT / f"ls_ana_{tag}_{fam}"
                if pq_dir.exists():
                    shutil.rmtree(pq_dir)
                pq_dir.mkdir(parents=True, exist_ok=True)
                con = duckdb.connect(":memory:")
                con.execute(f"SET threads={THREADS}")
                tbl_names = []
                for tbl in spec.tables:
                    con.execute(duckdb_ddl_for_table(tbl))
                    csv_path = ds_root / fam / f"{tbl.name}.csv"
                    con.execute(
                        f"COPY {tbl.name} FROM '{csv_path}' (FORMAT CSV, HEADER true, NULL '\\N', QUOTE '\"')"
                    )
                    con.execute(f"COPY {tbl.name} TO '{pq_dir / (tbl.name + '.parquet')}' (FORMAT PARQUET)")
                    tbl_names.append(tbl.name)
                expected_by_q = {}
                for q in spec.queries:
                    expected_by_q[q.name] = con.execute(q.sql).fetchall()
                con.close()

                per_q = {}
                q_results = {}
                errors = {}
                wh_bytes = 0
                try:
                    with LakeserveServer(ls_dir) as srv:
                        for t in tbl_names:
                            srv.query(f"CREATE TABLE {t} AS SELECT * FROM '{pq_dir / (t + '.parquet')}'", timeout=600.0)
                        shutil.rmtree(pq_dir, ignore_errors=True)
                        wh_bytes = srv.warehouse_bytes()
                        for q in spec.queries:
                            try:
                                ms, summary = run_sql_timed(
                                    srv,
                                    q.sql,
                                    suite="analytics",
                                    repeats=3,
                                    warmup=1,
                                    timeout=180.0,
                                    expected=expected_by_q.get(q.name),
                                )
                                per_q[q.name] = ms
                                q_results[q.name] = summary
                            except Exception as e:
                                per_q[q.name] = None
                                errors[q.name] = str(e)[:200]
                finally:
                    shutil.rmtree(pq_dir, ignore_errors=True)
                    shutil.rmtree(ls_dir, ignore_errors=True)
                agg = suite_metrics.summarize_engine_timings(per_q, total_q=len(spec.queries))
                sf_res[fam] = {
                    "threads": THREADS,
                    "transport": TRANSPORT,
                    "validation_version": 2,
                    **agg,
                    "bytes": wh_bytes,
                    "per_q": per_q,
                    "results": q_results,
                    "errors": errors,
                }
        finally:
            if tmp_gen is not None:
                shutil.rmtree(tmp_gen, ignore_errors=True)

        out_path.write_text(json.dumps(sf_res, indent=2))
        print(
            f"[ls:analytics] SF={sf_label(sf):4s}: " + " | ".join(
                f"{f}={_fmt_total_s(sf_res[f])}({sf_res[f]['ok']}/{sf_res[f]['total_q']},{sf_res[f]['bytes']/1024**2:.1f}MiB)"
                for f in fams
            ),
            flush=True,
        )
        for f in fams:
            if sf_res[f]["errors"]:
                for k, v in list(sf_res[f]["errors"].items())[:3]:
                    print(f"    ERR {f}.{k}: {v}", flush=True)


def bench_cloud_bi():
    out_path = OUT_DIR / "cloud_bi.json"
    if out_path.exists():
        d = json.loads(out_path.read_text())
        first_val = next(iter(d.values()), {})
        if first_val.get("threads", 8) == THREADS and first_val.get("transport", "http-json") == TRANSPORT and first_val.get("validation_version", 1) >= 2:
            print(f"[ls:cloud_bi] (cached): {json.dumps({k: (round(v['total_s']*1000, 2) if v.get('total_s') is not None else None) for k, v in d.items()})}", flush=True)
            return

    cache = Path.home() / ".cache/tinylamb-cloud-bi"
    if not cache.exists():
        # Fallback to wherever cloud_bi cached files are
        for cand in [Path("/var/tmp/tinylamb-cloud-bi"), BASE / "sf_scaling_12/cloud_bi", Path.home() / ".cache"]:
            if (cand / "MLB_11.csv.bz2").exists():
                cache = cand
                break
    cache.mkdir(parents=True, exist_ok=True)
    fixtures = {
        "Public BI (MLB_11 6Q)": cbi.mlb_fixture(cbi.source(cache, cbi.MLB)),
        "Snowflake BI (PBench 4Q)": cbi.pbench_fixture(cbi.source(cache, cbi.TRACE)),
        "Iceberg SQL (v2 Del 4Q)": cbi.iceberg_fixture(),
    }

    res = {}
    # 1. Three analytical fixed suites (measure each in its own Lakeserve warehouse for exact size)
    for label, (tables, cases) in fixtures.items():
        pq_dir = WORK_ROOT / "pq_cbi"
        ls_dir = WORK_ROOT / "ls_cbi"
        if pq_dir.exists():
            shutil.rmtree(pq_dir)
        pq_dir.mkdir(parents=True, exist_ok=True)
        con = duckdb.connect(":memory:")
        tbl_names = []
        for schema, rows in tables:
            csv_p = pq_dir / f"{schema.name}.csv"
            ab.write_csv(csv_p, schema, rows)
            con.execute(duckdb_ddl_for_table(schema))
            con.execute(f"COPY {schema.name} FROM '{csv_p}' (FORMAT CSV, HEADER true, NULL '\\N', QUOTE '\"')")
            con.execute(f"COPY {schema.name} TO '{pq_dir / (schema.name + '.parquet')}' (FORMAT PARQUET)")
            tbl_names.append(schema.name)
        con.close()

        per_q = {}
        q_results = {}
        errors = {}
        wh_bytes = 0
        try:
            with LakeserveServer(ls_dir) as srv:
                for t in tbl_names:
                    srv.query(f"CREATE TABLE {t} AS SELECT * FROM '{pq_dir / (t + '.parquet')}'", timeout=300.0)
                wh_bytes = srv.warehouse_bytes()
                for name, sql, expected in cases:
                    try:
                        ms, summary = run_sql_timed(srv, sql, suite="cloud_bi", repeats=3, warmup=1, timeout=120.0, expected=expected)
                        per_q[name] = ms
                        q_results[name] = summary
                    except Exception as e:
                        per_q[name] = None
                        errors[name] = str(e)[:200]
        finally:
            shutil.rmtree(pq_dir, ignore_errors=True)
            shutil.rmtree(ls_dir, ignore_errors=True)

        agg = suite_metrics.summarize_engine_timings(per_q, total_q=len(cases))
        res[label] = {
            "threads": THREADS,
            "transport": TRANSPORT,
            "validation_version": 2,
            **agg,
            "bytes": wh_bytes,
            "per_q": per_q,
            "results": q_results,
            "errors": errors,
        }
        print(f"[ls:cloud_bi] {label:26s}: {_fmt_total_s(res[label])} ({agg['ok']}/{len(cases)}), size={wh_bytes/1024:.1f}KiB", flush=True)
        if errors:
            for k, v in errors.items():
                print(f"    ERR {k}: {v}", flush=True)

    # 2. CostBench (Mixed): create table, insert batches + concurrent reads via Lakeserve HTTP
    ls_dir = WORK_ROOT / "ls_cbi_mixed"
    try:
        with LakeserveServer(ls_dir) as srv:
            class _Adapter:
                name = "clickhouse"  # reuse clickhouse stateless HTTP session path in cbi.session()
                def execute(self, sql):
                    srv.query(sql)
                _request = execute
                open_query_adbc = staticmethod(srv.open_query_adbc)
                def query(self, sql):
                    resp = srv.query(sql)
                    if "rows" not in resp or not isinstance(resp["rows"], list):
                        raise RuntimeError("Missing or invalid 'rows' in Lakeserve response")
                    rows = resp["rows"]
                    out = []
                    for r in rows:
                        out.append(tuple(None if v is None else int(v) for v in r))
                    return out
                def create_table(self, schema):
                    cols = ", ".join(
                        f"{c.name} {'BIGINT' if c.kind == 'I' else ('DOUBLE' if c.kind == 'F' else ('DATE' if c.kind == 'D' else 'STRING'))}"
                        for c in schema.columns
                    )
                    srv.query(f"CREATE TABLE {schema.name} ({cols})")

            recs = cbi.mixed(_Adapter())
            wh_bytes = srv.warehouse_bytes()
            tot = sum(statistics.median(r["ms"]) for r in recs if r.get("ms")) / 1000.0
            res["CostBench (Mixed)"] = {"threads": THREADS, "transport": TRANSPORT, "total_s": tot, "ok": len(recs), "total_q": len(recs), "bytes": wh_bytes, "records": recs}
            print(f"[ls:cloud_bi] {'CostBench (Mixed)':26s}: {tot*1000:.2f}ms, size={wh_bytes/1024:.1f}KiB", flush=True)
    finally:
        shutil.rmtree(ls_dir, ignore_errors=True)

    out_path.write_text(json.dumps(res, indent=2))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--smoke", action="store_true", help="Only run SF=0.1 across scalable suites + cloud_bi")
    ap.add_argument("--suites", nargs="+", default=["tpch", "tpcds", "clickbench", "analytics", "cloud_bi"])
    ap.add_argument("--sfs", nargs="+", type=float, default=None)
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--out-dir", type=str, default=None)
    args = ap.parse_args()
    global THREADS, OUT_DIR
    THREADS = args.threads
    if args.out_dir:
        OUT_DIR = Path(args.out_dir)
    elif THREADS != 8:
        OUT_DIR = LS_ROOT / f"results_{THREADS}t"
    _init_runtime(THREADS)

    sfs = [0.1] if args.smoke else (args.sfs if args.sfs else ALL_SFS)
    t0 = time.monotonic()
    if "tpch" in args.suites:
        bench_tpc_or_cb("tpch", sfs, 22, BASE / "fixtures/tpch/queries/duckdb")
    if "tpcds" in args.suites:
        bench_tpc_or_cb("tpcds", sfs, 99, BASE / "fixtures/tpcds/queries-duckdb/duckdb")
    if "clickbench" in args.suites:
        bench_tpc_or_cb("clickbench", sfs, 43, BASE / "fixtures/clickbench/queries-tinylamb/tinylamb")
    if "analytics" in args.suites:
        bench_analytics(sfs)
    if "cloud_bi" in args.suites:
        bench_cloud_bi()
    print(f"[ls:DONE] elapsed={time.monotonic() - t0:.1f}s", flush=True)


if __name__ == "__main__":
    main()
