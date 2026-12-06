#!/usr/bin/env python3
"""Fresh 32T / 24 GiB benchmark of TinyLamb (v4) and DuckDB 2.0.0 across all 12 suites on evo-x2."""
import argparse
import json
import os
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

THREADS = 32

BASE = Path(os.environ.get("BENCH_BASE", str(Path.home() / "evo-bench-12suites")))
OUT_ROOT = Path(os.environ.get("LAKESERVE_BENCH_ROOT", str(Path.home() / "lakeserve-bench"))) / "results_32t"
TL_OUT = OUT_ROOT / "tinylamb"
DD_OUT = OUT_ROOT / "duckdb"

PY_BIN = Path(sys.executable)
TL_CMP = Path(os.environ.get("TINYLAMB_TPCDS_COMPARE", str(BASE / "bin/v4/tinylamb_tpcds_compare")))
TL_SRV = Path(os.environ.get("TINYLAMB_SERVER", str(BASE / "bin/v4/tinylamb_server")))
TMP_DIR = BASE / "sf_scaling_12/tmp"

duckdb = None
tpcds = None
ab = None

SFS = [0.1, 0.3, 1.0, 3.0, 10.0, 30.0, 100.0]
FAMS = ["job", "stats_ceb", "h2o", "ldbc_snb", "bigbench"]


def _init_runtime(threads: int):
    global duckdb, tpcds, ab, OUT_ROOT, TL_OUT, DD_OUT
    OUT_ROOT = Path(os.environ.get("LAKESERVE_BENCH_ROOT", str(Path.home() / "lakeserve-bench"))) / f"results_{threads}t"
    TL_OUT = OUT_ROOT / "tinylamb"
    DD_OUT = OUT_ROOT / "duckdb"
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
    TL_OUT.mkdir(parents=True, exist_ok=True)
    DD_OUT.mkdir(parents=True, exist_ok=True)
    os.environ["LD_LIBRARY_PATH"] = str(BASE / "bin") + (
        ":" + os.environ["LD_LIBRARY_PATH"] if os.environ.get("LD_LIBRARY_PATH") else ""
    )
    os.environ["TINYLAMB_GOOGLESQL_BIN"] = str(BASE / "bin/execute_query")
    os.environ["TINYLAMB_MEMORY_LIMIT_BYTES"] = "25769803776"
    os.environ["TINYLAMB_COLUMNAR_CACHE_BYTES"] = "25769803776"
    TMP_DIR.mkdir(parents=True, exist_ok=True)
    os.environ["TINYLAMB_TEMP"] = str(TMP_DIR)
    os.environ["TMPDIR"] = str(TMP_DIR)
    if str(BASE) not in sys.path:
        sys.path.insert(0, str(BASE))
    if str(BASE / "comparison") not in sys.path:
        sys.path.insert(0, str(BASE / "comparison"))
    import duckdb as _duckdb
    import tpcds as _tpcds
    import analytics_bench as _ab
    duckdb = _duckdb
    tpcds = _tpcds
    ab = _ab


def sf_tag(sf: float) -> str:
    s = str(int(sf)) if float(sf).is_integer() else str(sf)
    return "sf" + s.replace(".", "_")


def sf_label(sf: float) -> str:
    return str(int(sf)) if float(sf).is_integer() else str(sf)


def tl_tpc_db(suite: str, sf: float) -> Path:
    prefix = "native" if suite == "tpch" else "tinylamb"
    if sf in (0.1, 0.3, 1.0, 3.0):
        return BASE / "sf_scaling" / sf_tag(sf) / suite / "tlcs" / prefix
    if sf == 10.0:
        return BASE / "fixtures" / suite / "tlcs" / prefix
    if sf == 30.0:
        return BASE / "sf30" / suite / "tlcs" / prefix
    if sf == 100.0:
        return BASE / "sf100" / suite / "tlcs" / prefix
    raise ValueError(sf)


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


def _cache_meta(threads: int, binary_path: Path | None, db_path: Path, q_dir: Path, n_q: int) -> dict:
    meta = {
        "threads": threads,
        "db": str(db_path.resolve()),
        "q_dir": str(q_dir.resolve()),
        "n_q": n_q,
    }
    if binary_path is not None and binary_path.exists():
        st = binary_path.stat()
        meta["binary"] = str(binary_path.resolve())
        meta["binary_size"] = st.st_size
        meta["binary_mtime_ns"] = st.st_mtime_ns
    return meta


def _load_valid_cache(cache_path: Path, expected_meta: dict):
    meta_path = cache_path.with_suffix(".meta.json")
    if not cache_path.exists() or not meta_path.exists():
        return None
    try:
        if json.loads(meta_path.read_text()) != expected_meta:
            return None
        return json.loads(cache_path.read_text())
    except (OSError, ValueError):
        return None


def _save_cache(cache_path: Path, data: dict, meta: dict):
    cache_path.write_text(json.dumps(data, indent=2))
    cache_path.with_suffix(".meta.json").write_text(json.dumps(meta, indent=2))


def bench_tl_worker(cache_path: Path, tl_db: Path, q_dir: Path, n_q: int, timeout_s: int):
    meta = _cache_meta(THREADS, TL_CMP, tl_db, q_dir, n_q)
    cached = _load_valid_cache(cache_path, meta)
    if cached is not None:
        return cached
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    log_f = cache_path.with_suffix(".log").open("w")
    worker = tpcds.Worker([str(TL_CMP), str(tl_db), "--serve", str(q_dir), str(THREADS)], log_f, timeout_s)
    res = {}
    try:
        for q in range(1, n_q + 1):
            samples = []
            for rep in range(4):
                r = worker.query(f"q{q}.sql")
                if "error" in r:
                    samples = []
                    break
                if rep >= 1:
                    samples.append(r["ms"])
            res[str(q)] = statistics.median(samples) if len(samples) == 3 else None
    finally:
        worker.close()
        log_f.close()
    _save_cache(cache_path, res, meta)
    return res


def bench_dd_db(cache_path: Path, db_path: Path, q_dir: Path, n_q: int):
    meta = _cache_meta(THREADS, None, db_path, q_dir, n_q)
    meta["duckdb_version"] = getattr(duckdb, "__version__", None)
    cached = _load_valid_cache(cache_path, meta)
    if cached is not None:
        return cached
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(db_path), read_only=True)
    con.execute(f"SET threads={THREADS}")
    con.execute("SET memory_limit='24GB'")
    res = {}
    try:
        for q in range(1, n_q + 1):
            sql = (q_dir / f"q{q}.sql").read_text().strip()
            if "clickbench" in str(cache_path):
                import re as _re
                sql = _re.sub(r"\bFLOAT64\b", "DOUBLE", sql)
                sql = _re.sub(r"\bBYTE_LENGTH\s*\(", "STRLEN(", sql, flags=_re.IGNORECASE)
                sql = _re.sub(r"TIMESTAMP_TRUNC\s*\(\s*([^,]+?)\s*,\s*MINUTE\s*\)", r"DATE_TRUNC('minute', \1)", sql, flags=_re.IGNORECASE)
            samples = []
            try:
                for rep in range(4):
                    t0 = time.perf_counter()
                    con.execute(sql).fetchall()
                    ms = (time.perf_counter() - t0) * 1000.0
                    if rep >= 1:
                        samples.append(ms)
                res[str(q)] = statistics.median(samples)
            except Exception as e:
                print(f"    [dd ERR] {cache_path.name} q{q}: {e}", flush=True)
                res[str(q)] = None
    finally:
        con.close()
    _save_cache(cache_path, res, meta)
    return res


def main():
    global THREADS
    ap = argparse.ArgumentParser(description="Benchmark TinyLamb and DuckDB across 12 suites at 32T / 24 GiB.")
    ap.add_argument("--threads", type=int, default=THREADS)
    args = ap.parse_args()
    THREADS = args.threads
    _init_runtime(THREADS)
    t_all = time.monotonic()

    # 1. TPC-H, TPC-DS, ClickBench for TinyLamb (v4, 32T) and DuckDB (2.0.0, 32T)
    suites = [
        ("tpch", 22, BASE / "fixtures/tpch/queries/tinylamb", BASE / "fixtures/tpch/queries/duckdb"),
        ("tpcds", 99, BASE / "fixtures/tpcds/queries-tinylamb/tinylamb", BASE / "fixtures/tpcds/queries-duckdb/duckdb"),
        ("clickbench", 43, BASE / "fixtures/clickbench/queries-tinylamb/tinylamb", BASE / "fixtures/clickbench/queries-tinylamb/tinylamb"),
    ]
    for suite, n_q, tl_qdir, dd_qdir in suites:
        for sf in SFS:
            tag = sf_tag(sf)
            tl_db = (BASE / "fixtures/clickbench/tlcs/native" if sf == 100.0 else BASE / "sf_scaling_12/clickbench" / tag / "tlcs/tinylamb") if suite == "clickbench" else tl_tpc_db(suite, sf)
            tl_res = bench_tl_worker(TL_OUT / suite / f"{tag}.json", tl_db, tl_qdir, n_q, 300 if sf >= 30 else 120)
            tl_tot = sum(v for v in tl_res.values() if v is not None) / 1000.0
            tl_ok = sum(1 for v in tl_res.values() if v is not None)

            dd_db = duck_cb_db(sf) if suite == "clickbench" else duck_tpc_db(suite, sf)
            dd_res = bench_dd_db(DD_OUT / suite / f"{tag}.json", dd_db, dd_qdir, n_q)
            dd_tot = sum(v for v in dd_res.values() if v is not None) / 1000.0
            dd_ok = sum(1 for v in dd_res.values() if v is not None)
            print(f"[{THREADS}T:{suite:10s}] SF={sf_label(sf):4s} | TL={tl_tot:7.3f}s ({tl_ok}/{n_q}) | DD={dd_tot:7.3f}s ({dd_ok}/{n_q})", flush=True)

    # 2. Analytics 5 suites (SF=0.1..100) for TinyLamb + DuckDB at 32T
    for sf in SFS:
        tag = sf_tag(sf)
        jsonl_path = OUT_ROOT / "analytics" / f"{tag}.jsonl"
        jsonl_path.parent.mkdir(parents=True, exist_ok=True)
        if not jsonl_path.exists():
            tmp_out = OUT_ROOT / "analytics" / f"tmp_{tag}"
            if tmp_out.exists():
                shutil.rmtree(tmp_out)
            combined_lines = []
            for eng in ("tinylamb", "duckdb"):
                if tmp_out.exists():
                    shutil.rmtree(tmp_out)
                cmd = [
                    str(PY_BIN), str(BASE / "comparison/analytics_bench.py"),
                    "--output", str(tmp_out), "--scale", str(sf),
                    "--engines", eng,
                    "--threads", str(THREADS), "--read-workers", str(THREADS),
                    "--repeats", "3", "--warmup", "1", "--timeout", "180",
                    "--server", str(TL_SRV), "--tinylamb-port", "55447",
                ]
                print(f"[32T:analytics] Running {eng} SF={sf_label(sf)}...", flush=True)
                subprocess.run(cmd, check=True, env=os.environ)
                combined_lines.extend((tmp_out / "results.jsonl").read_text().splitlines())
                shutil.rmtree(tmp_out, ignore_errors=True)
            jsonl_path.write_text("\n".join(combined_lines) + "\n")
        rows = [json.loads(l) for l in jsonl_path.read_text().splitlines() if l.strip()]
        for eng in ("tinylamb", "duckdb"):
            ft = {f: 0.0 for f in FAMS}
            for r in rows:
                if r.get("engine") == eng and r.get("status") == "ok" and r.get("median_ms") is not None:
                    ft[r["family"]] += r["median_ms"] / 1000.0
            print(f"[32T:analytics:{eng:8s}] SF={sf_label(sf):4s}: " + " | ".join(f"{f}={ft[f]:.3f}s" for f in FAMS), flush=True)

    # 3. Cloud BI 4 fixed suites for TinyLamb + DuckDB at THREADS
    cbi_meas = OUT_ROOT / "cloud_bi" / "measurements.json"
    cbi_complete = False
    if cbi_meas.exists():
        try:
            cbi_complete = json.loads(cbi_meas.read_text()).get("complete") is True
        except (OSError, ValueError):
            cbi_complete = False
    if not cbi_complete:
        cbi_dir = OUT_ROOT / "cloud_bi"
        if cbi_dir.exists():
            shutil.rmtree(cbi_dir)
        print(f"[{THREADS}T:cloud_bi] Running 4 Cloud/BI suites TL+DD...", flush=True)
        subprocess.run(
            [str(PY_BIN), str(BASE / "comparison/cloud_bi_bench.py"),
             "--output", str(cbi_dir), "--engines", "tinylamb", "duckdb",
             "--threads", str(THREADS), "--repeats", "3", "--server", str(TL_SRV)],
            check=True, env=os.environ,
        )
    print(f"[{THREADS}T:TL+DD DONE] elapsed={time.monotonic() - t_all:.1f}s", flush=True)


if __name__ == "__main__":
    main()
