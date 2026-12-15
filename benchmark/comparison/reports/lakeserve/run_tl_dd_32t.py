#!/usr/bin/env python3
"""Fresh 32T / 24 GiB benchmark of TinyLamb (v4) and DuckDB 2.0.0 across all 12 suites on evo-x2."""
import argparse
import datetime
import hashlib
import json
import math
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
COMPARISON_DIR = Path(os.environ.get("COMPARISON_DIR", str(Path(__file__).resolve().parents[2])))
if str(COMPARISON_DIR) not in sys.path:
    sys.path.insert(0, str(COMPARISON_DIR))
import suite_metrics
TL_CMP = Path(os.environ.get("TINYLAMB_TPCDS_COMPARE", str(BASE / "bin/v4/tinylamb_tpcds_compare")))
TL_SRV = Path(os.environ.get("TINYLAMB_SERVER", str(BASE / "bin/v4/tinylamb_server")))
TMP_DIR = BASE / "sf_scaling_12/tmp"

duckdb = None
tpcds = None
ab = None
adbc_support = None

SFS = [0.1, 0.3, 1.0, 3.0, 10.0, 30.0, 100.0]
FAMS = ["job", "stats_ceb", "h2o", "ldbc_snb", "bigbench"]


def _init_runtime(threads: int, out_dir: Path | None = None):
    global duckdb, tpcds, ab, adbc_support, OUT_ROOT, TL_OUT, DD_OUT
    OUT_ROOT = out_dir if out_dir is not None else (
        Path(os.environ.get("LAKESERVE_BENCH_ROOT", str(Path.home() / "lakeserve-bench"))) /
        f"results_{threads}t")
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
    os.environ.setdefault("TINYLAMB_GOOGLESQL_BIN", str(BASE / "bin/execute_query"))
    os.environ["TINYLAMB_MEMORY_LIMIT_BYTES"] = "25769803776"
    os.environ["TINYLAMB_COLUMNAR_CACHE_BYTES"] = "25769803776"
    TMP_DIR.mkdir(parents=True, exist_ok=True)
    os.environ["TINYLAMB_TEMP"] = str(TMP_DIR)
    os.environ["TINYLAMB_TEMP_DIR"] = str(TMP_DIR)
    os.environ["TMPDIR"] = str(TMP_DIR)
    for p in (COMPARISON_DIR, BASE, BASE / "comparison"):
        if str(p) not in sys.path:
            sys.path.insert(0, str(p))
    import duckdb as _duckdb
    import tpcds as _tpcds
    import analytics_bench as _ab
    import adbc_support as _adbc_support
    duckdb = _duckdb
    tpcds = _tpcds
    ab = _ab
    adbc_support = _adbc_support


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


def _normalize_value(value):
    return suite_metrics.normalize_cell(value)


def _summarize_rows(rows: list, *, ordered: bool = False) -> dict:
    return suite_metrics.summarize_rows(rows, ordered=ordered)


def _cache_meta(threads: int, binary_path: Path | None, db_path: Path, q_dir: Path, n_q: int) -> dict:
    meta = {
        "threads": threads,
        "db": str(db_path.resolve()),
        "q_dir": str(q_dir.resolve()),
        "n_q": n_q,
        "validation_version": 2,
    }
    if binary_path is not None and binary_path.exists():
        st = binary_path.stat()
        meta["binary"] = str(binary_path.resolve())
        meta["binary_size"] = st.st_size
        meta["binary_mtime_ns"] = st.st_mtime_ns
    return meta


def _load_valid_cache(cache_path: Path, expected_meta: dict, *, require_rows: bool = False):
    meta_path = cache_path.with_suffix(".meta.json")
    results_path = cache_path.with_suffix(".results.json")
    rows_path = cache_path.with_suffix(".rows.json")
    if not cache_path.exists() or not meta_path.exists() or not results_path.exists():
        return None
    if require_rows and not rows_path.exists():
        return None
    try:
        if json.loads(meta_path.read_text()) != expected_meta:
            return None
        rows_data = json.loads(rows_path.read_text()) if rows_path.exists() else {}
        return json.loads(cache_path.read_text()), json.loads(results_path.read_text()), rows_data
    except (OSError, ValueError):
        return None


def _save_cache(cache_path: Path, data: dict, meta: dict, results_data: dict, rows_data: dict | None = None):
    cache_path.write_text(json.dumps(data, indent=2))
    cache_path.with_suffix(".meta.json").write_text(json.dumps(meta, indent=2))
    cache_path.with_suffix(".results.json").write_text(json.dumps(results_data, indent=2))
    if rows_data is not None:
        cache_path.with_suffix(".rows.json").write_text(json.dumps(rows_data))


def _query_is_ordered(q_dir: Path, q: int) -> bool:
    sql_path = q_dir / f"q{q}.sql"
    if not sql_path.is_file():
        return False
    return suite_metrics.has_top_level_order_by(sql_path.read_text())


def _fmt_engine_total(agg: dict) -> str:
    if agg["total_s"] is not None:
        return f"{agg['total_s']:7.3f}s"
    return f"INC({agg['partial_total_s']:.3f}s)"


def bench_tl_worker(
    cache_path: Path,
    tl_db: Path,
    q_dir: Path,
    n_q: int,
    timeout_s: int,
    ref_rows: dict | None = None,
    ref_summaries: dict | None = None,
):
    meta = _cache_meta(THREADS, TL_CMP, tl_db, q_dir, n_q)
    driver = adbc_support.embedded_library(TL_CMP)
    command = [str(TL_CMP), str(tl_db), "--serve", str(q_dir), str(THREADS)]
    if driver is not None:
        meta["transport"] = "adbc-tinylamb-embedded"
        meta["adbc_sha256"] = tpcds.sha(driver)
        command = tpcds.embedded_worker(driver, tl_db, q_dir, THREADS)
    cached = _load_valid_cache(cache_path, meta)
    if cached is not None:
        res, res_meta, _ = cached
        return res, res_meta.get("results", {}), res_meta.get("errors", {})
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    log_f = cache_path.with_suffix(".log").open("w")
    worker = tpcds.Worker(command, log_f, timeout_s)
    res = {}
    q_summaries = {}
    errors = {}
    try:
        for q in range(1, n_q + 1):
            q_key = str(q)
            ordered = _query_is_ordered(q_dir, q)
            samples = []
            first_rows = None
            first_summary = None
            q_err = None
            for rep in range(4):
                r = worker.query(f"q{q}.sql")
                if not isinstance(r, dict) or "error" in r:
                    q_err = r.get("error", "invalid response") if isinstance(r, dict) else f"non-dict response: {type(r).__name__}"
                    samples = []
                    break
                if "ms" not in r or "rows" not in r or not isinstance(r["rows"], list):
                    q_err = "missing 'ms' or valid 'rows' in worker response"
                    samples = []
                    break
                rows = r["rows"]
                summary = _summarize_rows(rows, ordered=ordered)
                if first_summary is None:
                    first_rows = rows
                    first_summary = summary
                elif (
                    summary["row_count"] != first_summary["row_count"]
                    or summary["checksum"] != first_summary["checksum"]
                ):
                    q_err = (
                        f"inconsistent repeats: rep {rep} "
                        f"(rows={summary['row_count']}, sha={summary['checksum'][:12]}) != "
                        f"rep 0 (rows={first_summary['row_count']}, sha={first_summary['checksum'][:12]})"
                    )
                    samples = []
                    break
                if rep >= 1:
                    samples.append(r["ms"])

            if q_err is None and len(samples) == 3 and first_summary is not None:
                if ref_rows is not None and q_key in ref_rows:
                    mismatch = tpcds.compare(first_rows, ref_rows[q_key], ordered=ordered)
                    if mismatch is not None:
                        q_err = f"DuckDB oracle mismatch: {mismatch}"
                elif ref_summaries is not None and q_key in ref_summaries and ref_summaries[q_key] is not None:
                    ref_sum = ref_summaries[q_key]
                    ref_rc = ref_sum.get("row_count")
                    ref_chk = ref_sum.get("ordered_checksum" if ordered else "checksum") or ref_sum.get("checksum")
                    if ref_rc is not None and first_summary["row_count"] != ref_rc:
                        q_err = f"DuckDB oracle row count mismatch: TL={first_summary['row_count']} != DD={ref_rc}"
                    elif ref_chk is not None and first_summary["checksum"] != ref_chk:
                        q_err = (
                            f"DuckDB oracle checksum mismatch: "
                            f"TL={first_summary['checksum'][:12]} != DD={ref_chk[:12]}"
                        )

            if q_err is not None or len(samples) != 3:
                res[q_key] = None
                errors[q_key] = str(q_err or "incomplete samples")[:300]
                if first_summary is not None:
                    q_summaries[q_key] = first_summary
                print(f"    [tl ERR] {cache_path.name} q{q}: {errors[q_key]}", flush=True)
            else:
                res[q_key] = statistics.median(samples)
                q_summaries[q_key] = first_summary
    finally:
        worker.close()
        log_f.close()
    _save_cache(cache_path, res, meta, {"results": q_summaries, "errors": errors})
    return res, q_summaries, errors


def bench_dd_db(cache_path: Path, db_path: Path, q_dir: Path, n_q: int):
    meta = _cache_meta(THREADS, None, db_path, q_dir, n_q)
    meta["duckdb_version"] = getattr(duckdb, "__version__", None)
    arrow = adbc_support.duckdb(db_path, threads=THREADS, read_only=True)
    if arrow is not None:
        meta["transport"] = arrow.transport
    cached = _load_valid_cache(cache_path, meta, require_rows=True)
    if cached is not None:
        if arrow is not None:
            arrow.close()
        res, res_meta, rows_data = cached
        return res, res_meta.get("results", {}), rows_data
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    connection = arrow if arrow is not None else duckdb.connect(str(db_path), read_only=True)
    res = {}
    q_summaries = {}
    norm_rows_by_q = {}
    errors = {}
    try:
        if arrow is not None:
            arrow.command("SET memory_limit='24GB'")
        else:
            connection.execute(f"SET threads={THREADS}")
            connection.execute("SET memory_limit='24GB'")
        for q in range(1, n_q + 1):
            q_key = str(q)
            sql = (q_dir / f"q{q}.sql").read_text().strip()
            if "clickbench" in str(cache_path):
                import re as _re
                sql = _re.sub(r"\bFLOAT64\b", "DOUBLE", sql)
                sql = _re.sub(r"\bBYTE_LENGTH\s*\(", "STRLEN(", sql, flags=_re.IGNORECASE)
                sql = _re.sub(r"TIMESTAMP_TRUNC\s*\(\s*([^,]+?)\s*,\s*MINUTE\s*\)", r"DATE_TRUNC('minute', \1)", sql, flags=_re.IGNORECASE)
            samples = []
            first_rows = None
            first_summary = None
            try:
                for rep in range(4):
                    if arrow is not None:
                        ms, rows, _ = arrow.sample(sql)
                    else:
                        t0 = time.perf_counter()
                        rows = connection.execute(sql).fetchall()
                        ms = (time.perf_counter() - t0) * 1000.0
                    norm_rows = tpcds.normalize(rows) if tpcds is not None else _normalize_value(rows)
                    ordered = suite_metrics.has_top_level_order_by(sql)
                    summary = _summarize_rows(norm_rows, ordered=ordered)
                    if first_summary is None:
                        first_rows = norm_rows
                        first_summary = summary
                    elif (
                        summary["row_count"] != first_summary["row_count"]
                        or summary["checksum"] != first_summary["checksum"]
                    ):
                        raise RuntimeError(
                            f"inconsistent repeats: rep {rep} "
                            f"(rows={summary['row_count']}, sha={summary['checksum'][:12]}) != "
                            f"rep 0 (rows={first_summary['row_count']}, sha={first_summary['checksum'][:12]})"
                        )
                    if rep >= 1:
                        samples.append(ms)
                res[q_key] = statistics.median(samples)
                q_summaries[q_key] = first_summary
                norm_rows_by_q[q_key] = first_rows
            except Exception as e:
                print(f"    [dd ERR] {cache_path.name} q{q}: {e}", flush=True)
                res[q_key] = None
                errors[q_key] = str(e)[:300]
    finally:
        connection.close()
    _save_cache(cache_path, res, meta, {"results": q_summaries, "errors": errors}, rows_data=norm_rows_by_q)
    return res, q_summaries, norm_rows_by_q


def main():
    global THREADS
    ap = argparse.ArgumentParser(description="Benchmark TinyLamb and DuckDB across 12 suites at 32T / 24 GiB.")
    ap.add_argument("--threads", type=int, default=THREADS)
    ap.add_argument("--out-dir", type=Path, help="separate new measurements from earlier runs")
    args = ap.parse_args()
    THREADS = args.threads
    _init_runtime(THREADS, args.out_dir)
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
            dd_db = duck_cb_db(sf) if suite == "clickbench" else duck_tpc_db(suite, sf)
            dd_res, dd_summaries, dd_rows = bench_dd_db(DD_OUT / suite / f"{tag}.json", dd_db, dd_qdir, n_q)
            dd_agg = suite_metrics.summarize_engine_timings(dd_res, total_q=n_q)

            tl_db = (BASE / "fixtures/clickbench/tlcs/native" if sf == 100.0 else BASE / "sf_scaling_12/clickbench" / tag / "tlcs/tinylamb") if suite == "clickbench" else tl_tpc_db(suite, sf)
            tl_res, _tl_summaries, tl_errors = bench_tl_worker(
                TL_OUT / suite / f"{tag}.json",
                tl_db,
                tl_qdir,
                n_q,
                300 if sf >= 30 else 120,
                ref_rows=dd_rows,
                ref_summaries=dd_summaries,
            )
            tl_agg = suite_metrics.summarize_engine_timings(tl_res, total_q=n_q)
            cmp = suite_metrics.compare_suite_timings(
                tl_res, dd_res, candidate_name="tinylamb", baseline_name="duckdb"
            )
            cmp_path = OUT_ROOT / "comparisons" / suite / f"{tag}.json"
            cmp_path.parent.mkdir(parents=True, exist_ok=True)
            cmp_path.write_text(json.dumps({"tinylamb": tl_agg, "duckdb": dd_agg, "comparison": cmp}, indent=2))
            err_note = f" ({len(tl_errors)} errs)" if tl_errors else ""
            gm = f"{cmp['geomean_ratio']:.2f}x" if cmp["geomean_ratio"] is not None else "n/a"
            med = f"{cmp['median_ratio']:.2f}x" if cmp["median_ratio"] is not None else "n/a"
            wr = f"{cmp['wins']}/{cmp['common_queries']}"
            db1 = f"{cmp['drop_best_1_sum_ratio']:.2f}x" if cmp["drop_best_1_sum_ratio"] is not None else "n/a"
            print(
                f"[{THREADS}T:{suite:10s}] SF={sf_label(sf):4s} | "
                f"TL={_fmt_engine_total(tl_agg)} ({tl_agg['ok']}/{n_q}){err_note} | "
                f"DD={_fmt_engine_total(dd_agg)} ({dd_agg['ok']}/{n_q}) | "
                f"gm={gm} med={med} win={wr} drop1={db1}",
                flush=True,
            )

    # 2. Analytics 5 suites (SF=0.1..100) for TinyLamb + DuckDB at THREADS
    for sf in SFS:
        tag = sf_tag(sf)
        jsonl_path = OUT_ROOT / "analytics" / f"{tag}.jsonl"
        jsonl_path.parent.mkdir(parents=True, exist_ok=True)
        if not jsonl_path.exists():
            tmp_out = OUT_ROOT / "analytics" / f"tmp_{tag}"
            if tmp_out.exists():
                shutil.rmtree(tmp_out)
            cmd = [
                str(PY_BIN), str(COMPARISON_DIR / "analytics_bench.py"),
                "--output", str(tmp_out), "--scale", str(sf),
                "--engines", "tinylamb", "duckdb",
                "--threads", str(THREADS), "--read-workers", str(THREADS),
                "--repeats", "3", "--warmup", "1", "--timeout", "180",
                "--server", str(TL_SRV), "--tinylamb-port", "55447",
            ]
            print(f"[{THREADS}T:analytics] Running tinylamb+duckdb SF={sf_label(sf)}...", flush=True)
            subprocess.run(cmd, check=True, env=os.environ)
            jsonl_path.write_text((tmp_out / "results.jsonl").read_text())
            shutil.rmtree(tmp_out, ignore_errors=True)
        rows = [json.loads(l) for l in jsonl_path.read_text().splitlines() if l.strip()]
        fam_by_eng = {eng: {f: {} for f in FAMS} for eng in ("tinylamb", "duckdb")}
        for r in rows:
            eng = r.get("engine")
            fam = r.get("family")
            if eng in fam_by_eng and fam in fam_by_eng[eng]:
                ok = r.get("status") == "ok" and r.get("median_ms") is not None
                fam_by_eng[eng][fam][r["query"]] = r["median_ms"] if ok else None
        for eng in ("tinylamb", "duckdb"):
            parts = []
            for f in FAMS:
                total_q = len(ab.FAMILY_BY_KEY[f].queries) if ab is not None and f in ab.FAMILY_BY_KEY else len(fam_by_eng[eng][f])
                agg = suite_metrics.summarize_engine_timings(fam_by_eng[eng][f], total_q=total_q)
                parts.append(f"{f}={_fmt_engine_total(agg).strip()}({agg['ok']}/{agg['total_q']})")
            print(f"[{THREADS}T:analytics:{eng:8s}] SF={sf_label(sf):4s}: " + " | ".join(parts), flush=True)
        fam_cmps = {
            f: suite_metrics.compare_suite_timings(
                fam_by_eng["tinylamb"][f],
                fam_by_eng["duckdb"][f],
                candidate_name="tinylamb",
                baseline_name="duckdb",
            )
            for f in FAMS
        }
        (OUT_ROOT / "analytics" / f"{tag}.comparison.json").write_text(json.dumps(fam_cmps, indent=2))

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
            [str(PY_BIN), str(COMPARISON_DIR / "cloud_bi_bench.py"),
             "--output", str(cbi_dir), "--engines", "tinylamb", "duckdb",
             "--threads", str(THREADS), "--repeats", "3", "--server", str(TL_SRV)],
            check=True, env=os.environ,
        )
    print(f"[{THREADS}T:TL+DD DONE] elapsed={time.monotonic() - t_all:.1f}s", flush=True)


if __name__ == "__main__":
    main()
