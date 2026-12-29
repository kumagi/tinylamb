#!/usr/bin/env python3
"""Fast, reproducible Phase 0->3 A/B benchmark harness for tinylamb.

Runs built C++ binaries (tinylamb, tinylamb_tpcds_compare,
tinylamb_tpcds_benchmark, tinylamb_tpcc_benchmark,
tinylamb_ooc_baseline_measure, tinylamb_expression_jit_benchmark) across:
  - Warm in-process SQL sessions (`sql_session`: 500k rows default, 1T->32T
    pure execution latency & scaling without per-query CLI/parser startup cost)
  - 1T / 4T / 8T / 16T / 32T multicore scaling sweeps (`sql_micro`, `tpcds`)
  - Large-data OOC budgets (`ooc_sql`: 512M / 1G) and tight-budget forced-spill
    OOC benchmarks (`ooc_spill`: 32M, 64M on 500k rows verifying real
    `spill_bytes > 0`, execution time, and Peak RSS under the grant policy)
  - High-cardinality GROUP BY & Top-K aggregation
  - Multi-table star JOINs & Window/ORDER BY sorts
  - TPC-DS subset & OLTP TPC-C throughput/wait profiles
  - OOC RSS-vs-tracked memory audit & optional JIT kernels

Outputs structured JSON and GitHub-flavored Markdown tables, and supports
direct A/B comparison (`compare baseline.json candidate.json`) reporting
sum ratio, geomean, median, p90, win rate, drop-best-1, scaling efficiency,
peak RSS, and RSS-tracked deltas.
"""

from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import re
import resource
import selectors
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Callable, Mapping, Sequence


DEFAULT_THREADS = (1, 4, 8, 16, 32)
DEFAULT_OOC_BUDGETS = ("512M", "1G")
DEFAULT_OOC_SPILL_BUDGETS = ("32M", "64M")
DEFAULT_OOC_SPILL_QUICK_BUDGETS = ("8M", "16M")
ALL_LANES = ("sql_session", "sql_micro", "ooc_sql", "ooc_spill", "ooc_measure", "tpcds", "tpcds_s10", "tpch_std", "tpcc", "jit")
DEFAULT_LANES = ("sql_session", "sql_micro", "ooc_sql", "ooc_spill", "ooc_measure", "tpcds", "tpcc")

_SIZE_UNITS = {
    "": 1,
    "B": 1,
    "K": 1024,
    "KB": 1024,
    "KIB": 1024,
    "M": 1024**2,
    "MB": 1024**2,
    "MIB": 1024**2,
    "G": 1024**3,
    "GB": 1024**3,
    "GIB": 1024**3,
    "T": 1024**4,
    "TB": 1024**4,
    "TIB": 1024**4,
}

_MIN_MEMORY_LIMIT_BYTES = 1 << 30  # 1 GiB minimum enforced by ProcessMemoryBudget


def parse_byte_size(spec: str) -> int:
    """Parse byte size specs like '512M', '1G', '256MiB', or raw integer bytes."""
    text = spec.strip()
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*([A-Za-z]*)", text)
    if not m:
        raise ValueError(f"invalid byte size specification: {spec!r}")
    number = float(m.group(1))
    unit = m.group(2).upper()
    if unit not in _SIZE_UNITS:
        raise ValueError(f"unknown byte size unit {m.group(2)!r} in {spec!r}")
    value = int(number * _SIZE_UNITS[unit])
    if value <= 0:
        raise ValueError(f"byte size must be positive: {spec!r}")
    return value


def build_ooc_env(budget_spec: str, temp_dir: Path) -> dict[str, str]:
    """Build exact decimal TINYLAMB_* OOC env vars for a budget spec.

    ProcessMemoryBudget parses TINYLAMB_MEMORY_LIMIT_BYTES as a pure decimal
    integer and clamps values < 1 GiB up to 1 GiB. For sub-GiB budgets (such as
    '512M', '64M', or explicit '<query>/<op>' pairs like '32M/8M'), we set
    TINYLAMB_MEMORY_LIMIT_BYTES to 1 GiB and cap TINYLAMB_QUERY_MEMORY_BYTES so
    operators exercise OOC spilling under the real grant-splitting policy. Only
    explicit '<query>/<op>' diagnostic specs set TINYLAMB_OP_MEMORY_BYTES.
    """
    env = {
        "TINYLAMB_TEMP": str(temp_dir),
        "TINYLAMB_TEMP_DIR": str(temp_dir),
    }
    lower = budget_spec.strip().lower()
    if lower in ("always-spill", "always_spill"):
        env["TINYLAMB_MEMORY_LIMIT_BYTES"] = str(_MIN_MEMORY_LIMIT_BYTES)
        env["TINYLAMB_ALWAYS_SPILL"] = "1"
        return env
    if lower == "default":
        return env

    if "/" in budget_spec:
        parts = [p.strip() for p in budget_spec.split("/", 1)]
        if len(parts) != 2 or not parts[0] or not parts[1]:
            raise ValueError(f"invalid query/op budget specification: {budget_spec!r}")
        query_bytes = parse_byte_size(parts[0])
        op_bytes = parse_byte_size(parts[1])
        mem_limit = max(query_bytes, _MIN_MEMORY_LIMIT_BYTES)
        env["TINYLAMB_MEMORY_LIMIT_BYTES"] = str(mem_limit)
        env["TINYLAMB_QUERY_MEMORY_BYTES"] = str(query_bytes)
        env["TINYLAMB_OP_MEMORY_BYTES"] = str(op_bytes)
        return env

    requested = parse_byte_size(budget_spec)
    mem_limit = max(requested, _MIN_MEMORY_LIMIT_BYTES)
    env["TINYLAMB_MEMORY_LIMIT_BYTES"] = str(mem_limit)
    if requested < _MIN_MEMORY_LIMIT_BYTES:
        env["TINYLAMB_QUERY_MEMORY_BYTES"] = str(requested)
    else:
        env["TINYLAMB_QUERY_MEMORY_BYTES"] = str(requested // 2)
    return env


def available_cpus() -> list[int]:
    if hasattr(os, "sched_getaffinity"):
        try:
            cpus = sorted(os.sched_getaffinity(0))
            if cpus:
                return cpus
        except OSError:
            pass
    count = os.cpu_count() or 1
    return list(range(count))


def resolve_thread_schedule(requested: Sequence[int], avail_count: int) -> list[int]:
    """Filter requested thread counts to available CPUs without duplicates."""
    out: list[int] = []
    for t in requested:
        if t < 1:
            raise ValueError(f"thread count must be >= 1, got {t}")
        clamped = min(t, max(1, avail_count))
        if clamped not in out:
            out.append(clamped)
    return out


def _ru_maxrss_mib(rusage: resource.struct_rusage) -> float:
    # Linux reports ru_maxrss in KiB; macOS reports bytes.
    if sys.platform == "darwin":
        return float(rusage.ru_maxrss) / (1024.0 * 1024.0)
    return float(rusage.ru_maxrss) / 1024.0


def run_process_measured(
    cmd: Sequence[str],
    *,
    stdin_text: str | None = None,
    env_overrides: Mapping[str, str] | None = None,
    cpus: Sequence[int] | None = None,
    cwd: Path | None = None,
    timeout_s: float = 300.0,
) -> dict[str, Any]:
    """Run a child process and measure exact wall ms + child peak RSS via wait4."""
    env = os.environ.copy()
    if env_overrides:
        env.update(env_overrides)

    preexec: Callable[[], None] | None = None
    if cpus and hasattr(os, "sched_setaffinity"):
        cpu_set = set(cpus)

        def _pin() -> None:
            try:
                os.sched_setaffinity(0, cpu_set)
            except OSError:
                pass

        preexec = _pin

    with (
        tempfile.TemporaryFile(mode="w+b") as out_f,
        tempfile.TemporaryFile(mode="w+b") as err_f,
        tempfile.TemporaryFile(mode="w+b") as in_f,
    ):
        stdin_handle = None
        if stdin_text is not None:
            in_f.write(stdin_text.encode("utf-8"))
            in_f.seek(0)
            stdin_handle = in_f

        t0 = time.perf_counter()
        proc = subprocess.Popen(
            list(cmd),
            stdin=stdin_handle,
            stdout=out_f,
            stderr=err_f,
            cwd=str(cwd) if cwd is not None else None,
            env=env,
            preexec_fn=preexec,
        )
        timed_out = False
        rusage = None
        returncode = -1
        deadline = t0 + timeout_s
        if hasattr(os, "wait4"):
            wait_result: list[tuple[int, object]] = []

            def _wait_child() -> None:
                while True:
                    try:
                        _, status_word, ru = os.wait4(proc.pid, 0)
                        wait_result.append((status_word, ru))
                        return
                    except InterruptedError:
                        continue
                    except ChildProcessError:
                        return

            waiter = threading.Thread(target=_wait_child, daemon=True)
            waiter.start()
            waiter.join(timeout=timeout_s)
            if waiter.is_alive():
                timed_out = True
                proc.kill()
                waiter.join()
            if wait_result:
                status, rusage = wait_result[0]
                returncode = os.waitstatus_to_exitcode(status)
                proc.returncode = returncode
            else:
                returncode = proc.wait()
        else:
            try:
                returncode = proc.wait(timeout=timeout_s)
            except subprocess.TimeoutExpired:
                timed_out = True
                proc.kill()
                returncode = proc.wait()

        wall_ms = (time.perf_counter() - t0) * 1000.0
        out_f.seek(0)
        err_f.seek(0)
        stdout = out_f.read().decode("utf-8", errors="replace")
        stderr = err_f.read().decode("utf-8", errors="replace")

    return {
        "returncode": returncode,
        "timed_out": timed_out,
        "wall_ms": wall_ms,
        "peak_rss_mib": _ru_maxrss_mib(rusage) if rusage is not None else None,
        "stdout": stdout,
        "stderr": stderr,
    }


def _git_info(repo_root: Path) -> dict[str, Any]:
    info: dict[str, Any] = {}
    try:
        info["commit"] = subprocess.check_output(
            ["git", "-C", str(repo_root), "rev-parse", "--short=12", "HEAD"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
        info["branch"] = subprocess.check_output(
            ["git", "-C", str(repo_root), "rev-parse", "--abbrev-ref", "HEAD"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
        dirty = subprocess.check_output(
            ["git", "-C", str(repo_root), "status", "--porcelain"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
        info["dirty"] = bool(dirty)
    except (OSError, subprocess.CalledProcessError):
        pass
    return info


def _host_info() -> dict[str, Any]:
    cpu_model = ""
    cpuinfo = Path("/proc/cpuinfo")
    if cpuinfo.is_file():
        for line in cpuinfo.read_text(errors="ignore").splitlines():
            if line.startswith("model name"):
                cpu_model = line.split(":", 1)[1].strip()
                break
    mem_gib = None
    meminfo = Path("/proc/meminfo")
    if meminfo.is_file():
        for line in meminfo.read_text(errors="ignore").splitlines():
            if line.startswith("MemTotal:"):
                parts = line.split()
                if len(parts) >= 2 and parts[1].isdigit():
                    mem_gib = round(int(parts[1]) / (1024.0 * 1024.0), 2)
                break
    return {
        "hostname": platform.node(),
        "platform": platform.platform(),
        "machine": platform.machine(),
        "cpu_model": cpu_model,
        "cpu_count_available": len(available_cpus()),
        "ram_gib": mem_gib,
    }


# ---------------------------------------------------------------------------
# SQL micro-benchmark fixture & queries (via build/tinylamb CLI)
# ---------------------------------------------------------------------------

def _gen_numbers_subquery(limit: int) -> str:
    """Build minimal d10 cross-join subquery covering [0, limit)."""
    if limit <= 0:
        raise ValueError(f"row limit must be positive, got {limit}")
    digits = 1
    cap = 10
    while cap < limit:
        digits += 1
        cap *= 10
    aliases = [f"d{i}" for i in range(digits)]
    expr = " + ".join(
        f"{alias}.x" if i == 0 else f"{alias}.x * {10**i}"
        for i, alias in enumerate(aliases)
    )
    joins = " CROSS JOIN ".join(f"d10 {alias}" for alias in aliases)
    return f"SELECT {expr} AS n FROM {joins}"


def build_sql_fixture_script(num_rows: int) -> str:
    """Build deterministic SQL DDL + data load script for sql_session, sql_micro, and ooc_sql."""
    # Generate digits 0..9 and combine via minimal cross joins to populate N rows
    # fast without exceeding the CLI 16 MiB stdin limit.
    dim_a = max(64, min(4096, num_rows // 20))
    dim_b = max(64, min(2048, num_rows // 40))
    dim_c = max(32, min(1024, num_rows // 80))
    hi_card = max(1000, num_rows // 2)
    dim_a_gen = _gen_numbers_subquery(dim_a)
    dim_b_gen = _gen_numbers_subquery(dim_b)
    dim_c_gen = _gen_numbers_subquery(dim_c)
    fact_gen = _gen_numbers_subquery(num_rows)
    return f"""
CREATE TABLE d10(x INT64);
INSERT INTO d10 VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9);

CREATE TABLE dim_a(k INT64, cat INT64, weight INT64, label STRING(64));
INSERT INTO dim_a
SELECT n, MOD(n, 32), MOD(n * 17 + 3, 100), CONCAT('cat_', CAST(MOD(n, 64) AS STRING))
FROM (
  {dim_a_gen}
) nums
WHERE n < {dim_a};

CREATE TABLE dim_b(k INT64, grp INT64, score FLOAT64);
INSERT INTO dim_b
SELECT n, MOD(n, 64), CAST(MOD(n * 31 + 7, 1000) AS FLOAT64) * 0.25
FROM (
  {dim_b_gen}
) nums
WHERE n < {dim_b};

CREATE TABLE dim_c(k INT64, region INT64, tag STRING(32));
INSERT INTO dim_c
SELECT n, MOD(n, 16), CONCAT('reg_', CAST(MOD(n, 16) AS STRING))
FROM (
  {dim_c_gen}
) nums
WHERE n < {dim_c};

CREATE TABLE fact(
  id INT64,
  a_key INT64,
  b_key INT64,
  c_key INT64,
  hi_key INT64,
  lo_key INT64,
  val1 INT64,
  val2 FLOAT64,
  payload STRING(64)
);
INSERT INTO fact
SELECT
  n AS id,
  MOD(n * 13 + 5, {dim_a}) AS a_key,
  MOD(n * 29 + 11, {dim_b}) AS b_key,
  MOD(n * 7 + 3, {dim_c}) AS c_key,
  MOD(n * 2654435761, {hi_card}) AS hi_key,
  MOD(n, 16) AS lo_key,
  MOD(n * 19 + 1, 10000) AS val1,
  CAST(MOD(n * 37 + 13, 10000) AS FLOAT64) * 0.125 AS val2,
  CONCAT('p_', CAST(MOD(n, 256) AS STRING), '_pad') AS payload
FROM (
  {fact_gen}
) nums
WHERE n < {num_rows}
ORDER BY n;

ANALYZE;
"""


SQL_MICRO_QUERIES: tuple[tuple[str, str, str], ...] = (
    (
        "scan_filter_agg",
        "scan",
        "SELECT COUNT(*) AS c, SUM(val1) AS s1, SUM(val2) AS s2 "
        "FROM fact WHERE val1 >= 2000 AND val1 < 8000 AND lo_key < 12 AND a_key >= 10;",
    ),
    (
        "groupby_low_card",
        "groupby",
        "SELECT lo_key, COUNT(*) AS c, SUM(val1) AS s1, AVG(val2) AS a2 "
        "FROM fact WHERE val1 >= 1000 GROUP BY lo_key ORDER BY lo_key ASC;",
    ),
    (
        "groupby_high_card_topk",
        "groupby",
        "SELECT hi_key, COUNT(*) AS c, SUM(val1) AS s1 "
        "FROM fact GROUP BY hi_key ORDER BY s1 DESC, hi_key ASC LIMIT 50;",
    ),
    (
        "groupby_high_card_full",
        "groupby",
        "SELECT COUNT(*) AS n_groups, SUM(s1) AS total_s1, MAX(c) AS max_c "
        "FROM (SELECT hi_key, COUNT(*) AS c, SUM(val1) AS s1 FROM fact GROUP BY hi_key) g;",
    ),
    (
        "join_star_4way",
        "join",
        "SELECT c.region, a.cat, COUNT(*) AS cnt, SUM(f.val1 + a.weight) AS total_w, AVG(b.score) AS avg_s "
        "FROM fact f "
        "JOIN dim_a a ON f.a_key = a.k "
        "JOIN dim_b b ON f.b_key = b.k "
        "JOIN dim_c c ON f.c_key = c.k "
        "WHERE a.weight >= 20 AND b.score >= 50.0 AND c.region < 12 "
        "GROUP BY c.region, a.cat ORDER BY total_w DESC, c.region ASC, a.cat ASC LIMIT 50;",
    ),
    (
        "sort_window_topk",
        "window",
        "SELECT id, lo_key, val1, rn FROM ("
        "  SELECT id, lo_key, val1, ROW_NUMBER() OVER (PARTITION BY lo_key ORDER BY val1 DESC, id ASC) AS rn "
        "  FROM fact WHERE val1 >= 5000"
        ") w WHERE rn <= 5 ORDER BY lo_key ASC, rn ASC;",
    ),
)

OOC_QUERY_NAMES = ("groupby_high_card_full", "join_star_4way", "sort_window_topk")

# Flat (non-subquery-wrapped) queries that lower directly to the unified OOC
# Pipeline operators (OocGroupAggSink, OocHashJoinSink, OocSortSink,
# OocWindowSink, OocDistinctSink) with `legacy_source_ms=0` and exceed tight
# query budgets (e.g. 32M on 500k rows, 8M on 50k rows; explicit '<q>/<op>' still supported).
# Avoid outer `SELECT COUNT(*) FROM (...)` wrappers here: those route through
# `RelationalPlan(memo-selected)` and report `OOC: op_peak=0B spill_bytes=0B`.
OOC_SPILL_QUERIES: tuple[tuple[str, str, str], ...] = (
    (
        "spill_groupby_high_card",
        "groupby",
        "SELECT hi_key, payload, COUNT(*) AS c, SUM(val1) AS s1 "
        "FROM fact GROUP BY hi_key, payload;",
    ),
    (
        "spill_hash_join_large",
        "join",
        "SELECT a.hi_key, COUNT(*) AS c, SUM(a.val1 + b.val1) AS s "
        "FROM fact a JOIN fact b ON a.id = b.id GROUP BY a.hi_key;",
    ),
    (
        "spill_sort_full",
        "sort",
        "SELECT id, hi_key, val1, payload "
        "FROM fact ORDER BY payload DESC, hi_key ASC, id ASC;",
    ),
    (
        "spill_window_full",
        "window",
        "SELECT id, lo_key, val1, "
        "ROW_NUMBER() OVER (PARTITION BY lo_key ORDER BY payload DESC, hi_key ASC, id ASC) AS rn "
        "FROM fact;",
    ),
    (
        "spill_distinct_wide",
        "distinct",
        "SELECT DISTINCT hi_key, val1, payload FROM fact;",
    ),
)


def _output_digest(stdout: str) -> str:
    lines = [line.strip() for line in stdout.splitlines() if line.strip()]
    h = hashlib.sha256()
    for line in lines:
        h.update(line.encode("utf-8"))
        h.update(b"\n")
    return h.hexdigest()


def parse_explain_analyze_ooc(text: str) -> dict[str, Any]:
    """Extract OOC spill/peak/DOP telemetry from EXPLAIN ANALYZE output.

    Prefers the query-wide `OOC:` summary line (emitted by SqlEngine) so
    counters echoed on both `Pipeline:` and `OOC:` lines are never double-counted.
    """
    metrics: dict[str, Any] = {}
    ooc_line = ""
    for line in text.splitlines():
        if "OOC:" in line:
            ooc_line = line
    scope = ooc_line if ooc_line else text

    m_op_peak = re.findall(r"\bop_peak(?:_bytes)?=(\d+)", scope)
    if m_op_peak:
        metrics["op_peak_bytes"] = max(int(m) for m in m_op_peak)

    for key in ("spill_bytes", "spill_ops", "max_depth", "skew_fallbacks", "reclaim_calls", "reclaim_bytes"):
        matches = re.findall(rf"\b{key}=(\d+)", scope)
        if not matches and ooc_line:
            matches = re.findall(rf"\b{key}=(\d+)", text)
        if matches:
            metrics[key] = max(int(m) for m in matches)

    dop_matches = re.findall(r"\bdop=(\d+)", text)
    if dop_matches:
        metrics["dop"] = max(int(m) for m in dop_matches)

    m_rss = re.search(r"Memory:[^\n]*\brss=(\d+)B", text)
    if m_rss:
        metrics["explain_rss_bytes"] = int(m_rss.group(1))
    m_unacc = re.search(r"Memory:[^\n]*\bunaccounted_rss=(\d+)B", text)
    if m_unacc:
        metrics["explain_unaccounted_rss_bytes"] = int(m_unacc.group(1))
    return metrics


def parse_explain_analyze_timing(text: str) -> dict[str, Any]:
    """Extract Execution Time, Planning Time, Actual Rows, and telemetry from EXPLAIN ANALYZE."""
    out: dict[str, Any] = {}
    m_exec = re.search(r"Execution Time:\s*([0-9]+(?:\.[0-9]+)?)\s*ms", text)
    if m_exec:
        out["execution_ms"] = float(m_exec.group(1))
    m_plan = re.search(r"Planning Time:\s*([0-9]+(?:\.[0-9]+)?)\s*ms", text)
    if m_plan:
        out["planning_ms"] = float(m_plan.group(1))
    m_rows = re.search(r"Actual Rows:\s*(\d+)", text)
    if m_rows:
        out["actual_rows"] = int(m_rows.group(1))
    telemetry = parse_explain_analyze_ooc(text)
    if telemetry:
        out["telemetry"] = telemetry
    return out


def _build_cli_session_script(
    queries: Sequence[tuple[str, str, str]],
    warmup: int,
    repeats: int,
    *,
    include_results: bool = True,
) -> str:
    """Build one multi-statement warm-session script for build/tinylamb."""
    lines = ["BEGIN READ ONLY;"]
    for q_name, _, sql in queries:
        stmt = sql.strip().rstrip(";")
        if include_results:
            lines.append(f"SELECT '__RM_RES_BEGIN__{q_name}__';")
            lines.append(f"{stmt};")
            lines.append(f"SELECT '__RM_RES_END__{q_name}__';")
        for rep in range(warmup + repeats):
            lines.append(f"SELECT '__RM_EA_BEGIN__{q_name}__{rep}__';")
            lines.append(f"EXPLAIN ANALYZE {stmt};")
            lines.append(f"SELECT '__RM_EA_END__{q_name}__{rep}__';")
    lines.append("COMMIT;")
    return "\n".join(lines) + "\n"


def parse_cli_session_output(
    stdout: str,
    queries: Sequence[tuple[str, str, str]],
    warmup: int,
    repeats: int,
) -> dict[str, dict[str, Any]]:
    """Parse per-query result sections and EXPLAIN ANALYZE blocks from one CLI session."""
    sections: dict[str, list[str]] = {}
    active_key: str | None = None
    begin_re = re.compile(r"__RM_(RES|EA)_BEGIN__([A-Za-z0-9_]+?)(?:__(\d+))?__")
    end_re = re.compile(r"__RM_(RES|EA)_END__([A-Za-z0-9_]+?)(?:__(\d+))?__")

    for line in stdout.splitlines():
        m_begin = begin_re.search(line)
        if m_begin:
            kind, q_name, rep = m_begin.group(1), m_begin.group(2), m_begin.group(3)
            active_key = f"{kind}:{q_name}" if rep is None else f"{kind}:{q_name}:{rep}"
            sections[active_key] = []
            continue
        m_end = end_re.search(line)
        if m_end:
            active_key = None
            continue
        if active_key is not None:
            sections[active_key].append(line)

    parsed: dict[str, dict[str, Any]] = {}
    for q_name, category, _ in queries:
        res_lines = sections.get(f"RES:{q_name}")
        digest = _output_digest("\n".join(res_lines)) if res_lines is not None else None
        exec_samples: list[float] = []
        plan_samples: list[float] = []
        actual_rows = None
        telemetry: dict[str, Any] = {}
        missing_rep = None
        for rep in range(warmup + repeats):
            ea_lines = sections.get(f"EA:{q_name}:{rep}")
            if ea_lines is None:
                missing_rep = f"missing EXPLAIN ANALYZE output for repeat {rep}"
                break
            info = parse_explain_analyze_timing("\n".join(ea_lines))
            if "execution_ms" not in info:
                missing_rep = f"missing Execution Time for repeat {rep}"
                break
            if rep >= warmup:
                exec_samples.append(info["execution_ms"])
                if "planning_ms" in info:
                    plan_samples.append(info["planning_ms"])
                if "actual_rows" in info:
                    actual_rows = info["actual_rows"]
                if "telemetry" in info:
                    telemetry = info["telemetry"]
        parsed[q_name] = {
            "category": category,
            "digest": digest,
            "exec_samples_ms": exec_samples,
            "plan_samples_ms": plan_samples,
            "actual_rows": actual_rows,
            "telemetry": telemetry,
            "error": missing_rep,
        }
    return parsed


# ---------------------------------------------------------------------------
# Output parsers for C++ benchmark binaries
# ---------------------------------------------------------------------------

def parse_tpcds_output(stdout: str) -> dict[str, Any]:
    """Parse stdout from tinylamb_tpcds_benchmark."""
    load_s = None
    load_summary = None
    per_q: dict[str, float | None] = {}
    plan_ms: dict[str, float] = {}
    exec_ms: dict[str, float] = {}
    rows: dict[str, int] = {}
    errors: dict[str, str] = {}
    reported_failed = None
    trials: dict[str, dict[str, str]] = {}

    for line in stdout.splitlines():
        line = line.strip()
        if line.startswith("load_seconds="):
            load_s = float(line.split("=", 1)[1])
            continue
        if line.startswith("TPCDS_LOAD_SUMMARY "):
            load_summary = line
            continue
        trial = re.fullmatch(r"TPCDS_TRIAL (\S+) run=(\d+) (START|OK|ERROR)(?: (.*))?", line)
        if trial:
            query, run, state, detail = trial.groups()
            trials.setdefault(query, {})[run] = state + (" " + detail if detail else "")
            continue
        m_err = re.match(r"^TPCDS_PROFILE\s+(\S+)\s+ERROR\s+(.*)$", line)
        if m_err:
            q = m_err.group(1)
            per_q[q] = None
            errors[q] = m_err.group(2).strip()
            continue
        m_ok = re.match(
            r"^TPCDS_PROFILE\s+(\S+)\s+([0-9.]+)\s+ms\s+plan=([0-9.]+)\s+exec=([0-9.]+)\s+rows=(\d+)",
            line,
        )
        if m_ok:
            q = m_ok.group(1)
            per_q[q] = float(m_ok.group(2))
            plan_ms[q] = float(m_ok.group(3))
            exec_ms[q] = float(m_ok.group(4))
            rows[q] = int(m_ok.group(5))
            continue
        m_tot = re.match(r"^TPCDS_TOTAL\s+([0-9.]+)\s+ms\s+failed=(\d+)", line)
        if m_tot:
            reported_failed = int(m_tot.group(2))

    valid = [v for v in per_q.values() if v is not None and v > 0]
    for query, attempts in trials.items():
        for run, result in attempts.items():
            if result == "START" or result.startswith("ERROR"):
                errors.setdefault(query, f"run={run} {result}")
    failed = max(reported_failed or 0, len(errors))
    total_q = len(per_q.keys() | trials.keys())
    complete = reported_failed == 0 and total_q > 0 and not failed and len(rows) == total_q
    partial_total_s = math.fsum(valid) / 1000.0 if valid else 0.0
    return {
        "load_seconds": load_s,
        "load_summary": load_summary,
        "trials": trials,
        "has_summary": reported_failed is not None,
        "ok": len(valid),
        "failed": failed,
        "total_q": total_q,
        "complete": complete,
        "total_s": partial_total_s if complete else None,
        "partial_total_s": partial_total_s,
        "geomean_ms": math.exp(statistics.fmean(math.log(v) for v in valid)) if valid else None,
        "median_ms": statistics.median(valid) if valid else None,
        "per_q_ms": per_q,
        "plan_ms": plan_ms,
        "exec_ms": exec_ms,
        "rows": rows,
        "errors": errors,
    }


def parse_tpch_output(stdout: str) -> dict[str, Any]:
    """Parse stdout from tinylamb_tpch_benchmark."""
    load_s = None
    analyze_s = None
    variant = "default"
    has_summary = False
    per_q: dict[str, float | None] = {}
    rows: dict[str, int] = {}

    for raw_line in stdout.splitlines():
        line = raw_line.strip()
        if line.startswith("variant="):
            variant = line.split("=", 1)[1]
            continue
        if line.startswith("load_seconds.total="):
            load_s = float(line.split("=", 1)[1])
            continue
        if line.startswith("analyze_seconds="):
            analyze_s = float(line.split("=", 1)[1])
            continue
        if line == "TPCH_SLOWEST_FIRST":
            has_summary = True
            continue
        m_ok = re.match(
            r"^TPCH_PROFILE\s+(Q\d+)\s+([0-9.eE+-]+)\s+ms\s+rows=(\d+)(?:\s|$)",
            line,
        )
        if m_ok:
            q = m_ok.group(1)
            per_q[q] = float(m_ok.group(2))
            rows[q] = int(m_ok.group(3))

    valid = [v for v in per_q.values() if v is not None and v > 0 and math.isfinite(v)]
    total_q = len(per_q)
    complete = has_summary and total_q > 0 and len(valid) == total_q and len(rows) == total_q
    partial_total_s = math.fsum(valid) / 1000.0 if valid else 0.0
    return {
        "variant": variant,
        "load_seconds": load_s,
        "analyze_seconds": analyze_s,
        "has_summary": has_summary,
        "ok": len(valid),
        "total_q": total_q,
        "complete": complete,
        "total_s": partial_total_s if complete else None,
        "partial_total_s": partial_total_s,
        "geomean_ms": math.exp(statistics.fmean(math.log(v) for v in valid)) if valid else None,
        "median_ms": statistics.median(valid) if valid else None,
        "per_q_ms": per_q,
        "rows": rows,
    }


def parse_tpcc_output(stdout: str) -> dict[str, Any]:
    """Parse key=value stdout from tinylamb_tpcc_benchmark."""
    kv: dict[str, Any] = {}
    for line in stdout.splitlines():
        line = line.strip()
        if "=" not in line:
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        v = v.strip()
        if not re.fullmatch(r"[A-Za-z0-9_.]+", k):
            continue
        if v.startswith('"') and v.endswith('"'):
            kv[k] = v[1:-1]
        elif v in ("true", "false"):
            kv[k] = v == "true"
        else:
            try:
                kv[k] = int(v)
            except ValueError:
                try:
                    kv[k] = float(v)
                except ValueError:
                    kv[k] = v
    return kv


def parse_ooc_measure_output(stdout: str) -> dict[str, Any]:
    """Parse stdout from tinylamb_ooc_baseline_measure."""
    sizeof_bytes: dict[str, int] = {}
    result: dict[str, Any] = {"sizeof_bytes": sizeof_bytes}

    for line in stdout.splitlines():
        m_sz = re.match(r"^([^|]+?)\s*\|\s*(\d+)\s+B\s*\|", line)
        if m_sz:
            sizeof_bytes[m_sz.group(1).strip()] = int(m_sz.group(2))
            continue
        m_start = re.match(r"^Startup RSS:\s*([0-9.]+)\s*MiB", line)
        if m_start:
            result["startup_rss_mib"] = float(m_start.group(1))
            continue
        m_load = re.match(
            r"^After 50k load:\s*RSS=([0-9.]+)\s*MiB,\s*tracked_total=([0-9.]+)\s*MiB\s*"
            r"\(storage=([0-9.]+)\s*MiB,\s*columnar=([0-9.]+)\s*MiB,\s*query=([0-9.]+)\s*MiB,\s*tx=([0-9.]+)\s*MiB\),\s*"
            r"unaccounted=([0-9.]+)\s*MiB",
            line,
        )
        if m_load:
            result["after_load"] = {
                "rss_mib": float(m_load.group(1)),
                "tracked_mib": float(m_load.group(2)),
                "storage_mib": float(m_load.group(3)),
                "columnar_mib": float(m_load.group(4)),
                "query_mib": float(m_load.group(5)),
                "tx_mib": float(m_load.group(6)),
                "unaccounted_mib": float(m_load.group(7)),
            }
            continue
        m_peak = re.match(
            r"^Peak after query:\s*RSS=([0-9.]+)\s*MiB,\s*total_peak=([0-9.]+)\s*MiB,\s*unaccounted=([0-9.]+)\s*MiB",
            line,
        )
        if m_peak:
            result["after_query"] = {
                "rss_mib": float(m_peak.group(1)),
                "total_peak_mib": float(m_peak.group(2)),
                "unaccounted_mib": float(m_peak.group(3)),
            }
            continue
        m_evict = re.match(
            r"^Post-commit EvictColdPagesForTest\(0\):\s*status=(-?\d+),\s*ResidentBytes\s*([0-9.]+)\s*->\s*([0-9.]+)\s*MiB,\s*EvictedPageCount=(\d+),\s*RSS=([0-9.]+)\s*MiB",
            line,
        )
        if m_evict:
            result["post_commit_evict"] = {
                "status": int(m_evict.group(1)),
                "resident_before_mib": float(m_evict.group(2)),
                "resident_after_mib": float(m_evict.group(3)),
                "evicted_pages": int(m_evict.group(4)),
                "rss_mib": float(m_evict.group(5)),
            }
    return result


def parse_jit_output(stdout: str) -> list[dict[str, Any]]:
    """Parse table rows emitted by tinylamb_expression_jit_benchmark."""
    rows: list[dict[str, Any]] = []
    for line in stdout.splitlines():
        parts = [p.strip() for p in line.split("|")]
        if len(parts) < 10:
            continue
        try:
            hits = int(parts[2])
            raw_ms = float(parts[3])
            aot_ms = float(parts[4])
            jit_ms = float(parts[5])
            vs_raw = float(parts[6].rstrip("x"))
            vs_aot = float(parts[7].rstrip("x"))
            mrows_s = float(parts[8])
            compile_ms = float(parts[9])
        except ValueError:
            continue
        rows.append(
            {
                "name": parts[0],
                "schemes": parts[1],
                "hits": hits,
                "raw_ms": raw_ms,
                "aot_ms": aot_ms,
                "jit_ms": jit_ms,
                "vs_raw": vs_raw,
                "vs_aot": vs_aot,
                "mrows_s": mrows_s,
                "compile_ms": compile_ms,
            }
        )
    return rows


# ---------------------------------------------------------------------------
# Statistical comparison helpers (aligned with BENCH-01 / suite_metrics.py)
# ---------------------------------------------------------------------------

def _is_pos(v: Any) -> bool:
    return (
        v is not None
        and not isinstance(v, bool)
        and isinstance(v, (int, float))
        and math.isfinite(v)
        and v > 0
    )


def _nearest_rank(sorted_vals: Sequence[float], pct: float) -> float | None:
    if not sorted_vals:
        return None
    idx = max(1, math.ceil((pct / 100.0) * len(sorted_vals))) - 1
    return float(sorted_vals[min(len(sorted_vals) - 1, idx)])


def compare_timing_maps(
    baseline_ms: Mapping[str, float | None],
    candidate_ms: Mapping[str, float | None],
) -> dict[str, Any]:
    """Compare candidate vs baseline latencies (ratio = candidate / baseline; <1x faster)."""
    all_keys = sorted(set(baseline_ms) | set(candidate_ms))
    common = [k for k in all_keys if _is_pos(baseline_ms.get(k)) and _is_pos(candidate_ms.get(k))]
    base_miss = [k for k in all_keys if not _is_pos(baseline_ms.get(k))]
    cand_miss = [k for k in all_keys if not _is_pos(candidate_ms.get(k))]
    out: dict[str, Any] = {
        "total_queries": len(all_keys),
        "common_queries": len(common),
        "baseline_missing": len(base_miss),
        "candidate_missing": len(cand_miss),
        "complete_common": len(all_keys) > 0 and len(common) == len(all_keys),
        "baseline_sum_ms": None,
        "candidate_sum_ms": None,
        "sum_ratio": None,
        "geomean_ratio": None,
        "median_ratio": None,
        "p90_ratio": None,
        "wins": 0,
        "losses": 0,
        "win_rate": None,
        "drop_best_1_sum_ratio": None,
        "best_query": None,
        "worst_query": None,
        "per_query": {},
    }
    if not common:
        return out

    pairs = [(k, float(baseline_ms[k]), float(candidate_ms[k])) for k in common]  # type: ignore[arg-type]
    ratios = [c / b for _, b, c in pairs]
    sorted_ratios = sorted(ratios)
    base_sum = math.fsum(b for _, b, _ in pairs)
    cand_sum = math.fsum(c for _, _, c in pairs)
    wins = sum(1 for _, b, c in pairs if c < b)
    losses = sum(1 for _, b, c in pairs if c > b)
    best_k, best_b, best_c = max(pairs, key=lambda x: (x[1] - x[2], x[1] / x[2]))
    worst_k, worst_b, worst_c = max(pairs, key=lambda x: (x[2] / x[1], x[2] - x[1]))

    out.update(
        {
            "baseline_sum_ms": base_sum,
            "candidate_sum_ms": cand_sum,
            "sum_ratio": cand_sum / base_sum,
            "geomean_ratio": math.exp(statistics.fmean(math.log(r) for r in ratios)),
            "median_ratio": statistics.median(ratios),
            "p90_ratio": _nearest_rank(sorted_ratios, 90.0),
            "wins": wins,
            "losses": losses,
            "win_rate": wins / len(pairs),
            "best_query": {
                "query": best_k,
                "baseline_ms": best_b,
                "candidate_ms": best_c,
                "ratio": best_c / best_b,
            },
            "worst_query": {
                "query": worst_k,
                "baseline_ms": worst_b,
                "candidate_ms": worst_c,
                "ratio": worst_c / worst_b,
            },
            "per_query": {
                k: {"baseline_ms": b, "candidate_ms": c, "ratio": c / b}
                for k, b, c in pairs
            },
        }
    )
    if len(pairs) >= 2:
        rem_b = math.fsum(b for k, b, _ in pairs if k != best_k)
        rem_c = math.fsum(c for k, _, c in pairs if k != best_k)
        if rem_b > 0:
            out["drop_best_1_sum_ratio"] = rem_c / rem_b
    return out


# ---------------------------------------------------------------------------
# Lane executors
# ---------------------------------------------------------------------------

def _read_line_with_timeout(fd: int, buf: bytearray, timeout_s: float) -> bytes | None:
    """Read one newline-terminated line from raw fd with a strict deadline."""
    deadline = time.perf_counter() + timeout_s
    while True:
        nl = buf.find(b"\n")
        if nl != -1:
            line = bytes(buf[:nl])
            del buf[: nl + 1]
            return line
        remaining = deadline - time.perf_counter()
        if remaining <= 0:
            raise TimeoutError(f"timed out after {timeout_s:.1f}s waiting for session response")
        with selectors.DefaultSelector() as sel:
            sel.register(fd, selectors.EVENT_READ)
            events = sel.select(timeout=remaining)
        if not events:
            raise TimeoutError(f"timed out after {timeout_s:.1f}s waiting for session response")
        chunk = os.read(fd, 65536)
        if not chunk:
            if buf:
                line = bytes(buf)
                buf.clear()
                return line
            return None
        buf.extend(chunk)


def _compute_scaling(
    threads_list: Sequence[int],
    by_threads: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any]:
    base_t_int = threads_list[0]
    base_entry = by_threads[str(base_t_int)]
    scaling: dict[str, Any] = {}
    for t in threads_list:
        key = str(t)
        cur = by_threads[key]
        speedup_gm = None
        speedup_tot = None
        efficiency = None
        if _is_pos(base_entry.get("geomean_ms")) and _is_pos(cur.get("geomean_ms")):
            speedup_gm = base_entry["geomean_ms"] / cur["geomean_ms"]
            efficiency = speedup_gm / (t / base_t_int)
        if _is_pos(base_entry.get("total_ms")) and _is_pos(cur.get("total_ms")):
            speedup_tot = base_entry["total_ms"] / cur["total_ms"]
        scaling[key] = {
            "speedup_geomean": speedup_gm,
            "speedup_total": speedup_tot,
            "efficiency": efficiency,
        }
    return scaling


def _run_sql_session_tpcds_compare(
    tpcds_compare_bin: Path,
    db_prefix: Path,
    work_dir: Path,
    *,
    threads_list: Sequence[int],
    repeats: int,
    warmup: int,
    timeout_s: float,
    cpus: Sequence[int],
) -> tuple[dict[str, Any], list[str]]:
    qdir = work_dir / "session_queries"
    qdir.mkdir(parents=True, exist_ok=True)
    for q_name, _, sql in SQL_MICRO_QUERIES:
        (qdir / f"{q_name}.sql").write_text(sql.strip() + "\n")

    by_threads: dict[str, Any] = {}
    ref_digests: dict[str, str] = {}
    validation_errors: list[str] = []

    for t in threads_list:
        pin = cpus[:t]
        env = os.environ.copy()
        env["TINYLAMB_MAX_THREADS"] = str(t)

        preexec: Callable[[], None] | None = None
        if pin and hasattr(os, "sched_setaffinity"):
            cpu_set = set(pin)

            def _pin(cs: set[int] = cpu_set) -> None:
                try:
                    os.sched_setaffinity(0, cs)
                except OSError:
                    pass

            preexec = _pin

        per_q_ms: dict[str, float | None] = {}
        per_q_detail: dict[str, Any] = {}
        session_error: str | None = None
        peak_rss_mib: float | None = None

        with tempfile.TemporaryFile(mode="w+b") as err_f:
            proc = subprocess.Popen(
                [str(tpcds_compare_bin), str(db_prefix), "--serve", str(qdir), str(t)],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=err_f,
                bufsize=0,
                env=env,
                preexec_fn=preexec,
            )
            assert proc.stdin is not None and proc.stdout is not None
            out_fd = proc.stdout.fileno()
            buf = bytearray()
            try:
                ready_raw = _read_line_with_timeout(out_fd, buf, timeout_s)
                if ready_raw is None:
                    session_error = "session exited before ready handshake"
                else:
                    ready_obj = json.loads(ready_raw.decode("utf-8", errors="replace"))
                    if not ready_obj.get("ready"):
                        session_error = f"unexpected handshake: {ready_obj!r}"
            except (TimeoutError, json.JSONDecodeError, OSError) as exc:
                session_error = f"handshake failed: {exc}"

            if session_error is None:
                for q_name, category, _ in SQL_MICRO_QUERIES:
                    exec_samples: list[float] = []
                    total_samples: list[float] = []
                    prepare_samples: list[float] = []
                    digest: str | None = None
                    row_count: int | None = None
                    q_err: str | None = None
                    for rep in range(warmup + repeats):
                        try:
                            proc.stdin.write(f"{q_name}.sql\n".encode("utf-8"))
                            proc.stdin.flush()
                            resp_raw = _read_line_with_timeout(out_fd, buf, timeout_s)
                        except (TimeoutError, BrokenPipeError, OSError) as exc:
                            q_err = f"session I/O error on rep {rep}: {exc}"
                            session_error = q_err
                            break
                        if resp_raw is None:
                            q_err = f"session EOF on rep {rep}"
                            session_error = q_err
                            break
                        try:
                            obj = json.loads(resp_raw.decode("utf-8", errors="replace"))
                        except json.JSONDecodeError as exc:
                            q_err = f"malformed JSON on rep {rep}: {exc}"
                            break
                        if "error" in obj:
                            q_err = f"query error: {obj['error']}"
                            break
                        rows_val = obj.get("rows", [])
                        canonical = json.dumps(rows_val, sort_keys=True, separators=(",", ":"))
                        d = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
                        if digest is None:
                            digest = d
                            row_count = len(rows_val)
                        elif d != digest:
                            q_err = f"nondeterministic repeat {rep}: {d[:12]} != {digest[:12]}"
                            break
                        if rep >= warmup:
                            ms = float(obj["ms"])
                            prep_ms = float(obj.get("prepare_ms", 0.0))
                            pure_ms = max(0.0, ms - prep_ms) if prep_ms > 0.0 else ms
                            total_samples.append(ms)
                            prepare_samples.append(prep_ms)
                            exec_samples.append(pure_ms)
                    if q_err is None and digest is not None:
                        if q_name not in ref_digests:
                            ref_digests[q_name] = digest
                        elif ref_digests[q_name] != digest:
                            q_err = (
                                f"thread-count mismatch vs {threads_list[0]}T: "
                                f"{digest[:12]} != {ref_digests[q_name][:12]}"
                            )
                            validation_errors.append(f"{q_name}@{t}T: {q_err}")
                    if q_err is not None or not exec_samples:
                        per_q_ms[q_name] = None
                        per_q_detail[q_name] = {
                            "category": category,
                            "error": q_err or "no samples",
                        }
                    else:
                        med_exec = statistics.median(exec_samples)
                        per_q_ms[q_name] = med_exec
                        per_q_detail[q_name] = {
                            "category": category,
                            "median_ms": med_exec,
                            "samples_ms": exec_samples,
                            "total_median_ms": statistics.median(total_samples),
                            "prepare_median_ms": statistics.median(prepare_samples),
                            "row_count": row_count,
                            "digest": digest[:16] if digest else None,
                        }
                    if session_error is not None:
                        break

            try:
                proc.stdin.close()
            except OSError:
                pass
            try:
                proc.stdout.close()
            except OSError:
                pass
            if hasattr(os, "wait4"):
                deadline = time.perf_counter() + 10.0
                rusage = None
                while True:
                    pid, status, ru = os.wait4(proc.pid, os.WNOHANG)
                    if pid == proc.pid:
                        rusage = ru
                        proc.returncode = os.waitstatus_to_exitcode(status)
                        break
                    if time.perf_counter() >= deadline:
                        proc.kill()
                        _, status, ru = os.wait4(proc.pid, 0)
                        rusage = ru
                        proc.returncode = os.waitstatus_to_exitcode(status)
                        break
                    time.sleep(0.005)
                if rusage is not None:
                    peak_rss_mib = _ru_maxrss_mib(rusage)
            else:
                try:
                    proc.wait(timeout=10.0)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()

            if session_error is not None:
                err_f.seek(0)
                stderr_tail = err_f.read().decode("utf-8", errors="replace")[-300:]
                if stderr_tail:
                    session_error = f"{session_error} (stderr: {stderr_tail})"
                for q_name, category, _ in SQL_MICRO_QUERIES:
                    if q_name not in per_q_ms:
                        per_q_ms[q_name] = None
                        per_q_detail[q_name] = {"category": category, "error": session_error}

        valid = [v for v in per_q_ms.values() if _is_pos(v)]
        complete = len(valid) == len(SQL_MICRO_QUERIES)
        by_threads[str(t)] = {
            "threads": t,
            "ok": len(valid),
            "total_q": len(SQL_MICRO_QUERIES),
            "complete": complete,
            "total_ms": math.fsum(valid) if complete else None,
            "partial_total_ms": math.fsum(valid),
            "geomean_ms": math.exp(statistics.fmean(math.log(v) for v in valid)) if valid else None,
            "median_ms": statistics.median(valid) if valid else None,
            "peak_rss_mib": peak_rss_mib,
            "per_q_ms": per_q_ms,
            "queries": per_q_detail,
        }
        if session_error is not None:
            by_threads[str(t)]["session_error"] = session_error

    return by_threads, validation_errors


def _run_sql_session_cli_explain(
    tinylamb_bin: Path,
    db_prefix: Path,
    *,
    threads_list: Sequence[int],
    repeats: int,
    warmup: int,
    timeout_s: float,
    cpus: Sequence[int],
) -> tuple[dict[str, Any], list[str]]:
    script = _build_cli_session_script(SQL_MICRO_QUERIES, warmup=warmup, repeats=repeats)
    by_threads: dict[str, Any] = {}
    ref_digests: dict[str, str] = {}
    validation_errors: list[str] = []

    for t in threads_list:
        pin = cpus[:t]
        r = run_process_measured(
            [str(tinylamb_bin), str(db_prefix)],
            stdin_text=script,
            env_overrides={"TINYLAMB_MAX_THREADS": str(t)},
            cpus=pin,
            timeout_s=max(timeout_s, timeout_s * max(1, len(SQL_MICRO_QUERIES) // 2)),
        )
        per_q_ms: dict[str, float | None] = {}
        per_q_detail: dict[str, Any] = {}
        session_error: str | None = None

        if r["returncode"] != 0 or r["timed_out"]:
            session_error = (
                f"rc={r['returncode']} timeout={r['timed_out']}: {r['stderr'][-300:]}"
            )
            for q_name, category, _ in SQL_MICRO_QUERIES:
                per_q_ms[q_name] = None
                per_q_detail[q_name] = {"category": category, "error": session_error}
        else:
            parsed = parse_cli_session_output(
                r["stdout"], SQL_MICRO_QUERIES, warmup=warmup, repeats=repeats
            )
            for q_name, category, _ in SQL_MICRO_QUERIES:
                item = parsed[q_name]
                q_err = item["error"]
                digest = item["digest"]
                if q_err is None and digest is not None:
                    if q_name not in ref_digests:
                        ref_digests[q_name] = digest
                    elif ref_digests[q_name] != digest:
                        q_err = (
                            f"thread-count mismatch vs {threads_list[0]}T: "
                            f"{digest[:12]} != {ref_digests[q_name][:12]}"
                        )
                        validation_errors.append(f"{q_name}@{t}T: {q_err}")
                samples = item["exec_samples_ms"]
                if q_err is not None or not samples:
                    per_q_ms[q_name] = None
                    per_q_detail[q_name] = {
                        "category": category,
                        "error": q_err or "no samples",
                    }
                else:
                    med_exec = statistics.median(samples)
                    per_q_ms[q_name] = med_exec
                    plan_samples = item["plan_samples_ms"]
                    per_q_detail[q_name] = {
                        "category": category,
                        "median_ms": med_exec,
                        "samples_ms": samples,
                        "planning_median_ms": (
                            statistics.median(plan_samples) if plan_samples else None
                        ),
                        "actual_rows": item["actual_rows"],
                        "telemetry": item["telemetry"],
                        "digest": digest[:16] if digest else None,
                    }

        valid = [v for v in per_q_ms.values() if _is_pos(v)]
        complete = len(valid) == len(SQL_MICRO_QUERIES)
        by_threads[str(t)] = {
            "threads": t,
            "ok": len(valid),
            "total_q": len(SQL_MICRO_QUERIES),
            "complete": complete,
            "total_ms": math.fsum(valid) if complete else None,
            "partial_total_ms": math.fsum(valid),
            "geomean_ms": math.exp(statistics.fmean(math.log(v) for v in valid)) if valid else None,
            "median_ms": statistics.median(valid) if valid else None,
            "peak_rss_mib": r["peak_rss_mib"],
            "session_wall_ms": r["wall_ms"],
            "per_q_ms": per_q_ms,
            "queries": per_q_detail,
        }
        if session_error is not None:
            by_threads[str(t)]["session_error"] = session_error

    return by_threads, validation_errors


def run_sql_session_lane(
    tinylamb_bin: Path,
    work_dir: Path,
    *,
    tpcds_compare_bin: Path | None,
    backend: str,
    compact: bool,
    num_rows: int,
    threads_list: Sequence[int],
    repeats: int,
    warmup: int,
    timeout_s: float,
) -> dict[str, Any]:
    """Run warm in-process SQL scaling sweep (pure execution time without per-query fork)."""
    cpus = available_cpus()
    has_compare = tpcds_compare_bin is not None and tpcds_compare_bin.is_file()
    if backend == "auto":
        chosen_backend = "tpcds_compare" if has_compare else "cli_explain"
    elif backend == "tpcds_compare":
        if not has_compare:
            return {
                "status": "skipped",
                "reason": (
                    f"binary not found: {tpcds_compare_bin} "
                    "(build with --target tinylamb_tpcds_compare or use --session-backend cli_explain)"
                ),
            }
        chosen_backend = "tpcds_compare"
    elif backend == "cli_explain":
        chosen_backend = "cli_explain"
    else:
        raise ValueError(f"unknown session backend: {backend!r}")

    db_prefix = work_dir / "sql_session_fixture"
    fixture_sql = build_sql_fixture_script(num_rows)
    load_run = run_process_measured(
        [str(tinylamb_bin), str(db_prefix)],
        stdin_text=fixture_sql,
        cpus=cpus,
        timeout_s=max(timeout_s, 600.0),
    )
    if load_run["returncode"] != 0 or load_run["timed_out"]:
        return {
            "status": "error",
            "backend": chosen_backend,
            "rows": num_rows,
            "error": (
                f"session fixture load failed (rc={load_run['returncode']}, "
                f"timeout={load_run['timed_out']}): {load_run['stderr'][-400:]}"
            ),
            "load_wall_ms": load_run["wall_ms"],
        }

    compacted = False
    compact_wall_ms: float | None = None
    if compact:
        if not has_compare or tpcds_compare_bin is None:
            return {
                "status": "error",
                "backend": chosen_backend,
                "rows": num_rows,
                "error": "--session-compact requires tinylamb_tpcds_compare binary",
                "load_wall_ms": load_run["wall_ms"],
            }
        comp_run = run_process_measured(
            [str(tpcds_compare_bin), str(db_prefix), "--compact-all"],
            cpus=cpus,
            timeout_s=max(timeout_s, 600.0),
        )
        compact_wall_ms = comp_run["wall_ms"]
        if comp_run["returncode"] != 0 or comp_run["timed_out"]:
            return {
                "status": "error",
                "backend": chosen_backend,
                "rows": num_rows,
                "error": (
                    f"session --compact-all failed (rc={comp_run['returncode']}, "
                    f"timeout={comp_run['timed_out']}): {comp_run['stderr'][-400:]}"
                ),
                "load_wall_ms": load_run["wall_ms"],
                "compact_wall_ms": compact_wall_ms,
            }
        compacted = True

    if chosen_backend == "tpcds_compare":
        assert tpcds_compare_bin is not None
        by_threads, validation_errors = _run_sql_session_tpcds_compare(
            tpcds_compare_bin,
            db_prefix,
            work_dir,
            threads_list=threads_list,
            repeats=repeats,
            warmup=warmup,
            timeout_s=timeout_s,
            cpus=cpus,
        )
    else:
        by_threads, validation_errors = _run_sql_session_cli_explain(
            tinylamb_bin,
            db_prefix,
            threads_list=threads_list,
            repeats=repeats,
            warmup=warmup,
            timeout_s=timeout_s,
            cpus=cpus,
        )

    scaling = _compute_scaling(threads_list, by_threads)
    any_session_error = any("session_error" in entry for entry in by_threads.values())
    status = "ok"
    if validation_errors:
        status = "validation_error"
    elif any_session_error:
        status = "error"

    return {
        "status": status,
        "backend": chosen_backend,
        "compacted": compacted,
        "rows": num_rows,
        "load_wall_ms": load_run["wall_ms"],
        "compact_wall_ms": compact_wall_ms,
        "threads": list(threads_list),
        "by_threads": by_threads,
        "scaling": scaling,
        "validation_errors": validation_errors,
    }

def run_sql_micro_and_ooc_lanes(
    tinylamb_bin: Path,
    work_dir: Path,
    *,
    run_micro: bool,
    run_ooc: bool,
    num_rows: int,
    threads_list: Sequence[int],
    ooc_budgets: Sequence[str],
    repeats: int,
    warmup: int,
    timeout_s: float,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    cpus = available_cpus()
    db_prefix = work_dir / "sql_fixture"
    fixture_sql = build_sql_fixture_script(num_rows)
    load_run = run_process_measured(
        [str(tinylamb_bin), str(db_prefix)],
        stdin_text=fixture_sql,
        cpus=cpus,
        timeout_s=max(timeout_s, 300.0),
    )
    if load_run["returncode"] != 0 or load_run["timed_out"]:
        err = {
            "status": "error",
            "error": f"fixture load failed (rc={load_run['returncode']}, timeout={load_run['timed_out']}): {load_run['stderr'][-400:]}",
            "load_wall_ms": load_run["wall_ms"],
        }
        return (err if run_micro else None, err if run_ooc else None)

    ref_digests: dict[str, str] = {}
    micro_result: dict[str, Any] | None = None
    ooc_result: dict[str, Any] | None = None

    if run_micro:
        by_threads: dict[str, Any] = {}
        validation_errors: list[str] = []
        for t in threads_list:
            pin = cpus[:t]
            per_q_ms: dict[str, float | None] = {}
            per_q_detail: dict[str, Any] = {}
            for q_name, category, sql in SQL_MICRO_QUERIES:
                samples: list[float] = []
                rss_samples: list[float] = []
                digest = None
                q_err = None
                for rep in range(warmup + repeats):
                    r = run_process_measured(
                        [str(tinylamb_bin), str(db_prefix)],
                        stdin_text=sql + "\n",
                        cpus=pin,
                        timeout_s=timeout_s,
                    )
                    if r["returncode"] != 0 or r["timed_out"]:
                        q_err = f"rc={r['returncode']} timeout={r['timed_out']}: {r['stderr'][-200:]}"
                        break
                    d = _output_digest(r["stdout"])
                    if digest is None:
                        digest = d
                    elif d != digest:
                        q_err = f"nondeterministic repeat {rep}: {d[:12]} != {digest[:12]}"
                        break
                    if rep >= warmup:
                        samples.append(r["wall_ms"])
                        if r["peak_rss_mib"] is not None:
                            rss_samples.append(r["peak_rss_mib"])
                if q_err is None and digest is not None:
                    if q_name not in ref_digests:
                        ref_digests[q_name] = digest
                    elif ref_digests[q_name] != digest:
                        q_err = f"thread-count mismatch vs 1T: {digest[:12]} != {ref_digests[q_name][:12]}"
                        validation_errors.append(f"{q_name}@{t}T: {q_err}")
                if q_err is not None or not samples:
                    per_q_ms[q_name] = None
                    per_q_detail[q_name] = {"category": category, "error": q_err or "no samples"}
                else:
                    med_ms = statistics.median(samples)
                    per_q_ms[q_name] = med_ms
                    per_q_detail[q_name] = {
                        "category": category,
                        "median_ms": med_ms,
                        "samples_ms": samples,
                        "peak_rss_mib": max(rss_samples) if rss_samples else None,
                        "digest": digest[:16] if digest else None,
                    }
            valid = [v for v in per_q_ms.values() if v is not None]
            complete = len(valid) == len(SQL_MICRO_QUERIES)
            by_threads[str(t)] = {
                "threads": t,
                "ok": len(valid),
                "total_q": len(SQL_MICRO_QUERIES),
                "complete": complete,
                "total_ms": math.fsum(valid) if complete else None,
                "partial_total_ms": math.fsum(valid),
                "geomean_ms": math.exp(statistics.fmean(math.log(v) for v in valid)) if valid else None,
                "per_q_ms": per_q_ms,
                "queries": per_q_detail,
            }

        # Compute scaling ratios relative to smallest tested thread count.
        base_t = str(threads_list[0])
        base_entry = by_threads[base_t]
        scaling: dict[str, Any] = {}
        for t in threads_list:
            key = str(t)
            cur = by_threads[key]
            speedup = None
            efficiency = None
            if _is_pos(base_entry.get("geomean_ms")) and _is_pos(cur.get("geomean_ms")):
                speedup = base_entry["geomean_ms"] / cur["geomean_ms"]
                efficiency = speedup / (t / threads_list[0])
            scaling[key] = {"speedup_geomean": speedup, "efficiency": efficiency}

        micro_result = {
            "status": "ok" if not validation_errors else "validation_error",
            "rows": num_rows,
            "load_wall_ms": load_run["wall_ms"],
            "threads": list(threads_list),
            "by_threads": by_threads,
            "scaling": scaling,
            "validation_errors": validation_errors,
        }

    if run_ooc:
        ooc_queries = [q for q in SQL_MICRO_QUERIES if q[0] in OOC_QUERY_NAMES]
        by_budget: dict[str, Any] = {}
        ooc_val_errors: list[str] = []
        ooc_threads = min(max(threads_list), len(cpus))
        ooc_cpus = cpus[:ooc_threads]

        for budget in ooc_budgets:
            spill_dir = work_dir / f"spill_{re.sub(r'[^A-Za-z0-9_]+', '_', budget)}"
            spill_dir.mkdir(parents=True, exist_ok=True)
            env_vars = build_ooc_env(budget, spill_dir)
            per_q_ms: dict[str, float | None] = {}
            per_q_detail: dict[str, Any] = {}
            for q_name, category, sql in ooc_queries:
                samples = []
                rss_samples = []
                digest = None
                q_err = None
                for rep in range(warmup + repeats):
                    r = run_process_measured(
                        [str(tinylamb_bin), str(db_prefix)],
                        stdin_text=sql + "\n",
                        env_overrides=env_vars,
                        cpus=ooc_cpus,
                        timeout_s=timeout_s,
                    )
                    if r["returncode"] != 0 or r["timed_out"]:
                        q_err = f"rc={r['returncode']} timeout={r['timed_out']}: {r['stderr'][-200:]}"
                        break
                    d = _output_digest(r["stdout"])
                    if digest is None:
                        digest = d
                    elif d != digest:
                        q_err = f"nondeterministic OOC repeat {rep}"
                        break
                    if rep >= warmup:
                        samples.append(r["wall_ms"])
                        if r["peak_rss_mib"] is not None:
                            rss_samples.append(r["peak_rss_mib"])
                if q_err is None and digest is not None and q_name in ref_digests:
                    if ref_digests[q_name] != digest:
                        q_err = f"OOC result mismatch vs baseline: {digest[:12]} != {ref_digests[q_name][:12]}"
                        ooc_val_errors.append(f"{q_name}@{budget}: {q_err}")

                # Untimed EXPLAIN ANALYZE probe to capture spill_bytes / op_peak_bytes.
                ea = run_process_measured(
                    [str(tinylamb_bin), str(db_prefix)],
                    stdin_text=f"EXPLAIN ANALYZE {sql}\n",
                    env_overrides=env_vars,
                    cpus=ooc_cpus,
                    timeout_s=timeout_s,
                )
                ooc_telemetry = (
                    parse_explain_analyze_ooc(ea["stdout"] + "\n" + ea["stderr"])
                    if ea["returncode"] == 0
                    else {}
                )

                if q_err is not None or not samples:
                    per_q_ms[q_name] = None
                    per_q_detail[q_name] = {
                        "category": category,
                        "error": q_err or "no samples",
                        "telemetry": ooc_telemetry,
                    }
                else:
                    med = statistics.median(samples)
                    per_q_ms[q_name] = med
                    per_q_detail[q_name] = {
                        "category": category,
                        "median_ms": med,
                        "samples_ms": samples,
                        "peak_rss_mib": max(rss_samples) if rss_samples else None,
                        "telemetry": ooc_telemetry,
                    }
            shutil.rmtree(spill_dir, ignore_errors=True)
            valid = [v for v in per_q_ms.values() if v is not None]
            complete = len(valid) == len(ooc_queries)
            by_budget[budget] = {
                "budget": budget,
                "threads": ooc_threads,
                "env": {k: v for k, v in env_vars.items() if not k.startswith("TINYLAMB_TEMP")},
                "ok": len(valid),
                "total_q": len(ooc_queries),
                "complete": complete,
                "total_ms": math.fsum(valid) if complete else None,
                "geomean_ms": math.exp(statistics.fmean(math.log(v) for v in valid)) if valid else None,
                "max_peak_rss_mib": max(
                    (
                        d["peak_rss_mib"]
                        for d in per_q_detail.values()
                        if d.get("peak_rss_mib") is not None
                    ),
                    default=None,
                ),
                "per_q_ms": per_q_ms,
                "queries": per_q_detail,
            }

        ooc_result = {
            "status": "ok" if not ooc_val_errors else "validation_error",
            "rows": num_rows,
            "budgets": list(ooc_budgets),
            "by_budget": by_budget,
            "validation_errors": ooc_val_errors,
        }

    return micro_result, ooc_result


def run_ooc_spill_lane(
    tinylamb_bin: Path,
    work_dir: Path,
    *,
    num_rows: int,
    threads: int,
    budgets: Sequence[str],
    repeats: int,
    warmup: int,
    timeout_s: float,
    require_spill: bool = False,
) -> dict[str, Any]:
    """Run tight-budget warm-session OOC spill benchmark verifying real spill_bytes > 0."""
    cpus = available_cpus()
    eff_threads = min(max(1, threads), len(cpus))
    pin = cpus[:eff_threads]

    db_prefix = work_dir / "ooc_spill_fixture"
    fixture_sql = build_sql_fixture_script(num_rows)
    load_run = run_process_measured(
        [str(tinylamb_bin), str(db_prefix)],
        stdin_text=fixture_sql,
        cpus=cpus,
        timeout_s=max(timeout_s, 600.0),
    )
    if load_run["returncode"] != 0 or load_run["timed_out"]:
        return {
            "status": "error",
            "rows": num_rows,
            "threads": eff_threads,
            "error": (
                f"ooc_spill fixture load failed (rc={load_run['returncode']}, "
                f"timeout={load_run['timed_out']}): {load_run['stderr'][-400:]}"
            ),
            "load_wall_ms": load_run["wall_ms"],
        }

    # Full row-digest validation is used for small fixtures (<= 10k rows) to
    # avoid multi-hundred-MiB stdout dumps; larger fixtures validate exact
    # `Actual Rows` counts against the unconstrained reference pass while
    # draining all rows through `EXPLAIN ANALYZE`.
    include_results = num_rows <= 10000
    ref_script = _build_cli_session_script(
        OOC_SPILL_QUERIES, warmup=0, repeats=1, include_results=include_results
    )
    ref_run = run_process_measured(
        [str(tinylamb_bin), str(db_prefix)],
        stdin_text=ref_script,
        env_overrides={"TINYLAMB_MAX_THREADS": str(eff_threads)},
        cpus=pin,
        timeout_s=max(timeout_s, 600.0),
    )
    ref_digests: dict[str, str] = {}
    ref_rows: dict[str, int] = {}
    if ref_run["returncode"] == 0 and not ref_run["timed_out"]:
        ref_parsed = parse_cli_session_output(
            ref_run["stdout"], OOC_SPILL_QUERIES, warmup=0, repeats=1
        )
        for q_name, _, _ in OOC_SPILL_QUERIES:
            if ref_parsed[q_name]["digest"] is not None:
                ref_digests[q_name] = ref_parsed[q_name]["digest"]
            if ref_parsed[q_name]["actual_rows"] is not None:
                ref_rows[q_name] = int(ref_parsed[q_name]["actual_rows"])

    session_script = _build_cli_session_script(
        OOC_SPILL_QUERIES,
        warmup=warmup,
        repeats=repeats,
        include_results=include_results,
    )
    by_budget: dict[str, Any] = {}
    validation_errors: list[str] = []
    any_session_error = False

    for budget in budgets:
        spill_dir = work_dir / f"ooc_spill_{re.sub(r'[^A-Za-z0-9_]+', '_', budget)}"
        spill_dir.mkdir(parents=True, exist_ok=True)
        env_vars = build_ooc_env(budget, spill_dir)
        env_vars["TINYLAMB_MAX_THREADS"] = str(eff_threads)

        r = run_process_measured(
            [str(tinylamb_bin), str(db_prefix)],
            stdin_text=session_script,
            env_overrides=env_vars,
            cpus=pin,
            timeout_s=max(timeout_s, timeout_s * max(1, len(OOC_SPILL_QUERIES))),
        )
        per_q_ms: dict[str, float | None] = {}
        per_q_detail: dict[str, Any] = {}
        session_error: str | None = None

        if r["returncode"] != 0 or r["timed_out"]:
            session_error = (
                f"rc={r['returncode']} timeout={r['timed_out']}: {r['stderr'][-300:]}"
            )
            any_session_error = True
            for q_name, category, _ in OOC_SPILL_QUERIES:
                per_q_ms[q_name] = None
                per_q_detail[q_name] = {"category": category, "error": session_error}
        else:
            parsed = parse_cli_session_output(
                r["stdout"], OOC_SPILL_QUERIES, warmup=warmup, repeats=repeats
            )
            for q_name, category, _ in OOC_SPILL_QUERIES:
                item = parsed[q_name]
                q_err = item["error"]
                digest = item["digest"]
                if q_err is None and digest is not None and q_name in ref_digests:
                    if ref_digests[q_name] != digest:
                        q_err = (
                            f"spilled result mismatch vs unconstrained: "
                            f"{digest[:12]} != {ref_digests[q_name][:12]}"
                        )
                        validation_errors.append(f"{q_name}@{budget}: {q_err}")
                elif (
                    q_err is None
                    and item["actual_rows"] is not None
                    and q_name in ref_rows
                    and int(item["actual_rows"]) != ref_rows[q_name]
                ):
                    q_err = (
                        f"spilled row count mismatch vs unconstrained: "
                        f"{item['actual_rows']} != {ref_rows[q_name]}"
                    )
                    validation_errors.append(f"{q_name}@{budget}: {q_err}")
                samples = item["exec_samples_ms"]
                telemetry = item["telemetry"]
                if q_err is not None or not samples:
                    per_q_ms[q_name] = None
                    per_q_detail[q_name] = {
                        "category": category,
                        "error": q_err or "no samples",
                        "telemetry": telemetry,
                    }
                else:
                    med_exec = statistics.median(samples)
                    per_q_ms[q_name] = med_exec
                    plan_samples = item["plan_samples_ms"]
                    per_q_detail[q_name] = {
                        "category": category,
                        "median_ms": med_exec,
                        "samples_ms": samples,
                        "planning_median_ms": (
                            statistics.median(plan_samples) if plan_samples else None
                        ),
                        "actual_rows": item["actual_rows"],
                        "spill_bytes": int(telemetry.get("spill_bytes", 0)),
                        "op_peak_bytes": int(telemetry.get("op_peak_bytes", 0)),
                        "spill_ops": int(telemetry.get("spill_ops", 0)),
                        "reclaim_calls": int(telemetry.get("reclaim_calls", 0)),
                        "telemetry": telemetry,
                        "digest": digest[:16] if digest else None,
                    }

        shutil.rmtree(spill_dir, ignore_errors=True)

        valid = [v for v in per_q_ms.values() if _is_pos(v)]
        complete = len(valid) == len(OOC_SPILL_QUERIES)
        total_spill_bytes = sum(
            int(d.get("spill_bytes", 0)) for d in per_q_detail.values()
        )
        spilled_queries = sum(
            1 for d in per_q_detail.values() if int(d.get("spill_bytes", 0)) > 0
        )
        max_op_peak_bytes = max(
            (int(d.get("op_peak_bytes", 0)) for d in per_q_detail.values()),
            default=0,
        )
        spill_verified = total_spill_bytes > 0 and max_op_peak_bytes > 0
        if require_spill and not spill_verified and session_error is None:
            validation_errors.append(
                f"{budget}: expected spill_bytes > 0 and op_peak_bytes > 0 under "
                f"--require-spill, observed spill_bytes={total_spill_bytes}, "
                f"op_peak_bytes={max_op_peak_bytes}"
            )

        by_budget[budget] = {
            "budget": budget,
            "threads": eff_threads,
            "env": {
                k: v
                for k, v in env_vars.items()
                if not k.startswith("TINYLAMB_TEMP")
            },
            "ok": len(valid),
            "total_q": len(OOC_SPILL_QUERIES),
            "complete": complete,
            "spilled_queries": spilled_queries,
            "spill_verified": spill_verified,
            "total_spill_bytes": total_spill_bytes,
            "max_op_peak_bytes": max_op_peak_bytes,
            "total_ms": math.fsum(valid) if complete else None,
            "partial_total_ms": math.fsum(valid),
            "geomean_ms": math.exp(statistics.fmean(math.log(v) for v in valid)) if valid else None,
            "median_ms": statistics.median(valid) if valid else None,
            "peak_rss_mib": r["peak_rss_mib"],
            "session_wall_ms": r["wall_ms"],
            "per_q_ms": per_q_ms,
            "queries": per_q_detail,
        }
        if session_error is not None:
            by_budget[budget]["session_error"] = session_error

    status = "ok"
    if validation_errors:
        status = "validation_error"
    elif any_session_error:
        status = "error"

    return {
        "status": status,
        "rows": num_rows,
        "threads": eff_threads,
        "load_wall_ms": load_run["wall_ms"],
        "budgets": list(budgets),
        "by_budget": by_budget,
        "validation_errors": validation_errors,
    }


def run_tpcds_lane(
    tpcds_bin: Path,
    work_dir: Path,
    *,
    scale: int,
    runs: int,
    threads_list: Sequence[int],
    only_queries: Sequence[str],
    timeout_s: float,
    db_prefix_name: str = "tpcds",
    db_path: Path | None = None,
    load_only: bool = False,
    reopen_existing: bool = False,
) -> dict[str, Any]:
    if load_only and reopen_existing:
        raise ValueError("load_only and reopen_existing are mutually exclusive")
    if reopen_existing and db_path is None:
        raise ValueError("reopen_existing requires explicit db_path")
    if load_only and db_path is not None and len(threads_list) != 1:
        raise ValueError("load_only with explicit db_path requires a single thread count")
    cpus = available_cpus()
    by_threads: dict[str, Any] = {}
    ref_rows: dict[str, int] | None = None
    validation_errors: list[str] = []

    for t in threads_list:
        run_db_path = db_path if db_path is not None else work_dir / f"{db_prefix_name}_{t}t"
        cmd = [
            str(tpcds_bin),
            str(run_db_path),
            "--scale",
            str(scale),
            "--runs",
            str(runs),
        ]
        if load_only:
            cmd.extend(["--force", "--load-only"])
        elif reopen_existing:
            cmd.append("--reopen-existing")
        else:
            cmd.append("--force")
        if not load_only:
            for q in only_queries:
                cmd.extend(["--query", q])
        r = run_process_measured(cmd, cpus=cpus[:t], timeout_s=timeout_s)
        parsed = parse_tpcds_output(r["stdout"])
        parsed["threads"] = t
        parsed["returncode"] = r["returncode"]
        parsed["timed_out"] = r["timed_out"]
        parsed["wall_ms"] = r["wall_ms"]
        parsed["peak_rss_mib"] = r["peak_rss_mib"]
        issues = []
        if r["timed_out"]:
            issues.append(f"timeout after {timeout_s}s")
        if r["returncode"]:
            issues.append(f"exit code {r['returncode']}")
        if load_only:
            if parsed.get("load_summary") is None or parsed.get("load_seconds") is None:
                issues.append("missing load summary")
            if issues:
                parsed["complete"] = False
                parsed["total_s"] = None
                parsed["stderr_tail"] = r["stderr"][-4096:]
                validation_errors.extend(f"{t}T {issue}" for issue in issues)
            else:
                parsed["complete"] = True
        else:
            if not parsed["complete"]:
                issues.append(f"incomplete output (failed={parsed['failed']}, summary={parsed['has_summary']})")
            rows = parsed["rows"]
            if parsed["trials"]:
                expected_runs = {str(n + 1) for n in range(runs)}
                for query, count in rows.items():
                    attempts = parsed["trials"].get(query, {})
                    if attempts.keys() != expected_runs:
                        issues.append(f"{query} incomplete trial set")
                    for run, result in attempts.items():
                        if result.startswith("OK") and result.split()[-1] != f"rows={count}":
                            issues.append(f"{query} run={run} inconsistent row count")
            expected = set(only_queries) or set(ref_rows if ref_rows is not None else rows)
            if expected != rows.keys():
                issues.append(f"missing={sorted(expected - rows.keys())} unexpected={sorted(rows.keys() - expected)}")
            if ref_rows is not None:
                for q in sorted(rows.keys() & ref_rows.keys()):
                    if ref_rows[q] != rows[q]:
                        issues.append(f"{q} row count {rows[q]} != {ref_rows[q]}")
            if issues:
                parsed["complete"] = False
                parsed["total_s"] = None
                parsed["stderr_tail"] = r["stderr"][-4096:]
                validation_errors.extend(f"{t}T {issue}" for issue in issues)
            elif ref_rows is None:
                ref_rows = rows
        by_threads[str(t)] = parsed
        # Clean up DB artifacts immediately between thread counts when owned by this harness.
        if db_path is None and not load_only and not reopen_existing:
            for sidecar in work_dir.glob(f"{db_prefix_name}_{t}t*"):
                if sidecar.is_dir():
                    shutil.rmtree(sidecar, ignore_errors=True)
                else:
                    sidecar.unlink(missing_ok=True)

    return {
        "status": "ok" if not validation_errors else "validation_error",
        "scale": scale,
        "runs": runs,
        "queries_filter": list(only_queries),
        "threads": list(threads_list),
        "by_threads": by_threads,
        "validation_errors": validation_errors,
    }


def run_tpch_std_lane(
    tpch_bin: Path,
    work_dir: Path,
    *,
    scale_factor: float,
    threads_list: Sequence[int],
    data_dir: Path | None,
    dbgen: Path | None,
    only_query: int | None,
    timeout_s: float,
) -> dict[str, Any]:
    """Run opt-in standard TPC-H lane (tinylamb_tpch_benchmark --standard-tpch)."""
    cpus = available_cpus()
    shared_data_dir = data_dir if data_dir is not None else (work_dir / "tpch_std_data")
    expected = {f"Q{only_query}"} if only_query is not None else {f"Q{i}" for i in range(1, 23)}
    by_threads: dict[str, Any] = {}
    ref_rows: dict[str, int] | None = None
    validation_errors: list[str] = []

    for t in threads_list:
        db_path = work_dir / f"tpch_std_{t}t"
        cmd = [
            str(tpch_bin),
            str(db_path),
            "--scale-factor",
            str(scale_factor),
            "--data-dir",
            str(shared_data_dir),
            "--standard-tpch",
            "--force",
        ]
        if dbgen is not None:
            cmd.extend(["--dbgen", str(dbgen)])
        if only_query is not None:
            cmd.extend(["--query", str(only_query)])
        r = run_process_measured(cmd, cpus=cpus[:t], timeout_s=timeout_s)
        parsed = parse_tpch_output(r["stdout"])
        parsed["threads"] = t
        parsed["returncode"] = r["returncode"]
        parsed["timed_out"] = r["timed_out"]
        parsed["wall_ms"] = r["wall_ms"]
        parsed["peak_rss_mib"] = r["peak_rss_mib"]
        issues: list[str] = []
        if r["timed_out"]:
            issues.append(f"timeout after {timeout_s}s")
        if r["returncode"]:
            issues.append(f"exit code {r['returncode']}")
        if parsed["variant"] != "standard":
            issues.append(f"expected variant=standard, got {parsed['variant']!r}")
        if not parsed["complete"]:
            issues.append(f"incomplete output (summary={parsed['has_summary']}, ok={parsed['ok']})")
        rows = parsed["rows"]
        if expected != rows.keys():
            issues.append(
                f"missing={sorted(expected - rows.keys())} unexpected={sorted(rows.keys() - expected)}"
            )
        if ref_rows is not None:
            for q in sorted(rows.keys() & ref_rows.keys()):
                if ref_rows[q] != rows[q]:
                    issues.append(f"{q} row count {rows[q]} != {ref_rows[q]}")
        if issues:
            parsed["complete"] = False
            parsed["total_s"] = None
            parsed["stderr_tail"] = r["stderr"][-4096:]
            validation_errors.extend(f"{t}T {issue}" for issue in issues)
        elif ref_rows is None:
            ref_rows = rows
        by_threads[str(t)] = parsed
        for sidecar in work_dir.glob(f"tpch_std_{t}t*"):
            if sidecar.is_dir():
                shutil.rmtree(sidecar, ignore_errors=True)
            else:
                sidecar.unlink(missing_ok=True)

    return {
        "status": "ok" if not validation_errors else "validation_error",
        "scale_factor": scale_factor,
        "query_filter": only_query,
        "threads": list(threads_list),
        "by_threads": by_threads,
        "validation_errors": validation_errors,
    }


def run_tpcc_lane(
    tpcc_bin: Path,
    work_dir: Path,
    *,
    warehouses: int,
    clients_list: Sequence[int],
    warmup_s: int,
    measure_s: int,
    timeout_s: float,
) -> dict[str, Any]:
    cpus = available_cpus()
    by_clients: dict[str, Any] = {}
    for clients in clients_list:
        db_path = work_dir / f"tpcc_c{clients}"
        cmd = [
            str(tpcc_bin),
            str(db_path),
            "--scale-factor",
            str(warehouses),
            "--clients",
            str(clients),
            "--warmup",
            str(warmup_s),
            "--seconds",
            str(measure_s),
            "--profile-waits",
        ]
        r = run_process_measured(cmd, cpus=cpus, timeout_s=timeout_s)
        parsed = parse_tpcc_output(r["stdout"])
        by_clients[str(clients)] = {
            "clients": clients,
            "returncode": r["returncode"],
            "timed_out": r["timed_out"],
            "wall_ms": r["wall_ms"],
            "peak_rss_mib": r["peak_rss_mib"],
            "metrics": parsed,
        }
        for sidecar in work_dir.glob(f"tpcc_c{clients}*"):
            if sidecar.is_dir():
                shutil.rmtree(sidecar, ignore_errors=True)
            else:
                sidecar.unlink(missing_ok=True)
    return {
        "status": "ok",
        "warehouses": warehouses,
        "warmup_seconds": warmup_s,
        "measure_seconds": measure_s,
        "clients": list(clients_list),
        "by_clients": by_clients,
    }


def run_ooc_measure_lane(
    ooc_bin: Path,
    work_dir: Path,
    *,
    budgets: Sequence[str],
    timeout_s: float,
) -> dict[str, Any]:
    by_budget: dict[str, Any] = {}
    for budget in budgets:
        run_dir = work_dir / f"ooc_measure_{re.sub(r'[^A-Za-z0-9_]+', '_', budget)}"
        run_dir.mkdir(parents=True, exist_ok=True)
        env_vars = build_ooc_env(budget, run_dir)
        r = run_process_measured(
            [str(ooc_bin)],
            env_overrides=env_vars,
            cwd=run_dir,
            timeout_s=timeout_s,
        )
        parsed = parse_ooc_measure_output(r["stdout"])
        by_budget[budget] = {
            "budget": budget,
            "returncode": r["returncode"],
            "timed_out": r["timed_out"],
            "wall_ms": r["wall_ms"],
            "peak_rss_mib": r["peak_rss_mib"],
            "parsed": parsed,
        }
        shutil.rmtree(run_dir, ignore_errors=True)
    return {
        "status": "ok",
        "budgets": list(budgets),
        "by_budget": by_budget,
    }


def run_jit_lane(
    jit_bin: Path,
    work_dir: Path,
    *,
    data_dir: Path | None,
    timeout_s: float,
) -> dict[str, Any]:
    if data_dir is None or not data_dir.is_dir():
        return {
            "status": "skipped",
            "reason": "pass --jit-data-dir <tpch-tbl-dir> to run tinylamb_expression_jit_benchmark",
        }
    cache_dir = work_dir / "jit_pax_cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    r = run_process_measured(
        [str(jit_bin), "--cache-dir", str(cache_dir), "--data-dir", str(data_dir)],
        timeout_s=timeout_s,
    )
    rows = parse_jit_output(r["stdout"])
    return {
        "status": "ok" if r["returncode"] == 0 and not r["timed_out"] else "error",
        "returncode": r["returncode"],
        "timed_out": r["timed_out"],
        "wall_ms": r["wall_ms"],
        "peak_rss_mib": r["peak_rss_mib"],
        "kernels": rows,
    }


# ---------------------------------------------------------------------------
# Report formatting & A/B comparison
# ---------------------------------------------------------------------------

def _fmt(v: float | None, fmt: str = ".2f", suffix: str = "") -> str:
    if v is None or not math.isfinite(v):
        return "n/a"
    return f"{v:{fmt}}{suffix}"


def format_run_markdown(report: Mapping[str, Any]) -> str:
    lines: list[str] = []
    meta = report.get("meta", {})
    git = meta.get("git", {})
    host = meta.get("host", {})
    lines.append(f"# Roadmap Benchmark Report ({meta.get('label', 'run')})")
    lines.append("")
    lines.append(
        f"- **Timestamp (UTC)**: {meta.get('timestamp_utc', 'n/a')} | "
        f"**Commit**: `{git.get('commit', 'n/a')}` (dirty={git.get('dirty', 'n/a')})"
    )
    lines.append(
        f"- **Host**: {host.get('hostname', 'n/a')} ({host.get('cpu_model', 'n/a')}, "
        f"{host.get('cpu_count_available', '?')} CPUs, {host.get('ram_gib', '?')} GiB RAM)"
    )
    lines.append("")

    lanes = report.get("lanes", {})

    sql_session = lanes.get("sql_session")
    if sql_session and sql_session.get("status") in ("ok", "validation_error"):
        backend = sql_session.get("backend", "unknown")
        compacted = sql_session.get("compacted", False)
        lines.append(
            f"## Warm In-Process SQL Session Scaling "
            f"({sql_session.get('rows', '?')} rows, backend={backend}, compacted={compacted})"
        )
        lines.append("")
        t_list = [str(t) for t in sql_session.get("threads", [])]
        hdr = ["Query", "Category", *[f"{t}T (ms)" for t in t_list], "1T->MaxT Speedup"]
        lines.append("| " + " | ".join(hdr) + " |")
        lines.append("| " + " | ".join(["---", "---"] + ["---:"] * (len(hdr) - 2)) + " |")
        for q_name, cat, _ in SQL_MICRO_QUERIES:
            vals = [sql_session["by_threads"][t]["per_q_ms"].get(q_name) for t in t_list]
            spd = None
            if vals and _is_pos(vals[0]) and _is_pos(vals[-1]):
                spd = vals[0] / vals[-1]  # type: ignore[operator]
            lines.append(
                "| "
                + " | ".join(
                    [q_name, cat, *[_fmt(v, ".2f") for v in vals], _fmt(spd, ".2f", "x")]
                )
                + " |"
            )
        gm_vals = [sql_session["by_threads"][t].get("geomean_ms") for t in t_list]
        gm_spd = sql_session["scaling"][t_list[-1]]["speedup_geomean"] if t_list else None
        gm_eff = sql_session["scaling"][t_list[-1]]["efficiency"] if t_list else None
        lines.append(
            "| **Geomean** | — | "
            + " | ".join([f"**{_fmt(v, '.2f')}**" for v in gm_vals] + [f"**{_fmt(gm_spd, '.2f', 'x')}**"])
            + " |"
        )
        eff_vals = [
            sql_session["scaling"][t].get("efficiency") for t in t_list
        ]
        lines.append(
            "| **Efficiency** | — | "
            + " | ".join(
                [_fmt(v * 100.0 if v is not None else None, ".0f", "%") for v in eff_vals]
                + [_fmt(gm_eff * 100.0 if gm_eff is not None else None, ".0f", "%")]
            )
            + " |"
        )
        rss_vals = [sql_session["by_threads"][t].get("peak_rss_mib") for t in t_list]
        lines.append(
            "| **Peak RSS (MiB)** | — | "
            + " | ".join([_fmt(v, ".1f") for v in rss_vals] + ["—"])
            + " |"
        )
        lines.append("")

    sql_micro = lanes.get("sql_micro")
    if sql_micro and sql_micro.get("status") in ("ok", "validation_error"):
        lines.append(f"## SQL Micro-Suite Scaling ({sql_micro.get('rows', '?')} rows)")
        lines.append("")
        t_list = [str(t) for t in sql_micro.get("threads", [])]
        hdr = ["Query", "Category", *[f"{t}T (ms)" for t in t_list], "1T->MaxT Speedup"]
        lines.append("| " + " | ".join(hdr) + " |")
        lines.append("| " + " | ".join(["---", "---"] + ["---:"] * (len(hdr) - 2)) + " |")
        for q_name, cat, _ in SQL_MICRO_QUERIES:
            vals = [sql_micro["by_threads"][t]["per_q_ms"].get(q_name) for t in t_list]
            spd = None
            if vals and _is_pos(vals[0]) and _is_pos(vals[-1]):
                spd = vals[0] / vals[-1]  # type: ignore[operator]
            lines.append(
                "| "
                + " | ".join(
                    [q_name, cat, *[_fmt(v, ".1f") for v in vals], _fmt(spd, ".2f", "x")]
                )
                + " |"
            )
        gm_vals = [sql_micro["by_threads"][t].get("geomean_ms") for t in t_list]
        gm_spd = sql_micro["scaling"][t_list[-1]]["speedup_geomean"] if t_list else None
        lines.append(
            "| **Geomean** | — | "
            + " | ".join([f"**{_fmt(v, '.1f')}**" for v in gm_vals] + [f"**{_fmt(gm_spd, '.2f', 'x')}**"])
            + " |"
        )
        lines.append("")

    ooc_sql = lanes.get("ooc_sql")
    if ooc_sql and ooc_sql.get("status") in ("ok", "validation_error"):
        lines.append("## Large-Data OOC SQL Lane")
        lines.append("")
        lines.append("| Budget | OK/Total | Geomean (ms) | Total (ms) | Peak RSS (MiB) | Spill (bytes) |")
        lines.append("| --- | ---: | ---: | ---: | ---: | ---: |")
        for budget in ooc_sql.get("budgets", []):
            b = ooc_sql["by_budget"][budget]
            spill_sum = sum(
                int(q.get("telemetry", {}).get("spill_bytes", 0))
                for q in b.get("queries", {}).values()
            )
            lines.append(
                f"| {budget} | {b['ok']}/{b['total_q']} | {_fmt(b.get('geomean_ms'), '.1f')} | "
                f"{_fmt(b.get('total_ms'), '.1f')} | {_fmt(b.get('max_peak_rss_mib'), '.1f')} | {spill_sum} |"
            )
        lines.append("")

    ooc_spill = lanes.get("ooc_spill")
    if ooc_spill and ooc_spill.get("status") in ("ok", "validation_error"):
        lines.append(
            f"## True OOC Spill Lane ({ooc_spill.get('rows', '?')} rows, "
            f"{ooc_spill.get('threads', '?')}T)"
        )
        lines.append("")
        lines.append(
            "| Budget | OK/Total | Spilled Qs | Geomean (ms) | Total (ms) | "
            "Peak RSS (MiB) | Spill (MiB) | Max Op Peak (MiB) |"
        )
        lines.append("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
        for budget in ooc_spill.get("budgets", []):
            b = ooc_spill["by_budget"][budget]
            spill_mib = b.get("total_spill_bytes", 0) / (1024.0 * 1024.0)
            op_peak_mib = b.get("max_op_peak_bytes", 0) / (1024.0 * 1024.0)
            lines.append(
                f"| {budget} | {b['ok']}/{b['total_q']} | "
                f"{b.get('spilled_queries', 0)}/{b['total_q']} | "
                f"{_fmt(b.get('geomean_ms'), '.2f')} | {_fmt(b.get('total_ms'), '.2f')} | "
                f"{_fmt(b.get('peak_rss_mib'), '.1f')} | {spill_mib:.2f} | {op_peak_mib:.2f} |"
            )
        lines.append("")
        lines.append("| Query | Category | " + " | ".join(
            f"{b} (ms / spill MiB)" for b in ooc_spill.get("budgets", [])
        ) + " |")
        lines.append("| --- | --- | " + " | ".join(["---:"] * len(ooc_spill.get("budgets", []))) + " |")
        for q_name, cat, _ in OOC_SPILL_QUERIES:
            cells = []
            for budget in ooc_spill.get("budgets", []):
                qd = ooc_spill["by_budget"][budget].get("queries", {}).get(q_name, {})
                q_ms = ooc_spill["by_budget"][budget]["per_q_ms"].get(q_name)
                q_spill_mib = int(qd.get("spill_bytes", 0)) / (1024.0 * 1024.0)
                cells.append(f"{_fmt(q_ms, '.2f')} / {q_spill_mib:.2f}")
            lines.append(f"| {q_name} | {cat} | " + " | ".join(cells) + " |")
        lines.append("")

    ooc_m = lanes.get("ooc_measure")
    if ooc_m and ooc_m.get("status") == "ok":
        lines.append("## OOC Memory Footprint Audit (`tinylamb_ooc_baseline_measure`)")
        lines.append("")
        lines.append("| Budget | After Load RSS (MiB) | Tracked (MiB) | Unaccounted (MiB) | Peak Query RSS (MiB) | Post-Evict Resident (MiB) |")
        lines.append("| --- | ---: | ---: | ---: | ---: | ---: |")
        for budget in ooc_m.get("budgets", []):
            p = ooc_m["by_budget"][budget].get("parsed", {})
            ld = p.get("after_load", {})
            pk = p.get("after_query", {})
            ev = p.get("post_commit_evict", {})
            lines.append(
                f"| {budget} | {_fmt(ld.get('rss_mib'), '.1f')} | {_fmt(ld.get('tracked_mib'), '.1f')} | "
                f"{_fmt(ld.get('unaccounted_mib'), '.1f')} | {_fmt(pk.get('rss_mib'), '.1f')} | "
                f"{_fmt(ev.get('resident_after_mib'), '.1f')} |"
            )
        lines.append("")

    for lane_key, title in (("tpcds", "TPC-DS Subset"), ("tpcds_s10", "TPC-DS Scale-10 Subset")):
        tpcds = lanes.get(lane_key)
        if tpcds and tpcds.get("status") in ("ok", "validation_error"):
            lines.append(f"## {title} Scaling (scale={tpcds.get('scale')}, runs={tpcds.get('runs')})")
            lines.append("")
            lines.append("| Threads | OK/Total | Total (s) | Geomean (ms) | Median (ms) | Load (s) | Peak RSS (MiB) |")
            lines.append("| ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
            for t in tpcds.get("threads", []):
                e = tpcds["by_threads"][str(t)]
                lines.append(
                    f"| {t}T | {e['ok']}/{e['total_q']} | {_fmt(e.get('total_s'), '.3f')} | "
                    f"{_fmt(e.get('geomean_ms'), '.1f')} | {_fmt(e.get('median_ms'), '.1f')} | "
                    f"{_fmt(e.get('load_seconds'), '.2f')} | {_fmt(e.get('peak_rss_mib'), '.1f')} |"
                )
            lines.append("")

    tpch_std = lanes.get("tpch_std")
    if tpch_std and tpch_std.get("status") in ("ok", "validation_error"):
        lines.append(f"## Standard TPC-H Scaling (SF={tpch_std.get('scale_factor')}, --standard-tpch)")
        lines.append("")
        lines.append("| Threads | OK/Total | Total (s) | Geomean (ms) | Median (ms) | Load (s) | Analyze (s) | Peak RSS (MiB) |")
        lines.append("| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
        for t in tpch_std.get("threads", []):
            e = tpch_std["by_threads"][str(t)]
            lines.append(
                f"| {t}T | {e['ok']}/{e['total_q']} | {_fmt(e.get('total_s'), '.3f')} | "
                f"{_fmt(e.get('geomean_ms'), '.1f')} | {_fmt(e.get('median_ms'), '.1f')} | "
                f"{_fmt(e.get('load_seconds'), '.2f')} | {_fmt(e.get('analyze_seconds'), '.2f')} | "
                f"{_fmt(e.get('peak_rss_mib'), '.1f')} |"
            )
        lines.append("")

    tpcc = lanes.get("tpcc")
    if tpcc and tpcc.get("status") == "ok":
        lines.append(f"## OLTP TPC-C (W={tpcc.get('warehouses')}, {tpcc.get('measure_seconds')}s)")
        lines.append("")
        lines.append("| Clients | TPS | SQL QPS | New-Order TPM | Engine Aborts | WAL Wait (ms) | Conflict % | Peak RSS (MiB) |")
        lines.append("| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
        for c in tpcc.get("clients", []):
            e = tpcc["by_clients"][str(c)]
            m = e.get("metrics", {})
            lines.append(
                f"| {c} | {_fmt(m.get('tps'), '.1f')} | {_fmt(m.get('sql_qps'), '.1f')} | "
                f"{_fmt(m.get('new_order_tpm'), '.1f')} | {m.get('engine_aborted_transactions', 'n/a')} | "
                f"{_fmt(m.get('wait.wal.total_ms'), '.1f')} | {_fmt(m.get('mvcc.write_intent.conflict_percent'), '.2f')} | "
                f"{_fmt(e.get('peak_rss_mib'), '.1f')} |"
            )
        lines.append("")

    return "\n".join(lines)


def compare_reports(baseline: Mapping[str, Any], candidate: Mapping[str, Any]) -> dict[str, Any]:
    """Produce structured A/B comparison across all shared lanes."""
    base_lanes = baseline.get("lanes", {})
    cand_lanes = candidate.get("lanes", {})
    diff: dict[str, Any] = {
        "baseline": baseline.get("meta", {}),
        "candidate": candidate.get("meta", {}),
        "lanes": {},
    }

    # 0. sql_session: compare pure in-process latency at every shared thread count.
    if "sql_session" in base_lanes and "sql_session" in cand_lanes:
        b_lane, c_lane = base_lanes["sql_session"], cand_lanes["sql_session"]
        if b_lane.get("by_threads") and c_lane.get("by_threads"):
            shared_t = sorted(
                set(b_lane["by_threads"]) & set(c_lane["by_threads"]), key=int
            )
            sess_cmp: dict[str, Any] = {}
            for t in shared_t:
                be, ce = b_lane["by_threads"][t], c_lane["by_threads"][t]
                cmp = compare_timing_maps(be["per_q_ms"], ce["per_q_ms"])
                cmp["baseline_speedup_geomean"] = b_lane.get("scaling", {}).get(t, {}).get("speedup_geomean")
                cmp["candidate_speedup_geomean"] = c_lane.get("scaling", {}).get(t, {}).get("speedup_geomean")
                cmp["baseline_peak_rss_mib"] = be.get("peak_rss_mib")
                cmp["candidate_peak_rss_mib"] = ce.get("peak_rss_mib")
                sess_cmp[t] = cmp
            diff["lanes"]["sql_session"] = sess_cmp

    # 1. sql_micro: compare at every shared thread count.
    if "sql_micro" in base_lanes and "sql_micro" in cand_lanes:
        b_lane, c_lane = base_lanes["sql_micro"], cand_lanes["sql_micro"]
        if b_lane.get("by_threads") and c_lane.get("by_threads"):
            shared_t = sorted(
                set(b_lane["by_threads"]) & set(c_lane["by_threads"]), key=int
            )
            diff["lanes"]["sql_micro"] = {
                t: compare_timing_maps(
                    b_lane["by_threads"][t]["per_q_ms"],
                    c_lane["by_threads"][t]["per_q_ms"],
                )
                for t in shared_t
            }

    # 2. ooc_sql: compare per shared budget + peak RSS delta.
    if "ooc_sql" in base_lanes and "ooc_sql" in cand_lanes:
        b_lane, c_lane = base_lanes["ooc_sql"], cand_lanes["ooc_sql"]
        if b_lane.get("by_budget") and c_lane.get("by_budget"):
            shared_b = sorted(set(b_lane["by_budget"]) & set(c_lane["by_budget"]))
            ooc_cmp: dict[str, Any] = {}
            for budget in shared_b:
                be, ce = b_lane["by_budget"][budget], c_lane["by_budget"][budget]
                cmp = compare_timing_maps(be["per_q_ms"], ce["per_q_ms"])
                b_rss, c_rss = be.get("max_peak_rss_mib"), ce.get("max_peak_rss_mib")
                cmp["baseline_peak_rss_mib"] = b_rss
                cmp["candidate_peak_rss_mib"] = c_rss
                cmp["peak_rss_ratio"] = (
                    (c_rss / b_rss) if _is_pos(b_rss) and _is_pos(c_rss) else None
                )
                ooc_cmp[budget] = cmp
            diff["lanes"]["ooc_sql"] = ooc_cmp

    # 2b. ooc_spill: compare latency, spill bytes, and peak RSS per shared tight budget.
    if "ooc_spill" in base_lanes and "ooc_spill" in cand_lanes:
        b_lane, c_lane = base_lanes["ooc_spill"], cand_lanes["ooc_spill"]
        if b_lane.get("by_budget") and c_lane.get("by_budget"):
            shared_b = sorted(set(b_lane["by_budget"]) & set(c_lane["by_budget"]))
            spill_cmp: dict[str, Any] = {}
            for budget in shared_b:
                be, ce = b_lane["by_budget"][budget], c_lane["by_budget"][budget]
                cmp = compare_timing_maps(be["per_q_ms"], ce["per_q_ms"])
                b_rss, c_rss = be.get("peak_rss_mib"), ce.get("peak_rss_mib")
                b_sp, c_sp = be.get("total_spill_bytes"), ce.get("total_spill_bytes")
                cmp["baseline_peak_rss_mib"] = b_rss
                cmp["candidate_peak_rss_mib"] = c_rss
                cmp["peak_rss_ratio"] = (
                    (c_rss / b_rss) if _is_pos(b_rss) and _is_pos(c_rss) else None
                )
                cmp["baseline_spill_bytes"] = b_sp
                cmp["candidate_spill_bytes"] = c_sp
                cmp["spill_bytes_ratio"] = (
                    (c_sp / b_sp) if _is_pos(b_sp) and _is_pos(c_sp) else None
                )
                spill_cmp[budget] = cmp
            diff["lanes"]["ooc_spill"] = spill_cmp

    # 3. tpcds / opt-in tpcds_s10: compare per shared thread count.
    for lane_key in ("tpcds", "tpcds_s10"):
        if lane_key in base_lanes and lane_key in cand_lanes:
            b_lane, c_lane = base_lanes[lane_key], cand_lanes[lane_key]
            if b_lane.get("by_threads") and c_lane.get("by_threads"):
                shared_t = sorted(
                    set(b_lane["by_threads"]) & set(c_lane["by_threads"]), key=int
                )
                comparisons = {}
                for t in shared_t:
                    base, cand = b_lane["by_threads"][t], c_lane["by_threads"][t]
                    if any(not run.get("complete") or run.get("timed_out") or run.get("returncode")
                           for run in (base, cand)):
                        comparisons[t] = {"error": "incomplete TPC-DS run"}
                    elif base.get("rows") != cand.get("rows") or b_lane.get("scale") != c_lane.get("scale"):
                        comparisons[t] = {"error": "TPC-DS scale, queries or row counts differ"}
                    else:
                        comparisons[t] = compare_timing_maps(base["per_q_ms"], cand["per_q_ms"])
                diff["lanes"][lane_key] = comparisons

    # 3b. tpch_std: compare per shared thread count (opt-in standard TPC-H).
    if "tpch_std" in base_lanes and "tpch_std" in cand_lanes:
        b_lane, c_lane = base_lanes["tpch_std"], cand_lanes["tpch_std"]
        if b_lane.get("by_threads") and c_lane.get("by_threads"):
            shared_t = sorted(
                set(b_lane["by_threads"]) & set(c_lane["by_threads"]), key=int
            )
            comparisons = {}
            for t in shared_t:
                base, cand = b_lane["by_threads"][t], c_lane["by_threads"][t]
                if any(not run.get("complete") or run.get("timed_out") or run.get("returncode")
                       for run in (base, cand)):
                    comparisons[t] = {"error": "incomplete standard TPC-H run"}
                elif (
                    base.get("rows") != cand.get("rows")
                    or b_lane.get("scale_factor") != c_lane.get("scale_factor")
                ):
                    comparisons[t] = {"error": "standard TPC-H scale, queries or row counts differ"}
                else:
                    comparisons[t] = compare_timing_maps(base["per_q_ms"], cand["per_q_ms"])
            diff["lanes"]["tpch_std"] = comparisons

    # 4. tpcc: higher TPS is better -> ratio = candidate_tps / baseline_tps.
    if "tpcc" in base_lanes and "tpcc" in cand_lanes:
        b_lane, c_lane = base_lanes["tpcc"], cand_lanes["tpcc"]
        if b_lane.get("by_clients") and c_lane.get("by_clients"):
            shared_c = sorted(
                set(b_lane["by_clients"]) & set(c_lane["by_clients"]), key=int
            )
            tpcc_cmp: dict[str, Any] = {}
            for c in shared_c:
                bm = b_lane["by_clients"][c].get("metrics", {})
                cm = c_lane["by_clients"][c].get("metrics", {})
                btps, ctps = bm.get("tps"), cm.get("tps")
                tpcc_cmp[c] = {
                    "baseline_tps": btps,
                    "candidate_tps": ctps,
                    "tps_speedup": (ctps / btps) if _is_pos(btps) and _is_pos(ctps) else None,
                    "baseline_aborts": bm.get("engine_aborted_transactions"),
                    "candidate_aborts": cm.get("engine_aborted_transactions"),
                }
            diff["lanes"]["tpcc"] = tpcc_cmp

    # 5. ooc_measure: compare unaccounted RSS and peak RSS per shared budget.
    if "ooc_measure" in base_lanes and "ooc_measure" in cand_lanes:
        b_lane, c_lane = base_lanes["ooc_measure"], cand_lanes["ooc_measure"]
        if b_lane.get("by_budget") and c_lane.get("by_budget"):
            shared_b = sorted(set(b_lane["by_budget"]) & set(c_lane["by_budget"]))
            m_cmp: dict[str, Any] = {}
            for budget in shared_b:
                bp = b_lane["by_budget"][budget].get("parsed", {})
                cp = c_lane["by_budget"][budget].get("parsed", {})
                b_unacc = bp.get("after_query", {}).get("unaccounted_mib")
                c_unacc = cp.get("after_query", {}).get("unaccounted_mib")
                b_rss = bp.get("after_query", {}).get("rss_mib")
                c_rss = cp.get("after_query", {}).get("rss_mib")
                m_cmp[budget] = {
                    "baseline_query_rss_mib": b_rss,
                    "candidate_query_rss_mib": c_rss,
                    "baseline_unaccounted_mib": b_unacc,
                    "candidate_unaccounted_mib": c_unacc,
                    "unaccounted_delta_mib": (
                        c_unacc - b_unacc
                        if b_unacc is not None and c_unacc is not None
                        else None
                    ),
                }
            diff["lanes"]["ooc_measure"] = m_cmp

    return diff


def format_compare_markdown(diff: Mapping[str, Any]) -> str:
    b_meta = diff.get("baseline", {})
    c_meta = diff.get("candidate", {})
    b_label = b_meta.get("label", b_meta.get("git", {}).get("commit", "baseline"))
    c_label = c_meta.get("label", c_meta.get("git", {}).get("commit", "candidate"))
    lines = [
        f"# Roadmap A/B Comparison: `{b_label}` -> `{c_label}`",
        "",
        "*(Latency ratios = `candidate / baseline`, `< 1.00x` is faster; OLTP TPS speedup = `candidate / baseline`, `> 1.00x` is faster.)*",
        "",
    ]

    lanes = diff.get("lanes", {})

    def _emit_latency_table(title: str, mapping: Mapping[str, Mapping[str, Any]], key_label: str) -> None:
        lines.append(f"## {title}")
        lines.append("")
        lines.append(
            f"| {key_label} | Common/Total | Sum Ratio | Geomean | Median | p90 | Win Rate | Drop-Best-1 | Best | Worst |"
        )
        lines.append("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |")
        for k, s in mapping.items():
            if "error" in s:
                lines.append(f"| {k} | {s['error']} |")
                continue
            best = s.get("best_query")
            worst = s.get("worst_query")
            best_s = f"{best['query']} ({best['ratio']:.2f}x)" if best else "n/a"
            worst_s = f"{worst['query']} ({worst['ratio']:.2f}x)" if worst else "n/a"
            wr = (
                f"{s['wins']}/{s['common_queries']} ({s['win_rate'] * 100:.0f}%)"
                if s.get("win_rate") is not None
                else "n/a"
            )
            lines.append(
                f"| {k} | {s['common_queries']}/{s['total_queries']} | "
                f"{_fmt(s.get('sum_ratio'), '.2f', 'x')} | {_fmt(s.get('geomean_ratio'), '.2f', 'x')} | "
                f"{_fmt(s.get('median_ratio'), '.2f', 'x')} | {_fmt(s.get('p90_ratio'), '.2f', 'x')} | "
                f"{wr} | {_fmt(s.get('drop_best_1_sum_ratio'), '.2f', 'x')} | {best_s} | {worst_s} |"
            )
        lines.append("")

    if "sql_session" in lanes:
        _emit_latency_table(
            "Warm In-Process SQL Session (Pure Execution Latency)",
            {f"{k}T": v for k, v in lanes["sql_session"].items()},
            "Threads",
        )
    if "sql_micro" in lanes:
        _emit_latency_table(
            "SQL Micro-Suite (Scan / High-Card GROUP BY / 4-Way JOIN / Window)",
            {f"{k}T": v for k, v in lanes["sql_micro"].items()},
            "Threads",
        )
    if "ooc_sql" in lanes:
        _emit_latency_table("OOC SQL Lane", lanes["ooc_sql"], "Budget")
    if "ooc_spill" in lanes:
        _emit_latency_table(
            "True OOC Spill Lane (HashJoin / High-Card GroupBy / Sort / Distinct)",
            lanes["ooc_spill"],
            "Budget",
        )
        lines.append("### OOC Spill Bytes & Peak RSS Delta")
        lines.append("")
        lines.append(
            "| Budget | Base Spill (MiB) | Cand Spill (MiB) | Spill Ratio | Base RSS (MiB) | Cand RSS (MiB) | RSS Ratio |"
        )
        lines.append("| --- | ---: | ---: | ---: | ---: | ---: | ---: |")
        for budget, s in lanes["ooc_spill"].items():
            b_sp = s.get("baseline_spill_bytes")
            c_sp = s.get("candidate_spill_bytes")
            b_sp_mib = (b_sp / (1024.0 * 1024.0)) if b_sp is not None else None
            c_sp_mib = (c_sp / (1024.0 * 1024.0)) if c_sp is not None else None
            lines.append(
                f"| {budget} | {_fmt(b_sp_mib, '.2f')} | {_fmt(c_sp_mib, '.2f')} | "
                f"{_fmt(s.get('spill_bytes_ratio'), '.2f', 'x')} | "
                f"{_fmt(s.get('baseline_peak_rss_mib'), '.1f')} | "
                f"{_fmt(s.get('candidate_peak_rss_mib'), '.1f')} | "
                f"{_fmt(s.get('peak_rss_ratio'), '.2f', 'x')} |"
            )
        lines.append("")
    for lane_key, title in (("tpcds", "TPC-DS Subset"), ("tpcds_s10", "TPC-DS Scale-10 Subset")):
        if lane_key in lanes:
            _emit_latency_table(
                title,
                {f"{k}T": v for k, v in lanes[lane_key].items()},
                "Threads",
            )
    if "tpch_std" in lanes:
        _emit_latency_table(
            "Standard TPC-H (--standard-tpch)",
            {f"{k}T": v for k, v in lanes["tpch_std"].items()},
            "Threads",
        )
    if "tpcc" in lanes:
        lines.append("## OLTP TPC-C")
        lines.append("")
        lines.append("| Clients | Baseline TPS | Candidate TPS | Speedup | Base Aborts | Cand Aborts |")
        lines.append("| ---: | ---: | ---: | ---: | ---: | ---: |")
        for c, s in lanes["tpcc"].items():
            lines.append(
                f"| {c} | {_fmt(s.get('baseline_tps'), '.1f')} | {_fmt(s.get('candidate_tps'), '.1f')} | "
                f"{_fmt(s.get('tps_speedup'), '.2f', 'x')} | {s.get('baseline_aborts', 'n/a')} | "
                f"{s.get('candidate_aborts', 'n/a')} |"
            )
        lines.append("")
    if "ooc_measure" in lanes:
        lines.append("## OOC Memory Footprint Audit")
        lines.append("")
        lines.append("| Budget | Base RSS (MiB) | Cand RSS (MiB) | Base Unaccounted (MiB) | Cand Unaccounted (MiB) | Delta (MiB) |")
        lines.append("| --- | ---: | ---: | ---: | ---: | ---: |")
        for b, s in lanes["ooc_measure"].items():
            lines.append(
                f"| {b} | {_fmt(s.get('baseline_query_rss_mib'), '.1f')} | {_fmt(s.get('candidate_query_rss_mib'), '.1f')} | "
                f"{_fmt(s.get('baseline_unaccounted_mib'), '.1f')} | {_fmt(s.get('candidate_unaccounted_mib'), '.1f')} | "
                f"{_fmt(s.get('unaccounted_delta_mib'), '+.1f')} |"
            )
        lines.append("")

    return "\n".join(lines)


# ---------------------------------------------------------------------------
# CLI entrypoint
# ---------------------------------------------------------------------------

def _parse_int_csv(text: str) -> list[int]:
    return [int(part.strip()) for part in text.split(",") if part.strip()]


def _parse_str_csv(text: str) -> list[str]:
    return [part.strip() for part in text.split(",") if part.strip()]


def cmd_run(args: argparse.Namespace) -> int:
    repo_root = Path(__file__).resolve().parents[1]
    build_dir = args.build_dir.resolve()
    lanes_requested = _parse_str_csv(args.lanes)
    unknown = [l for l in lanes_requested if l not in ALL_LANES]
    if unknown:
        raise SystemExit(f"unknown lane(s): {', '.join(unknown)}; valid: {', '.join(ALL_LANES)}")

    avail = len(available_cpus())
    if args.quick:
        default_threads = [1, min(4, avail)]
        sql_rows = args.sql_rows if args.sql_rows is not None else 20000
        session_rows = args.session_rows if args.session_rows is not None else 50000
        ooc_spill_rows = args.ooc_spill_rows if args.ooc_spill_rows is not None else 50000
        repeats = args.repeats if args.repeats is not None else 2
        warmup = args.warmup if args.warmup is not None else 1
        tpcds_scale = args.tpcds_scale if args.tpcds_scale is not None else 1
        tpcds_runs = args.tpcds_runs if args.tpcds_runs is not None else 1
        tpch_scale = args.tpch_scale if args.tpch_scale is not None else 0.01
        tpcc_seconds = args.tpcc_seconds if args.tpcc_seconds is not None else 3
        tpcc_warmup = args.tpcc_warmup if args.tpcc_warmup is not None else 1
        default_tpcc_clients = [1, min(4, avail)]
    else:
        default_threads = list(DEFAULT_THREADS)
        sql_rows = args.sql_rows if args.sql_rows is not None else 100000
        session_rows = args.session_rows if args.session_rows is not None else 500000
        ooc_spill_rows = args.ooc_spill_rows if args.ooc_spill_rows is not None else 500000
        repeats = args.repeats if args.repeats is not None else 3
        warmup = args.warmup if args.warmup is not None else 1
        tpcds_scale = args.tpcds_scale if args.tpcds_scale is not None else 1
        tpcds_runs = args.tpcds_runs if args.tpcds_runs is not None else 2
        tpch_scale = args.tpch_scale if args.tpch_scale is not None else 1.0
        tpcc_seconds = args.tpcc_seconds if args.tpcc_seconds is not None else 8
        tpcc_warmup = args.tpcc_warmup if args.tpcc_warmup is not None else 2
        default_tpcc_clients = [1, 4, 8, 16]

    threads_list = resolve_thread_schedule(
        _parse_int_csv(args.threads) if args.threads else default_threads, avail
    )
    tpcc_clients = resolve_thread_schedule(
        _parse_int_csv(args.tpcc_clients) if args.tpcc_clients else default_tpcc_clients,
        avail,
    )
    ooc_budgets = _parse_str_csv(args.ooc_budgets)
    if args.ooc_spill_budgets is not None:
        ooc_spill_budgets = _parse_str_csv(args.ooc_spill_budgets)
    elif args.quick:
        ooc_spill_budgets = list(DEFAULT_OOC_SPILL_QUICK_BUDGETS)
    else:
        ooc_spill_budgets = list(DEFAULT_OOC_SPILL_BUDGETS)
    tpcds_queries = _parse_str_csv(args.tpcds_queries) if args.tpcds_queries else []
    tpcds_s10_scale = args.tpcds_s10_scale
    if tpcds_s10_scale < 1:
        raise SystemExit(f"--tpcds-s10-scale must be >= 1, got {tpcds_s10_scale}")
    if args.tpcds_load_only and args.tpcds_reopen_existing:
        raise SystemExit("--tpcds-load-only and --tpcds-reopen-existing are mutually exclusive")
    if args.tpcds_reopen_existing and args.tpcds_db_path is None:
        raise SystemExit("--tpcds-reopen-existing requires --tpcds-db-path")
    if args.tpcds_db_path is not None and "tpcds" in lanes_requested and "tpcds_s10" in lanes_requested:
        raise SystemExit("--tpcds-db-path cannot be used when both tpcds and tpcds_s10 are requested")
    tpcds_s10_runs = (
        args.tpcds_s10_runs
        if args.tpcds_s10_runs is not None
        else (1 if args.quick else tpcds_runs)
    )
    if tpcds_s10_runs < 1:
        raise SystemExit(f"--tpcds-s10-runs must be >= 1, got {tpcds_s10_runs}")

    bins = {
        "tinylamb": build_dir / "tinylamb",
        "tpcds_compare": build_dir / "tinylamb_tpcds_compare",
        "tpcds": build_dir / "tinylamb_tpcds_benchmark",
        "tpch": build_dir / "tinylamb_tpch_benchmark",
        "tpcc": build_dir / "tinylamb_tpcc_benchmark",
        "ooc_measure": build_dir / "tinylamb_ooc_baseline_measure",
        "jit": build_dir / "tinylamb_expression_jit_benchmark",
    }

    report: dict[str, Any] = {
        "schema_version": 1,
        "meta": {
            "label": args.label,
            "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "build_dir": str(build_dir),
            "git": _git_info(repo_root),
            "host": _host_info(),
            "threads": threads_list,
            "ooc_budgets": ooc_budgets,
            "ooc_spill_budgets": ooc_spill_budgets,
            "quick": bool(args.quick),
        },
        "lanes": {},
    }

    with tempfile.TemporaryDirectory(prefix="tinylamb-roadmap-bench-") as tmp:
        work = Path(tmp)

        if "sql_session" in lanes_requested:
            if not bins["tinylamb"].is_file():
                msg = f"binary not found: {bins['tinylamb']}"
                if args.require_all:
                    raise FileNotFoundError(msg)
                report["lanes"]["sql_session"] = {"status": "skipped", "reason": msg}
            else:
                sess_res = run_sql_session_lane(
                    bins["tinylamb"],
                    work,
                    tpcds_compare_bin=bins["tpcds_compare"],
                    backend=args.session_backend,
                    compact=bool(args.session_compact),
                    num_rows=session_rows,
                    threads_list=threads_list,
                    repeats=repeats,
                    warmup=warmup,
                    timeout_s=args.timeout,
                )
                if sess_res.get("status") == "skipped" and args.require_all:
                    raise FileNotFoundError(sess_res.get("reason", "sql_session skipped"))
                report["lanes"]["sql_session"] = sess_res

        want_micro = "sql_micro" in lanes_requested
        want_ooc = "ooc_sql" in lanes_requested
        if want_micro or want_ooc:
            if not bins["tinylamb"].is_file():
                msg = f"binary not found: {bins['tinylamb']}"
                if args.require_all:
                    raise FileNotFoundError(msg)
                if want_micro:
                    report["lanes"]["sql_micro"] = {"status": "skipped", "reason": msg}
                if want_ooc:
                    report["lanes"]["ooc_sql"] = {"status": "skipped", "reason": msg}
            else:
                micro_res, ooc_res = run_sql_micro_and_ooc_lanes(
                    bins["tinylamb"],
                    work,
                    run_micro=want_micro,
                    run_ooc=want_ooc,
                    num_rows=sql_rows,
                    threads_list=threads_list,
                    ooc_budgets=ooc_budgets,
                    repeats=repeats,
                    warmup=warmup,
                    timeout_s=args.timeout,
                )
                if micro_res is not None:
                    report["lanes"]["sql_micro"] = micro_res
                if ooc_res is not None:
                    report["lanes"]["ooc_sql"] = ooc_res

        if "ooc_spill" in lanes_requested:
            if not bins["tinylamb"].is_file():
                msg = f"binary not found: {bins['tinylamb']}"
                if args.require_all:
                    raise FileNotFoundError(msg)
                report["lanes"]["ooc_spill"] = {"status": "skipped", "reason": msg}
            else:
                spill_threads = (
                    args.ooc_spill_threads
                    if args.ooc_spill_threads is not None
                    else min(max(threads_list), avail)
                )
                report["lanes"]["ooc_spill"] = run_ooc_spill_lane(
                    bins["tinylamb"],
                    work,
                    num_rows=ooc_spill_rows,
                    threads=spill_threads,
                    budgets=ooc_spill_budgets,
                    repeats=repeats,
                    warmup=warmup,
                    timeout_s=args.timeout,
                    require_spill=bool(args.require_spill),
                )

        if "ooc_measure" in lanes_requested:
            if not bins["ooc_measure"].is_file():
                msg = f"binary not found: {bins['ooc_measure']} (build with --target tinylamb_ooc_baseline_measure)"
                if args.require_all:
                    raise FileNotFoundError(msg)
                report["lanes"]["ooc_measure"] = {"status": "skipped", "reason": msg}
            else:
                report["lanes"]["ooc_measure"] = run_ooc_measure_lane(
                    bins["ooc_measure"], work, budgets=ooc_budgets, timeout_s=args.timeout
                )

        if "tpcds" in lanes_requested:
            if not bins["tpcds"].is_file():
                msg = f"binary not found: {bins['tpcds']}"
                if args.require_all:
                    raise FileNotFoundError(msg)
                report["lanes"]["tpcds"] = {"status": "skipped", "reason": msg}
            else:
                report["lanes"]["tpcds"] = run_tpcds_lane(
                    bins["tpcds"],
                    work,
                    scale=tpcds_scale,
                    runs=tpcds_runs,
                    threads_list=threads_list,
                    only_queries=tpcds_queries,
                    timeout_s=args.timeout,
                    db_path=args.tpcds_db_path,
                    load_only=args.tpcds_load_only,
                    reopen_existing=args.tpcds_reopen_existing,
                )

        if "tpcds_s10" in lanes_requested:
            if not bins["tpcds"].is_file():
                msg = f"binary not found: {bins['tpcds']}"
                if args.require_all:
                    raise FileNotFoundError(msg)
                report["lanes"]["tpcds_s10"] = {"status": "skipped", "reason": msg}
            else:
                report["lanes"]["tpcds_s10"] = run_tpcds_lane(
                    bins["tpcds"],
                    work,
                    scale=tpcds_s10_scale,
                    runs=tpcds_s10_runs,
                    threads_list=threads_list,
                    only_queries=tpcds_queries,
                    timeout_s=args.timeout,
                    db_prefix_name="tpcds_s10",
                    db_path=args.tpcds_db_path,
                    load_only=args.tpcds_load_only,
                    reopen_existing=args.tpcds_reopen_existing,
                )

        if "tpch_std" in lanes_requested:
            if not bins["tpch"].is_file():
                msg = f"binary not found: {bins['tpch']} (build with --target tinylamb_tpch_benchmark)"
                if args.require_all:
                    raise FileNotFoundError(msg)
                report["lanes"]["tpch_std"] = {"status": "skipped", "reason": msg}
            else:
                report["lanes"]["tpch_std"] = run_tpch_std_lane(
                    bins["tpch"],
                    work,
                    scale_factor=tpch_scale,
                    threads_list=threads_list,
                    data_dir=args.tpch_data_dir,
                    dbgen=args.tpch_dbgen,
                    only_query=args.tpch_query,
                    timeout_s=args.timeout,
                )

        if "tpcc" in lanes_requested:
            if not bins["tpcc"].is_file():
                msg = f"binary not found: {bins['tpcc']}"
                if args.require_all:
                    raise FileNotFoundError(msg)
                report["lanes"]["tpcc"] = {"status": "skipped", "reason": msg}
            else:
                report["lanes"]["tpcc"] = run_tpcc_lane(
                    bins["tpcc"],
                    work,
                    warehouses=args.tpcc_warehouses,
                    clients_list=tpcc_clients,
                    warmup_s=tpcc_warmup,
                    measure_s=tpcc_seconds,
                    timeout_s=args.timeout,
                )

        if "jit" in lanes_requested:
            if not bins["jit"].is_file():
                msg = f"binary not found: {bins['jit']} (build with --target tinylamb_expression_jit_benchmark)"
                if args.require_all:
                    raise FileNotFoundError(msg)
                report["lanes"]["jit"] = {"status": "skipped", "reason": msg}
            else:
                report["lanes"]["jit"] = run_jit_lane(
                    bins["jit"], work, data_dir=args.jit_data_dir, timeout_s=args.timeout
                )

    md = format_run_markdown(report)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(report, indent=2) + "\n")
    if args.markdown:
        args.markdown.parent.mkdir(parents=True, exist_ok=True)
        args.markdown.write_text(md)
    print(md, end="")

    has_error = any(
        lane.get("status") in ("error", "validation_error")
        for lane in report["lanes"].values()
    )
    return 1 if has_error else 0


def cmd_compare(args: argparse.Namespace) -> int:
    baseline = json.loads(args.baseline.read_text())
    candidate = json.loads(args.candidate.read_text())
    diff = compare_reports(baseline, candidate)
    md = format_compare_markdown(diff)
    if args.json:
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(json.dumps(diff, indent=2) + "\n")
    if args.markdown:
        args.markdown.parent.mkdir(parents=True, exist_ok=True)
        args.markdown.write_text(md)
    print(md, end="")
    return 0


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="command", required=True)

    run_p = sub.add_parser("run", help="Run Phase 0->3 benchmark lanes and save JSON/Markdown")
    run_p.add_argument("--build-dir", type=Path, default=Path("build"))
    run_p.add_argument("--label", default="phase0")
    run_p.add_argument("--lanes", default=",".join(DEFAULT_LANES))
    run_p.add_argument("--threads", default=None, help="Comma-separated thread schedule (default: 1,4,8,16,32)")
    run_p.add_argument("--ooc-budgets", default=",".join(DEFAULT_OOC_BUDGETS),
                       help="Comma-separated memory budgets for ooc_sql/ooc_measure (e.g. 512M,1G,always-spill)")
    run_p.add_argument(
        "--ooc-spill-budgets",
        default=None,
        help="Comma-separated tight query (or diagnostic query/op) budgets for ooc_spill (default: 32M,64M; --quick: 8M,16M)",
    )
    run_p.add_argument(
        "--ooc-spill-rows",
        type=int,
        default=None,
        help="Fact table rows for ooc_spill lane (default: 500000, --quick: 50000)",
    )
    run_p.add_argument(
        "--ooc-spill-threads",
        type=int,
        default=None,
        help="Thread count for ooc_spill lane (default: max of --threads)",
    )
    run_p.add_argument(
        "--require-spill",
        action="store_true",
        help="Mark ooc_spill lane as validation_error if a budget observes spill_bytes == 0",
    )
    run_p.add_argument("--sql-rows", type=int, default=None, help="Fact table rows for sql_micro/ooc_sql")
    run_p.add_argument(
        "--session-rows",
        type=int,
        default=None,
        help="Fact table rows for warm in-process sql_session lane (default: 500000, --quick: 50000)",
    )
    run_p.add_argument(
        "--session-backend",
        choices=("auto", "tpcds_compare", "cli_explain"),
        default="auto",
        help="Backend for sql_session lane (auto prefers tinylamb_tpcds_compare --serve, falls back to single-session tinylamb EXPLAIN ANALYZE)",
    )
    run_p.add_argument(
        "--session-compact",
        action="store_true",
        help="Compact sql_session fixture tables to TLCS via tinylamb_tpcds_compare --compact-all before timing",
    )
    run_p.add_argument("--repeats", type=int, default=None)
    run_p.add_argument("--warmup", type=int, default=None)
    run_p.add_argument("--tpcds-scale", type=int, default=None)
    run_p.add_argument("--tpcds-runs", type=int, default=None)
    run_p.add_argument("--tpcds-queries", default=None, help="Comma-separated TPC-DS query names (e.g. q1,q3,q7)")
    run_p.add_argument(
        "--tpcds-s10-scale",
        type=int,
        default=10,
        help="Scale factor for opt-in tpcds_s10 lane (default: 10; e.g. 30 for higher scale)",
    )
    run_p.add_argument(
        "--tpcds-s10-runs",
        type=int,
        default=None,
        help="Measured runs for opt-in tpcds_s10 lane (default: 1 with --quick, else --tpcds-runs)",
    )
    run_p.add_argument(
        "--tpcds-db-path",
        type=Path,
        default=None,
        help="Explicit database path prefix for tpcds/tpcds_s10 lanes (not deleted on exit)",
    )
    run_p.add_argument(
        "--tpcds-load-only",
        action="store_true",
        help="Pass --load-only to tinylamb_tpcds_benchmark (load + ANALYZE + exit without querying)",
    )
    run_p.add_argument(
        "--tpcds-reopen-existing",
        action="store_true",
        help="Pass --reopen-existing (without --force) to reuse --tpcds-db-path across runs",
    )
    run_p.add_argument("--tpch-scale", type=float, default=None,
                       help="Scale factor for opt-in tpch_std lane (default: 1.0, --quick: 0.01)")
    run_p.add_argument("--tpch-data-dir", type=Path, default=None,
                       help="Existing/shared DBGEN .tbl directory for tpch_std lane")
    run_p.add_argument("--tpch-dbgen", type=Path, default=None,
                       help="Override dbgen executable for tpch_std lane")
    run_p.add_argument("--tpch-query", type=int, default=None,
                       help="Run only a single TPC-H query (1..22) in tpch_std lane")
    run_p.add_argument("--tpcc-warehouses", type=int, default=1)
    run_p.add_argument("--tpcc-clients", default=None, help="Comma-separated TPC-C client counts")
    run_p.add_argument("--tpcc-warmup", type=int, default=None)
    run_p.add_argument("--tpcc-seconds", type=int, default=None)
    run_p.add_argument("--jit-data-dir", type=Path, default=None)
    run_p.add_argument("--timeout", type=float, default=300.0)
    run_p.add_argument("--quick", action="store_true", help="Fast smoke profile for rapid iteration")
    run_p.add_argument("--require-all", action="store_true", help="Fail if any requested lane binary is missing")
    run_p.add_argument("--out", type=Path, default=None, help="Output JSON path")
    run_p.add_argument("--markdown", type=Path, default=None, help="Output Markdown path")
    run_p.set_defaults(func=cmd_run)

    cmp_p = sub.add_parser("compare", help="Compare two roadmap_bench JSON runs (baseline vs candidate)")
    cmp_p.add_argument("baseline", type=Path)
    cmp_p.add_argument("candidate", type=Path)
    cmp_p.add_argument("--json", type=Path, default=None, help="Write comparison JSON")
    cmp_p.add_argument("--markdown", type=Path, default=None, help="Write comparison Markdown")
    cmp_p.set_defaults(func=cmd_compare)

    list_p = sub.add_parser("list-lanes", help="Print available lanes and SQL micro queries")
    list_p.set_defaults(
        func=lambda _: (
            print("Lanes:", ", ".join(ALL_LANES)),
            print("SQL micro queries:", ", ".join(q[0] for q in SQL_MICRO_QUERIES)),
            print("OOC SQL queries:", ", ".join(OOC_QUERY_NAMES)),
            print("OOC spill queries:", ", ".join(q[0] for q in OOC_SPILL_QUERIES)),
            0,
        )[-1]
    )
    return ap


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
