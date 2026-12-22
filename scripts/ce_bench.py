#!/usr/bin/env python3
"""Opt-in offline cardinality-estimation (CE) benchmark harness for tinylamb.

Runs a deterministic built-in synthetic workload or an external SQL+CSV suite
(such as JOB or STATS-CEB via --data-dir, with zero network access and zero
third-party dependencies) against an already-built `tinylamb` CLI binary,
parses `EXPLAIN (ANALYZE, FORMAT JSON)` or text `EXPLAIN ANALYZE` (`Plan nodes:`),
and reports q-error distributions (geomean, p50, p90, p99, max) in JSON and
Markdown.

Q-error convention (Moerkotte et al. / JOB / STATS-CEB):
  q_error(est, act) = max(max(est, 1) / max(act, 1), max(act, 1) / max(est, 1))
so (0, 0) -> 1.0, (0, k) -> k, (k, 0) -> k (always finite and >= 1.0). The raw
`tinylamb` string (`0/0`, `zero_est(0/k)`, `zero_actual(k/0)`, `overflow`, or
fixed-point) is preserved alongside explicit zero/direction counts.

Subcommands:
  run           Load (or reuse) a DB, ANALYZE, execute EXPLAIN ANALYZE, emit JSON/MD.
  compare       Compare two `run` JSON reports (cand / base; < 1.0x is better).
  list-queries  Print the built-in synthetic query catalog.
"""

from __future__ import annotations

import argparse
import csv
import dataclasses
import datetime as dt
import hashlib
import json
import math
import os
import random
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Iterable, Sequence

SCHEMA_VERSION = 1
DEFAULT_SEED = 20261221
DEFAULT_ROWS = 4000
DEFAULT_BATCH_ROWS = 250
DEFAULT_TIMEOUT_S = 120.0
# Stay safely below main.cpp's kMaxSqlInputBytes (16 MiB) for 200k+ loads.
MAX_STDIN_CHUNK_BYTES = 12 * 1024 * 1024
# RowPage::kBlockBudgetBytes is ~32.7 KiB (kPageSize = 32 KiB) and
# kOutOfLineInlineMaxBytes is 65,535, so a 17,000-byte inline pad forces
# 1 row/page without spilling to OutOfLineStore. 33,000 pages = 4,125 morsels
# (8 pages/morsel), exceeding kBlockSampleMorselThreshold (4,096 = 32,768 pages).
DEFAULT_BLOCK_SAMPLE_ROWS = 33000
DEFAULT_BLOCK_SAMPLE_PAD_BYTES = 17000
DEFAULT_OOR_MIN_ROWS = 500

EXCLUDED_QUERY_FILENAMES = frozenset(
    {"schema.sql", "load.sql", "indexes.sql", "fkindexes.sql"}
)

_BEGIN_MARKER_RE = re.compile(r"__CE_BEGIN__(\d+)__")
_END_MARKER_RE = re.compile(r"__CE_END__(\d+)__")

_EST_ROWS_RE = re.compile(r"^Estimated rows:\s*rows~([0-9]+(?:\.[0-9]+)?)\s*$")
_ACT_ROWS_RE = re.compile(r"^Actual Rows:\s*(\d+)\s*$")
_ROOT_QERR_RE = re.compile(r"^Q-Error:\s*(\S+)\s*$")
_PLAN_MS_RE = re.compile(
    r"^Planning Time:\s*([0-9]+(?:\.[0-9]+)?(?:[eE][+-]?\d+)?)\s*ms\s*$"
)
_EXEC_MS_RE = re.compile(
    r"^Execution Time:\s*([0-9]+(?:\.[0-9]+)?(?:[eE][+-]?\d+)?)\s*ms\s*$"
)
_PHYS_OP_RE = re.compile(r"^Physical operator:\s*(.+?)\s*$")
_NODE_HEAD_RE = re.compile(r"^( +)([A-Za-z0-9_]+)\s+est_rows=(\d+)(.*)$")
_NODE_ACT_RE = re.compile(r"\bactual_rows=(\d+|n/a)\b")
_NODE_QERR_RE = re.compile(r"\bq_error=(\S+)")
_NODE_COST_RE = re.compile(r"\bcost=([^/\s]+)/(\S+)")
_NODE_BUILD_RE = re.compile(r"\bbuild_side=(left|right)\b")
_NODE_KEYS_RE = re.compile(r"\bjoin_keys=\[([^\]]*)\]")
_NODE_TRUNC_RE = re.compile(r"\btruncated=(\S+)")
_NODE_DEG_RE = re.compile(r"\bdegraded=(\S+)")

_RAW_ZERO_EST_RE = re.compile(r"^zero_est\(0/(\d+)\)$")
_RAW_ZERO_ACT_RE = re.compile(r"^zero_actual\((\d+)/0\)$")

_INT_LITERAL_RE = re.compile(r"^[+-]?\d+$")
_FLOAT_LITERAL_RE = re.compile(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$")
_DATE_LITERAL_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


@dataclasses.dataclass(frozen=True)
class QuerySpec:
    name: str
    category: str
    sql: str
    expected_count: int | None = None


@dataclasses.dataclass(frozen=True)
class TableSchema:
    name: str
    columns: tuple[tuple[str, str], ...]  # (col_name, normalized_base_type)


# ---------------------------------------------------------------------------
# Q-error math & aggregation
# ---------------------------------------------------------------------------


def _valid_nonneg_number(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        f = float(value)
        return f if math.isfinite(f) and f >= 0.0 else None
    return None


def compute_q_error(est_rows: float, actual_rows: float) -> float:
    """Compute standard clamped q-error >= 1.0 (clamping 0 to 1)."""
    if (
        not math.isfinite(est_rows)
        or not math.isfinite(actual_rows)
        or est_rows < 0.0
        or actual_rows < 0.0
    ):
        raise ValueError(f"invalid row counts: est={est_rows!r}, actual={actual_rows!r}")
    e = max(est_rows, 1.0)
    a = max(actual_rows, 1.0)
    return max(e / a, a / e)


def classify_zero(est_rows: float, actual_rows: float) -> str:
    if est_rows == 0.0 and actual_rows == 0.0:
        return "both"
    if est_rows == 0.0:
        return "zero_est"
    if actual_rows == 0.0:
        return "zero_actual"
    return "none"


def classify_direction(est_rows: float, actual_rows: float) -> str:
    if est_rows == actual_rows:
        return "exact"
    return "under" if est_rows < actual_rows else "over"


def parse_raw_q_error(token: str | None) -> float | None:
    """Parse a `FormatQError` string from tinylamb into a clamped float."""
    if token is None:
        return None
    s = token.strip()
    if not s or s in ("n/a", "overflow"):
        return None
    if s == "0/0":
        return 1.0
    m = _RAW_ZERO_EST_RE.match(s)
    if m:
        return compute_q_error(0.0, float(m.group(1)))
    m = _RAW_ZERO_ACT_RE.match(s)
    if m:
        return compute_q_error(float(m.group(1)), 0.0)
    try:
        val = float(s)
    except ValueError:
        return None
    return val if math.isfinite(val) and val >= 1.0 else None


def percentile(sorted_values: Sequence[float], pct: float) -> float:
    """Linear-interpolation percentile for a non-empty sorted sequence."""
    if not sorted_values:
        raise ValueError("percentile requires a non-empty sequence")
    if not (0.0 <= pct <= 100.0):
        raise ValueError(f"pct out of [0, 100]: {pct}")
    if len(sorted_values) == 1:
        return float(sorted_values[0])
    pos = (len(sorted_values) - 1) * (pct / 100.0)
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return float(sorted_values[lo])
    frac = pos - lo
    return float(sorted_values[lo] + frac * (sorted_values[hi] - sorted_values[lo]))


def summarize_q_errors(
    values: Iterable[float],
    *,
    zero_kinds: Iterable[str] = (),
    directions: Iterable[str] = (),
) -> dict[str, Any]:
    """Summarize q-error values (log-space geomean, p50, p90, p99, max)."""
    clean = sorted(float(v) for v in values if math.isfinite(v) and v >= 1.0)
    z_counts = {"both": 0, "zero_est": 0, "zero_actual": 0}
    for zk in zero_kinds:
        if zk in z_counts:
            z_counts[zk] += 1
    d_counts = {"exact": 0, "under": 0, "over": 0}
    for d in directions:
        if d in d_counts:
            d_counts[d] += 1
    if not clean:
        return {
            "count": 0,
            "geomean": None,
            "min": None,
            "p50": None,
            "p90": None,
            "p99": None,
            "max": None,
            "zero_counts": z_counts,
            "direction_counts": d_counts,
        }
    log_mean = sum(math.log(v) for v in clean) / len(clean)
    return {
        "count": len(clean),
        "geomean": math.exp(log_mean),
        "min": clean[0],
        "p50": percentile(clean, 50.0),
        "p90": percentile(clean, 90.0),
        "p99": percentile(clean, 99.0),
        "max": clean[-1],
        "zero_counts": z_counts,
        "direction_counts": d_counts,
    }


# ---------------------------------------------------------------------------
# EXPLAIN ANALYZE parsing (JSON + text `Plan nodes:`)
# ---------------------------------------------------------------------------


def unwrap_cli_line(line: str) -> str:
    """Unwrap a single-column JSON-array row printed by the `tinylamb` CLI."""
    stripped = line.strip()
    if stripped.startswith('["') and stripped.endswith('"]'):
        try:
            parsed = json.loads(stripped)
        except json.JSONDecodeError:
            return line
        if isinstance(parsed, list) and len(parsed) == 1 and isinstance(parsed[0], str):
            return parsed[0]
    return line


def _build_node_record(
    *,
    depth: int,
    operator: str,
    est_rows: float | None,
    actual_rows: float | None,
    raw_q_error: str | None,
    local_cost: float | None = None,
    cumulative_cost: float | None = None,
    build_side: str | None = None,
    join_keys: list[str] | None = None,
    truncation_reason: str | None = None,
    fallback_reason: str | None = None,
) -> dict[str, Any]:
    q_err: float | None = None
    zero_kind: str | None = None
    direction: str | None = None
    if est_rows is not None and actual_rows is not None:
        q_err = compute_q_error(est_rows, actual_rows)
        zero_kind = classify_zero(est_rows, actual_rows)
        direction = classify_direction(est_rows, actual_rows)
    elif raw_q_error is not None:
        q_err = parse_raw_q_error(raw_q_error)
    rec: dict[str, Any] = {
        "depth": depth,
        "operator": operator,
        "est_rows": est_rows,
        "actual_rows": actual_rows,
        "q_error": q_err,
        "raw_q_error": raw_q_error,
        "zero_kind": zero_kind,
        "direction": direction,
    }
    if local_cost is not None:
        rec["local_cost"] = local_cost
    if cumulative_cost is not None:
        rec["cumulative_cost"] = cumulative_cost
    if build_side is not None:
        rec["build_side"] = build_side
    if join_keys:
        rec["join_keys"] = join_keys
    if truncation_reason:
        rec["truncation_reason"] = truncation_reason
    if fallback_reason:
        rec["fallback_reason"] = fallback_reason
    return rec


def parse_explain_json(obj: dict[str, Any]) -> dict[str, Any]:
    """Parse a `tinylamb` `EXPLAIN (ANALYZE, FORMAT JSON)` payload object."""
    est = _valid_nonneg_number(obj.get("estimated_rows"))
    act = _valid_nonneg_number(obj.get("actual_rows"))
    raw_q_val = obj.get("q_error")
    raw_q = str(raw_q_val) if raw_q_val is not None and not isinstance(raw_q_val, bool) else None
    # `sql_engine_statements.cpp` emits top-level `q_error` iff RootRowsExact().
    root_rows_exact = raw_q is not None

    nodes: list[dict[str, Any]] = []
    raw_nodes = obj.get("nodes")
    if isinstance(raw_nodes, list):
        for n in raw_nodes:
            if not isinstance(n, dict):
                continue
            n_est = _valid_nonneg_number(n.get("est_rows"))
            n_act = _valid_nonneg_number(n.get("actual_rows"))
            n_rq_val = n.get("q_error")
            n_rq = (
                str(n_rq_val)
                if n_rq_val is not None and not isinstance(n_rq_val, bool)
                else None
            )
            depth = n.get("depth", 0)
            if isinstance(depth, bool) or not isinstance(depth, int) or depth < 0:
                depth = 0
            jk = n.get("join_keys")
            join_keys = [str(x) for x in jk] if isinstance(jk, list) else None
            nodes.append(
                _build_node_record(
                    depth=depth,
                    operator=str(n.get("operator", "Unknown")),
                    est_rows=n_est,
                    actual_rows=n_act,
                    raw_q_error=n_rq,
                    local_cost=_valid_nonneg_number(n.get("local_cost")),
                    cumulative_cost=_valid_nonneg_number(n.get("cumulative_cost")),
                    build_side=str(n["build_side"]) if n.get("build_side") else None,
                    join_keys=join_keys,
                    truncation_reason=(
                        str(n["truncation_reason"]) if n.get("truncation_reason") else None
                    ),
                    fallback_reason=(
                        str(n["fallback_reason"]) if n.get("fallback_reason") else None
                    ),
                )
            )

    q_err: float | None = None
    zero_kind: str | None = None
    direction: str | None = None
    if est is not None and act is not None and root_rows_exact:
        q_err = compute_q_error(est, act)
        zero_kind = classify_zero(est, act)
        direction = classify_direction(est, act)

    return {
        "format": "json",
        "estimated_rows": est,
        "actual_rows": act,
        "root_rows_exact": root_rows_exact,
        "q_error": q_err,
        "raw_q_error": raw_q,
        "zero_kind": zero_kind,
        "direction": direction,
        "planning_ms": _valid_nonneg_number(obj.get("planning_ms")),
        "execution_ms": _valid_nonneg_number(obj.get("execution_ms")),
        "physical_operator": (
            str(obj["physical_operator"]) if obj.get("physical_operator") else None
        ),
        "search_incomplete": bool(obj.get("search_incomplete", False)),
        "nodes": nodes,
    }


def _parse_opt_float(token: str) -> float | None:
    if token == "n/a":
        return None
    try:
        val = float(token)
    except ValueError:
        return None
    return val if math.isfinite(val) and val >= 0.0 else None


def parse_explain_text(lines: Sequence[str]) -> dict[str, Any]:
    """Parse unwrapped text `EXPLAIN ANALYZE` lines (including `Plan nodes:`)."""
    est: float | None = None
    act: float | None = None
    raw_q: str | None = None
    plan_ms: float | None = None
    exec_ms: float | None = None
    phys_op: str | None = None
    search_incomplete = False
    nodes: list[dict[str, Any]] = []
    in_plan_nodes = False

    for raw in lines:
        line = raw.rstrip("\r\n")
        if in_plan_nodes:
            m_node = _NODE_HEAD_RE.match(line)
            if m_node and len(m_node.group(1)) >= 2:
                indent = len(m_node.group(1))
                depth = (indent - 2) // 2
                op = m_node.group(2)
                n_est = float(m_node.group(3))
                rest = m_node.group(4)
                m_act = _NODE_ACT_RE.search(rest)
                n_act = (
                    None
                    if (m_act is None or m_act.group(1) == "n/a")
                    else float(m_act.group(1))
                )
                m_q = _NODE_QERR_RE.search(rest)
                n_rq = None if (m_q is None or m_q.group(1) == "n/a") else m_q.group(1)
                m_cost = _NODE_COST_RE.search(rest)
                l_cost = _parse_opt_float(m_cost.group(1)) if m_cost else None
                c_cost = _parse_opt_float(m_cost.group(2)) if m_cost else None
                m_bs = _NODE_BUILD_RE.search(rest)
                m_jk = _NODE_KEYS_RE.search(rest)
                jkeys = (
                    [k for k in m_jk.group(1).split(",") if k] if m_jk else None
                )
                m_tr = _NODE_TRUNC_RE.search(rest)
                m_dg = _NODE_DEG_RE.search(rest)
                nodes.append(
                    _build_node_record(
                        depth=depth,
                        operator=op,
                        est_rows=n_est,
                        actual_rows=n_act,
                        raw_q_error=n_rq,
                        local_cost=l_cost,
                        cumulative_cost=c_cost,
                        build_side=m_bs.group(1) if m_bs else None,
                        join_keys=jkeys,
                        truncation_reason=m_tr.group(1) if m_tr else None,
                        fallback_reason=m_dg.group(1) if m_dg else None,
                    )
                )
                continue
            in_plan_nodes = False

        if line == "Plan nodes:":
            in_plan_nodes = True
            nodes = []
            continue
        if (m := _EST_ROWS_RE.match(line)) is not None:
            est = float(m.group(1))
        elif (m := _ACT_ROWS_RE.match(line)) is not None:
            act = float(m.group(1))
        elif (m := _ROOT_QERR_RE.match(line)) is not None:
            raw_q = m.group(1)
        elif (m := _PLAN_MS_RE.match(line)) is not None:
            plan_ms = _parse_opt_float(m.group(1))
        elif (m := _EXEC_MS_RE.match(line)) is not None:
            exec_ms = _parse_opt_float(m.group(1))
        elif (m := _PHYS_OP_RE.match(line)) is not None:
            phys_op = m.group(1)
        elif line.startswith("Search:") and "degraded=" in line:
            search_incomplete = True

    root_rows_exact = raw_q is not None
    q_err: float | None = None
    zero_kind: str | None = None
    direction: str | None = None
    if est is not None and act is not None and root_rows_exact:
        q_err = compute_q_error(est, act)
        zero_kind = classify_zero(est, act)
        direction = classify_direction(est, act)

    return {
        "format": "text",
        "estimated_rows": est,
        "actual_rows": act,
        "root_rows_exact": root_rows_exact,
        "q_error": q_err,
        "raw_q_error": raw_q,
        "zero_kind": zero_kind,
        "direction": direction,
        "planning_ms": plan_ms,
        "execution_ms": exec_ms,
        "physical_operator": phys_op,
        "search_incomplete": search_incomplete,
        "nodes": nodes,
    }


def parse_explain_analyze(raw_output: str) -> dict[str, Any]:
    """Auto-detect and parse CLI-wrapped or raw JSON/text EXPLAIN ANALYZE output."""
    unwrapped = [unwrap_cli_line(line) for line in raw_output.splitlines()]
    for line in unwrapped:
        s = line.strip()
        if s.startswith("{") and '"format"' in s:
            try:
                obj = json.loads(s)
            except json.JSONDecodeError:
                continue
            if isinstance(obj, dict) and obj.get("format") == "json":
                return parse_explain_json(obj)
    return parse_explain_text(unwrapped)


# ---------------------------------------------------------------------------
# SQL utilities (escaping, splitting, COUNT(*) unwrapping, schema/CSV loading)
# ---------------------------------------------------------------------------


def sql_string_literal(value: str) -> str:
    """Escape a Python string as a GoogleSQL single-quoted string literal."""
    out = ["'"]
    for ch in value:
        if ch == "\\":
            out.append("\\\\")
        elif ch == "'":
            out.append("\\'")
        elif ch == "\n":
            out.append("\\n")
        elif ch == "\r":
            out.append("\\r")
        elif ch == "\t":
            out.append("\\t")
        elif ch == "\x00":
            out.append("\\x00")
        else:
            out.append(ch)
    out.append("'")
    return "".join(out)


def strip_sql_comments(sql: str) -> str:
    """Remove `--` and `/* ... */` comments while preserving string literals."""
    out: list[str] = []
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        if ch in ("'", '"', "`"):
            quote = ch
            out.append(ch)
            i += 1
            while i < n:
                c = sql[i]
                out.append(c)
                if c == "\\" and quote != "`" and i + 1 < n:
                    out.append(sql[i + 1])
                    i += 2
                    continue
                i += 1
                if c == quote:
                    break
        elif ch == "-" and i + 1 < n and sql[i + 1] == "-":
            i += 2
            while i < n and sql[i] != "\n":
                i += 1
        elif ch == "/" and i + 1 < n and sql[i + 1] == "*":
            i += 2
            while i + 1 < n and not (sql[i] == "*" and sql[i + 1] == "/"):
                i += 1
            i = min(n, i + 2)
            out.append(" ")
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def split_sql_statements(sql: str) -> list[str]:
    """Split SQL text on top-level semicolons (ignoring quotes and comments)."""
    cleaned = strip_sql_comments(sql)
    stmts: list[str] = []
    buf: list[str] = []
    i = 0
    n = len(cleaned)
    while i < n:
        ch = cleaned[i]
        if ch in ("'", '"', "`"):
            quote = ch
            buf.append(ch)
            i += 1
            while i < n:
                c = cleaned[i]
                buf.append(c)
                if c == "\\" and quote != "`" and i + 1 < n:
                    buf.append(cleaned[i + 1])
                    i += 2
                    continue
                i += 1
                if c == quote:
                    break
        elif ch == ";":
            stmt = "".join(buf).strip()
            if stmt:
                stmts.append(stmt)
            buf = []
            i += 1
        else:
            buf.append(ch)
            i += 1
    tail = "".join(buf).strip()
    if tail:
        stmts.append(tail)
    return stmts


def _top_level_upper_tokens(sql: str) -> str:
    """Return uppercase SQL with quoted strings and parenthesized spans masked."""
    out: list[str] = []
    depth = 0
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        if ch in ("'", '"', "`"):
            quote = ch
            i += 1
            while i < n:
                c = sql[i]
                if c == "\\" and quote != "`" and i + 1 < n:
                    i += 2
                    continue
                i += 1
                if c == quote:
                    break
            if depth == 0:
                out.append(" ")
        elif ch == "(":
            depth += 1
            i += 1
        elif ch == ")":
            depth = max(0, depth - 1)
            i += 1
            if depth == 0:
                out.append(" ")
        else:
            if depth == 0:
                out.append(ch.upper())
            i += 1
    return "".join(out)


_COUNT_STAR_HEAD_RE = re.compile(
    r"^(\s*SELECT\s+)COUNT\s*\(\s*\*\s*\)(\s+FROM\b)", re.IGNORECASE
)
_FORBIDDEN_UNWRAP_RE = re.compile(
    r"\b(?:GROUP\s+BY|HAVING|UNION|INTERSECT|EXCEPT|LIMIT|QUALIFY)\b"
)


def is_ungrouped_count_star(sql: str) -> bool:
    cleaned = strip_sql_comments(sql).strip().rstrip(";").strip()
    m = _COUNT_STAR_HEAD_RE.match(cleaned)
    if not m:
        return False
    rest_top = _top_level_upper_tokens(cleaned[m.end() :])
    return _FORBIDDEN_UNWRAP_RE.search(rest_top) is None


def maybe_unwrap_count_star(sql: str) -> tuple[str, bool]:
    """Rewrite top-level ungrouped `SELECT COUNT(*) FROM ...` to `SELECT 1 FROM ...`."""
    cleaned = strip_sql_comments(sql).strip().rstrip(";").strip()
    if not is_ungrouped_count_star(cleaned):
        return cleaned, False
    m = _COUNT_STAR_HEAD_RE.match(cleaned)
    assert m is not None
    return f"{m.group(1)}1{m.group(2)}{cleaned[m.end():]}", True


def _split_top_level_commas(body: str) -> list[str]:
    parts: list[str] = []
    buf: list[str] = []
    depth = 0
    i = 0
    n = len(body)
    while i < n:
        ch = body[i]
        if ch in ("'", '"', "`"):
            quote = ch
            buf.append(ch)
            i += 1
            while i < n:
                c = body[i]
                buf.append(c)
                if c == "\\" and quote != "`" and i + 1 < n:
                    buf.append(body[i + 1])
                    i += 2
                    continue
                i += 1
                if c == quote:
                    break
        elif ch == "(":
            depth += 1
            buf.append(ch)
            i += 1
        elif ch == ")":
            depth = max(0, depth - 1)
            buf.append(ch)
            i += 1
        elif ch == "," and depth == 0:
            parts.append("".join(buf).strip())
            buf = []
            i += 1
        else:
            buf.append(ch)
            i += 1
    tail = "".join(buf).strip()
    if tail:
        parts.append(tail)
    return parts


def _normalize_sql_type(type_text: str) -> str:
    t = re.sub(r"\s+", " ", type_text.strip().upper())
    if t.startswith("INTERVAL"):
        return "INTERVAL"
    if t.startswith(("INT", "BIGINT", "SMALLINT", "TINYINT", "UINT", "SERIAL")):
        return "INT"
    if t.startswith(("DOUBLE", "FLOAT", "REAL")):
        return "FLOAT"
    if t.startswith(("NUMERIC", "DECIMAL", "BIGNUMERIC")):
        return "NUMERIC"
    if t.startswith("BOOL"):
        return "BOOL"
    if t.startswith("TIMESTAMP"):
        return "TIMESTAMP"
    if t.startswith("DATETIME"):
        return "DATETIME"
    if t.startswith("DATE"):
        return "DATE"
    if t.startswith("TIME"):
        return "TIME"
    return "STRING"


_CREATE_TABLE_RE = re.compile(
    r"^\s*CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([`\"]?[A-Za-z_][A-Za-z0-9_]*[`\"]?)\s*\(",
    re.IGNORECASE,
)
_TABLE_CONSTRAINT_RE = re.compile(
    r"^(?:PRIMARY\s+KEY|FOREIGN\s+KEY|UNIQUE|CHECK|CONSTRAINT)\b", re.IGNORECASE
)
_COL_DEF_RE = re.compile(
    r"^([`\"]?[A-Za-z_][A-Za-z0-9_]*[`\"]?)\s+([A-Za-z][A-Za-z0-9_]*(?:\s+PRECISION|\s+VARYING)?(?:\s*\([^)]*\))?)",
    re.IGNORECASE,
)


def parse_create_tables(schema_sql: str) -> list[TableSchema]:
    """Extract ordered `TableSchema` definitions from `schema.sql`."""
    tables: list[TableSchema] = []
    for stmt in split_sql_statements(schema_sql):
        m = _CREATE_TABLE_RE.match(stmt)
        if not m:
            continue
        tname = m.group(1).strip('`"')
        # Find the matching closing paren for the column-list '(', skipping quotes.
        start = m.end()
        depth = 1
        i = start
        while i < len(stmt) and depth > 0:
            ch = stmt[i]
            if ch in ("'", '"', "`"):
                quote = ch
                i += 1
                while i < len(stmt):
                    c = stmt[i]
                    if c == "\\" and quote != "`" and i + 1 < len(stmt):
                        i += 2
                        continue
                    i += 1
                    if c == quote:
                        break
                continue
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
            i += 1
        if depth != 0:
            raise ValueError(f"unbalanced parentheses in CREATE TABLE {tname}")
        body = stmt[start : i - 1]
        cols: list[tuple[str, str]] = []
        for item in _split_top_level_commas(body):
            if not item or _TABLE_CONSTRAINT_RE.match(item):
                continue
            mc = _COL_DEF_RE.match(item)
            if not mc:
                raise ValueError(f"cannot parse column definition in {tname}: {item!r}")
            cname = mc.group(1).strip('`"')
            ctype = _normalize_sql_type(mc.group(2))
            cols.append((cname, ctype))
        if cols:
            tables.append(TableSchema(name=tname, columns=tuple(cols)))
    return tables


def format_csv_value(raw: str, col_type: str, *, null_token: str) -> str:
    """Convert a single CSV cell into a validated GoogleSQL literal."""
    if raw == null_token:
        return "NULL"
    if col_type != "STRING" and raw.strip() == "":
        return "NULL"
    if col_type == "INT":
        s = raw.strip()
        if not _INT_LITERAL_RE.match(s):
            raise ValueError(f"invalid INT CSV value: {raw!r}")
        return s
    if col_type == "FLOAT":
        s = raw.strip()
        if not _FLOAT_LITERAL_RE.match(s):
            raise ValueError(f"invalid FLOAT CSV value: {raw!r}")
        return s
    if col_type == "NUMERIC":
        s = raw.strip()
        if not _FLOAT_LITERAL_RE.match(s):
            raise ValueError(f"invalid NUMERIC CSV value: {raw!r}")
        return f"NUMERIC {sql_string_literal(s)}"
    if col_type == "BOOL":
        s = raw.strip().lower()
        if s in ("true", "t", "1"):
            return "TRUE"
        if s in ("false", "f", "0"):
            return "FALSE"
        raise ValueError(f"invalid BOOL CSV value: {raw!r}")
    if col_type == "DATE":
        s = raw.strip()
        if not _DATE_LITERAL_RE.match(s):
            raise ValueError(f"invalid DATE CSV value: {raw!r}")
        return f"DATE {sql_string_literal(s)}"
    if col_type in ("TIMESTAMP", "DATETIME", "TIME"):
        return f"{col_type} {sql_string_literal(raw.strip())}"
    if col_type == "INTERVAL":
        return f"CAST({sql_string_literal(raw.strip())} AS INTERVAL)"
    return sql_string_literal(raw)


def iter_csv_insert_sql(
    table: TableSchema,
    csv_path: Path,
    *,
    batch_rows: int = DEFAULT_BATCH_ROWS,
    delimiter: str = ",",
    quotechar: str = '"',
    escapechar: str | None = None,
    has_header: bool = False,
    null_token: str = "",
) -> Iterable[str]:
    """Yield batched `INSERT INTO <table> VALUES ...;` statements for a CSV file."""
    if not _IDENT_RE.match(table.name):
        raise ValueError(f"unsupported table identifier: {table.name!r}")
    if batch_rows < 1:
        raise ValueError("batch_rows must be >= 1")
    ncols = len(table.columns)
    col_types = [t for _, t in table.columns]
    batch: list[str] = []
    with csv_path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.reader(
            fh,
            delimiter=delimiter,
            quotechar=quotechar,
            escapechar=escapechar or None,
            doublequote=not escapechar,
        )
        for line_no, row in enumerate(reader, start=1):
            if line_no == 1 and has_header:
                continue
            if not row:
                continue
            if len(row) != ncols:
                raise ValueError(
                    f"{csv_path}:{line_no}: expected {ncols} columns for "
                    f"{table.name}, got {len(row)}"
                )
            vals = [
                format_csv_value(cell, col_types[i], null_token=null_token)
                for i, cell in enumerate(row)
            ]
            batch.append("(" + ", ".join(vals) + ")")
            if len(batch) >= batch_rows:
                yield f"INSERT INTO {table.name} VALUES " + ", ".join(batch) + ";\n"
                batch.clear()
    if batch:
        yield f"INSERT INTO {table.name} VALUES " + ", ".join(batch) + ";\n"


def discover_csv_files(data_dir: Path) -> dict[str, Path]:
    """Map lowercased table stem -> CSV path from data_dir (or data/ / csv/)."""
    found: dict[str, Path] = {}
    for candidate_dir in (data_dir, data_dir / "data", data_dir / "csv"):
        if not candidate_dir.is_dir():
            continue
        for p in sorted(candidate_dir.glob("*.csv")):
            found.setdefault(p.stem.lower(), p)
    return found


def load_queries_from_file(path: Path, *, category: str = "external") -> list[QuerySpec]:
    """Load queries from a SQL file (supports `count||SELECT ...;` STATS-CEB lines)."""
    text = path.read_text(encoding="utf-8")
    lines = [ln.strip() for ln in text.splitlines() if ln.strip() and not ln.strip().startswith("--")]
    if lines and all("||" in ln and ln.split("||", 1)[0].strip().isdigit() for ln in lines):
        out: list[QuerySpec] = []
        for idx, ln in enumerate(lines, start=1):
            cnt_s, sql = ln.split("||", 1)
            stmt = sql.strip().rstrip(";").strip()
            if stmt:
                out.append(
                    QuerySpec(
                        name=f"{path.stem}_q{idx:03d}",
                        category=category,
                        sql=stmt,
                        expected_count=int(cnt_s.strip()),
                    )
                )
        return out
    stmts = split_sql_statements(text)
    if len(stmts) == 1:
        return [QuerySpec(name=path.stem, category=category, sql=stmts[0])]
    return [
        QuerySpec(name=f"{path.stem}_q{idx:03d}", category=category, sql=s)
        for idx, s in enumerate(stmts, start=1)
    ]


def discover_external_queries(
    data_dir: Path,
    *,
    queries_dir: Path | None = None,
    queries_file: Path | None = None,
    category: str = "external",
) -> list[QuerySpec]:
    """Discover external `.sql` queries deterministically (no network access)."""
    if queries_file is not None:
        if not queries_file.is_file():
            raise FileNotFoundError(f"queries file not found: {queries_file}")
        return load_queries_from_file(queries_file, category=category)
    qdir = queries_dir
    if qdir is None:
        qdir = data_dir / "queries" if (data_dir / "queries").is_dir() else data_dir
    if not qdir.is_dir():
        raise FileNotFoundError(f"queries directory not found: {qdir}")
    specs: list[QuerySpec] = []
    for p in sorted(qdir.glob("*.sql")):
        if p.name.lower() in EXCLUDED_QUERY_FILENAMES:
            continue
        specs.extend(load_queries_from_file(p, category=category))
    return specs


# ---------------------------------------------------------------------------
# Built-in deterministic synthetic schema, data generator, and query catalog
# ---------------------------------------------------------------------------


SYNTHETIC_SCHEMA_SQL = """\
CREATE TABLE dim_cat (
  cat_id INT64 PRIMARY KEY,
  dept_id INT64 NOT NULL,
  tier STRING NOT NULL,
  weight INT64 NOT NULL
);
CREATE TABLE dim_region (
  reg_id INT64 PRIMARY KEY,
  country_id INT64 NOT NULL,
  zone STRING NOT NULL
);
CREATE TABLE dim_comp (
  comp_a INT64 NOT NULL,
  comp_b INT64 NOT NULL,
  label STRING NOT NULL,
  PRIMARY KEY (comp_a, comp_b)
);
CREATE TABLE fact (
  id INT64 PRIMARY KEY,
  cat_id INT64 NOT NULL,
  reg_id INT64,
  zipf_k INT64 NOT NULL,
  corr_a INT64 NOT NULL,
  corr_b INT64 NOT NULL,
  fd_city INT64 NOT NULL,
  fd_state INT64 NOT NULL,
  unif_v INT64 NOT NULL,
  dbl_v DOUBLE,
  tag STRING,
  dt DATE NOT NULL,
  comp_a INT64 NOT NULL,
  comp_b INT64 NOT NULL,
  FOREIGN KEY (cat_id) REFERENCES dim_cat(cat_id)
);
CREATE TABLE events (
  ev_id INT64 PRIMARY KEY,
  fact_id INT64 NOT NULL,
  kind INT64 NOT NULL
);
"""

SYNTHETIC_TABLES = ("dim_cat", "dim_region", "dim_comp", "fact", "events")


def _zipf_cdf(n: int, alpha: float = 1.25) -> list[float]:
    weights = [1.0 / ((i + 1) ** alpha) for i in range(n)]
    total = sum(weights)
    cdf: list[float] = []
    acc = 0.0
    for w in weights:
        acc += w / total
        cdf.append(acc)
    cdf[-1] = 1.0
    return cdf


def _sample_cdf(cdf: Sequence[float], u: float) -> int:
    lo, hi = 0, len(cdf) - 1
    while lo < hi:
        mid = (lo + hi) // 2
        if u <= cdf[mid]:
            hi = mid
        else:
            lo = mid + 1
    return lo


def _emit_batches(table: str, rows: Iterable[str], batch_rows: int) -> Iterable[str]:
    buf: list[str] = []
    for r in rows:
        buf.append(r)
        if len(buf) >= batch_rows:
            yield f"INSERT INTO {table} VALUES " + ", ".join(buf) + ";\n"
            buf.clear()
    if buf:
        yield f"INSERT INTO {table} VALUES " + ", ".join(buf) + ";\n"


def iter_synthetic_load_sql(
    rows: int = DEFAULT_ROWS,
    *,
    seed: int = DEFAULT_SEED,
    batch_rows: int = DEFAULT_BATCH_ROWS,
) -> Iterable[str]:
    """Yield deterministic DDL + batched INSERT SQL for the synthetic CE suite."""
    if rows < 100:
        raise ValueError("synthetic --rows must be >= 100")
    if batch_rows < 1:
        raise ValueError("batch_rows must be >= 1")
    rng = random.Random(seed)
    n_cat = max(40, rows // 50)
    n_reg = max(20, rows // 100)
    n_events = max(50, rows // 2)
    zipf = _zipf_cdf(100, alpha=1.25)
    base_date = dt.date(2020, 1, 1)
    zones = ("north", "south", "east", "west")

    yield "BEGIN;\n"
    yield SYNTHETIC_SCHEMA_SQL

    def gen_dim_cat() -> Iterable[str]:
        for cid in range(n_cat):
            dept = cid // 10
            mod = cid % 20
            tier = "gold" if mod == 0 else ("silver" if mod < 5 else "bronze")
            weight = (cid * 7) % 100
            yield f"({cid}, {dept}, '{tier}', {weight})"

    def gen_dim_region() -> Iterable[str]:
        for rid in range(n_reg):
            yield f"({rid}, {rid // 4}, '{zones[rid % 4]}')"

    def gen_dim_comp() -> Iterable[str]:
        # 150 pairs in [0, 19] x [0, 19]; partially overlaps fact's 200 pairs.
        for a in range(20):
            for off in range(8):
                if a >= 10 and off == 7:
                    continue
                b = (a + off) % 20
                label = "hi" if off < 2 else "lo"
                yield f"({a}, {b}, '{label}')"

    def gen_fact() -> Iterable[str]:
        # Skewed cat_id: 50% of rows land in the first 10% of categories.
        hot_cat = max(1, n_cat // 10)
        # Leave the top 20% of dim_region unmatched so FULL JOIN has right-only rows.
        matched_reg = max(1, (n_reg * 4) // 5)
        for fid in range(rows):
            cat_id = (
                rng.randrange(hot_cat) if rng.random() < 0.5 else rng.randrange(n_cat)
            )
            r_pick = rng.random()
            if r_pick < 0.80:
                reg_sql = str(rng.randrange(matched_reg))
            elif r_pick < 0.90:
                reg_sql = str(n_reg + 1 + rng.randrange(10))  # orphan
            else:
                reg_sql = "NULL"
            zk = _sample_cdf(zipf, rng.random())
            ca = rng.randrange(100)
            cb = ca if rng.random() < 0.90 else (ca + 1) % 100
            city = rng.randrange(50)
            state = city // 5  # exact FD: fd_city -> fd_state
            uv = rng.randrange(1000)
            d_pick = rng.random()
            if d_pick < 0.10:
                dbl_sql = "NULL"
            elif d_pick < 0.70:
                dbl_sql = f"{rng.uniform(0.0, 100.0):.3f}"
            else:
                dbl_sql = f"{rng.uniform(500.0, 1000.0):.3f}"
            t_pick = rng.random()
            if t_pick < 0.40:
                tag_sql = "'hot'"
            elif t_pick < 0.65:
                tag_sql = "'warm'"
            elif t_pick < 0.75:
                tag_sql = "'cool'"
            elif t_pick < 0.95:
                tag_sql = f"'rare_{rng.randrange(50):02d}'"
            else:
                tag_sql = "NULL"
            day = base_date + dt.timedelta(days=rng.randrange(1096))
            comp_a = rng.randrange(20)
            comp_b = (comp_a + rng.randrange(10)) % 20
            yield (
                f"({fid}, {cat_id}, {reg_sql}, {zk}, {ca}, {cb}, {city}, {state}, "
                f"{uv}, {dbl_sql}, {tag_sql}, DATE '{day.isoformat()}', "
                f"{comp_a}, {comp_b})"
            )

    def gen_events() -> Iterable[str]:
        # Concentrate 90% of events on ~30% of fact rows (many-to-one), 10% orphans.
        active_fact = max(1, (rows * 3) // 10)
        for eid in range(n_events):
            if rng.random() < 0.90:
                fid = rng.randrange(active_fact)
            else:
                fid = rows + 1 + rng.randrange(max(10, rows // 20))
            kind = 0 if rng.random() < 0.60 else (1 + rng.randrange(4))
            yield f"({eid}, {fid}, {kind})"

    yield from _emit_batches("dim_cat", gen_dim_cat(), batch_rows)
    yield from _emit_batches("dim_region", gen_dim_region(), batch_rows)
    yield from _emit_batches("dim_comp", gen_dim_comp(), batch_rows)
    yield from _emit_batches("fact", gen_fact(), batch_rows)
    yield from _emit_batches("events", gen_events(), batch_rows)
    yield "COMMIT;\n"


SYNTHETIC_QUERIES: tuple[QuerySpec, ...] = (
    # Single-table skew & MCV
    QuerySpec("zipf_hot", "single_skew_mcv", "SELECT id FROM fact WHERE zipf_k = 0"),
    QuerySpec("zipf_mid", "single_skew_mcv", "SELECT id FROM fact WHERE zipf_k = 5"),
    QuerySpec("zipf_tail", "single_skew_mcv", "SELECT id FROM fact WHERE zipf_k = 90"),
    QuerySpec("tag_mcv_hot", "single_skew_mcv", "SELECT id FROM fact WHERE tag = 'hot'"),
    QuerySpec(
        "tag_rare", "single_skew_mcv", "SELECT id FROM fact WHERE tag = 'rare_07'"
    ),
    QuerySpec("tag_is_null", "single_skew_mcv", "SELECT id FROM fact WHERE tag IS NULL"),
    QuerySpec(
        "tag_like_prefix",
        "single_skew_mcv",
        "SELECT id FROM fact WHERE tag LIKE 'rare_%'",
    ),
    # Single-table ranges (uniform, skewed, bimodal+NULL, DATE, out-of-range)
    QuerySpec(
        "unif_range_10pct",
        "single_range",
        "SELECT id FROM fact WHERE unif_v >= 200 AND unif_v < 300",
    ),
    QuerySpec(
        "unif_range_1pct",
        "single_range",
        "SELECT id FROM fact WHERE unif_v >= 500 AND unif_v < 510",
    ),
    QuerySpec(
        "unif_oor_high", "single_range", "SELECT id FROM fact WHERE unif_v >= 5000"
    ),
    QuerySpec(
        "zipf_range_skew", "single_range", "SELECT id FROM fact WHERE zipf_k <= 2"
    ),
    QuerySpec(
        "dbl_bimodal_gap",
        "single_range",
        "SELECT id FROM fact WHERE dbl_v > 150.0 AND dbl_v < 450.0",
    ),
    QuerySpec(
        "dbl_low_mode", "single_range", "SELECT id FROM fact WHERE dbl_v <= 100.0"
    ),
    QuerySpec(
        "date_range_q1",
        "single_range",
        "SELECT id FROM fact WHERE dt >= DATE '2021-01-01' AND dt < DATE '2021-04-01'",
    ),
    # Single-table correlation & functional dependencies
    QuerySpec(
        "corr_eq_match",
        "single_corr_fd",
        "SELECT id FROM fact WHERE corr_a = 10 AND corr_b = 10",
    ),
    QuerySpec(
        "corr_range_match",
        "single_corr_fd",
        "SELECT id FROM fact WHERE corr_a < 10 AND corr_b < 10",
    ),
    QuerySpec(
        "corr_range_disjoint",
        "single_corr_fd",
        "SELECT id FROM fact WHERE corr_a < 10 AND corr_b >= 50",
    ),
    QuerySpec(
        "fd_consistent",
        "single_corr_fd",
        "SELECT id FROM fact WHERE fd_city = 7 AND fd_state = 1",
    ),
    QuerySpec(
        "fd_contradict",
        "single_corr_fd",
        "SELECT id FROM fact WHERE fd_city = 7 AND fd_state = 9",
    ),
    QuerySpec(
        "fd_group_by",
        "single_corr_fd",
        "SELECT fd_city, fd_state FROM fact GROUP BY fd_city, fd_state",
    ),
    QuerySpec(
        "fd_distinct",
        "single_corr_fd",
        "SELECT DISTINCT fd_city, fd_state FROM fact",
    ),
    # Single-table OR / IN
    QuerySpec(
        "or_same_col_overlap",
        "single_or_in",
        "SELECT id FROM fact WHERE unif_v < 200 OR (unif_v >= 100 AND unif_v < 300)",
    ),
    QuerySpec(
        "or_cross_col_skew",
        "single_or_in",
        "SELECT id FROM fact WHERE zipf_k = 0 OR tag = 'hot'",
    ),
    QuerySpec(
        "or_corr_cols",
        "single_or_in",
        "SELECT id FROM fact WHERE corr_a < 10 OR corr_b < 10",
    ),
    QuerySpec(
        "in_list_skew",
        "single_or_in",
        "SELECT id FROM fact WHERE zipf_k IN (0, 1, 90)",
    ),
    # PK-FK joins
    QuerySpec(
        "pk_fk_unfiltered",
        "join_pk_fk",
        "SELECT f.id FROM fact f JOIN dim_cat c ON f.cat_id = c.cat_id",
    ),
    QuerySpec(
        "pk_fk_dim_bronze",
        "join_pk_fk",
        "SELECT f.id FROM fact f JOIN dim_cat c ON f.cat_id = c.cat_id "
        "WHERE c.tier = 'bronze'",
    ),
    QuerySpec(
        "pk_fk_dim_gold",
        "join_pk_fk",
        "SELECT f.id FROM fact f JOIN dim_cat c ON f.cat_id = c.cat_id "
        "WHERE c.tier = 'gold'",
    ),
    QuerySpec(
        "pk_fk_both_filter",
        "join_pk_fk",
        "SELECT f.id FROM fact f JOIN dim_cat c ON f.cat_id = c.cat_id "
        "WHERE c.tier = 'silver' AND f.unif_v < 250",
    ),
    # Composite-key joins
    QuerySpec(
        "composite_inner",
        "join_composite",
        "SELECT f.id FROM fact f JOIN dim_comp d "
        "ON f.comp_a = d.comp_a AND f.comp_b = d.comp_b",
    ),
    QuerySpec(
        "composite_filtered",
        "join_composite",
        "SELECT f.id FROM fact f JOIN dim_comp d "
        "ON f.comp_a = d.comp_a AND f.comp_b = d.comp_b "
        "WHERE d.label = 'hi' AND f.unif_v < 500",
    ),
    # SEMI / ANTI joins
    QuerySpec(
        "semi_exists",
        "join_semi_anti",
        "SELECT f.id FROM fact f WHERE EXISTS "
        "(SELECT 1 FROM events e WHERE e.fact_id = f.id)",
    ),
    QuerySpec(
        "semi_exists_filtered",
        "join_semi_anti",
        "SELECT f.id FROM fact f WHERE f.unif_v < 500 AND EXISTS "
        "(SELECT 1 FROM events e WHERE e.fact_id = f.id AND e.kind = 1)",
    ),
    QuerySpec(
        "anti_not_exists",
        "join_semi_anti",
        "SELECT f.id FROM fact f WHERE NOT EXISTS "
        "(SELECT 1 FROM events e WHERE e.fact_id = f.id)",
    ),
    QuerySpec(
        "anti_not_exists_filtered",
        "join_semi_anti",
        "SELECT f.id FROM fact f WHERE NOT EXISTS "
        "(SELECT 1 FROM events e WHERE e.fact_id = f.id AND e.kind = 0)",
    ),
    # LEFT / FULL outer joins (with orphans, NULLs, and many-to-one fanout)
    QuerySpec(
        "left_orphans_nulls",
        "join_outer",
        "SELECT f.id, r.reg_id FROM fact f LEFT JOIN dim_region r "
        "ON f.reg_id = r.reg_id",
    ),
    QuerySpec(
        "left_events_fanout",
        "join_outer",
        "SELECT f.id, e.ev_id FROM fact f LEFT JOIN events e "
        "ON f.id = e.fact_id AND e.kind = 0",
    ),
    QuerySpec(
        "full_region_unmatched",
        "join_outer",
        "SELECT f.id, r.reg_id FROM fact f FULL JOIN dim_region r "
        "ON f.reg_id = r.reg_id",
    ),
    QuerySpec(
        "full_events_unmatched",
        "join_outer",
        "SELECT f.id, e.ev_id FROM fact f FULL JOIN events e "
        "ON f.id = e.fact_id",
    ),
    # 3-way joins
    QuerySpec(
        "three_way_star",
        "join_3way",
        "SELECT f.id FROM fact f "
        "JOIN dim_cat c ON f.cat_id = c.cat_id "
        "JOIN dim_region r ON f.reg_id = r.reg_id",
    ),
    QuerySpec(
        "three_way_star_filtered",
        "join_3way",
        "SELECT f.id FROM fact f "
        "JOIN dim_cat c ON f.cat_id = c.cat_id "
        "JOIN dim_region r ON f.reg_id = r.reg_id "
        "WHERE c.tier = 'silver' AND r.zone = 'north' AND f.zipf_k <= 5",
    ),
    QuerySpec(
        "three_way_chain_events",
        "join_3way",
        "SELECT e.ev_id FROM events e "
        "JOIN fact f ON e.fact_id = f.id "
        "JOIN dim_cat c ON f.cat_id = c.cat_id "
        "WHERE e.kind = 0 AND c.dept_id = 0",
    ),
)


@dataclasses.dataclass(frozen=True)
class LaneSpec:
    name: str
    description: str
    rows: int
    analyze_mode: str = "default"
    session_mode: str = "isolated"
    reopen_check: bool = False
    oor_append: bool = False
    block_sample: bool = False
    opt_in: bool = False
    timeout_s: float = DEFAULT_TIMEOUT_S


SYNTHETIC_LANES: dict[str, LaneSpec] = {
    "4k": LaneSpec(
        name="4k",
        description="Default 4,000-row synthetic CE suite (TLCS auto-ANALYZE).",
        rows=4000,
    ),
    "40k": LaneSpec(
        name="40k",
        description="40,000-row synthetic CE suite (exceeds 16K reservoir cap).",
        rows=40000,
        timeout_s=180.0,
    ),
    "200k": LaneSpec(
        name="200k",
        description="200,000-row synthetic CE suite (chunked <16 MiB stdin load).",
        rows=200000,
        timeout_s=300.0,
    ),
    "reopen": LaneSpec(
        name="reopen",
        description="Compare same-session post-ANALYZE CE vs fresh-process reopen.",
        rows=4000,
        reopen_check=True,
    ),
    "oor_append": LaneSpec(
        name="oor_append",
        description="Append ascending out-of-range rows after ANALYZE without re-ANALYZE.",
        rows=4000,
        oor_append=True,
    ),
    "block_sample": LaneSpec(
        name="block_sample",
        description="Opt-in >32,768-page heap table (>4,096 morsels) exercising block-sampled GEE NDV.",
        rows=DEFAULT_BLOCK_SAMPLE_ROWS,
        analyze_mode="heap",
        session_mode="shared",
        block_sample=True,
        opt_in=True,
        timeout_s=600.0,
    ),
}

DEFAULT_ENHANCED_LANES: tuple[str, ...] = ("4k", "40k", "200k", "reopen", "oor_append")

BLOCK_SAMPLE_TABLES = ("bs_fact",)

BLOCK_SAMPLE_QUERIES: tuple[QuerySpec, ...] = (
    QuerySpec("bs_uniq_eq", "block_sample_ndv", "SELECT id FROM bs_fact WHERE k_uniq = 12345"),
    QuerySpec("bs_high_eq", "block_sample_ndv", "SELECT id FROM bs_fact WHERE k_high = 42"),
    QuerySpec("bs_skew_hot", "block_sample_ndv", "SELECT id FROM bs_fact WHERE k_skew = 0"),
    QuerySpec("bs_skew_tail", "block_sample_ndv", "SELECT id FROM bs_fact WHERE k_skew = 10001"),
    QuerySpec("bs_low_eq", "block_sample_ndv", "SELECT id FROM bs_fact WHERE k_low = 3"),
    QuerySpec("bs_range_10pct", "block_sample_range", "SELECT id FROM bs_fact WHERE k_high < 500"),
    QuerySpec("bs_gb_high", "block_sample_ndv", "SELECT k_high, COUNT(*) FROM bs_fact GROUP BY k_high"),
    QuerySpec("bs_gb_low", "block_sample_ndv", "SELECT k_low, COUNT(*) FROM bs_fact GROUP BY k_low"),
)


def iter_block_sample_load_sql(
    rows: int = DEFAULT_BLOCK_SAMPLE_ROWS,
    *,
    pad_bytes: int = DEFAULT_BLOCK_SAMPLE_PAD_BYTES,
    batch_rows: int = 1000,
) -> Iterable[str]:
    """Yield compact SQL generating a `>32,768`-page inline-padded heap table."""
    if rows < 1:
        raise ValueError("block-sample rows must be >= 1")
    if pad_bytes < 1 or pad_bytes > 30000:
        raise ValueError("block-sample pad_bytes must be in [1, 30000]")
    if batch_rows < 1:
        raise ValueError("batch_rows must be >= 1")
    yield (
        "CREATE TABLE bs_fact ("
        "id INT64 PRIMARY KEY, "
        "k_uniq INT64 NOT NULL, "
        "k_high INT64 NOT NULL, "
        "k_skew INT64 NOT NULL, "
        "k_low INT64 NOT NULL, "
        "pad STRING NOT NULL"
        ");\n"
    )
    for start in range(0, rows, batch_rows):
        count = min(batch_rows, rows - start)
        yield (
            "INSERT INTO bs_fact "
            f"SELECT {start} + x, {start} + x, MOD({start} + x, 5000), "
            f"CASE WHEN MOD({start} + x, 2) = 0 THEN 0 ELSE {start} + x END, "
            f"MOD({start} + x, 10), REPEAT('x', {pad_bytes}) "
            f"FROM UNNEST(GENERATE_ARRAY(0, {count - 1})) AS x;\n"
        )


def iter_oor_append_sql(
    base_rows: int,
    oor_rows: int,
    *,
    batch_rows: int = DEFAULT_BATCH_ROWS,
) -> Iterable[str]:
    """Yield deterministic ascending out-of-range INSERTs into `fact`."""
    if oor_rows < 1:
        raise ValueError("oor_rows must be >= 1")
    base_date = dt.date(2025, 1, 1)

    def gen() -> Iterable[str]:
        for idx in range(oor_rows):
            fid = base_rows + idx
            uv = 1000 + (idx % 200)
            day = base_date + dt.timedelta(days=idx % 365)
            yield (
                f"({fid}, 0, 0, 0, 0, 0, 0, 0, {uv}, 1200.500, 'oor', "
                f"DATE '{day.isoformat()}', 0, 0)"
            )

    yield "BEGIN;\n"
    yield from _emit_batches("fact", gen(), batch_rows)
    yield "COMMIT;\n"


def build_oor_queries(base_rows: int, oor_rows: int) -> list[QuerySpec]:
    """Build out-of-range queries targeting rows appended at `id >= base_rows`."""
    mid = base_rows + max(1, oor_rows // 2)
    straddle_lo = max(0, base_rows - max(1, min(base_rows, oor_rows // 2)))
    return [
        QuerySpec(
            "oor_id_ge_max",
            "oor_append",
            f"SELECT id FROM fact WHERE id >= {base_rows}",
            expected_count=oor_rows,
        ),
        QuerySpec(
            "oor_id_gt_mid",
            "oor_append",
            f"SELECT id FROM fact WHERE id >= {mid}",
            expected_count=base_rows + oor_rows - mid,
        ),
        QuerySpec(
            "oor_id_straddle",
            "oor_append",
            f"SELECT id FROM fact WHERE id >= {straddle_lo}",
            expected_count=base_rows + oor_rows - straddle_lo,
        ),
        QuerySpec(
            "oor_id_eq_new",
            "oor_append",
            f"SELECT id FROM fact WHERE id = {base_rows}",
            expected_count=1,
        ),
        QuerySpec(
            "oor_dt_ge_2025",
            "oor_append",
            "SELECT id FROM fact WHERE dt >= DATE '2025-01-01'",
            expected_count=oor_rows,
        ),
        QuerySpec(
            "oor_unif_ge_1000",
            "oor_append",
            "SELECT id FROM fact WHERE unif_v >= 1000",
            expected_count=oor_rows,
        ),
        QuerySpec(
            "oor_dbl_gt_1000",
            "oor_append",
            "SELECT id FROM fact WHERE dbl_v > 1000.0",
            expected_count=oor_rows,
        ),
    ]


# ---------------------------------------------------------------------------
# Subprocess execution & report building
# ---------------------------------------------------------------------------


def _sha256_prefix(path: Path, length: int = 12) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()[:length]


def _make_env(*, threads: int | None, analyze_mode: str | None = None) -> dict[str, str]:
    env = os.environ.copy()
    if threads is not None:
        env["TINYLAMB_MAX_THREADS"] = str(threads)
    if analyze_mode == "heap":
        env["TINYLAMB_AUTO_TLCS"] = "0"
        env["TINYLAMB_ANALYZE_AUTO_TLCS"] = "0"
    return env


def _run_tinylamb(
    binary: Path,
    db_prefix: Path,
    sql_chunks: Iterable[str],
    *,
    env: dict[str, str],
    timeout_s: float,
    cwd: Path,
    stream: bool = False,
) -> subprocess.CompletedProcess[str]:
    if stream:
        with tempfile.TemporaryFile(
            mode="w+", encoding="utf-8", dir=str(cwd)
        ) as fh:
            for chunk in sql_chunks:
                fh.write(chunk)
            fh.flush()
            fh.seek(0)
            return subprocess.run(
                [str(binary), "--", str(db_prefix)],
                stdin=fh,
                text=True,
                capture_output=True,
                env=env,
                cwd=str(cwd),
                timeout=timeout_s,
                check=False,
            )
    payload = "".join(sql_chunks)
    return subprocess.run(
        [str(binary), "--", str(db_prefix)],
        input=payload,
        text=True,
        capture_output=True,
        env=env,
        cwd=str(cwd),
        timeout=timeout_s,
        check=False,
    )


def _run_tinylamb_chunked(
    binary: Path,
    db_prefix: Path,
    sql_chunks: Iterable[str],
    *,
    env: dict[str, str],
    timeout_s: float,
    cwd: Path,
    max_bytes: int = MAX_STDIN_CHUNK_BYTES,
) -> subprocess.CompletedProcess[str]:
    """Stream SQL to `tinylamb`, splitting into <= `max_bytes` transactions.

    Keeps small loads (4k/40k) in a single subprocess while preventing 200k+
    loads from hitting `main.cpp`'s 16 MiB `kMaxSqlInputBytes` stdin limit.
    """
    buf: list[str] = []
    buf_bytes = 0
    in_txn = False
    last_proc: subprocess.CompletedProcess[str] | None = None

    def flush(*, reopen_txn: bool) -> subprocess.CompletedProcess[str] | None:
        nonlocal buf, buf_bytes
        if not buf:
            return None
        payload = list(buf)
        if reopen_txn:
            payload.append("COMMIT;\n")
        proc = _run_tinylamb(
            binary,
            db_prefix,
            payload,
            env=env,
            timeout_s=timeout_s,
            cwd=cwd,
            stream=True,
        )
        buf = ["BEGIN;\n"] if reopen_txn else []
        buf_bytes = len(b"BEGIN;\n") if reopen_txn else 0
        return proc

    for chunk in sql_chunks:
        cbytes = len(chunk.encode("utf-8"))
        stripped = chunk.strip().upper()
        if buf and buf_bytes + cbytes > max_bytes and stripped != "COMMIT;":
            proc = flush(reopen_txn=in_txn)
            if proc is not None:
                last_proc = proc
                if proc.returncode != 0:
                    return proc
        buf.append(chunk)
        buf_bytes += cbytes
        if stripped.startswith("BEGIN"):
            in_txn = True
        elif stripped.startswith("COMMIT") or stripped.startswith("ROLLBACK"):
            in_txn = False

    proc = flush(reopen_txn=False)
    if proc is not None:
        last_proc = proc
    return last_proc or subprocess.CompletedProcess([str(binary)], 0, "", "")


def _compare_reopen_records(
    same_records: Sequence[dict[str, Any]],
    reopen_records: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    """Compare same-session post-ANALYZE records against reopened-process records."""
    by_same = {r["name"]: r for r in same_records}
    drifted: list[dict[str, Any]] = []
    max_est_ratio = 1.0
    compared = 0
    for rec in reopen_records:
        sr = by_same.get(rec["name"])
        if sr is None or sr.get("status") != "ok" or rec.get("status") != "ok":
            continue
        compared += 1
        se = sr.get("estimated_rows")
        re_ = rec.get("estimated_rows")
        sp = sr.get("physical_operator")
        rp = rec.get("physical_operator")
        ratio = 1.0
        if se is not None and re_ is not None:
            ratio = compute_q_error(float(se), float(re_))
            max_est_ratio = max(max_est_ratio, ratio)
        if se != re_ or sp != rp:
            drifted.append(
                {
                    "name": rec["name"],
                    "same_est_rows": se,
                    "reopen_est_rows": re_,
                    "est_ratio": round(ratio, 4),
                    "same_op": sp,
                    "reopen_op": rp,
                }
            )
    return {
        "compared_queries": compared,
        "drifted_count": len(drifted),
        "max_est_ratio": round(max_est_ratio, 4),
        "drifted": drifted,
    }


def _run_tinylamb_file(
    binary: Path,
    db_prefix: Path,
    sql_path: Path,
    *,
    env: dict[str, str],
    timeout_s: float,
    cwd: Path,
) -> subprocess.CompletedProcess[str]:
    with sql_path.open("r", encoding="utf-8") as fh:
        return subprocess.run(
            [str(binary), "--", str(db_prefix)],
            stdin=fh,
            text=True,
            capture_output=True,
            env=env,
            cwd=str(cwd),
            timeout=timeout_s,
            check=False,
        )


def _explain_prefix(explain_format: str) -> str:
    if explain_format == "json":
        return "EXPLAIN (ANALYZE, FORMAT JSON)"
    if explain_format == "text":
        return "EXPLAIN ANALYZE"
    raise ValueError(f"unknown explain_format: {explain_format!r}")


def _finalize_query_record(
    spec: QuerySpec,
    executed_sql: str,
    rewritten_count_star: bool,
    parsed: dict[str, Any] | None,
    error: str | None,
) -> dict[str, Any]:
    base: dict[str, Any] = {
        "name": spec.name,
        "category": spec.category,
        "sql": executed_sql,
        "rewritten_count_star": rewritten_count_star,
        "scalar_count_star_warning": (
            (not rewritten_count_star) and is_ungrouped_count_star(executed_sql)
        ),
    }
    if spec.expected_count is not None:
        base["expected_count"] = spec.expected_count
    if error is not None or parsed is None:
        base.update(
            {
                "status": "error",
                "error": error or "unknown error",
                "estimated_rows": None,
                "actual_rows": None,
                "q_error": None,
                "raw_q_error": None,
                "zero_kind": None,
                "direction": None,
                "planning_ms": None,
                "execution_ms": None,
                "physical_operator": None,
                "search_incomplete": False,
                "nodes": [],
            }
        )
        return base

    if parsed["estimated_rows"] is None or parsed["actual_rows"] is None:
        status = "no_estimate"
    elif not parsed["root_rows_exact"]:
        status = "inexact_root"
    else:
        status = "ok"
    base.update(parsed)
    base["status"] = status
    base["error"] = None
    return base


def _split_shared_session_output(stdout: str) -> dict[int, str]:
    sections: dict[int, list[str]] = {}
    active: int | None = None
    for line in stdout.splitlines():
        mb = _BEGIN_MARKER_RE.search(line)
        if mb:
            active = int(mb.group(1))
            sections[active] = []
            continue
        me = _END_MARKER_RE.search(line)
        if me:
            active = None
            continue
        if active is not None:
            sections[active].append(line)
    return {k: "\n".join(v) for k, v in sections.items()}


def build_report(
    metadata: dict[str, Any],
    query_records: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    """Assemble a `ce_bench` JSON report with overall, node, and category summaries."""
    ok = [q for q in query_records if q.get("status") == "ok" and q.get("q_error") is not None]
    root_summary = summarize_q_errors(
        (q["q_error"] for q in ok),
        zero_kinds=(q["zero_kind"] for q in ok if q.get("zero_kind")),
        directions=(q["direction"] for q in ok if q.get("direction")),
    )

    all_nodes = [n for q in query_records for n in q.get("nodes", [])]
    obs_nodes = [n for n in all_nodes if n.get("q_error") is not None]
    non_root_obs = [n for n in obs_nodes if n.get("depth", 0) > 0]
    node_summary = summarize_q_errors(
        (n["q_error"] for n in obs_nodes),
        zero_kinds=(n["zero_kind"] for n in obs_nodes if n.get("zero_kind")),
        directions=(n["direction"] for n in obs_nodes if n.get("direction")),
    )
    non_root_summary = summarize_q_errors(
        (n["q_error"] for n in non_root_obs),
        zero_kinds=(n["zero_kind"] for n in non_root_obs if n.get("zero_kind")),
        directions=(n["direction"] for n in non_root_obs if n.get("direction")),
    )

    categories = sorted({q["category"] for q in query_records})
    by_category: dict[str, dict[str, Any]] = {}
    for cat in categories:
        cat_ok = [q for q in ok if q["category"] == cat]
        by_category[cat] = summarize_q_errors(
            (q["q_error"] for q in cat_ok),
            zero_kinds=(q["zero_kind"] for q in cat_ok if q.get("zero_kind")),
            directions=(q["direction"] for q in cat_ok if q.get("direction")),
        )

    return {
        "schema_version": SCHEMA_VERSION,
        "metadata": metadata,
        "summary": {
            "total_queries": len(query_records),
            "ok_queries": len(ok),
            "failed_queries": sum(1 for q in query_records if q.get("status") == "error"),
            "no_estimate_queries": sum(
                1 for q in query_records if q.get("status") == "no_estimate"
            ),
            "inexact_root_queries": sum(
                1 for q in query_records if q.get("status") == "inexact_root"
            ),
            "search_incomplete_queries": sum(
                1 for q in query_records if q.get("search_incomplete")
            ),
            "scalar_count_star_warnings": sum(
                1 for q in query_records if q.get("scalar_count_star_warning")
            ),
            "total_nodes": len(all_nodes),
            "observed_nodes": len(obs_nodes),
            "root_q_error": root_summary,
            "node_q_error": node_summary,
            "non_root_node_q_error": non_root_summary,
            "by_category": by_category,
        },
        "queries": list(query_records),
    }


def _fmt_q(val: float | None) -> str:
    if val is None:
        return "—"
    if val >= 1000.0:
        return f"{val:,.1f}"
    return f"{val:.2f}"


def _fmt_ratio(cand: float | None, base: float | None) -> str:
    if cand is None or base is None or base <= 0.0:
        return "—"
    return f"{cand / base:.3f}x"


def _fmt_rows(val: float | None) -> str:
    if val is None:
        return "—"
    if float(val).is_integer():
        return str(int(val))
    return f"{val:.1f}"


def render_run_markdown(report: dict[str, Any], *, top_worst: int = 10) -> str:
    """Render a `ce_bench run` report as concise Markdown."""
    meta = report["metadata"]
    summ = report["summary"]
    lines = [
        f"## CE Benchmark (`{meta.get('suite', 'unknown')}`)",
        "",
        f"- **Binary**: `{meta.get('binary', '')}` (sha256 `{meta.get('binary_sha256', '—')}`)",
        f"- **Config**: rows=`{meta.get('rows', '—')}`, seed=`{meta.get('seed', '—')}`, "
        f"analyze=`{meta.get('analyze_mode', '—')}`, format=`{meta.get('explain_format', '—')}`, "
        f"session=`{meta.get('session_mode', '—')}`, threads=`{meta.get('threads', 'default')}`",
        f"- **Queries**: {summ['ok_queries']}/{summ['total_queries']} ok "
        f"(error={summ['failed_queries']}, no_estimate={summ['no_estimate_queries']}, "
        f"inexact_root={summ['inexact_root_queries']}, "
        f"search_incomplete={summ['search_incomplete_queries']}); "
        f"observed plan nodes: {summ['observed_nodes']}/{summ['total_nodes']}",
    ]
    if summ.get("scalar_count_star_warnings", 0) > 0:
        lines.append(
            f"- **Note**: {summ['scalar_count_star_warnings']} query(ies) are ungrouped "
            "`SELECT COUNT(*)` (root is always 1 row); pass `--unwrap-count-star` to "
            "measure input join/filter cardinality."
        )
    lines.extend(
        [
            "",
            "| Scope | n | Geomean | p50 | p90 | p99 | Max | Under / Exact / Over | Zero (0/0, est=0, act=0) |",
            "|---|---:|---:|---:|---:|---:|---:|---|---|",
        ]
    )

    def add_row(label: str, s: dict[str, Any]) -> None:
        dc = s["direction_counts"]
        zc = s["zero_counts"]
        lines.append(
            f"| {label} | {s['count']} | {_fmt_q(s['geomean'])} | {_fmt_q(s['p50'])} | "
            f"{_fmt_q(s['p90'])} | {_fmt_q(s['p99'])} | {_fmt_q(s['max'])} | "
            f"{dc['under']} / {dc['exact']} / {dc['over']} | "
            f"{zc['both']}, {zc['zero_est']}, {zc['zero_actual']} |"
        )

    add_row("**root (all)**", summ["root_q_error"])
    add_row("nodes (observed)", summ["node_q_error"])
    add_row("nodes (depth>0)", summ["non_root_node_q_error"])
    for cat, cs in summ["by_category"].items():
        add_row(f"`{cat}`", cs)

    ok_queries = [
        q for q in report["queries"] if q.get("status") == "ok" and q.get("q_error") is not None
    ]
    if ok_queries and top_worst > 0:
        worst = sorted(ok_queries, key=lambda q: (-q["q_error"], q["name"]))[:top_worst]
        lines.extend(
            [
                "",
                f"### Worst {len(worst)} queries by root q-error",
                "",
                "| Query | Category | Est | Actual | q-error | Raw | Dir |",
                "|---|---|---:|---:|---:|---|---|",
            ]
        )
        for q in worst:
            lines.append(
                f"| `{q['name']}` | `{q['category']}` | {_fmt_rows(q['estimated_rows'])} | "
                f"{_fmt_rows(q['actual_rows'])} | {_fmt_q(q['q_error'])} | "
                f"`{q.get('raw_q_error') or '—'}` | {q.get('direction') or '—'} |"
            )

    errors = [q for q in report["queries"] if q.get("status") != "ok"]
    if errors:
        lines.extend(["", "### Non-OK queries", ""])
        for q in errors:
            detail = q.get("error") or q.get("status")
            lines.append(f"- `{q['name']}` (`{q['status']}`): {detail}")
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------
# Compare
# ---------------------------------------------------------------------------


def _metric_delta(base_s: dict[str, Any], cand_s: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {"base_count": base_s["count"], "cand_count": cand_s["count"]}
    for key in ("geomean", "p50", "p90", "p99", "max"):
        bv = base_s.get(key)
        cv = cand_s.get(key)
        out[key] = {
            "base": bv,
            "cand": cv,
            "ratio": (cv / bv) if (bv is not None and cv is not None and bv > 0.0) else None,
        }
    return out


def compare_reports(base: dict[str, Any], cand: dict[str, Any]) -> dict[str, Any]:
    """Compare two `ce_bench` reports (ratio = cand / base; < 1.0 is better)."""
    base_map = {q["name"]: q for q in base.get("queries", [])}
    cand_map = {q["name"]: q for q in cand.get("queries", [])}
    only_base = sorted(set(base_map) - set(cand_map))
    only_cand = sorted(set(cand_map) - set(base_map))
    common_names = sorted(set(base_map) & set(cand_map))

    per_query: list[dict[str, Any]] = []
    row_diffs: list[dict[str, Any]] = []
    status_changes: list[dict[str, Any]] = []
    shared_base_ok: list[dict[str, Any]] = []
    shared_cand_ok: list[dict[str, Any]] = []
    improved = regressed = unchanged = 0

    for name in common_names:
        bq = base_map[name]
        cq = cand_map[name]
        if bq.get("status") != cq.get("status"):
            status_changes.append(
                {"name": name, "base": bq.get("status"), "cand": cq.get("status")}
            )
        if bq.get("status") != "ok" or cq.get("status") != "ok":
            continue
        b_act = bq.get("actual_rows")
        c_act = cq.get("actual_rows")
        if b_act != c_act:
            row_diffs.append({"name": name, "base_actual": b_act, "cand_actual": c_act})
        b_qe = float(bq["q_error"])
        c_qe = float(cq["q_error"])
        ratio = c_qe / b_qe
        if ratio < 1.0 - 1e-9:
            improved += 1
            verdict = "improved"
        elif ratio > 1.0 + 1e-9:
            regressed += 1
            verdict = "regressed"
        else:
            unchanged += 1
            verdict = "unchanged"
        shared_base_ok.append(bq)
        shared_cand_ok.append(cq)
        per_query.append(
            {
                "name": name,
                "category": cq.get("category") or bq.get("category"),
                "actual_rows": c_act,
                "base_est": bq.get("estimated_rows"),
                "cand_est": cq.get("estimated_rows"),
                "base_q_error": b_qe,
                "cand_q_error": c_qe,
                "ratio": ratio,
                "verdict": verdict,
            }
        )

    base_root = summarize_q_errors(q["q_error"] for q in shared_base_ok)
    cand_root = summarize_q_errors(q["q_error"] for q in shared_cand_ok)
    base_nodes = summarize_q_errors(
        n["q_error"]
        for q in shared_base_ok
        for n in q.get("nodes", [])
        if n.get("q_error") is not None
    )
    cand_nodes = summarize_q_errors(
        n["q_error"]
        for q in shared_cand_ok
        for n in q.get("nodes", [])
        if n.get("q_error") is not None
    )

    cats = sorted({pq["category"] for pq in per_query if pq.get("category")})
    by_category: dict[str, dict[str, Any]] = {}
    for cat in cats:
        bs = summarize_q_errors(pq["base_q_error"] for pq in per_query if pq["category"] == cat)
        cs = summarize_q_errors(pq["cand_q_error"] for pq in per_query if pq["category"] == cat)
        by_category[cat] = _metric_delta(bs, cs)

    return {
        "schema_version": SCHEMA_VERSION,
        "base_metadata": base.get("metadata", {}),
        "cand_metadata": cand.get("metadata", {}),
        "shared_ok": len(per_query),
        "improved": improved,
        "regressed": regressed,
        "unchanged": unchanged,
        "only_in_base": only_base,
        "only_in_cand": only_cand,
        "status_changes": status_changes,
        "row_diffs": row_diffs,
        "root_q_error": _metric_delta(base_root, cand_root),
        "node_q_error": _metric_delta(base_nodes, cand_nodes),
        "by_category": by_category,
        "queries": per_query,
    }


def render_compare_markdown(comp: dict[str, Any], *, top_n: int = 8) -> str:
    """Render a `ce_bench compare` result as Markdown (`cand / base`, <1x better)."""
    bm = comp.get("base_metadata", {})
    cm = comp.get("cand_metadata", {})
    lines = [
        "## CE Benchmark Comparison (`cand / base`, `< 1.000x` is better)",
        "",
        f"- **Base**: `{bm.get('binary', '—')}` (`{bm.get('binary_sha256', '—')}`)",
        f"- **Cand**: `{cm.get('binary', '—')}` (`{cm.get('binary_sha256', '—')}`)",
        f"- **Shared OK**: {comp['shared_ok']} "
        f"(improved={comp['improved']}, unchanged={comp['unchanged']}, "
        f"regressed={comp['regressed']}), **actual_rows diffs**: {len(comp['row_diffs'])}",
    ]
    if comp["only_in_base"] or comp["only_in_cand"] or comp["status_changes"]:
        lines.append(
            f"- **Set/status diffs**: only_in_base={len(comp['only_in_base'])}, "
            f"only_in_cand={len(comp['only_in_cand'])}, "
            f"status_changes={len(comp['status_changes'])}"
        )
    lines.extend(
        [
            "",
            "| Scope | n | Geomean (base→cand, ratio) | p50 | p90 | p99 | Max |",
            "|---|---:|---|---|---|---|---|",
        ]
    )

    def cell(d: dict[str, Any]) -> str:
        return f"{_fmt_q(d['base'])}→{_fmt_q(d['cand'])} ({_fmt_ratio(d['cand'], d['base'])})"

    def add_row(label: str, md: dict[str, Any]) -> None:
        n_str = (
            str(md["cand_count"])
            if md["base_count"] == md["cand_count"]
            else f"{md['base_count']}→{md['cand_count']}"
        )
        lines.append(
            f"| {label} | {n_str} | {cell(md['geomean'])} | {cell(md['p50'])} | "
            f"{cell(md['p90'])} | {cell(md['p99'])} | {cell(md['max'])} |"
        )

    add_row("**root (shared)**", comp["root_q_error"])
    add_row("nodes (observed)", comp["node_q_error"])
    for cat, md in comp["by_category"].items():
        add_row(f"`{cat}`", md)

    if comp["row_diffs"]:
        lines.extend(["", "### Actual-row mismatches", ""])
        for rd in comp["row_diffs"]:
            lines.append(
                f"- `{rd['name']}`: base={_fmt_rows(rd['base_actual'])} "
                f"vs cand={_fmt_rows(rd['cand_actual'])}"
            )

    pq = comp["queries"]
    wins = sorted([q for q in pq if q["verdict"] == "improved"], key=lambda q: (q["ratio"], q["name"]))[:top_n]
    losses = sorted([q for q in pq if q["verdict"] == "regressed"], key=lambda q: (-q["ratio"], q["name"]))[:top_n]
    for title, items in (("Top improvements", wins), ("Top regressions", losses)):
        if not items:
            continue
        lines.extend(
            [
                "",
                f"### {title}",
                "",
                "| Query | Actual | Est (base→cand) | q-error (base→cand) | Ratio |",
                "|---|---:|---|---|---:|",
            ]
        )
        for q in items:
            lines.append(
                f"| `{q['name']}` | {_fmt_rows(q['actual_rows'])} | "
                f"{_fmt_rows(q['base_est'])}→{_fmt_rows(q['cand_est'])} | "
                f"{_fmt_q(q['base_q_error'])}→{_fmt_q(q['cand_q_error'])} | "
                f"{q['ratio']:.3f}x |"
            )
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------
# CLI commands
# ---------------------------------------------------------------------------


def _load_external_db(
    args: argparse.Namespace,
    binary: Path,
    db_prefix: Path,
    work_dir: Path,
    env: dict[str, str],
) -> list[str]:
    data_dir: Path = args.data_dir
    schema_path = args.schema_sql or (data_dir / "schema.sql")
    if not schema_path.is_file():
        raise FileNotFoundError(f"schema SQL not found: {schema_path}")
    schema_sql = schema_path.read_text(encoding="utf-8")
    tables = parse_create_tables(schema_sql)
    if not tables:
        raise ValueError(f"no CREATE TABLE statements found in {schema_path}")

    proc = _run_tinylamb(
        binary, db_prefix, [schema_sql, "\n"], env=env, timeout_s=args.timeout, cwd=work_dir
    )
    if proc.returncode != 0:
        raise RuntimeError(f"schema load failed: {(proc.stderr or proc.stdout).strip()}")

    csv_map = discover_csv_files(data_dir)
    load_sql_path = data_dir / "load.sql"
    if csv_map:
        for tbl in tables:
            csv_path = csv_map.get(tbl.name.lower())
            if csv_path is None:
                continue
            def _iter_table_sql(t: TableSchema = tbl, p: Path = csv_path) -> Iterable[str]:
                yield "BEGIN;\n"
                yield from iter_csv_insert_sql(
                    t,
                    p,
                    batch_rows=args.batch_rows,
                    delimiter=args.csv_delimiter,
                    quotechar=args.csv_quote,
                    escapechar=args.csv_escape,
                    has_header=args.csv_header,
                    null_token=args.csv_null,
                )
                yield "COMMIT;\n"

            proc = _run_tinylamb(
                binary,
                db_prefix,
                _iter_table_sql(),
                env=env,
                timeout_s=args.timeout,
                cwd=work_dir,
                stream=True,
            )
            if proc.returncode != 0:
                raise RuntimeError(
                    f"CSV load failed for {tbl.name} ({csv_path}): "
                    f"{(proc.stderr or proc.stdout).strip()}"
                )
    elif load_sql_path.is_file():
        proc = _run_tinylamb_file(
            binary,
            db_prefix,
            load_sql_path,
            env=env,
            timeout_s=args.timeout,
            cwd=work_dir,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"load.sql failed: {(proc.stderr or proc.stdout).strip()}")

    if args.apply_indexes:
        for idx_name in ("indexes.sql", "fkindexes.sql"):
            idx_path = data_dir / idx_name
            if idx_path.is_file():
                proc = _run_tinylamb(
                    binary,
                    db_prefix,
                    [idx_path.read_text(encoding="utf-8"), "\n"],
                    env=env,
                    timeout_s=args.timeout,
                    cwd=work_dir,
                )
                if proc.returncode != 0:
                    raise RuntimeError(
                        f"{idx_name} failed: {(proc.stderr or proc.stdout).strip()}"
                    )
    return [t.name for t in tables]


def _cmd_run(args: argparse.Namespace) -> int:
    binary = args.binary.resolve()
    if not binary.is_file() or not os.access(binary, os.X_OK):
        print(f"error: tinylamb binary not executable: {binary}", file=sys.stderr)
        return 2
    if args.threads is not None and args.threads < 1:
        print("error: --threads must be >= 1", file=sys.stderr)
        return 2
    if args.timeout <= 0 or not math.isfinite(args.timeout):
        print("error: --timeout must be a positive finite number", file=sys.stderr)
        return 2
    if args.skip_load and args.db is None:
        print("error: --skip-load requires --db", file=sys.stderr)
        return 2

    lane_spec: LaneSpec | None = None
    lane_name = getattr(args, "lane", None)
    if lane_name is not None:
        if args.data_dir is not None:
            print("error: --lane cannot be combined with --data-dir", file=sys.stderr)
            return 2
        lane_spec = SYNTHETIC_LANES[lane_name]

    eff_rows = args.rows
    eff_analyze_mode = args.analyze_mode
    eff_session_mode = args.session_mode
    eff_timeout = args.timeout
    is_block_sample = bool(lane_spec and lane_spec.block_sample)
    reopen_check = bool(getattr(args, "reopen_check", False) or (lane_spec and lane_spec.reopen_check))
    oor_rows = int(getattr(args, "oor_append_rows", 0) or 0)
    if oor_rows < 0:
        print("error: --oor-append-rows must be >= 0", file=sys.stderr)
        return 2
    if lane_spec is not None:
        if args.rows == DEFAULT_ROWS:
            eff_rows = lane_spec.rows
        if args.analyze_mode == "default":
            eff_analyze_mode = lane_spec.analyze_mode
        if args.session_mode == "isolated":
            eff_session_mode = lane_spec.session_mode
        if args.timeout == DEFAULT_TIMEOUT_S:
            eff_timeout = lane_spec.timeout_s
        if lane_spec.oor_append and oor_rows == 0:
            oor_rows = max(DEFAULT_OOR_MIN_ROWS, eff_rows // 8)
    pad_bytes = int(getattr(args, "block_sample_pad_bytes", DEFAULT_BLOCK_SAMPLE_PAD_BYTES))

    suite = "external" if args.data_dir is not None else "synthetic"
    try:
        if suite == "external":
            if not args.data_dir.is_dir():
                raise FileNotFoundError(f"--data-dir not found: {args.data_dir}")
            specs = discover_external_queries(
                args.data_dir,
                queries_dir=args.queries_dir,
                queries_file=args.queries_file,
                category=args.suite_name or args.data_dir.name or "external",
            )
        elif is_block_sample:
            specs = list(BLOCK_SAMPLE_QUERIES)
        elif lane_spec is not None and lane_spec.oor_append:
            specs = build_oor_queries(eff_rows, oor_rows)
        else:
            specs = list(SYNTHETIC_QUERIES)
            if oor_rows > 0:
                specs.extend(build_oor_queries(eff_rows, oor_rows))
    except (OSError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    if args.query_filter:
        try:
            pat = re.compile(args.query_filter)
        except re.error as exc:
            print(f"error: invalid --query-filter regex: {exc}", file=sys.stderr)
            return 2
        specs = [s for s in specs if pat.search(s.name) or pat.search(s.category)]
    if args.limit_queries is not None:
        if args.limit_queries < 1:
            print("error: --limit-queries must be >= 1", file=sys.stderr)
            return 2
        specs = specs[: args.limit_queries]
    if not specs:
        print("error: no queries selected", file=sys.stderr)
        return 2

    tmp_dir: Path | None = None
    if args.db is None:
        tmp_dir = Path(tempfile.mkdtemp(prefix="tinylamb_ce_bench_"))
        db_prefix = tmp_dir / "ce"
        work_dir = tmp_dir
    else:
        db_prefix = args.db.resolve()
        db_prefix.parent.mkdir(parents=True, exist_ok=True)
        work_dir = db_prefix.parent

    t0 = time.monotonic()
    same_session_records: list[dict[str, Any]] | None = None
    try:
        load_env = _make_env(threads=args.threads, analyze_mode=eff_analyze_mode)
        analyze_env = _make_env(threads=args.threads, analyze_mode=eff_analyze_mode)
        query_env = _make_env(threads=args.threads)

        table_names: list[str]
        if args.skip_load:
            if suite == "synthetic":
                table_names = list(BLOCK_SAMPLE_TABLES if is_block_sample else SYNTHETIC_TABLES)
            else:
                schema_path = args.schema_sql or (args.data_dir / "schema.sql")
                table_names = (
                    [t.name for t in parse_create_tables(schema_path.read_text(encoding="utf-8"))]
                    if schema_path.is_file()
                    else []
                )
        elif suite == "synthetic" and is_block_sample:
            proc = _run_tinylamb_chunked(
                binary,
                db_prefix,
                iter_block_sample_load_sql(eff_rows, pad_bytes=pad_bytes),
                env=load_env,
                timeout_s=eff_timeout,
                cwd=work_dir,
            )
            if proc.returncode != 0:
                raise RuntimeError(
                    f"block_sample load failed: {(proc.stderr or proc.stdout).strip()}"
                )
            table_names = list(BLOCK_SAMPLE_TABLES)
        elif suite == "synthetic":
            proc = _run_tinylamb_chunked(
                binary,
                db_prefix,
                iter_synthetic_load_sql(
                    eff_rows, seed=args.seed, batch_rows=args.batch_rows
                ),
                env=load_env,
                timeout_s=eff_timeout,
                cwd=work_dir,
            )
            if proc.returncode != 0:
                raise RuntimeError(
                    f"synthetic load failed: {(proc.stderr or proc.stdout).strip()}"
                )
            table_names = list(SYNTHETIC_TABLES)
        else:
            table_names = _load_external_db(args, binary, db_prefix, work_dir, load_env)

        prefix = _explain_prefix(args.explain_format)
        prepared: list[tuple[QuerySpec, str, bool]] = []
        for spec in specs:
            if args.unwrap_count_star:
                exec_sql, rew = maybe_unwrap_count_star(spec.sql)
            else:
                exec_sql, rew = spec.sql.strip().rstrip(";").strip(), False
            prepared.append((spec, exec_sql, rew))

        if eff_analyze_mode != "none" and table_names:
            analyze_sql = [f"ANALYZE {t};\n" for t in table_names]
            if reopen_check and oor_rows == 0:
                analyze_sql.append("BEGIN READ ONLY;\n")
                for idx, (_, exec_sql, _) in enumerate(prepared):
                    analyze_sql.append(f"SELECT '__CE_BEGIN__{idx}__';\n")
                    analyze_sql.append(f"{prefix} {exec_sql};\n")
                    analyze_sql.append(f"SELECT '__CE_END__{idx}__';\n")
                analyze_sql.append("COMMIT;\n")
            proc = _run_tinylamb(
                binary,
                db_prefix,
                analyze_sql,
                env=analyze_env,
                timeout_s=eff_timeout,
                cwd=work_dir,
            )
            if proc.returncode != 0:
                raise RuntimeError(
                    f"ANALYZE failed: {(proc.stderr or proc.stdout).strip()}"
                )
            if reopen_check and oor_rows == 0:
                sections = _split_shared_session_output(proc.stdout)
                same_session_records = []
                for idx, (spec, exec_sql, rew) in enumerate(prepared):
                    sec = sections.get(idx)
                    same_session_records.append(
                        _finalize_query_record(
                            spec,
                            exec_sql,
                            rew,
                            parse_explain_analyze(sec) if sec is not None else None,
                            None if sec is not None else "missing EXPLAIN output section",
                        )
                    )

        if suite == "synthetic" and not is_block_sample and oor_rows > 0:
            proc = _run_tinylamb_chunked(
                binary,
                db_prefix,
                iter_oor_append_sql(eff_rows, oor_rows, batch_rows=args.batch_rows),
                env=load_env,
                timeout_s=eff_timeout,
                cwd=work_dir,
            )
            if proc.returncode != 0:
                raise RuntimeError(
                    f"OOR append failed: {(proc.stderr or proc.stdout).strip()}"
                )

        records: list[dict[str, Any]] = []
        if eff_session_mode == "isolated":
            for spec, exec_sql, rew in prepared:
                script = f"BEGIN READ ONLY;\n{prefix} {exec_sql};\nCOMMIT;\n"
                try:
                    proc = _run_tinylamb(
                        binary,
                        db_prefix,
                        [script],
                        env=query_env,
                        timeout_s=eff_timeout,
                        cwd=work_dir,
                    )
                except subprocess.TimeoutExpired:
                    records.append(
                        _finalize_query_record(
                            spec, exec_sql, rew, None, f"timeout after {eff_timeout}s"
                        )
                    )
                    continue
                if proc.returncode != 0:
                    err = (proc.stderr or proc.stdout).strip().splitlines()
                    msg = err[0] if err else f"exit {proc.returncode}"
                    records.append(_finalize_query_record(spec, exec_sql, rew, None, msg))
                    continue
                parsed = parse_explain_analyze(proc.stdout)
                records.append(_finalize_query_record(spec, exec_sql, rew, parsed, None))
        else:
            chunks = ["BEGIN READ ONLY;\n"]
            for idx, (_, exec_sql, _) in enumerate(prepared):
                chunks.append(f"SELECT '__CE_BEGIN__{idx}__';\n")
                chunks.append(f"{prefix} {exec_sql};\n")
                chunks.append(f"SELECT '__CE_END__{idx}__';\n")
            chunks.append("COMMIT;\n")
            proc = _run_tinylamb(
                binary,
                db_prefix,
                chunks,
                env=query_env,
                timeout_s=eff_timeout,
                cwd=work_dir,
            )
            if proc.returncode != 0:
                err = (proc.stderr or proc.stdout).strip()
                raise RuntimeError(
                    f"shared session failed (use --session-mode isolated to isolate "
                    f"failing queries): {err}"
                )
            sections = _split_shared_session_output(proc.stdout)
            for idx, (spec, exec_sql, rew) in enumerate(prepared):
                sec = sections.get(idx)
                if sec is None:
                    records.append(
                        _finalize_query_record(
                            spec, exec_sql, rew, None, "missing EXPLAIN output section"
                        )
                    )
                else:
                    records.append(
                        _finalize_query_record(
                            spec, exec_sql, rew, parse_explain_analyze(sec), None
                        )
                    )
    except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    finally:
        if tmp_dir is not None and not args.keep_db:
            shutil.rmtree(tmp_dir, ignore_errors=True)
        elif tmp_dir is not None and args.keep_db:
            print(f"kept temporary database at: {tmp_dir}", file=sys.stderr)

    elapsed_s = round(time.monotonic() - t0, 3)
    metadata = {
        "suite": args.suite_name or (args.data_dir.name if args.data_dir else (f"synthetic:{lane_name}" if lane_name else "synthetic")),
        "mode": suite,
        "lane": lane_name,
        "binary": str(binary),
        "binary_sha256": _sha256_prefix(binary),
        "rows": eff_rows if suite == "synthetic" else None,
        "oor_append_rows": oor_rows if (suite == "synthetic" and oor_rows > 0) else 0,
        "seed": args.seed if suite == "synthetic" else None,
        "data_dir": str(args.data_dir.resolve()) if args.data_dir else None,
        "analyze_mode": eff_analyze_mode,
        "explain_format": args.explain_format,
        "session_mode": eff_session_mode,
        "unwrap_count_star": bool(args.unwrap_count_star),
        "threads": args.threads,
        "elapsed_s": elapsed_s,
    }
    report = build_report(metadata, records)
    if same_session_records is not None:
        report["reopen_comparison"] = _compare_reopen_records(
            same_session_records, records
        )
    md = render_run_markdown(report, top_worst=args.top_worst)

    if args.out_json is not None:
        args.out_json.parent.mkdir(parents=True, exist_ok=True)
        args.out_json.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    if args.out_md is not None:
        args.out_md.parent.mkdir(parents=True, exist_ok=True)
        args.out_md.write_text(md, encoding="utf-8")
    if not args.quiet:
        sys.stdout.write(md)

    if args.require_all and report["summary"]["ok_queries"] != report["summary"]["total_queries"]:
        return 1
    return 0


def _cmd_compare(args: argparse.Namespace) -> int:
    try:
        base = json.loads(args.base.read_text(encoding="utf-8"))
        cand = json.loads(args.cand.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        print(f"error: failed to read report JSON: {exc}", file=sys.stderr)
        return 2
    if not isinstance(base, dict) or not isinstance(cand, dict):
        print("error: report JSON must be an object", file=sys.stderr)
        return 2

    comp = compare_reports(base, cand)
    md = render_compare_markdown(comp, top_n=args.top_n)

    if args.out_json is not None:
        args.out_json.parent.mkdir(parents=True, exist_ok=True)
        args.out_json.write_text(json.dumps(comp, indent=2) + "\n", encoding="utf-8")
    if args.out_md is not None:
        args.out_md.parent.mkdir(parents=True, exist_ok=True)
        args.out_md.write_text(md, encoding="utf-8")
    if not args.quiet:
        sys.stdout.write(md)

    failures: list[str] = []
    if comp["shared_ok"] == 0:
        failures.append("no shared OK queries to compare")
    if comp["row_diffs"] and not args.allow_row_diff:
        failures.append(f"{len(comp['row_diffs'])} actual_rows mismatch(es)")
    if not args.allow_missing and (
        comp["only_in_base"] or comp["only_in_cand"] or comp["status_changes"]
    ):
        failures.append("query set or status mismatch between base and cand")
    gates = (
        ("geomean", args.max_geomean_ratio),
        ("p90", args.max_p90_ratio),
        ("p99", args.max_p99_ratio),
        ("max", args.max_max_ratio),
    )
    for metric, limit in gates:
        if limit is None:
            continue
        if not math.isfinite(limit) or limit <= 0.0:
            print(f"error: --max-{metric}-ratio must be positive finite", file=sys.stderr)
            return 2
        ratio = comp["root_q_error"][metric]["ratio"]
        if ratio is None or ratio > limit:
            failures.append(f"root {metric} ratio {ratio} > {limit}")
    if failures:
        print("FAIL: " + "; ".join(failures), file=sys.stderr)
        return 1
    return 0


def _cmd_list_queries(_: argparse.Namespace) -> int:
    for q in SYNTHETIC_QUERIES:
        print(f"{q.name}\t{q.category}\t{q.sql}")
    return 0


def _cmd_list_lanes(_: argparse.Namespace) -> int:
    for lane in SYNTHETIC_LANES.values():
        tag = "opt-in" if lane.opt_in else "default"
        print(f"{lane.name}\t{tag}\trows={lane.rows}\t{lane.description}")
    return 0


def _cmd_run_lanes(args: argparse.Namespace) -> int:
    if args.lanes:
        names = [x.strip() for x in args.lanes.split(",") if x.strip()]
    else:
        names = list(DEFAULT_ENHANCED_LANES)
        if args.include_block_sample:
            names.append("block_sample")
    for n in names:
        if n not in SYNTHETIC_LANES:
            print(f"error: unknown lane {n!r}", file=sys.stderr)
            return 2
    args.out_dir.mkdir(parents=True, exist_ok=True)
    parser = build_parser()
    rc = 0
    for n in names:
        argv = [
            "run",
            "--binary", str(args.binary),
            "--lane", n,
            "--explain-format", args.explain_format,
            "--out-json", str(args.out_dir / f"ce_{n}.json"),
            "--out-md", str(args.out_dir / f"ce_{n}.md"),
        ]
        if args.threads is not None:
            argv.extend(["--threads", str(args.threads)])
        if args.require_all:
            argv.append("--require-all")
        if args.quiet:
            argv.append("--quiet")
        sub_rc = _cmd_run(parser.parse_args(argv))
        if sub_rc != 0:
            rc = sub_rc
    return rc


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_run = sub.add_parser("run", help="run CE benchmark against a tinylamb binary")
    p_run.add_argument(
        "--binary",
        type=Path,
        default=Path("build/tinylamb"),
        help="path to built tinylamb CLI binary (default: build/tinylamb)",
    )
    p_run.add_argument(
        "--db",
        type=Path,
        default=None,
        help="database path prefix (default: auto-cleaned temp dir)",
    )
    p_run.add_argument("--keep-db", action="store_true", help="keep temp DB directory")
    p_run.add_argument(
        "--skip-load",
        action="store_true",
        help="reuse an already-loaded --db without creating/inserting rows",
    )
    p_run.add_argument(
        "--lane",
        choices=tuple(SYNTHETIC_LANES.keys()),
        default=None,
        help="named synthetic lane preset (4k, 40k, 200k, reopen, oor_append, "
        "block_sample [opt-in >32,768 pages])",
    )
    p_run.add_argument(
        "--reopen-check",
        action="store_true",
        help="also capture same-session post-ANALYZE estimates and report drift vs reopen",
    )
    p_run.add_argument(
        "--oor-append-rows",
        type=int,
        default=0,
        help="append N ascending out-of-range rows to fact after ANALYZE without re-ANALYZE",
    )
    p_run.add_argument(
        "--block-sample-pad-bytes",
        type=int,
        default=DEFAULT_BLOCK_SAMPLE_PAD_BYTES,
        help=f"inline pad bytes/row for block_sample lane (default: {DEFAULT_BLOCK_SAMPLE_PAD_BYTES})",
    )
    p_run.add_argument(
        "--rows",
        type=int,
        default=DEFAULT_ROWS,
        help=f"synthetic fact-table row count (default: {DEFAULT_ROWS})",
    )
    p_run.add_argument(
        "--seed",
        type=int,
        default=DEFAULT_SEED,
        help=f"synthetic RNG seed (default: {DEFAULT_SEED})",
    )
    p_run.add_argument(
        "--batch-rows",
        type=int,
        default=DEFAULT_BATCH_ROWS,
        help=f"rows per multi-row INSERT statement (default: {DEFAULT_BATCH_ROWS})",
    )
    p_run.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="external offline suite dir (schema.sql, *.csv or load.sql, queries/*.sql)",
    )
    p_run.add_argument("--suite-name", type=str, default=None, help="label for metadata")
    p_run.add_argument("--schema-sql", type=Path, default=None, help="override schema.sql")
    p_run.add_argument("--queries-dir", type=Path, default=None, help="override queries dir")
    p_run.add_argument(
        "--queries-file",
        type=Path,
        default=None,
        help="single SQL file (supports STATS-CEB `count||SELECT ...;` lines)",
    )
    p_run.add_argument("--apply-indexes", action="store_true", help="run indexes.sql/fkindexes.sql")
    p_run.add_argument("--csv-delimiter", type=str, default=",")
    p_run.add_argument("--csv-quote", type=str, default='"')
    p_run.add_argument(
        "--csv-escape",
        type=str,
        default=None,
        help="CSV escape char (e.g. '\\\\' for IMDB/JOB CSVs)",
    )
    p_run.add_argument("--csv-header", action="store_true", help="skip first CSV header row")
    p_run.add_argument(
        "--csv-null",
        type=str,
        default="",
        help="CSV token treated as NULL (default: empty string)",
    )
    p_run.add_argument(
        "--unwrap-count-star",
        action="store_true",
        help="rewrite top-level ungrouped `SELECT COUNT(*) FROM ...` to `SELECT 1 FROM ...`",
    )
    p_run.add_argument(
        "--analyze-mode",
        choices=("default", "heap", "none"),
        default="default",
        help="ANALYZE mode: default (allows auto-TLCS), heap (TINYLAMB_AUTO_TLCS=0 "
        "and TINYLAMB_ANALYZE_AUTO_TLCS=0 during load/ANALYZE), or none",
    )
    p_run.add_argument(
        "--explain-format",
        choices=("json", "text"),
        default="json",
        help="EXPLAIN ANALYZE format (default: json)",
    )
    p_run.add_argument(
        "--session-mode",
        choices=("isolated", "shared"),
        default="isolated",
        help="isolated runs each query in a fresh process (avoids CeFeedbackCache bleed); "
        "shared runs all queries in one CLI session",
    )
    p_run.add_argument("--threads", type=int, default=None, help="set TINYLAMB_MAX_THREADS")
    p_run.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT_S)
    p_run.add_argument("--query-filter", type=str, default=None, help="regex on name/category")
    p_run.add_argument("--limit-queries", type=int, default=None)
    p_run.add_argument("--top-worst", type=int, default=10)
    p_run.add_argument("--require-all", action="store_true", help="exit 1 if any query is not ok")
    p_run.add_argument("--out-json", type=Path, default=None)
    p_run.add_argument("--out-md", type=Path, default=None)
    p_run.add_argument("--quiet", action="store_true")
    p_run.set_defaults(func=_cmd_run)

    p_cmp = sub.add_parser("compare", help="compare two ce_bench JSON reports")
    p_cmp.add_argument("--base", type=Path, required=True)
    p_cmp.add_argument("--cand", type=Path, required=True)
    p_cmp.add_argument("--out-json", type=Path, default=None)
    p_cmp.add_argument("--out-md", type=Path, default=None)
    p_cmp.add_argument("--top-n", type=int, default=8)
    p_cmp.add_argument("--allow-row-diff", action="store_true")
    p_cmp.add_argument("--allow-missing", action="store_true")
    p_cmp.add_argument("--max-geomean-ratio", type=float, default=None)
    p_cmp.add_argument("--max-p90-ratio", type=float, default=None)
    p_cmp.add_argument("--max-p99-ratio", type=float, default=None)
    p_cmp.add_argument("--max-max-ratio", type=float, default=None)
    p_cmp.add_argument("--quiet", action="store_true")
    p_cmp.set_defaults(func=_cmd_compare)

    p_list = sub.add_parser("list-queries", help="list built-in synthetic queries")
    p_list.set_defaults(func=_cmd_list_queries)

    p_lanes = sub.add_parser("list-lanes", help="list built-in synthetic CE lanes")
    p_lanes.set_defaults(func=_cmd_list_lanes)

    p_rl = sub.add_parser("run-lanes", help="run enhanced synthetic CE lane matrix")
    p_rl.add_argument("--binary", type=Path, default=Path("build/tinylamb"))
    p_rl.add_argument("--out-dir", type=Path, required=True)
    p_rl.add_argument(
        "--lanes",
        type=str,
        default=None,
        help="comma-separated lane names (default: 4k,40k,200k,reopen,oor_append)",
    )
    p_rl.add_argument(
        "--include-block-sample",
        action="store_true",
        help="opt in to the >32,768-page (~1 GiB) block_sample lane",
    )
    p_rl.add_argument("--explain-format", choices=("json", "text"), default="json")
    p_rl.add_argument("--threads", type=int, default=None)
    p_rl.add_argument("--require-all", action="store_true")
    p_rl.add_argument("--quiet", action="store_true")
    p_rl.set_defaults(func=_cmd_run_lanes)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
