#!/usr/bin/env python3
"""Phase 6 stress benchmark suite covering all 5 focus areas.

Deterministic, stdlib-only CLI harness reusing `frontier_bench.py` session,
oracle, and subprocess helpers across 37 self-verifying cases in 5 areas:
  - `subq`  (13): correlated EXISTS/NOT EXISTS/IN/NOT IN, COUNT bug, 3-level
                  nesting, LATERAL, OR/CASE/HAVING/ON, ARRAY(SELECT ...), plus
                  Phase 6-A audit-subq S14 regressions (S1-S5, S9)
  - `joins` (10): DirectArrayJoin, MergeJoin DESC + IS NOT DISTINCT FROM,
                  LookupJoin outer/semi/anti, IEJoin+BandJoin, kMark build_left,
                  skew+1:N forced OOC spill, plus DHJ, Yannakakis+, Parachute,
                  and FreeJoin triangle (reused from frontier_bench)
  - `mem`   (4): tight-grant concurrent blocking ops, wide-row bursts,
                 kNumeric GroupAgg, R10 release + R12 pre-agg bypass
  - `dict`  (5): low-NDV Dict strings E2E (Scan->Filter->Project->HashJoin->
                 GroupAgg->Sort/Window->SharedCte), LIKE/IN, und:ci,
                 LEFT/FULL NULL fill, >12B shared-prefix ordering
  - `agg`   (5): high-card INT64 & composite keys, high-card STRING keys,
                 NUMERIC + ExactF64Sum + multi COUNT(DISTINCT), HAVING+TopN,
                 skewed hot keys under forced OOC spill (1T/8T hooks)
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import os
from pathlib import Path
import re
import shutil
import statistics
import sys
import tempfile
from typing import Any, Callable, Iterator, Sequence

_SCRIPT_DIR = Path(__file__).resolve().parent
if str(_SCRIPT_DIR) not in sys.path:
  sys.path.insert(0, str(_SCRIPT_DIR))

import frontier_bench as fb  # noqa: E402

AREAS = ("subq", "joins", "mem", "dict", "agg")

_UNACCOUNTED_RSS_RE = re.compile(r"\bunaccounted_rss=(\d+)B\b")
_POOL_STORAGE_RE = re.compile(r"\bstorage=(\d+)B\b")
_POOL_COLUMNAR_RE = re.compile(r"\bcolumnar=(\d+)B\b")
_POOL_QUERY_RE = re.compile(r"\bquery=(\d+)B\b")
_POOL_TX_RE = re.compile(r"\btx=(\d+)B\b")
_DOWNGRADE_RE = re.compile(r"\bdowngrade=([^\s\"'\]]+)")
_DICT_JIT_RE = re.compile(r"\blamb_dict_jit_batches=(\d+)\b")
_AGG_BATCHES_RE = re.compile(r"\blamb_agg_batches=(\d+)\b")
_GROUP_JIT_RE = re.compile(r"\blamb_group_jit_batches=(\d+)\b")
_LEGACY_MS_RE = re.compile(r"\blegacy_source_ms=([0-9.eE+-]+)\b")
_COMPACT_WIDTH_RE = re.compile(r"\bcompact_merge_width=(\d+)\b")
_MAX_DEPTH_RE = re.compile(r"\bmax_depth=(\d+)\b")
_SKEW_FALLBACK_RE = re.compile(r"\bskew_fallbacks=(\d+)\b")
_RECLAIM_RE = re.compile(r"\breclaim_calls=(\d+)\b")


@dataclasses.dataclass(frozen=True)
class StressCase:
  name: str
  area: str
  description: str
  fixture_group: str
  sql: str
  build_setup: Callable[[int], Iterator[str]]
  build_oracle: Callable[[int], fb.CaseOracle]
  marker_pattern: str | None = None
  forbid_pattern: str | None = None
  needs_compact: bool = False
  require_spill: bool = False
  forbid_downgrade: bool = False
  env_overrides: tuple[tuple[str, str], ...] = ()


# ---------------------------------------------------------------------------
# Extended EXPLAIN ANALYZE telemetry
# ---------------------------------------------------------------------------


def parse_stress_explain(raw_lines: Sequence[str]) -> dict[str, Any]:
  """Parse `EXPLAIN ANALYZE` block using `frontier_bench` plus P6 fields."""
  base = fb.parse_explain_block(raw_lines)
  unaccounted_rss: int | None = None
  pools: dict[str, int] = {}
  downgrades: list[str] = []
  dict_jit_batches = 0
  agg_batches = 0
  group_jit_batches = 0
  legacy_source_ms = 0.0
  compact_merge_width: int | None = None
  max_depth = 0
  skew_fallbacks = 0
  reclaim_calls = 0

  for raw in raw_lines:
    st = fb.unwrap_cli_line(raw).strip()
    for dm in _DOWNGRADE_RE.finditer(st):
      downgrades.append(dm.group(1))
    if st.startswith("Memory:"):
      if (um := _UNACCOUNTED_RSS_RE.search(st)):
        unaccounted_rss = int(um.group(1))
      for key, rx in (
          ("storage", _POOL_STORAGE_RE),
          ("columnar", _POOL_COLUMNAR_RE),
          ("query", _POOL_QUERY_RE),
          ("tx", _POOL_TX_RE),
      ):
        if (pm := rx.search(st)):
          pools[key] = int(pm.group(1))
    elif st.startswith("Pipeline:"):
      if (m := _DICT_JIT_RE.search(st)):
        dict_jit_batches = max(dict_jit_batches, int(m.group(1)))
      if (m := _AGG_BATCHES_RE.search(st)):
        agg_batches = max(agg_batches, int(m.group(1)))
      if (m := _GROUP_JIT_RE.search(st)):
        group_jit_batches = max(group_jit_batches, int(m.group(1)))
      if (m := _LEGACY_MS_RE.search(st)):
        legacy_source_ms = max(legacy_source_ms, float(m.group(1)))
    elif st.startswith("OOC:"):
      if (m := _MAX_DEPTH_RE.search(st)):
        max_depth = max(max_depth, int(m.group(1)))
      if (m := _SKEW_FALLBACK_RE.search(st)):
        skew_fallbacks = max(skew_fallbacks, int(m.group(1)))
      if (m := _RECLAIM_RE.search(st)):
        reclaim_calls = max(reclaim_calls, int(m.group(1)))
    if (m := _COMPACT_WIDTH_RE.search(st)):
      val = int(m.group(1))
      compact_merge_width = val if compact_merge_width is None else max(compact_merge_width, val)

  base.update({
      "unaccounted_rss_bytes": unaccounted_rss,
      "pools": pools,
      "downgrades": downgrades,
      "lamb_dict_jit_batches": dict_jit_batches,
      "lamb_agg_batches": agg_batches,
      "lamb_group_jit_batches": group_jit_batches,
      "legacy_source_ms": legacy_source_ms,
      "compact_merge_width": compact_merge_width,
      "max_depth": max_depth,
      "skew_fallbacks": skew_fallbacks,
      "reclaim_calls": reclaim_calls,
  })
  return base


# ---------------------------------------------------------------------------
# Area 1: Correlated subqueries (`subq`)
# ---------------------------------------------------------------------------


def _setup_subq(scale: int) -> Iterator[str]:
  # Parents 0..20*s-1; id%5==0 has no child, id%5==4 has a child with NULL v.
  n_p = 20 * scale
  yield "CREATE TABLE p6s_p (id INT64 PRIMARY KEY, grp INT64, pk INT64);"
  yield "CREATE TABLE p6s_c (id INT64 PRIMARY KEY, p INT64, v INT64, tag INT64);"
  yield "CREATE TABLE p6s_g (id INT64 PRIMARY KEY, tag INT64, w INT64);"
  yield "CREATE TABLE p6s_empty (id INT64 PRIMARY KEY, k INT64);"
  yield "CREATE TABLE p6s_nulls (id INT64 PRIMARY KEY, k INT64);"

  p_rows = []
  for i in range(n_p):
    pk = "NULL" if i % 7 == 0 else str(i % 10)
    p_rows.append(f"({i},{i % 4},{pk})")
  yield from fb._iter_insert_stmts("p6s_p", p_rows)

  c_rows = []
  cid = 0
  for p in range(n_p):
    if p % 5 == 0:
      continue
    reps = 1 if p % 3 == 0 else 3
    for r in range(reps):
      v = "NULL" if (p % 5 == 4 and r == 0) else str((p * 7 + r * 3) % 50 + 1)
      c_rows.append(f"({cid},{p},{v},{(p + r) % 4})")
      cid += 1
  c_rows.append(f"({cid},NULL,99,1)")
  yield from fb._iter_insert_stmts("p6s_c", c_rows)

  yield from fb._iter_insert_stmts(
      "p6s_g", (f"({i},{i % 4},{(i % 5) + 1})" for i in range(8))
  )
  yield "INSERT INTO p6s_nulls VALUES (0, 1), (1, NULL), (2, 2);"
  for t in ("p6s_p", "p6s_c", "p6s_g", "p6s_empty", "p6s_nulls"):
    yield f"ANALYZE TABLE {t};"


def _subq_children(scale: int) -> dict[int, list[tuple[int | None, int]]]:
  out: dict[int, list[tuple[int | None, int]]] = {}
  for p in range(20 * scale):
    if p % 5 == 0:
      continue
    reps = 1 if p % 3 == 0 else 3
    rows = []
    for r in range(reps):
      v = None if (p % 5 == 4 and r == 0) else (p * 7 + r * 3) % 50 + 1
      rows.append((v, (p + r) % 4))
    out[p] = rows
  return out


def _oracle_subq_exists_null(scale: int) -> fb.CaseOracle:
  children = _subq_children(scale)
  ex_cnt = 0
  nex_cnt = 0
  for p in range(20 * scale):
    has_big = any(v is not None and v >= 20 for v, _ in children.get(p, ()))
    if has_big:
      ex_cnt += 1
    else:
      nex_cnt += 1
  return fb.CaseOracle(1, (f"[{ex_cnt}, {nex_cnt}]",))


def _oracle_subq_not_in_null(scale: int) -> fb.CaseOracle:
  return fb.CaseOracle(1, (f"[0, {20 * scale}]",))


def _oracle_subq_empty_count(scale: int) -> fb.CaseOracle:
  children = _subq_children(scale)
  rows = []
  for p in range(20 * scale):
    cs = children.get(p, [])
    cnt_all = len(cs)
    vals = [v for v, _ in cs if v is not None]
    rows.append(f"[{p}, {cnt_all}, {len(vals)}, {sum(vals) if vals else 0}]")
  return fb.CaseOracle(len(rows), tuple(rows))


def _oracle_subq_nested_3level(scale: int) -> fb.CaseOracle:
  children = _subq_children(scale)
  g_rows = [(i % 4, (i % 5) + 1) for i in range(8)]
  cnt = 0
  total = 0
  for p in range(20 * scale):
    cs = children.get(p, [])
    if any(
        any(gt == tag and gw >= 4 for gt, gw in g_rows)
        for v, tag in cs
        if v is not None
    ):
      cnt += 1
      total += sum(v for v, _ in cs if v is not None)
  return fb.CaseOracle(1, (f"[{cnt}, {total}]",))


def _oracle_subq_lateral_top2(scale: int) -> fb.CaseOracle:
  children = _subq_children(scale)
  rows = []
  for p in range(20 * scale):
    vals = [v for v, _ in children.get(p, []) if v is not None]
    for v in sorted(vals, reverse=True)[:2]:
      rows.append(f"[{p}, {v}]")
  return fb.CaseOracle(len(rows), tuple(rows))


def _oracle_subq_or_case_having_on(scale: int) -> fb.CaseOracle:
  children = _subq_children(scale)
  matched = 0
  case_sum = 0
  for p in range(20 * scale):
    cs = children.get(p, [])
    has_child = bool(cs)
    if (p % 4 == 0) or has_child:
      matched += 1
      case_sum += 10 if has_child else 1
  return fb.CaseOracle(1, (f"[{matched}, {case_sum}]",))


def _oracle_subq_array_correlated(scale: int) -> fb.CaseOracle:
  children = _subq_children(scale)
  rows = []
  for p in range(20 * scale):
    vals = sorted(v for v, _ in children.get(p, []) if v is not None)
    joined = ",".join(str(v) for v in vals)
    rows.append(f'[{p}, {len(vals)}, "{joined}"]')
  return fb.CaseOracle(len(rows), tuple(rows))


def _setup_subq_audit_s14(_scale: int) -> Iterator[str]:
  yield "CREATE TABLE p6s_s1t (k INT64);"
  yield "CREATE TABLE p6s_s1u (k INT64, x INT64);"
  yield "INSERT INTO p6s_s1t VALUES (1);"
  yield "INSERT INTO p6s_s1u VALUES (1, 1), (2, 0);"
  yield "CREATE TABLE p6s_s2t (id INT64, k STRING COLLATE 'und:ci');"
  yield "CREATE TABLE p6s_s2u (k STRING, v INT64);"
  yield "INSERT INTO p6s_s2t VALUES (1, 'a');"
  yield "INSERT INTO p6s_s2u VALUES ('A', 1), ('a', 2);"
  yield "CREATE TABLE p6s_s3t (id INT64, x FLOAT64);"
  yield "CREATE TABLE p6s_s3o (id INT64);"
  yield "INSERT INTO p6s_s3t VALUES (1, 0.0), (2, -0.0);"
  yield "INSERT INTO p6s_s3o VALUES (1);"
  yield "CREATE TABLE p6s_s4t (k INT64, x INT64);"
  yield "CREATE TABLE p6s_s4u (k INT64, y INT64, z INT64);"
  yield "INSERT INTO p6s_s4t VALUES (1, 5), (2, NULL), (3, 7);"
  yield "INSERT INTO p6s_s4u VALUES (1, NULL, 1), (1, 1, 2), (3, 1, 1);"
  yield "CREATE TABLE p6s_s5d (id INT64, cat INT64);"
  yield "CREATE TABLE p6s_s5f (d_id INT64, c INT64);"
  yield "INSERT INTO p6s_s5d VALUES (1, 0), (2, 1);"
  yield "INSERT INTO p6s_s5f VALUES (1, 1), (2, 2), (2, NULL);"
  yield "CREATE TABLE p6s_s9t (k INT64);"
  yield "CREATE TABLE p6s_s9u (k INT64);"
  yield "CREATE TABLE p6s_s9w (k INT64, v INT64);"
  yield "INSERT INTO p6s_s9t VALUES (1);"
  yield "INSERT INTO p6s_s9w VALUES (1, 1), (1, 2);"
  for t in (
      "p6s_s1t",
      "p6s_s1u",
      "p6s_s2t",
      "p6s_s2u",
      "p6s_s3t",
      "p6s_s3o",
      "p6s_s4t",
      "p6s_s4u",
      "p6s_s5d",
      "p6s_s5f",
      "p6s_s9t",
      "p6s_s9u",
      "p6s_s9w",
  ):
    yield f"ANALYZE TABLE {t};"


# ---------------------------------------------------------------------------
# Area 2: Join operators (`joins`)
# ---------------------------------------------------------------------------


def _setup_join_direct_array(scale: int) -> Iterator[str]:
  n_d = 64 * scale
  n_f = 8_000 * scale
  yield "CREATE TABLE p6j_da_d (id INT64 PRIMARY KEY, w INT64 NOT NULL);"
  yield "CREATE TABLE p6j_da_f (id INT64 PRIMARY KEY, dk INT64 NOT NULL, v INT64 NOT NULL);"
  yield from fb._iter_insert_stmts("p6j_da_d", (f"({i},{(i % 13) + 1})" for i in range(n_d)))
  yield from fb._iter_insert_stmts(
      "p6j_da_f", (f"({i},{(i * 3) % (n_d + 8)},{(i % 29) + 1})" for i in range(n_f))
  )
  yield "ANALYZE TABLE p6j_da_d;"
  yield "ANALYZE TABLE p6j_da_f;"


def _oracle_join_direct_array(scale: int) -> fb.CaseOracle:
  n_d = 64 * scale
  n_f = 8_000 * scale
  cnt = 0
  total = 0
  for i in range(n_f):
    dk = (i * 3) % (n_d + 8)
    if dk < n_d:
      cnt += 1
      total += ((i % 29) + 1) + ((dk % 13) + 1)
  return fb.CaseOracle(1, (f"[{cnt}, {total}]",))


def _setup_join_merge_nullsafe(scale: int) -> Iterator[str]:
  n = 100 * scale
  yield "CREATE TABLE p6j_ml (id INT64 PRIMARY KEY, k INT64, v INT64 NOT NULL);"
  yield "CREATE TABLE p6j_mr (id INT64 PRIMARY KEY, k INT64, w INT64 NOT NULL);"
  yield from fb._iter_insert_stmts(
      "p6j_ml",
      (f"({i},{'NULL' if i % 10 == 0 else (n - i)},{(i % 7) + 1})" for i in range(n)),
  )
  yield from fb._iter_insert_stmts(
      "p6j_mr",
      (f"({i},{'NULL' if i % 20 == 0 else (n - i)},{(i % 5) + 1})" for i in range(n)),
  )
  yield "ANALYZE TABLE p6j_ml;"
  yield "ANALYZE TABLE p6j_mr;"


def _oracle_join_merge_nullsafe(scale: int) -> fb.CaseOracle:
  n = 100 * scale
  left = [(None if i % 10 == 0 else n - i, (i % 7) + 1) for i in range(n)]
  right = [(None if i % 20 == 0 else n - i, (i % 5) + 1) for i in range(n)]
  cnt = 0
  total = 0
  for lk, lv in left:
    for rk, rv in right:
      if lk == rk:
        cnt += 1
        total += lv + rv
  return fb.CaseOracle(1, (f"[{cnt}, {total}]",))


def _setup_join_lookup(scale: int) -> Iterator[str]:
  n_p = 200 * scale
  n_f = 2_000 * scale
  yield "CREATE TABLE p6j_lp (id INT64 PRIMARY KEY, flag INT64 NOT NULL, w INT64 NOT NULL);"
  yield "CREATE TABLE p6j_lf (id INT64 PRIMARY KEY, pk INT64, v INT64 NOT NULL);"
  yield "CREATE INDEX idx_p6j_lf_pk ON p6j_lf (pk);"
  yield from fb._iter_insert_stmts(
      "p6j_lp", (f"({i},{1 if i % 3 == 0 else 0},{(i % 11) + 1})" for i in range(n_p))
  )
  yield from fb._iter_insert_stmts(
      "p6j_lf",
      (
          f"({i},{'NULL' if i % 10 == 0 else ((i * 5) % (n_p + 20))},{(i % 17) + 1})"
          for i in range(n_f)
      ),
  )
  yield "ANALYZE TABLE p6j_lp;"
  yield "ANALYZE TABLE p6j_lf;"


def _oracle_join_lookup(scale: int) -> fb.CaseOracle:
  n_p = 200 * scale
  n_f = 2_000 * scale
  left_sum = 0
  semi_cnt = 0
  anti_cnt = 0
  for i in range(n_f):
    pk = None if i % 10 == 0 else (i * 5) % (n_p + 20)
    v = (i % 17) + 1
    if pk is not None and pk < n_p:
      left_sum += v + ((pk % 11) + 1)
      if pk % 3 == 0:
        semi_cnt += 1
      else:
        anti_cnt += 1
    else:
      left_sum += v
      anti_cnt += 1
  return fb.CaseOracle(1, (f"[{left_sum}, {semi_cnt}, {anti_cnt}]",))


def _setup_join_ie_band(scale: int) -> Iterator[str]:
  n_l = 800 * scale
  n_r = 120 * scale
  yield "CREATE TABLE p6j_il (id INT64 PRIMARY KEY, t1 INT64 NOT NULL, t2 INT64 NOT NULL, v INT64 NOT NULL);"
  yield "CREATE TABLE p6j_ir (id INT64 PRIMARY KEY, s1 INT64 NOT NULL, s2 INT64 NOT NULL, w INT64 NOT NULL);"
  yield from fb._iter_insert_stmts(
      "p6j_il", (f"({i},{i},{i + (i % 11)},{(i % 19) + 1})" for i in range(n_l))
  )
  yield from fb._iter_insert_stmts(
      "p6j_ir", (f"({j},{j * 6},{j * 6 + 9},{(j % 13) + 1})" for j in range(n_r))
  )
  yield "ANALYZE TABLE p6j_il;"
  yield "ANALYZE TABLE p6j_ir;"


def _oracle_join_ie_band(scale: int) -> fb.CaseOracle:
  n_l = 800 * scale
  n_r = 120 * scale
  cnt = 0
  total = 0
  for j in range(n_r):
    s1 = j * 6
    s2 = s1 + 9
    w = (j % 13) + 1
    for i in range(s1, min(s2 + 1, n_l)):
      if i + (i % 11) <= s2:
        cnt += 1
        total += ((i % 19) + 1) + w
  return fb.CaseOracle(1, (f"[{cnt}, {total}]",))


def _setup_join_kmark_build_left(scale: int) -> Iterator[str]:
  n_o = 200 * scale
  n_r = 6_000 * scale
  yield "CREATE TABLE p6j_km_o (id INT64 PRIMARY KEY, k INT64 NOT NULL, v INT64 NOT NULL);"
  yield "CREATE TABLE p6j_km_r (id INT64 PRIMARY KEY, k INT64 NOT NULL, fl INT64 NOT NULL);"
  yield from fb._iter_insert_stmts("p6j_km_o", (f"({i},{i},{(i % 17) + 1})" for i in range(n_o)))
  yield from fb._iter_insert_stmts(
      "p6j_km_r", (f"({i},{(i * 7) % (n_o * 4)},{1 if i % 5 == 0 else 0})" for i in range(n_r))
  )
  yield "ANALYZE TABLE p6j_km_o;"
  yield "ANALYZE TABLE p6j_km_r;"


def _oracle_join_kmark_build_left(scale: int) -> fb.CaseOracle:
  n_o = 200 * scale
  n_r = 6_000 * scale
  hit = {(i * 7) % (n_o * 4) for i in range(n_r) if i % 5 == 0}
  cnt = 0
  total = 0
  for i in range(n_o):
    v = (i % 17) + 1
    if (i in hit) or (v > 12):
      cnt += 1
      total += v
  return fb.CaseOracle(1, (f"[{cnt}, {total}]",))


def _setup_join_skew_ooc(scale: int) -> Iterator[str]:
  n_l = 4_000 * scale
  n_r = 1_000 * scale
  pad = "j" * 128
  yield "CREATE TABLE p6j_sk_l (id INT64 PRIMARY KEY, k INT64 NOT NULL, v INT64 NOT NULL, pad STRING NOT NULL);"
  yield "CREATE TABLE p6j_sk_r (id INT64 PRIMARY KEY, k INT64 NOT NULL, w INT64 NOT NULL, pad STRING NOT NULL);"
  yield from fb._iter_insert_stmts(
      "p6j_sk_l",
      (f"({i},{0 if i < n_l // 2 else (i % 200)},{(i % 23) + 1},'{pad}')" for i in range(n_l)),
  )
  yield from fb._iter_insert_stmts(
      "p6j_sk_r",
      (f"({i},{0 if i < 20 else (i % 200)},{(i % 19) + 1},'{pad}')" for i in range(n_r)),
  )
  yield "ANALYZE TABLE p6j_sk_l;"
  yield "ANALYZE TABLE p6j_sk_r;"


def _oracle_join_skew_ooc(scale: int) -> fb.CaseOracle:
  n_l = 4_000 * scale
  n_r = 1_000 * scale
  l_cnt: dict[int, int] = {}
  l_sum: dict[int, int] = {}
  r_cnt: dict[int, int] = {}
  r_sum: dict[int, int] = {}
  for i in range(n_l):
    k = 0 if i < n_l // 2 else (i % 200)
    l_cnt[k] = l_cnt.get(k, 0) + 1
    l_sum[k] = l_sum.get(k, 0) + (i % 23) + 1
  for i in range(n_r):
    k = 0 if i < 20 else (i % 200)
    r_cnt[k] = r_cnt.get(k, 0) + 1
    r_sum[k] = r_sum.get(k, 0) + (i % 19) + 1
  cnt = 0
  total = 0
  for k, lc in l_cnt.items():
    rc = r_cnt.get(k, 0)
    if rc:
      cnt += lc * rc
      total += l_sum[k] * rc + r_sum[k] * lc
  return fb.CaseOracle(1, (f"[{cnt}, {total}]",))


# ---------------------------------------------------------------------------
# Area 3: Memory budget tuning (`mem`)
# ---------------------------------------------------------------------------


def _setup_mem_wide(scale: int) -> Iterator[str]:
  n = 3_000 * scale
  pad = "m" * 512
  yield "CREATE TABLE p6m_a (id INT64 PRIMARY KEY, k INT64 NOT NULL, g INT64 NOT NULL, v INT64 NOT NULL, pad STRING NOT NULL);"
  yield "CREATE TABLE p6m_b (id INT64 PRIMARY KEY, k INT64 NOT NULL, w INT64 NOT NULL, pad STRING NOT NULL);"
  yield from fb._iter_insert_stmts(
      "p6m_a", (f"({i},{i % (500 * scale)},{i % (1500 * scale)},{(i % 31) + 1},'{pad}')" for i in range(n))
  )
  yield from fb._iter_insert_stmts(
      "p6m_b", (f"({i},{i % (500 * scale)},{(i % 17) + 1},'{pad}')" for i in range(500 * scale))
  )
  yield "ANALYZE TABLE p6m_a;"
  yield "ANALYZE TABLE p6m_b;"


def _oracle_mem_concurrent(scale: int) -> fb.CaseOracle:
  n = 3_000 * scale
  groups: dict[int, int] = {}
  for i in range(n):
    k = i % (500 * scale)
    g = i % (1500 * scale)
    groups[g] = groups.get(g, 0) + ((i % 31) + 1) + ((k % 17) + 1)
  top = sorted(groups.items(), key=lambda kv: (-kv[1], kv[0]))[:10]
  return fb.CaseOracle(10, tuple(f"[{g}, {s}]" for g, s in top))


def _oracle_mem_wide_burst(scale: int) -> fb.CaseOracle:
  n = 3_000 * scale
  rows = [(i, ((i % 31) + 1) + (((i % (500 * scale)) % 17) + 1)) for i in range(n)]
  rows.sort(key=lambda kv: (-kv[1], kv[0]))
  return fb.CaseOracle(25, tuple(f"[{i}, {s}]" for i, s in rows[:25]))


def _setup_mem_numeric(scale: int) -> Iterator[str]:
  n = 4_000 * scale
  yield "CREATE TABLE p6m_num (id INT64 PRIMARY KEY, g INT64 NOT NULL, amt NUMERIC(18, 2) NOT NULL);"
  yield from fb._iter_insert_stmts(
      "p6m_num",
      (f"({i},{i % (2000 * scale)},CAST('{(i % 97) + 1}.{i % 100:02d}' AS NUMERIC))" for i in range(n)),
  )
  yield "ANALYZE TABLE p6m_num;"


def _oracle_mem_numeric(scale: int) -> fb.CaseOracle:
  n = 4_000 * scale
  cents_sum = sum(((i % 97) + 1) * 100 + (i % 100) for i in range(n))
  return fb.CaseOracle(1, (f"[{2000 * scale}, {cents_sum}]",))


# ---------------------------------------------------------------------------
# Area 4: String dictionary compressed execution (`dict`)
# ---------------------------------------------------------------------------


_DICT_SHORT = ("alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta")
_DICT_LONG = tuple(f"prefix123456_val_{i:02d}" for i in range(8))


def _setup_dict(scale: int) -> Iterator[str]:
  n = 4_000 * scale
  yield (
      "CREATE TABLE p6d_fact (id INT64 PRIMARY KEY, s_short STRING, "
      "s_long STRING, s_ci STRING COLLATE 'und:ci', v INT64 NOT NULL);"
  )
  yield (
      "CREATE TABLE p6d_dim (id INT64 PRIMARY KEY, s_short STRING, "
      "s_ci STRING COLLATE 'und:ci', w INT64 NOT NULL);"
  )
  f_rows = []
  for i in range(n):
    ss = "NULL" if i % 50 == 0 else f"'{_DICT_SHORT[i % 8]}'"
    sl = "NULL" if i % 40 == 0 else f"'{_DICT_LONG[i % 8]}'"
    raw_ci = _DICT_SHORT[i % 4].upper() if i % 2 == 0 else _DICT_SHORT[i % 4]
    sc = "NULL" if i % 33 == 0 else f"'{raw_ci}'"
    f_rows.append(f"({i},{ss},{sl},{sc},{(i % 19) + 1})")
  yield from fb._iter_insert_stmts("p6d_fact", f_rows)
  d_rows = []
  for j in range(10):
    if j < 8:
      d_rows.append(f"({j},'{_DICT_SHORT[j]}','{_DICT_SHORT[j % 4]}',{j + 1})")
    elif j == 8:
      d_rows.append(f"({j},'unmatched','UNMATCHED',99)")
    else:
      d_rows.append(f"({j},NULL,NULL,100)")
  yield from fb._iter_insert_stmts("p6d_dim", d_rows)
  yield "ANALYZE TABLE p6d_fact;"
  yield "ANALYZE TABLE p6d_dim;"


def _oracle_dict_e2e(scale: int) -> fb.CaseOracle:
  n = 4_000 * scale
  agg: dict[str, int] = {}
  for i in range(n):
    if i % 50 == 0:
      continue
    s = _DICT_SHORT[i % 8]
    if s in ("alpha", "beta", "gamma", "delta"):
      w = (i % 8) + 1
      agg[s] = agg.get(s, 0) + ((i % 19) + 1) + w
  ranks = {
      k: idx + 1
      for idx, (k, _) in enumerate(
          sorted(agg.items(), key=lambda kv: (-kv[1], kv[0]))
      )
  }
  rows = [
      f'["{k}", {agg[k]}, {ranks[k]}, {len(agg)}]' for k in sorted(agg)
  ]
  return fb.CaseOracle(len(rows), tuple(rows))


def _oracle_dict_like_in(scale: int) -> fb.CaseOracle:
  n = 4_000 * scale
  cnt = 0
  total = 0
  for i in range(n):
    if i % 50 == 0 or i % 40 == 0:
      continue
    ss = _DICT_SHORT[i % 8]
    sl = _DICT_LONG[i % 8]
    if (ss in ("alpha", "beta", "missing_lit") or sl.startswith("prefix123456_val_03")) and not ss.startswith("z"):
      cnt += 1
      total += (i % 19) + 1
  return fb.CaseOracle(1, (f"[{cnt}, {total}]",))


def _oracle_dict_und_ci(scale: int) -> fb.CaseOracle:
  n = 4_000 * scale
  dim_mult: dict[str, list[int]] = {}
  for j in range(8):
    k = _DICT_SHORT[j % 4].lower()
    dim_mult.setdefault(k, []).append(j + 1)
  agg: dict[str, list[int]] = {}
  for i in range(n):
    if i % 33 == 0:
      continue
    k = _DICT_SHORT[i % 4].lower()
    v = (i % 19) + 1
    for w in dim_mult.get(k, ()):
      cur = agg.setdefault(k, [0, 0])
      cur[0] += 1
      cur[1] += v + w
  return fb.CaseOracle(len(agg), tuple(f'["{k}", {agg[k][0]}, {agg[k][1]}]' for k in sorted(agg)))


def _oracle_dict_left_full_null(scale: int) -> fb.CaseOracle:
  n = 4_000 * scale
  left_cnt = 0
  full_cnt = 0
  for i in range(n):
    if i % 50 == 0:
      left_cnt += 1
      full_cnt += 1
    else:
      left_cnt += 1
      full_cnt += 1
  # p6d_dim has 2 unmatched rows ('unmatched' and NULL).
  full_cnt += 2
  return fb.CaseOracle(1, (f"[{left_cnt}, {full_cnt}]",))


def _oracle_dict_long_order(scale: int) -> fb.CaseOracle:
  n = 4_000 * scale
  agg: dict[str, int] = {}
  for i in range(n):
    if i % 40 == 0:
      continue
    sl = _DICT_LONG[i % 8]
    agg[sl] = agg.get(sl, 0) + (i % 19) + 1
  rows = [f'["{k}", {agg[k]}]' for k in sorted(agg, reverse=True)]
  return fb.CaseOracle(len(rows), tuple(rows))


# ---------------------------------------------------------------------------
# Area 5: High-cardinality aggregation (`agg`)
# ---------------------------------------------------------------------------


def _setup_agg(scale: int) -> Iterator[str]:
  n = 10_000 * scale
  n_hc = 4_000 * scale
  yield (
      "CREATE TABLE p6a_fact (id INT64 PRIMARY KEY, k1 INT64 NOT NULL, "
      "k2 INT64 NOT NULL, ks STRING NOT NULL, d_val DOUBLE NOT NULL, "
      "n_val NUMERIC(18, 2) NOT NULL, dist_col INT64 NOT NULL, v INT64 NOT NULL);"
  )

  def _rows() -> Iterator[str]:
    for i in range(n):
      k1 = 0 if i < n // 4 else (i % n_hc)
      k2 = (i * 3) % (n_hc // 2)
      ks = f"hc_key_prefix_{k1:06d}"
      mod3 = i % 3
      if i >= (n // 3) * 3:
        d_val = "0.0"
      else:
        d_val = (
            "9007199254740992.0"
            if mod3 == 0
            else ("1.0" if mod3 == 1 else "-9007199254740992.0")
        )
      n_val = f"CAST('{(i % 25) + 1}.{i % 100:02d}' AS NUMERIC)"
      yield f"({i},{k1},{k2},'{ks}',{d_val},{n_val},{i % 17},{(i % 37) + 1})"

  yield from fb._iter_insert_stmts("p6a_fact", _rows())
  yield "ANALYZE TABLE p6a_fact;"


def _agg_keys_and_vals(scale: int) -> tuple[int, dict[int, int], dict[tuple[int, int], int], dict[str, int]]:
  n = 10_000 * scale
  n_hc = 4_000 * scale
  by_k1: dict[int, int] = {}
  by_k12: dict[tuple[int, int], int] = {}
  by_ks: dict[str, int] = {}
  for i in range(n):
    k1 = 0 if i < n // 4 else (i % n_hc)
    k2 = (i * 3) % (n_hc // 2)
    ks = f"hc_key_prefix_{k1:06d}"
    v = (i % 37) + 1
    by_k1[k1] = by_k1.get(k1, 0) + v
    by_k12[(k1, k2)] = by_k12.get((k1, k2), 0) + v
    by_ks[ks] = by_ks.get(ks, 0) + v
  return n, by_k1, by_k12, by_ks


def _oracle_agg_int_composite(scale: int) -> fb.CaseOracle:
  _, by_k1, by_k12, _ = _agg_keys_and_vals(scale)
  return fb.CaseOracle(1, (f"[{len(by_k1)}, {sum(by_k1.values())}, {len(by_k12)}]",))


def _oracle_agg_string_keys(scale: int) -> fb.CaseOracle:
  _, _, _, by_ks = _agg_keys_and_vals(scale)
  return fb.CaseOracle(1, (f"[{len(by_ks)}, {sum(by_ks.values())}]",))


def _oracle_agg_num_f64_distinct(scale: int) -> fb.CaseOracle:
  n = 10_000 * scale
  n_hc = 4_000 * scale
  exact_d = n // 3
  cents = sum(((i % 25) + 1) * 100 + (i % 100) for i in range(n))
  d_k1 = len({0 if i < n // 4 else (i % n_hc) for i in range(n)})
  d_col = len({i % 17 for i in range(n)})
  return fb.CaseOracle(1, (f"[{exact_d}, {cents}, {d_k1}, {d_col}]",))


def _oracle_agg_having_topn(scale: int) -> fb.CaseOracle:
  _, by_k1, _, _ = _agg_keys_and_vals(scale)
  kept = [(k, s) for k, s in by_k1.items() if s > 100]
  kept.sort(key=lambda kv: (-kv[1], kv[0]))
  return fb.CaseOracle(min(20, len(kept)), tuple(f"[{k}, {s}]" for k, s in kept[:20]))


def _oracle_agg_skew_spill(scale: int) -> fb.CaseOracle:
  _, by_k1, _, _ = _agg_keys_and_vals(scale)
  return fb.CaseOracle(1, (f"[{len(by_k1)}, {max(by_k1.values())}]",))


def build_cases() -> tuple[StressCase, ...]:
  """Return the 37 canonical Phase 6 stress benchmark cases."""
  fb_by_name = {c.name: c for c in fb.build_cases()}
  return (
      # --- Area 1: subq (13) ---
      StressCase(
          name="subq_exists_not_exists_null",
          area="subq",
          description="EXISTS and NOT EXISTS with NULLs, empty inner sets, and duplicates",
          fixture_group="subq",
          sql=(
              "SELECT "
              "(SELECT COUNT(*) FROM p6s_p p WHERE EXISTS "
              "  (SELECT 1 FROM p6s_c c WHERE c.p = p.id AND c.v >= 20)), "
              "(SELECT COUNT(*) FROM p6s_p p WHERE NOT EXISTS "
              "  (SELECT 1 FROM p6s_c c WHERE c.p = p.id AND c.v >= 20))"
          ),
          build_setup=_setup_subq,
          build_oracle=_oracle_subq_exists_null,
      ),
      StressCase(
          name="subq_not_in_null_trap",
          area="subq",
          description="NOT IN with NULL yields 0 rows; NOT IN empty yields all rows incl. NULL",
          fixture_group="subq",
          sql=(
              "SELECT "
              "(SELECT COUNT(*) FROM p6s_p p WHERE p.pk NOT IN (SELECT k FROM p6s_nulls)), "
              "(SELECT COUNT(*) FROM p6s_p p WHERE p.pk NOT IN (SELECT k FROM p6s_empty))"
          ),
          build_setup=_setup_subq,
          build_oracle=_oracle_subq_not_in_null,
      ),
      StressCase(
          name="subq_empty_count_bug",
          area="subq",
          description="Correlated scalar COUNT(*), COUNT(v), SUM(v) preserving empty groups",
          fixture_group="subq",
          sql=(
              "SELECT p.id, "
              "(SELECT COUNT(*) FROM p6s_c c WHERE c.p = p.id), "
              "(SELECT COUNT(c.v) FROM p6s_c c WHERE c.p = p.id), "
              "COALESCE((SELECT SUM(c.v) FROM p6s_c c WHERE c.p = p.id), 0) "
              "FROM p6s_p p ORDER BY p.id"
          ),
          build_setup=_setup_subq,
          build_oracle=_oracle_subq_empty_count,
      ),
      StressCase(
          name="subq_nested_3level",
          area="subq",
          description="3-level nested correlated EXISTS plus correlated scalar SUM",
          fixture_group="subq",
          sql=(
              "SELECT COUNT(*), COALESCE(SUM((SELECT SUM(c2.v) FROM p6s_c c2 WHERE c2.p = p.id)), 0) "
              "FROM p6s_p p WHERE EXISTS ("
              "  SELECT 1 FROM p6s_c c WHERE c.p = p.id AND c.v IS NOT NULL AND EXISTS ("
              "    SELECT 1 FROM p6s_g g WHERE g.tag = c.tag AND g.w >= 4))"
          ),
          build_setup=_setup_subq,
          build_oracle=_oracle_subq_nested_3level,
      ),
      StressCase(
          name="subq_lateral_top2",
          area="subq",
          description="Correlated LATERAL top-2 per parent with NULLs and ties",
          fixture_group="subq",
          sql=(
              "SELECT p.id, x.v FROM p6s_p p, "
              "LATERAL (SELECT c.v FROM p6s_c c WHERE c.p = p.id AND c.v IS NOT NULL "
              "  ORDER BY c.v DESC LIMIT 2) x "
              "ORDER BY p.id, x.v DESC"
          ),
          build_setup=_setup_subq,
          build_oracle=_oracle_subq_lateral_top2,
      ),
      StressCase(
          name="subq_or_case_having_on",
          area="subq",
          description="Correlated EXISTS inside OR, CASE WHEN, HAVING, and LEFT JOIN ON",
          fixture_group="subq",
          sql=(
              "SELECT COUNT(*), COALESCE(SUM(t.score), 0) FROM ("
              "  SELECT p.id, CASE WHEN EXISTS (SELECT 1 FROM p6s_c c WHERE c.p = p.id) THEN 10 ELSE 1 END AS score "
              "  FROM p6s_p p LEFT JOIN p6s_g g ON g.id = p.grp AND EXISTS (SELECT 1 FROM p6s_c c WHERE c.p = p.id) "
              "  WHERE p.grp = 0 OR EXISTS (SELECT 1 FROM p6s_c c WHERE c.p = p.id) "
              "  GROUP BY p.id HAVING COUNT(*) >= 1) t"
          ),
          build_setup=_setup_subq,
          build_oracle=_oracle_subq_or_case_having_on,
      ),
      StressCase(
          name="subq_array_agg_correlated",
          area="subq",
          description="Correlated ARRAY(SELECT ...) preserving empty and multi-row inner sets",
          fixture_group="subq",
          sql=(
              "SELECT p.id, "
              "ARRAY_LENGTH(ARRAY(SELECT c.v FROM p6s_c c WHERE c.p = p.id AND c.v IS NOT NULL ORDER BY c.v)), "
              "COALESCE(ARRAY_TO_STRING(ARRAY(SELECT CAST(c.v AS STRING) FROM p6s_c c "
              "  WHERE c.p = p.id AND c.v IS NOT NULL ORDER BY c.v), ','), '') "
              "FROM p6s_p p ORDER BY p.id"
          ),
          build_setup=_setup_subq,
          build_oracle=_oracle_subq_array_correlated,
      ),
      StressCase(
          name="subq_s1_unsafe_local_div0",
          area="subq",
          description="S1 P0: EXISTS must not hoist throwing local 10/x past rejecting corr eq",
          fixture_group="subq_s14",
          sql=(
              "SELECT k FROM p6s_s1t t WHERE EXISTS "
              "(SELECT 1 FROM p6s_s1u u WHERE u.k = t.k AND 10 / u.x > 0)"
          ),
          build_setup=_setup_subq_audit_s14,
          build_oracle=lambda _: fb.CaseOracle(1, ("[1]",)),
      ),
      StressCase(
          name="subq_s2_und_ci_agg",
          area="subq",
          description="S2 P0: declared und:ci correlation key must not split binary groups",
          fixture_group="subq_s14",
          sql=(
              "SELECT t.id, (SELECT COUNT(*) FROM p6s_s2u u WHERE u.k = t.k) "
              "FROM p6s_s2t t"
          ),
          build_setup=_setup_subq_audit_s14,
          build_oracle=lambda _: fb.CaseOracle(1, ("[1, 2]",)),
      ),
      StressCase(
          name="subq_s3_neg_zero_domain",
          area="subq",
          description="S3 P0: D-join must preserve -0.0 sign for IEEE_DIVIDE(1, t.x)",
          fixture_group="subq_s14",
          sql=(
              "SELECT t.id, (SELECT IEEE_DIVIDE(1, t.x) FROM p6s_s3o o WHERE o.id = 1) "
              "FROM p6s_s3t t ORDER BY t.id"
          ),
          build_setup=_setup_subq_audit_s14,
          build_oracle=lambda _: fb.CaseOracle(2, ("[1, inf]", "[2, -inf]")),
      ),
      StressCase(
          name="subq_s4_naa_limit_null",
          area="subq",
          description="S4: correlated NOT IN with ORDER BY LIMIT and per-group NULL",
          fixture_group="subq_s14",
          sql=(
              "SELECT t.k FROM p6s_s4t t WHERE t.x NOT IN "
              "(SELECT u.y FROM p6s_s4u u WHERE u.k = t.k ORDER BY u.z LIMIT 2) "
              "ORDER BY t.k"
          ),
          build_setup=_setup_subq_audit_s14,
          build_oracle=lambda _: fb.CaseOracle(2, ("[2]", "[3]")),
      ),
      StressCase(
          name="subq_s5_corr_in_hash",
          area="subq",
          description="S5 P1: correlated 3VL IN should hash rather than fall back to BNL/call=%",
          fixture_group="subq_s14",
          sql=(
              "SELECT d.id, d.id IN (SELECT f.c FROM p6s_s5f f WHERE f.d_id = d.id) "
              "FROM p6s_s5d d ORDER BY d.id"
          ),
          marker_pattern=r"HashJoin\b",
          forbid_pattern=r"\bBatchNestedLoopJoin\b|\bcall=%|SCALAR_SUBQUERY",
          build_setup=_setup_subq_audit_s14,
          build_oracle=lambda _: fb.CaseOracle(2, ("[1, 1]", "[2, 1]")),
      ),
      StressCase(
          name="subq_s9_and_rhs_short_circuit",
          area="subq",
          description="S9 P0: RHS kSingle subquery under AND must honor LHS false guard",
          fixture_group="subq_s14",
          sql=(
              "SELECT k, ((SELECT COUNT(*) FROM p6s_s9u u WHERE u.k = t.k) > 0 "
              "AND (SELECT w.v FROM p6s_s9w w WHERE w.k = t.k) = 1) FROM p6s_s9t t"
          ),
          build_setup=_setup_subq_audit_s14,
          build_oracle=lambda _: fb.CaseOracle(1, ("[1, 0]",)),
      ),
      # --- Area 2: joins (10) ---
      StressCase(
          name="join_direct_array_dense",
          area="joins",
          description="Dense small-domain integer PK/FK equi-join (DirectArrayJoin candidate)",
          fixture_group="join_da",
          sql=(
              "SELECT COUNT(*), COALESCE(SUM(f.v + d.w), 0) "
              "FROM p6j_da_f f JOIN p6j_da_d d ON f.dk = d.id"
          ),
          build_setup=_setup_join_direct_array,
          build_oracle=_oracle_join_direct_array,
      ),
      StressCase(
          name="join_merge_desc_nullsafe",
          area="joins",
          description="DESC-ordered NULL-safe IS NOT DISTINCT FROM join with duplicate NULLs",
          fixture_group="join_mn",
          sql=(
              "SELECT COUNT(*), COALESCE(SUM(l.v + r.w), 0) "
              "FROM (SELECT k, v FROM p6j_ml ORDER BY k DESC) l "
              "JOIN (SELECT k, w FROM p6j_mr ORDER BY k DESC) r "
              "ON l.k IS NOT DISTINCT FROM r.k"
          ),
          build_setup=_setup_join_merge_nullsafe,
          build_oracle=_oracle_join_merge_nullsafe,
      ),
      StressCase(
          name="join_lookup_outer_semi_anti",
          area="joins",
          description="Indexed LEFT OUTER, SEMI (EXISTS), and ANTI (NOT EXISTS) joins with NULLs",
          fixture_group="join_lk",
          sql=(
              "SELECT "
              "(SELECT COALESCE(SUM(f.v + COALESCE(p.w, 0)), 0) FROM p6j_lf f LEFT JOIN p6j_lp p ON f.pk = p.id), "
              "(SELECT COUNT(*) FROM p6j_lf f WHERE EXISTS (SELECT 1 FROM p6j_lp p WHERE p.id = f.pk AND p.flag = 1)), "
              "(SELECT COUNT(*) FROM p6j_lf f WHERE NOT EXISTS (SELECT 1 FROM p6j_lp p WHERE p.id = f.pk AND p.flag = 1))"
          ),
          build_setup=_setup_join_lookup,
          build_oracle=_oracle_join_lookup,
      ),
      StressCase(
          name="join_iejoin_band_mix",
          area="joins",
          description="2-inequality IEJoin (t1 >= s1 AND t2 <= s2) over sorted range keys",
          fixture_group="join_ie",
          sql=(
              "SELECT COUNT(*), COALESCE(SUM(l.v + r.w), 0) "
              "FROM p6j_il l JOIN p6j_ir r ON l.t1 >= r.s1 AND l.t2 <= r.s2"
          ),
          marker_pattern=r"(?i)\bIEJoin\b",
          build_setup=_setup_join_ie_band,
          build_oracle=_oracle_join_ie_band,
      ),
      StressCase(
          name="join_kmark_build_left",
          area="joins",
          description="OR EXISTS kMark join with small outer side vs 30x larger RHS",
          fixture_group="join_km",
          sql=(
              "SELECT COUNT(*), COALESCE(SUM(o.v), 0) FROM p6j_km_o o "
              "WHERE EXISTS (SELECT 1 FROM p6j_km_r r WHERE r.k = o.k AND r.fl = 1) OR o.v > 12"
          ),
          build_setup=_setup_join_kmark_build_left,
          build_oracle=_oracle_join_kmark_build_left,
      ),
      StressCase(
          name="join_skew_overflow_ooc",
          area="joins",
          description="Skewed 1:N hot-key join under forced OOC spill and 8 MiB query cap",
          fixture_group="join_sk",
          sql=(
              "SELECT COUNT(*), COALESCE(SUM(l.v + r.w), 0) "
              "FROM p6j_sk_l l JOIN p6j_sk_r r ON l.k = r.k"
          ),
          require_spill=True,
          env_overrides=(
              ("TINYLAMB_ALWAYS_SPILL", "1"),
              ("TINYLAMB_QUERY_MEMORY_BYTES", str(8 * 1024 * 1024)),
          ),
          build_setup=_setup_join_skew_ooc,
          build_oracle=_oracle_join_skew_ooc,
      ),
      StressCase(
          name="join_dhj_diamond",
          area="joins",
          description="N:M diamond join (reused from frontier_bench)",
          fixture_group="fb_dhj",
          sql=fb_by_name["dhj_diamond"].sql,
          marker_pattern=fb_by_name["dhj_diamond"].marker_pattern,
          build_setup=fb_by_name["dhj_diamond"].build_setup,
          build_oracle=fb_by_name["dhj_diamond"].build_oracle,
      ),
      StressCase(
          name="join_yannakakis_acyclic",
          area="joins",
          description="5-table acyclic chain (reused from frontier_bench)",
          fixture_group="fb_yan",
          sql=fb_by_name["yannakakis_acyclic"].sql,
          marker_pattern=fb_by_name["yannakakis_acyclic"].marker_pattern,
          build_setup=fb_by_name["yannakakis_acyclic"].build_setup,
          build_oracle=fb_by_name["yannakakis_acyclic"].build_oracle,
      ),
      StressCase(
          name="join_parachute_fk",
          area="joins",
          description="Enforced FK 1-pass Parachute SIP (reused from frontier_bench)",
          fixture_group="fb_para",
          sql=fb_by_name["parachute_fk"].sql,
          marker_pattern=fb_by_name["parachute_fk"].marker_pattern,
          needs_compact=True,
          build_setup=fb_by_name["parachute_fk"].build_setup,
          build_oracle=fb_by_name["parachute_fk"].build_oracle,
      ),
      StressCase(
          name="join_free_triangle",
          area="joins",
          description="Skewed-hub directed 3-cycle FreeJoin (reused from frontier_bench)",
          fixture_group="fb_fj",
          sql=fb_by_name["free_join_triangle"].sql,
          marker_pattern=fb_by_name["free_join_triangle"].marker_pattern,
          build_setup=fb_by_name["free_join_triangle"].build_setup,
          build_oracle=fb_by_name["free_join_triangle"].build_oracle,
      ),
      # --- Area 3: mem (4) ---
      StressCase(
          name="mem_tight_concurrent_blocking",
          area="mem",
          description="Concurrent HashJoin + GroupAgg + TopN under 4 MiB grant cap",
          fixture_group="mem_wide",
          sql=(
              "SELECT a.g, SUM(a.v + b.w) AS s FROM p6m_a a JOIN p6m_b b ON a.k = b.k "
              "GROUP BY a.g ORDER BY s DESC, a.g ASC LIMIT 10"
          ),
          require_spill=True,
          env_overrides=(
              ("TINYLAMB_ALWAYS_SPILL", "1"),
              ("TINYLAMB_QUERY_MEMORY_BYTES", str(4 * 1024 * 1024)),
          ),
          build_setup=_setup_mem_wide,
          build_oracle=_oracle_mem_concurrent,
      ),
      StressCase(
          name="mem_wide_row_burst",
          area="mem",
          description="512B wide-row HashJoin + TopN burst under 8 MiB cap (RSS - tracked)",
          fixture_group="mem_wide",
          sql=(
              "SELECT a.id, a.v + b.w AS s FROM p6m_a a JOIN p6m_b b ON a.k = b.k "
              "ORDER BY s DESC, a.id ASC LIMIT 25"
          ),
          require_spill=True,
          env_overrides=(
              ("TINYLAMB_ALWAYS_SPILL", "1"),
              ("TINYLAMB_QUERY_MEMORY_BYTES", str(8 * 1024 * 1024)),
          ),
          build_setup=_setup_mem_wide,
          build_oracle=_oracle_mem_wide_burst,
      ),
      StressCase(
          name="mem_numeric_group_agg",
          area="mem",
          description="kNumeric high-cardinality GroupAgg (tracks compact_merge_width & RSS)",
          fixture_group="mem_num",
          sql=(
              "SELECT COUNT(*), CAST(SUM(t.s) * 100 AS INT64) FROM ("
              "  SELECT g, SUM(amt) AS s FROM p6m_num GROUP BY g) t"
          ),
          build_setup=_setup_mem_numeric,
          build_oracle=_oracle_mem_numeric,
      ),
      StressCase(
          name="mem_r10_r12_release_bypass",
          area="mem",
          description="Chained CTE + high-card GroupAgg under 8 MiB cap (R10 release / R12 bypass)",
          fixture_group="mem_wide",
          sql=(
              "WITH j AS (SELECT a.g, a.v + b.w AS s FROM p6m_a a JOIN p6m_b b ON a.k = b.k) "
              "SELECT g, SUM(s) AS tot FROM j GROUP BY g ORDER BY tot DESC, g ASC LIMIT 10"
          ),
          require_spill=True,
          env_overrides=(
              ("TINYLAMB_ALWAYS_SPILL", "1"),
              ("TINYLAMB_QUERY_MEMORY_BYTES", str(8 * 1024 * 1024)),
          ),
          build_setup=_setup_mem_wide,
          build_oracle=_oracle_mem_concurrent,
      ),
      # --- Area 4: dict (5) ---
      StressCase(
          name="dict_pipeline_e2e",
          area="dict",
          description="Low-NDV Dict strings through Scan->Filter->HashJoin->GroupAgg->Window->CTE",
          fixture_group="dict",
          sql=(
              "WITH c AS ("
              "  SELECT f.s_short, SUM(f.v + d.w) AS tot "
              "  FROM p6d_fact f JOIN p6d_dim d ON f.s_short = d.s_short "
              "  WHERE f.s_short IN ('alpha', 'beta', 'gamma', 'delta') "
              "  GROUP BY f.s_short) "
              "SELECT c.s_short, c.tot, "
              "  ROW_NUMBER() OVER (ORDER BY c.tot DESC, c.s_short ASC) AS rk, "
              "  cnt.n_grps "
              "FROM c JOIN (SELECT COUNT(*) AS n_grps FROM c) cnt ON 1 = 1 "
              "ORDER BY c.s_short"
          ),
          needs_compact=True,
          build_setup=_setup_dict,
          build_oracle=_oracle_dict_e2e,
      ),
      StressCase(
          name="dict_like_in_predicates",
          area="dict",
          description="Low-NDV Dict strings with LIKE, NOT LIKE, and IN (incl. missing lit)",
          fixture_group="dict",
          sql=(
              "SELECT COUNT(*), COALESCE(SUM(v), 0) FROM p6d_fact "
              "WHERE (s_short IN ('alpha', 'beta', 'missing_lit') "
              "  OR s_long LIKE 'prefix123456_val_03%') "
              "AND s_short NOT LIKE 'z%' AND s_long IS NOT NULL"
          ),
          needs_compact=True,
          build_setup=_setup_dict,
          build_oracle=_oracle_dict_like_in,
      ),
      StressCase(
          name="dict_und_ci_collation",
          area="dict",
          description="STRING COLLATE 'und:ci' through Filter, HashJoin, and GroupAgg",
          fixture_group="dict",
          sql=(
              "SELECT LOWER(f.s_ci) AS k, COUNT(*), SUM(f.v + d.w) "
              "FROM p6d_fact f JOIN p6d_dim d ON f.s_ci = d.s_ci "
              "WHERE f.s_ci IS NOT NULL GROUP BY LOWER(f.s_ci) ORDER BY k"
          ),
          needs_compact=True,
          build_setup=_setup_dict,
          build_oracle=_oracle_dict_und_ci,
      ),
      StressCase(
          name="dict_left_full_null_fill",
          area="dict",
          description="LEFT OUTER and FULL OUTER joins on Dict strings with NULLs & unmatched rows",
          fixture_group="dict",
          sql=(
              "SELECT "
              "(SELECT COUNT(*) FROM p6d_fact f LEFT JOIN p6d_dim d ON f.s_short = d.s_short), "
              "(SELECT COUNT(*) FROM p6d_fact f FULL OUTER JOIN p6d_dim d ON f.s_short = d.s_short)"
          ),
          needs_compact=True,
          build_setup=_setup_dict,
          build_oracle=_oracle_dict_left_full_null,
      ),
      StressCase(
          name="dict_long_embedded_order",
          area="dict",
          description=">12B low-NDV shared-prefix strings through GroupAgg + ORDER BY DESC",
          fixture_group="dict",
          sql=(
              "SELECT s_long, SUM(v) FROM p6d_fact WHERE s_long IS NOT NULL "
              "GROUP BY s_long ORDER BY s_long DESC"
          ),
          needs_compact=True,
          build_setup=_setup_dict,
          build_oracle=_oracle_dict_long_order,
      ),
      # --- Area 5: agg (5) ---
      StressCase(
          name="agg_high_card_int_composite",
          area="agg",
          description="High-card single INT64 and composite (INT64, INT64) GroupAgg",
          fixture_group="agg",
          sql=(
              "SELECT "
              "(SELECT COUNT(*) FROM (SELECT k1 FROM p6a_fact GROUP BY k1)), "
              "(SELECT SUM(s) FROM (SELECT k1, SUM(v) AS s FROM p6a_fact GROUP BY k1)), "
              "(SELECT COUNT(*) FROM (SELECT k1, k2 FROM p6a_fact GROUP BY k1, k2))"
          ),
          build_setup=_setup_agg,
          build_oracle=_oracle_agg_int_composite,
      ),
      StressCase(
          name="agg_high_card_string_keys",
          area="agg",
          description="High-card >12B STRING GroupAgg (StringSlice arena lifetime & billing)",
          fixture_group="agg",
          sql=(
              "SELECT COUNT(*), SUM(t.s) FROM ("
              "  SELECT ks, SUM(v) AS s FROM p6a_fact GROUP BY ks) t"
          ),
          build_setup=_setup_agg,
          build_oracle=_oracle_agg_string_keys,
      ),
      StressCase(
          name="agg_numeric_exact_f64_distinct",
          area="agg",
          description="NUMERIC SUM, ExactF64Sum 2^53 cancellation, and multi COUNT(DISTINCT)",
          fixture_group="agg",
          sql=(
              "SELECT CAST(SUM(d_val) AS INT64), CAST(SUM(n_val) * 100 AS INT64), "
              "COUNT(DISTINCT k1), COUNT(DISTINCT dist_col) FROM p6a_fact"
          ),
          build_setup=_setup_agg,
          build_oracle=_oracle_agg_num_f64_distinct,
      ),
      StressCase(
          name="agg_having_topn_fence",
          area="agg",
          description="High-card GroupAgg + HAVING + ORDER BY DESC LIMIT 20 (R16/K15 fence)",
          fixture_group="agg",
          sql=(
              "SELECT k1, SUM(v) AS s FROM p6a_fact GROUP BY k1 "
              "HAVING SUM(v) > 100 ORDER BY s DESC, k1 ASC LIMIT 20"
          ),
          build_setup=_setup_agg,
          build_oracle=_oracle_agg_having_topn,
      ),
      StressCase(
          name="agg_skew_forced_spill",
          area="agg",
          description="Zipf-skewed hot key + high-card cold keys under forced 4 MiB OOC spill",
          fixture_group="agg",
          sql=(
              "SELECT COUNT(*), MAX(t.s) FROM ("
              "  SELECT k1, SUM(v) AS s FROM p6a_fact GROUP BY k1) t"
          ),
          require_spill=True,
          env_overrides=(
              ("TINYLAMB_ALWAYS_SPILL", "1"),
              ("TINYLAMB_QUERY_MEMORY_BYTES", str(4 * 1024 * 1024)),
          ),
          build_setup=_setup_agg,
          build_oracle=_oracle_agg_skew_spill,
      ),
  )


def _build_stress_session_script(
    case: StressCase, *, warmup: int, runs: int
) -> str:
  script = fb.build_session_script(
      case.name, case.sql, warmup=warmup, runs=runs, include_result=True
  )
  if case.forbid_downgrade or (
      case.forbid_pattern is not None and "call=%" in case.forbid_pattern
  ):
    script = script.replace("EXPLAIN ANALYZE ", "EXPLAIN (ANALYZE, IR) ")
  return script


def run_suite(
    binary: Path,
    *,
    area_filter: str | None = None,
    only_filter: str | None = None,
    scale: int = 1,
    threads: int = 4,
    warmup: int = 1,
    runs: int = 3,
    timeout_s: float = 60.0,
    compact_bin: Path | None = None,
    save_raw: Path | None = None,
) -> list[dict[str, Any]]:
  if scale < 1 or scale > 32:
    raise ValueError(f"scale must be in [1, 32], got {scale}")
  if threads < 1:
    raise ValueError(f"threads must be >= 1, got {threads}")
  if warmup < 0 or runs < 1:
    raise ValueError(f"require warmup >= 0 and runs >= 1, got {warmup}/{runs}")
  if not binary.is_file():
    raise FileNotFoundError(f"tinylamb binary not found: {binary}")
  if compact_bin is not None and not compact_bin.is_file():
    raise FileNotFoundError(f"compact binary not found: {compact_bin}")

  cases = list(build_cases())
  if area_filter:
    allowed = {a.strip() for a in area_filter.split(",") if a.strip()}
    unknown = allowed - set(AREAS)
    if unknown:
      raise ValueError(f"unknown area(s): {sorted(unknown)}")
    cases = [c for c in cases if c.area in allowed]
  if only_filter:
    pat = re.compile(only_filter)
    cases = [c for c in cases if pat.search(c.name) or pat.search(c.area)]

  env = os.environ.copy()
  env["TINYLAMB_MAX_THREADS"] = str(threads)
  work = Path(tempfile.mkdtemp(prefix="tinylamb_p6_stress_"))
  fixtures: dict[str, tuple[Path, str | None, bool, bool]] = {}
  raw_blocks: list[str] = []
  results: list[dict[str, Any]] = []

  try:
    for case in cases:
      if case.fixture_group not in fixtures:
        db = work / f"db_{case.fixture_group}"
        cbin = compact_bin if case.needs_compact else None
        fixtures[case.fixture_group] = (
            db,
            *fb._load_fixture(
                binary,
                db,
                case.build_setup(scale),
                env=env,
                timeout_s=timeout_s,
                compact_bin=cbin,
            ),
        )
      db, setup_err, setup_unsup, compacted = fixtures[case.fixture_group]
      rec: dict[str, Any] = {
          "name": case.name,
          "area": case.area,
          "status": "error",
          "error": None,
          "mismatch": None,
          "compacted": compacted,
          "require_spill": case.require_spill,
          "forbid_downgrade": case.forbid_downgrade,
          "marker_fired": None,
          "result_rows": None,
          "result_digest": None,
          "exec_ms_median": None,
          "exec_ms_p90": None,
          "plan_ms_median": None,
          "q_error": None,
          "spill_bytes": 0,
          "rss_bytes": None,
          "unaccounted_rss_bytes": None,
          "pools": {},
          "peak_tracked_bytes": None,
          "downgrades": [],
          "lamb_dict_jit_batches": 0,
          "lamb_agg_batches": 0,
          "lamb_group_jit_batches": 0,
          "legacy_source_ms": 0.0,
          "compact_merge_width": None,
          "max_depth": 0,
          "skew_fallbacks": 0,
          "reclaim_calls": 0,
          "setup_unsupported": setup_unsup,
      }
      if setup_err is not None:
        rec["status"] = "unsupported" if setup_unsup else "error"
        rec["error"] = setup_err
        results.append(rec)
        continue

      case_env = env
      if case.env_overrides:
        case_env = env.copy()
        for k, v in case.env_overrides:
          case_env[k] = v

      script = _build_stress_session_script(case, warmup=warmup, runs=runs)
      rc, out, err, timed_out = fb._run_cli(
          binary, db, script, env=case_env, timeout_s=timeout_s * max(1, 1 + warmup + runs)
      )
      raw_blocks.append(f"=== {case.name} (rc={rc}) ===\n{out}")
      if timed_out:
        rec["error"] = f"timed out after {timeout_s * max(1, 1 + warmup + runs):.1f}s"
        results.append(rec)
        continue
      if rc != 0 or fb._SQL_ERR_RE.search(f"{out}\n{err}"):
        rec["error"] = f"query failed (rc={rc}): {(err or out).strip()[:500]}"
        results.append(rec)
        continue

      secs = fb.parse_session_sections(out)
      res_key = f"RES:{case.name}"
      if res_key not in secs:
        rec["error"] = f"missing result sentinel {res_key}"
        results.append(rec)
        continue
      oracle = case.build_oracle(scale)
      ver = fb.verify_case_rows(secs[res_key], oracle)
      rec["result_rows"] = ver["row_count"]
      rec["result_digest"] = ver["result_digest"]

      exec_samples: list[float] = []
      plan_samples: list[float] = []
      last_ea: dict[str, Any] | None = None
      all_dgs: list[str] = []
      missing: str | None = None
      for rep in range(warmup, warmup + runs):
        ek = f"EA:{case.name}:{rep}"
        if ek not in secs:
          missing = f"missing {ek}"
          break
        ea = parse_stress_explain(secs[ek])
        if ea["exec_ms"] is None:
          missing = f"missing Execution Time in {ek}"
          break
        exec_samples.append(ea["exec_ms"])
        if ea["plan_ms"] is not None:
          plan_samples.append(ea["plan_ms"])
        rec["spill_bytes"] = max(rec["spill_bytes"], ea["spill_bytes"])
        rec["max_depth"] = max(rec["max_depth"], ea["max_depth"])
        rec["skew_fallbacks"] = max(rec["skew_fallbacks"], ea["skew_fallbacks"])
        rec["reclaim_calls"] = max(rec["reclaim_calls"], ea["reclaim_calls"])
        rec["lamb_dict_jit_batches"] = max(rec["lamb_dict_jit_batches"], ea["lamb_dict_jit_batches"])
        rec["lamb_agg_batches"] = max(rec["lamb_agg_batches"], ea["lamb_agg_batches"])
        rec["lamb_group_jit_batches"] = max(rec["lamb_group_jit_batches"], ea["lamb_group_jit_batches"])
        rec["legacy_source_ms"] = max(rec["legacy_source_ms"], ea["legacy_source_ms"])
        if ea["compact_merge_width"] is not None:
          cur = rec["compact_merge_width"]
          rec["compact_merge_width"] = ea["compact_merge_width"] if cur is None else max(cur, ea["compact_merge_width"])
        if ea["peak_tracked_bytes"] is not None:
          rec["peak_tracked_bytes"] = max(rec["peak_tracked_bytes"] or 0, ea["peak_tracked_bytes"])
        if ea["rss_bytes"] is not None:
          rec["rss_bytes"] = max(rec["rss_bytes"] or 0, ea["rss_bytes"])
        if ea["unaccounted_rss_bytes"] is not None:
          rec["unaccounted_rss_bytes"] = max(rec["unaccounted_rss_bytes"] or 0, ea["unaccounted_rss_bytes"])
        for d in ea["downgrades"]:
          if d not in all_dgs:
            all_dgs.append(d)
        last_ea = ea

      if missing is not None or last_ea is None:
        rec["error"] = missing or "no EXPLAIN ANALYZE samples"
        results.append(rec)
        continue

      rec["exec_ms_median"] = round(statistics.median(exec_samples), 6)
      rec["exec_ms_p90"] = round(fb._percentile(exec_samples, 0.9), 6)
      rec["plan_ms_median"] = round(statistics.median(plan_samples), 6) if plan_samples else None
      rec["q_error"] = last_ea["q_error"]
      rec["pools"] = dict(last_ea["pools"])
      rec["downgrades"] = all_dgs
      if case.marker_pattern is not None or case.forbid_pattern is not None:
        fired, _, _ = fb.check_plan_marker(
            last_ea["text"], case.marker_pattern or ".", case.forbid_pattern
        )
        rec["marker_fired"] = fired
      if not ver["ok"]:
        rec["status"] = "mismatch"
        rec["mismatch"] = ver["mismatch"]
      else:
        rec["status"] = "ok"
      results.append(rec)
  finally:
    if save_raw is not None:
      save_raw.parent.mkdir(parents=True, exist_ok=True)
      save_raw.write_text("\n".join(raw_blocks), encoding="utf-8")
    shutil.rmtree(work, ignore_errors=True)

  return results


def evaluate_results(results: Sequence[dict[str, Any]]) -> tuple[list[str], dict[str, Any]]:
  failures: list[str] = []
  ok_ms: list[float] = []
  by_area: dict[str, dict[str, int]] = {}
  for r in results:
    area = str(r.get("area", "unknown"))
    bucket = by_area.setdefault(area, {"total": 0, "ok": 0, "fail": 0})
    bucket["total"] += 1
    status = r.get("status")
    name = r.get("name", "?")
    if status == "ok":
      bucket["ok"] += 1
      if fb._is_pos(r.get("exec_ms_median")):
        ok_ms.append(float(r["exec_ms_median"]))
    else:
      bucket["fail"] += 1
      failures.append(f"{name}: {status}: {r.get('mismatch') or r.get('error')}")
      continue
    if r.get("require_spill") and int(r.get("spill_bytes") or 0) <= 0:
      failures.append(f"{name}: expected spill_bytes > 0 under forced spill")
    if r.get("forbid_downgrade") and r.get("downgrades"):
      failures.append(f"{name}: unexpected downgrade(s): {r['downgrades']}")
    if r.get("marker_fired") is False:
      failures.append(f"{name}: expected plan marker did not fire")

  geo = fb._geomean(ok_ms)
  summary = {
      "total": len(results),
      "ok": sum(1 for r in results if r.get("status") == "ok"),
      "errors": sum(1 for r in results if r.get("status") == "error"),
      "mismatches": sum(1 for r in results if r.get("status") == "mismatch"),
      "unsupported": sum(1 for r in results if r.get("status") == "unsupported"),
      "exec_ms_geomean": round(geo, 4) if geo is not None else None,
      "total_spill_bytes": sum(int(r.get("spill_bytes") or 0) for r in results),
      "max_rss_bytes": max((int(r["rss_bytes"]) for r in results if r.get("rss_bytes") is not None), default=0),
      "max_unaccounted_rss_bytes": max(
          (int(r["unaccounted_rss_bytes"]) for r in results if r.get("unaccounted_rss_bytes") is not None),
          default=0,
      ),
      "downgrade_cases": [r["name"] for r in results if r.get("downgrades")],
      "by_area": by_area,
  }
  return failures, summary


def compare_reports(
    base: dict[str, Any], cand: dict[str, Any], *, max_ratio: float | None = None
) -> dict[str, Any]:
  if base.get("scale") != cand.get("scale"):
    raise ValueError(f"scale mismatch: base={base.get('scale')} cand={cand.get('scale')}")
  b_map = {c["name"]: c for c in base.get("cases", [])}
  c_map = {c["name"]: c for c in cand.get("cases", [])}
  diffs: list[str] = []
  regressions: list[str] = []
  ratios: list[float] = []
  rows: list[dict[str, Any]] = []
  for name in sorted(set(b_map) | set(c_map)):
    b = b_map.get(name)
    c = c_map.get(name)
    if b is None or c is None:
      diffs.append(f"{name}: missing in {'base' if b is None else 'cand'}")
      continue
    if b.get("status") != "ok" or c.get("status") != "ok":
      diffs.append(f"{name}: status {b.get('status')} -> {c.get('status')}")
      continue
    if b.get("result_digest") != c.get("result_digest") or b.get("result_rows") != c.get("result_rows"):
      diffs.append(f"{name}: result digest/row mismatch")
    b_ms = b.get("exec_ms_median")
    c_ms = c.get("exec_ms_median")
    ratio = (float(c_ms) / float(b_ms)) if (fb._is_pos(b_ms) and fb._is_pos(c_ms)) else None
    if ratio is not None:
      ratios.append(ratio)
      if max_ratio is not None and ratio > max_ratio:
        regressions.append(f"{name}: exec ratio {ratio:.3f}x > {max_ratio:.3f}x")
    rows.append({
        "name": name,
        "area": c.get("area"),
        "base_ms": b_ms,
        "cand_ms": c_ms,
        "ratio": round(ratio, 4) if ratio is not None else None,
        "spill_delta": int(c.get("spill_bytes") or 0) - int(b.get("spill_bytes") or 0),
        "rss_delta": int(c.get("rss_bytes") or 0) - int(b.get("rss_bytes") or 0),
    })
  geo = fb._geomean(ratios)
  return {
      "geomean_ratio": round(geo, 4) if geo is not None else None,
      "diffs": diffs,
      "regressions": regressions,
      "cases": rows,
  }


def format_markdown(report: dict[str, Any]) -> str:
  s = report["summary"]
  lines = [
      f"# Phase 6 Stress Bench (scale={report['scale']}, threads={report['threads']}, "
      f"warmup={report['warmup']}, runs={report['runs']})",
      "",
      "| Case | Area | Status | Exec (ms) | Plan (ms) | Rows | Spill (B) | "
      "RSS-trk (MiB) | DictB | AggB | Dg | Notes |",
      "| :--- | :---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |",
  ]
  for r in report["cases"]:
    unacc = (
        f"{r['unaccounted_rss_bytes'] / (1024.0 * 1024.0):.1f}"
        if r.get("unaccounted_rss_bytes") is not None
        else "n/a"
    )
    exec_s = f"{r['exec_ms_median']:.3f}" if r.get("exec_ms_median") is not None else "n/a"
    plan_s = f"{r['plan_ms_median']:.3f}" if r.get("plan_ms_median") is not None else "n/a"
    note = str(r.get("mismatch") or r.get("error") or "")[:60]
    if r.get("downgrades") and not note:
      note = ",".join(r["downgrades"][:2])
    lines.append(
        f"| {r['name']} | {r['area']} | {r['status']} | {exec_s} | {plan_s} | "
        f"{r.get('result_rows') if r.get('result_rows') is not None else 'n/a'} | "
        f"{r.get('spill_bytes', 0)} | {unacc} | {r.get('lamb_dict_jit_batches', 0)} | "
        f"{r.get('lamb_agg_batches', 0)} | {len(r.get('downgrades') or ())} | {note} |"
    )
  lines.extend([
      "",
      f"Summary: ok={s['ok']}/{s['total']} errors={s['errors']} mismatches={s['mismatches']} "
      f"unsupported={s['unsupported']} exec_geo={s['exec_ms_geomean']}ms "
      f"spill={s['total_spill_bytes']}B max_unacc={s['max_unaccounted_rss_bytes']}B",
  ])
  if report["failures"]:
    lines.append(f"\nFailures ({len(report['failures'])}):")
    lines.extend(f"- {f}" for f in report["failures"])
  return "\n".join(lines) + "\n"


def _cmd_list_cases(_: argparse.Namespace) -> int:
  for c in build_cases():
    print(f"{c.name:30s} {c.area:6s} {c.description}")
  return 0


def _cmd_run(args: argparse.Namespace) -> int:
  results = run_suite(
      Path(args.binary),
      area_filter=args.area,
      only_filter=args.only,
      scale=args.scale,
      threads=args.threads,
      warmup=args.warmup,
      runs=args.runs,
      timeout_s=args.timeout,
      compact_bin=Path(args.compact_bin) if args.compact_bin else None,
      save_raw=Path(args.save_raw) if args.save_raw else None,
  )
  failures, summary = evaluate_results(results)
  report = {
      "schema_version": 1,
      "scale": args.scale,
      "threads": args.threads,
      "warmup": args.warmup,
      "runs": args.runs,
      "summary": summary,
      "failures": failures,
      "cases": results,
  }
  if args.json:
    out = Path(args.json)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
  md = format_markdown(report)
  if args.markdown:
    out = Path(args.markdown)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(md, encoding="utf-8")
  print(md, end="")
  return 1 if (args.fail_on_error and failures) else 0


def _cmd_compare(args: argparse.Namespace) -> int:
  base = json.loads(Path(args.base).read_text(encoding="utf-8"))
  cand = json.loads(Path(args.cand).read_text(encoding="utf-8"))
  cmp_res = compare_reports(base, cand, max_ratio=args.max_ratio)
  if args.json:
    out = Path(args.json)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(cmp_res, indent=2) + "\n", encoding="utf-8")
  print(
      f"geomean_ratio={cmp_res['geomean_ratio']} diffs={len(cmp_res['diffs'])} "
      f"regressions={len(cmp_res['regressions'])}"
  )
  for msg in cmp_res["diffs"] + cmp_res["regressions"]:
    print(f"- {msg}")
  return 1 if ((args.fail_on_diff and cmp_res["diffs"]) or cmp_res["regressions"]) else 0


def build_parser() -> argparse.ArgumentParser:
  ap = argparse.ArgumentParser(description=__doc__)
  sub = ap.add_subparsers(dest="command", required=True)
  lp = sub.add_parser("list-cases", help="List the 37 Phase 6 stress cases")
  lp.set_defaults(func=_cmd_list_cases)

  rp = sub.add_parser("run", help="Run Phase 6 stress cases against tinylamb")
  rp.add_argument("--binary", "--bin", dest="binary", required=True)
  rp.add_argument("--area", default=None, help="Comma-separated areas: subq,joins,mem,dict,agg")
  rp.add_argument("--only", default=None, help="Regex matching case name or area")
  rp.add_argument("--scale", type=int, default=1)
  rp.add_argument("--threads", type=int, default=4)
  rp.add_argument("--warmup", type=int, default=1)
  rp.add_argument("--runs", type=int, default=3)
  rp.add_argument("--timeout", type=float, default=60.0)
  rp.add_argument("--compact-bin", default=None)
  rp.add_argument("--json", default=None)
  rp.add_argument("--markdown", default=None)
  rp.add_argument("--save-raw", default=None)
  rp.add_argument("--fail-on-error", action="store_true", default=True)
  rp.add_argument("--no-fail-on-error", dest="fail_on_error", action="store_false")
  rp.set_defaults(func=_cmd_run)

  cp = sub.add_parser("compare", help="Compare two p6_stress_bench JSON reports")
  cp.add_argument("--base", required=True)
  cp.add_argument("--cand", required=True)
  cp.add_argument("--max-ratio", type=float, default=None)
  cp.add_argument("--json", default=None)
  cp.add_argument("--fail-on-diff", action="store_true", default=True)
  cp.add_argument("--no-fail-on-diff", dest="fail_on_diff", action="store_false")
  cp.set_defaults(func=_cmd_compare)
  return ap


def main(argv: Sequence[str] | None = None) -> int:
  args = build_parser().parse_args(argv)
  return int(args.func(args))


if __name__ == "__main__":
  raise SystemExit(main())
