#!/usr/bin/env python3
#
# Copyright 2026 KUMAZAKI Hiroki
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
"""frontier_bench: offline Phase 4-5 synthetic benchmark suite (plan §7.3 ⑤).

Deterministic, stdlib-only harness over a built `tinylamb` CLI binary covering
all 11 Phase 4-5 frontier areas (14 cases):
  - G4 `skip_scan_q32`       (IndexSkipScan on non-leading composite index col)
  - G4 `iejoin_q46`          (IEJoin on 2-attribute 2-inequality join)
  - G4 `vector_search_pre`   (VECTOR_SEARCH HNSW CBO, 1% selective pre-filter)
  - G4 `vector_search_post`  (VECTOR_SEARCH HNSW CBO, 80% post-filter)
  - G4 `vector_search_exact` (exact ORDER BY COSINE_DISTANCE, no implicit ANN)
  - G4 `merge_forced_spill`  (MERGE INTO under forced OOC spill + 8 MiB cap)
  - G4 `async_tier_up_parity` (M12 async Tier-up vs TINYLAMB_JIT_SYNC=1 parity + cold/warm timing)
  - G5 `dhj_diamond`         (Diamond Hardened Joins, N:M diamond)
  - G5 `yannakakis_acyclic`  (Yannakakis+ 5-table acyclic chain, dangling fanout)
  - G5 `parachute_fk`        (Parachute 1-pass SIP on enforced REFERENCES FKs)
  - G5 `free_join_triangle`  (Free Join skewed-hub directed triangle)
  - G5 `free_join_4clique`   (Free Join skewed-hub oriented 6-edge 4-clique)
  - G5 `l1a_skew`            (L1a wave-boundary replan on sealed GroupAgg join)
  - G5 `mv_spjg`             (MV SPJG match + rollup + DML stale + REFRESH/DROP)

Each fixture is loaded via chunked (<16 MiB) stdin with `ANALYZE TABLE` (plus
optional TLCS compaction via `--compact-bin` for `parachute_fk`), then every
case executes in a **separate reopened** `tinylamb` process using a warm
in-session script (`SELECT` oracle check + `warmup + runs` `EXPLAIN ANALYZE`
repetitions delimited by sentinel rows) so pure `exec_ms` is measured without
per-query process startup.

Note: `marker_pattern` / `forbid_pattern` encode the expected Phase 4/5
`EXPLAIN ANALYZE` tokens and are intended to be tightened in lockstep when each
`4-C` / `5-*` slice lands. For Phase 5 (`--gate G5`), this suite covers the
6 CLI-executable families (7 cases; `mv_spjg` reopens across separate processes
to exercise WAL-replay crash-recovery durability after `INSERT` and `REFRESH`).
The 7th Phase 5 area (`5-4` `plan/distribution.cpp` planner) is gated by
`ctest` because `cloud/flock` gRPC runtime requires Thunder.
"""

from __future__ import annotations

import argparse
import dataclasses
import hashlib
import json
import math
import os
from pathlib import Path
import random
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
from typing import Any, Callable, Iterable, Iterator, Sequence

GATES = ("G4", "G5")
MAX_STDIN_CHUNK_BYTES = 8 * 1024 * 1024
INSERT_BATCH_ROWS = 500
DEFAULT_MIN_ANN_RECALL = 0.8
_ID_STRIDE = 10_000_000
_MAX_SCALE = 10_000

_EST_RE = re.compile(r"^Estimated rows:\s*rows~([0-9]+(?:\.[0-9]+)?)\s*$")
_ACT_RE = re.compile(r"^Actual Rows:\s*(\d+)\s*$")
_PLAN_MS_RE = re.compile(r"^Planning Time:\s*([0-9.eE+-]+)\s*ms\s*$")
_EXEC_MS_RE = re.compile(r"^Execution Time:\s*([0-9.eE+-]+)\s*ms\s*$")
_GRANTED_RE = re.compile(r"\bgranted=(\d+)B\b")
_SPILL_BYTES_RE = re.compile(r"\bspill_bytes=(\d+)B\b")
_SPILL_OPS_RE = re.compile(r"\bspill_ops=(\d+)\b")
_ASYNC_TIER_SUBMITS_RE = re.compile(r"\basync_tier_submits=(\d+)\b")
_PEAK_TRACKED_RE = re.compile(r"\bpeak_tracked=(\d+)B\b")
_RSS_RE = re.compile(r"\brss=(\d+)B\b")
_STAGES_KV_RE = re.compile(r"\bstages=(\d+)\b")
_STAGE_ITEM_RE = re.compile(r"\bStage\s+\d+\s*\(")
_SQL_ERR_RE = re.compile(r"^\s*(?:SQL error:|Error:|ERROR:)\s", re.M)
_UNSUPPORTED_RE = re.compile(
    r'(?:Syntax error:.*Unexpected identifier\s+"REFRESH"'
    r'|(?:MATERIALIZED VIEW|VECTOR_SEARCH|CREATE VECTOR INDEX).*'
    r'(?:unsupported|not supported|not implemented)'
    r'|unsupported feature|not implemented yet)',
    re.I,
)
_SENTINEL_BEGIN_RE = re.compile(r"__FB_(RES|EA)_BEGIN__([A-Za-z0-9_]+?)(?:__(\d+))?__")
_SENTINEL_END_RE = re.compile(r"__FB_(RES|EA)_END__([A-Za-z0-9_]+?)(?:__(\d+))?__")
_INT_ROW_RE = re.compile(r"^\[\s*(-?\d+)\s*\]$")

_VS_QUERY_LIT = "CAST('[1,0,0,0,0,0,0,0]' AS VECTOR(8))"


@dataclasses.dataclass(frozen=True)
class CaseOracle:
  """Deterministic ground truth for a single case at a given scale."""

  expected_rows: int | None = None
  expected_output: tuple[str, ...] | None = None
  ordered: bool = True
  # Approximate (ANN) oracle fields for VECTOR_SEARCH cases.
  ann_top_k: int | None = None
  ann_exact_ids: tuple[int, ...] = ()
  ann_valid_predicate: Callable[[int], bool] | None = None
  ann_min_recall: float = DEFAULT_MIN_ANN_RECALL
  # MV-specific oracle fields.
  mv_rollup_sql: str | None = None
  mv_rollup_output: tuple[str, ...] = ()
  mv_mutate_sql: str | None = None
  mv_post_mutate_output: tuple[str, ...] = ()
  mv_refresh_sql: str | None = None
  mv_drop_sql: str | None = None


@dataclasses.dataclass(frozen=True)
class CaseSpec:
  """Definition of one synthetic frontier benchmark case."""

  name: str
  family: str
  gate: str
  description: str
  fixture_group: str
  sql: str
  # Expected Phase 4/5 EXPLAIN ANALYZE firing and forbidden-fallback regexes.
  marker_pattern: str
  forbid_pattern: str | None = None
  approximate: bool = False
  needs_compact: bool = False
  is_mv_lifecycle: bool = False
  is_dml: bool = False
  verify_sql: str | None = None
  require_spill: bool = False
  env_overrides: tuple[tuple[str, str], ...] = ()
  compare_sync_env: bool = False
  build_setup: Callable[[int], Iterator[str]] = lambda _: iter(())
  build_oracle: Callable[[int], CaseOracle] = lambda _: CaseOracle()


def _iter_insert_stmts(
    table: str, rows: Iterable[str], batch_size: int = INSERT_BATCH_ROWS
) -> Iterator[str]:
  buf: list[str] = []
  for row in rows:
    buf.append(row)
    if len(buf) >= batch_size:
      yield f"INSERT INTO {table} VALUES " + ",".join(buf) + ";"
      buf.clear()
  if buf:
    yield f"INSERT INTO {table} VALUES " + ",".join(buf) + ";"


def chunk_sql_statements(
    stmts: Iterable[str], max_bytes: int = MAX_STDIN_CHUNK_BYTES
) -> Iterator[str]:
  """Group SQL statements into UTF-8 chunks strictly bounded by `max_bytes`."""
  if max_bytes <= 0:
    raise ValueError(f"max_bytes must be positive, got {max_bytes}")
  buf: list[str] = []
  used = 0
  for raw in stmts:
    line = raw.rstrip("\n") + "\n"
    sz = len(line.encode("utf-8"))
    if buf and used + sz > max_bytes:
      yield "".join(buf)
      buf.clear()
      used = 0
    buf.append(line)
    used += sz
  if buf:
    yield "".join(buf)


# ---------------------------------------------------------------------------
# Fixture & oracle builders (all deterministic, O(N) or better)
# ---------------------------------------------------------------------------


def _setup_skip_scan(scale: int) -> Iterator[str]:
  n = 20_000 * scale
  pad = "p" * 32
  yield (
      "CREATE TABLE ss_fact (id INT64 PRIMARY KEY, a INT64 NOT NULL, "
      "b INT64 NOT NULL, v INT64 NOT NULL, pad STRING NOT NULL);"
  )
  yield "CREATE INDEX idx_ss_ab ON ss_fact (a, b);"
  rows = (
      f"({i},{i % 5},{(i // 5) % 1000},{i % 97},'{pad}')" for i in range(n)
  )
  yield from _iter_insert_stmts("ss_fact", rows)
  yield "ANALYZE TABLE ss_fact;"


def _oracle_skip_scan(scale: int) -> CaseOracle:
  ids = [
      5 * (1000 * m + 42) + a
      for m in range(4 * scale)
      for a in range(5)
  ]
  return CaseOracle(
      expected_rows=len(ids),
      expected_output=tuple(f"[{i}]" for i in ids),
      ordered=True,
  )


def _setup_iejoin(scale: int) -> Iterator[str]:
  n_l = 4_000 * scale
  n_r = 400 * scale
  yield (
      "CREATE TABLE ie_left (id INT64 PRIMARY KEY, t1 INT64 NOT NULL, "
      "t2 INT64 NOT NULL, v INT64 NOT NULL);"
  )
  yield (
      "CREATE TABLE ie_right (id INT64 PRIMARY KEY, s1 INT64 NOT NULL, "
      "s2 INT64 NOT NULL, w INT64 NOT NULL);"
  )
  yield from _iter_insert_stmts(
      "ie_left",
      (f"({i},{i},{i + (i % 17)},{(i % 53) + 1})" for i in range(n_l)),
  )
  yield from _iter_insert_stmts(
      "ie_right",
      (f"({j},{j * 10},{j * 10 + 12},{(j % 37) + 1})" for j in range(n_r)),
  )
  yield "ANALYZE TABLE ie_left;"
  yield "ANALYZE TABLE ie_right;"


def _oracle_iejoin(scale: int) -> CaseOracle:
  n_l = 4_000 * scale
  n_r = 400 * scale
  cnt = 0
  total = 0
  for j in range(n_r):
    s1 = j * 10
    s2 = s1 + 12
    w = (j % 37) + 1
    for i in range(s1, min(s2 + 1, n_l)):
      if i + (i % 17) <= s2:
        cnt += 1
        total += ((i % 53) + 1) + w
  return CaseOracle(
      expected_rows=1,
      expected_output=(f"[{cnt}, {total}]",),
      ordered=True,
  )


def _generate_vs_vectors(scale: int) -> list[tuple[int, int, str, float]]:
  """Return `(id, cat, vec_literal_str, exact_cosine_dist_to_e0)` rows.

  `cos(theta)` is spaced linearly across `[0.05, 0.95]` so top-k ordering has
  no float32/float64 tie ambiguity, and distances are computed from the exact
  6-decimal serialized coordinates.
  """
  n = 1_000 * scale
  rng = random.Random(20260401)
  order = list(range(n))
  rng.shuffle(order)
  denom = max(1, n - 1)
  out: list[tuple[int, int, str, float]] = []
  for i in range(n):
    c = 0.95 - 0.90 * (order[i] / denom)
    s = math.sqrt(max(0.0, 1.0 - c * c))
    tail = [rng.uniform(-1.0, 1.0) for _ in range(7)]
    tnorm = math.sqrt(sum(x * x for x in tail))
    if tnorm == 0.0:
      tail[0] = 1.0
      tnorm = 1.0
    coords_str = [f"{c:.6f}"] + [f"{s * x / tnorm:.6f}" for x in tail]
    coords = [float(x) for x in coords_str]
    vnorm = math.sqrt(sum(x * x for x in coords))
    dist = 1.0 - (coords[0] / vnorm)
    out.append((i, i % 100, "[" + ",".join(coords_str) + "]", dist))
  return out


def _setup_vs_docs(scale: int) -> Iterator[str]:
  yield (
      "CREATE TABLE vs_docs (id INT64 PRIMARY KEY, cat INT64 NOT NULL, "
      "v VECTOR(8) NOT NULL);"
  )
  yield "CREATE INDEX idx_vs_cat ON vs_docs (cat);"
  vecs = _generate_vs_vectors(scale)
  yield from _iter_insert_stmts(
      "vs_docs",
      (f"({i},{cat},CAST('{lit}' AS VECTOR(8)))" for i, cat, lit, _ in vecs),
      batch_size=200,
  )
  yield "CREATE VECTOR INDEX idx_vs_v ON vs_docs (v);"
  yield "ANALYZE TABLE vs_docs;"


def _oracle_vs_pre(scale: int) -> CaseOracle:
  vecs = _generate_vs_vectors(scale)
  matching = sorted((d, i) for i, cat, _, d in vecs if cat == 0)
  top_k = 5
  return CaseOracle(
      ordered=True,
      ann_top_k=top_k,
      ann_exact_ids=tuple(i for _, i in matching[:top_k]),
      ann_valid_predicate=lambda row_id, n=1_000 * scale: (
          0 <= row_id < n and row_id % 100 == 0
      ),
  )


def _oracle_vs_post(scale: int) -> CaseOracle:
  vecs = _generate_vs_vectors(scale)
  matching = sorted((d, i) for i, cat, _, d in vecs if cat < 80)
  top_k = 10
  return CaseOracle(
      ordered=True,
      ann_top_k=top_k,
      ann_exact_ids=tuple(i for _, i in matching[:top_k]),
      ann_valid_predicate=lambda row_id, n=1_000 * scale: (
          0 <= row_id < n and row_id % 100 < 80
      ),
  )


def _oracle_vs_exact(scale: int) -> CaseOracle:
  vecs = _generate_vs_vectors(scale)
  top = sorted((d, i) for i, _, _, d in vecs)[:10]
  return CaseOracle(
      expected_rows=len(top),
      expected_output=tuple(f"[{i}]" for _, i in top),
      ordered=True,
  )


def _setup_dhj_diamond(scale: int) -> Iterator[str]:
  n_a = 400 * scale
  n_d = 200 * scale
  yield "CREATE TABLE dhj_a (id INT64 PRIMARY KEY, grp INT64 NOT NULL);"
  yield (
      "CREATE TABLE dhj_d (id INT64 PRIMARY KEY, flag INT64 NOT NULL, "
      "dv INT64 NOT NULL);"
  )
  yield (
      "CREATE TABLE dhj_b (id INT64 PRIMARY KEY, a_id INT64 NOT NULL, "
      "d_id INT64 NOT NULL, bv INT64 NOT NULL);"
  )
  yield (
      "CREATE TABLE dhj_c (id INT64 PRIMARY KEY, a_id INT64 NOT NULL, "
      "d_id INT64 NOT NULL, cv INT64 NOT NULL);"
  )
  yield from _iter_insert_stmts(
      "dhj_a", (f"({a},{1 if a % 20 == 0 else 0})" for a in range(n_a))
  )
  yield from _iter_insert_stmts(
      "dhj_d",
      (
          f"({d},{1 if d % 50 == 0 else 0},{(d % 19) + 1})"
          for d in range(n_d)
      ),
  )
  yield from _iter_insert_stmts(
      "dhj_b",
      (
          f"({a * 16 + r},{a},{(a + (r % 2)) % n_d},{(a + r) % 31})"
          for a in range(n_a)
          for r in range(16)
      ),
  )
  yield from _iter_insert_stmts(
      "dhj_c",
      (
          f"({a * 16 + r},{a},{(a + (r % 2)) % n_d},{(a * 3 + r) % 29})"
          for a in range(n_a)
          for r in range(16)
      ),
  )
  for tbl in ("dhj_a", "dhj_b", "dhj_c", "dhj_d"):
    yield f"ANALYZE TABLE {tbl};"


def _oracle_dhj_diamond(scale: int) -> CaseOracle:
  n_a = 400 * scale
  n_d = 200 * scale
  cnt = 0
  total = 0
  for a in range(0, n_a, 20):
    for p in (0, 1):
      d = (a + p) % n_d
      if d % 50 != 0:
        continue
      sb = sum((a + r) % 31 for r in range(p, 16, 2))
      sc = sum((a * 3 + r) % 29 for r in range(p, 16, 2))
      dv = (d % 19) + 1
      cnt += 64
      total += 8 * sb + 8 * sc + 64 * dv
  return CaseOracle(
      expected_rows=1,
      expected_output=(f"[{cnt}, {total}]",),
      ordered=True,
  )


def _setup_yannakakis(scale: int) -> Iterator[str]:
  n_k = 400 * scale
  d = _ID_STRIDE
  yield (
      "CREATE TABLE y1 (id INT64 PRIMARY KEY, k1 INT64 NOT NULL, "
      "tag INT64 NOT NULL, v INT64 NOT NULL);"
  )
  yield (
      "CREATE TABLE y2 (id INT64 PRIMARY KEY, k1 INT64 NOT NULL, "
      "k2 INT64 NOT NULL, v INT64 NOT NULL);"
  )
  yield (
      "CREATE TABLE y3 (id INT64 PRIMARY KEY, k2 INT64 NOT NULL, "
      "k3 INT64 NOT NULL, v INT64 NOT NULL);"
  )
  yield (
      "CREATE TABLE y4 (id INT64 PRIMARY KEY, k3 INT64 NOT NULL, "
      "k4 INT64 NOT NULL, v INT64 NOT NULL);"
  )
  yield (
      "CREATE TABLE y5 (id INT64 PRIMARY KEY, k4 INT64 NOT NULL, "
      "tag INT64 NOT NULL, v INT64 NOT NULL);"
  )
  yield from _iter_insert_stmts(
      "y1",
      (
          f"({i},{i},{1 if i < 100 * scale else 0},{(i % 11) + 1})"
          for i in range(n_k)
      ),
  )
  yield from _iter_insert_stmts(
      "y2",
      (
          f"({i * 4 + r},{i},{d + i},{(i + r) % 13})"
          for i in range(n_k)
          for r in range(4)
      ),
  )
  yield from _iter_insert_stmts(
      "y3",
      (
          f"({i * 4 + r},{d + i},{2 * d + i},{(i + 2 * r) % 17})"
          for i in range(n_k)
          for r in range(4)
      ),
  )
  yield from _iter_insert_stmts(
      "y4",
      (
          f"({i * 4 + r},{2 * d + i},{3 * d + i},{(i + 3 * r) % 19})"
          for i in range(n_k)
          for r in range(4)
      ),
  )
  yield from _iter_insert_stmts(
      "y5",
      (
          f"({i},{3 * d + i},"
          f"{1 if 98 * scale <= i < 198 * scale else 0},{(i % 23) + 1})"
          for i in range(n_k)
      ),
  )
  for tbl in ("y1", "y2", "y3", "y4", "y5"):
    yield f"ANALYZE TABLE {tbl};"


def _oracle_yannakakis(scale: int) -> CaseOracle:
  cnt = 0
  total = 0
  for i in range(98 * scale, 100 * scale):
    v1 = (i % 11) + 1
    v5 = (i % 23) + 1
    s2 = sum((i + r) % 13 for r in range(4))
    s3 = sum((i + 2 * r) % 17 for r in range(4))
    s4 = sum((i + 3 * r) % 19 for r in range(4))
    cnt += 64
    total += 64 * (v1 + v5) + 16 * (s2 + s3 + s4)
  return CaseOracle(
      expected_rows=1,
      expected_output=(f"[{cnt}, {total}]",),
      ordered=True,
  )


def _setup_parachute_fk(scale: int) -> Iterator[str]:
  n_d = 200 * scale
  n_f = 10_000 * scale
  yield (
      "CREATE TABLE pf_d1 (id INT64 PRIMARY KEY, r1 INT64 NOT NULL, "
      "v1 INT64 NOT NULL);"
  )
  yield (
      "CREATE TABLE pf_d2 (id INT64 PRIMARY KEY, r2 INT64 NOT NULL, "
      "v2 INT64 NOT NULL);"
  )
  yield (
      "CREATE TABLE pf_fact (id INT64 PRIMARY KEY, "
      "d1_id INT64 NOT NULL REFERENCES pf_d1(id), "
      "d2_id INT64 NOT NULL REFERENCES pf_d2(id), "
      "amt INT64 NOT NULL);"
  )
  yield from _iter_insert_stmts(
      "pf_d1", (f"({i},{i % 20},{(i % 17) + 1})" for i in range(n_d))
  )
  yield from _iter_insert_stmts(
      "pf_d2", (f"({i},{i % 20},{(i % 23) + 1})" for i in range(n_d))
  )
  yield from _iter_insert_stmts(
      "pf_fact",
      (
          f"({i},{(i * 7) % n_d},{(i * 11 + i // 20) % n_d},{(i % 97) + 1})"
          for i in range(n_f)
      ),
  )
  for tbl in ("pf_d1", "pf_d2", "pf_fact"):
    yield f"ANALYZE TABLE {tbl};"


def _oracle_parachute_fk(scale: int) -> CaseOracle:
  n_d = 200 * scale
  n_f = 10_000 * scale
  cnt = 0
  total = 0
  for i in range(0, n_f, 400):
    d1 = (i * 7) % n_d
    d2 = (i * 11 + i // 20) % n_d
    cnt += 1
    total += ((i % 97) + 1) + ((d1 % 17) + 1) + ((d2 % 23) + 1)
  return CaseOracle(
      expected_rows=1,
      expected_output=(f"[{cnt}, {total}]",),
      ordered=True,
  )


def _iter_triangle_edges(scale: int) -> Iterator[tuple[int, int, int]]:
  b = _ID_STRIDE
  h = 200 * scale
  t = 100 * scale
  k = 10 * scale
  for i in range(h):
    yield (b + i, 0, 1)
    yield (0, 2 * b + i, 1)
  for i in range(t):
    u, v, w = 3 * i + 1, 3 * i + 2, 3 * i + 3
    yield (u, v, (i % 7) + 1)
    yield (v, w, (i % 11) + 1)
    yield (w, u, (i % 13) + 1)
  for i in range(k):
    u, v = 3 * b + 2 * i, 3 * b + 2 * i + 1
    yield (0, u, (i % 5) + 1)
    yield (u, v, (i % 7) + 1)
    yield (v, 0, (i % 9) + 1)


def _setup_free_join_triangle(scale: int) -> Iterator[str]:
  yield (
      "CREATE TABLE fj_edge (id INT64 PRIMARY KEY, src INT64 NOT NULL, "
      "dst INT64 NOT NULL, w INT64 NOT NULL);"
  )
  yield from _iter_insert_stmts(
      "fj_edge",
      (
          f"({eid},{s},{d},{w})"
          for eid, (s, d, w) in enumerate(_iter_triangle_edges(scale))
      ),
  )
  yield "ANALYZE TABLE fj_edge;"


def _oracle_free_join_triangle(scale: int) -> CaseOracle:
  t = 100 * scale
  k = 10 * scale
  cnt = 3 * (t + k)
  total = 0
  for i in range(t):
    total += 3 * (((i % 7) + 1) + ((i % 11) + 1) + ((i % 13) + 1))
  for i in range(k):
    total += 3 * (((i % 5) + 1) + ((i % 7) + 1) + ((i % 9) + 1))
  return CaseOracle(
      expected_rows=1,
      expected_output=(f"[{cnt}, {total}]",),
      ordered=True,
  )


def _iter_4clique_edges(scale: int) -> Iterator[tuple[int, int, int]]:
  b = _ID_STRIDE
  c = 40 * scale
  h = 60 * scale
  k = 5 * scale
  for i in range(c):
    vs = (4 * i + 1, 4 * i + 2, 4 * i + 3, 4 * i + 4)
    for a in range(4):
      for d in range(a + 1, 4):
        yield (vs[a], vs[d], ((i + a + d) % 11) + 1)
  for i in range(h):
    yield (0, b + i, 1)
    yield (b + i, 2 * b + i, 1)
  for i in range(k):
    vs = (0, 3 * b + 3 * i, 3 * b + 3 * i + 1, 3 * b + 3 * i + 2)
    for a in range(4):
      for d in range(a + 1, 4):
        yield (vs[a], vs[d], ((i + a * 2 + d) % 13) + 1)


def _setup_free_join_4clique(scale: int) -> Iterator[str]:
  yield (
      "CREATE TABLE fc_edge (id INT64 PRIMARY KEY, src INT64 NOT NULL, "
      "dst INT64 NOT NULL, w INT64 NOT NULL);"
  )
  yield from _iter_insert_stmts(
      "fc_edge",
      (
          f"({eid},{s},{d},{w})"
          for eid, (s, d, w) in enumerate(_iter_4clique_edges(scale))
      ),
  )
  yield "ANALYZE TABLE fc_edge;"


def _oracle_free_join_4clique(scale: int) -> CaseOracle:
  c = 40 * scale
  k = 5 * scale
  total = 0
  for i in range(c):
    for a in range(4):
      for d in range(a + 1, 4):
        total += ((i + a + d) % 11) + 1
  for i in range(k):
    for a in range(4):
      for d in range(a + 1, 4):
        total += ((i + a * 2 + d) % 13) + 1
  return CaseOracle(
      expected_rows=1,
      expected_output=(f"[{c + k}, {total}]",),
      ordered=True,
  )


def _setup_l1a_skew(scale: int) -> Iterator[str]:
  # Correlated 2-column join (k2 == k1) fools independence-based CE: on scale=1,
  # ls (l1_a JOIN l1_b GROUP BY k) estimates 800 rows vs 4,000 actual (q-error=5,
  # inner join q-error=10), picking ls as build side over rs (1,000 est/actual).
  n_a = 4_000 * scale
  n_b = 200 * scale
  n_r = 2_000 * scale
  ndv = 100
  yield (
      "CREATE TABLE l1_a (id INT64 PRIMARY KEY, k INT64 NOT NULL, "
      "k1 INT64 NOT NULL, k2 INT64 NOT NULL, v INT64 NOT NULL);"
  )
  yield (
      "CREATE TABLE l1_b (id INT64 PRIMARY KEY, k1 INT64 NOT NULL, "
      "k2 INT64 NOT NULL);"
  )
  yield (
      "CREATE TABLE l1_right (id INT64 PRIMARY KEY, k INT64 NOT NULL, "
      "r_flag INT64 NOT NULL, w INT64 NOT NULL);"
  )
  yield from _iter_insert_stmts(
      "l1_a",
      (f"({i},{i},{i % ndv},{i % ndv},{(i % 41) + 1})" for i in range(n_a)),
  )
  yield from _iter_insert_stmts(
      "l1_b",
      (f"({j},{j % ndv},{j % ndv})" for j in range(n_b)),
  )
  yield from _iter_insert_stmts(
      "l1_right",
      (
          f"({j},{j},{1 if j % 2 == 0 else 0},{(j % 29) + 1})"
          for j in range(n_r)
      ),
  )
  yield "ANALYZE TABLE l1_a;"
  yield "ANALYZE TABLE l1_b;"
  yield "ANALYZE TABLE l1_right;"


def _oracle_l1a_skew(scale: int) -> CaseOracle:
  cnt = 1_000 * scale
  mult = 2 * scale
  total = 0
  for m in range(cnt):
    k = 2 * m
    total += mult * ((k % 41) + 1) + ((k % 29) + 1)
  return CaseOracle(
      expected_rows=1,
      expected_output=(f"[{cnt}, {total}]",),
      ordered=True,
  )


def _setup_mv_spjg(scale: int) -> Iterator[str]:
  n_f = 4_000 * scale
  yield "CREATE TABLE mv_dim (id INT64 PRIMARY KEY, region INT64 NOT NULL);"
  yield (
      "CREATE TABLE mv_fact (id INT64 PRIMARY KEY, d_id INT64 NOT NULL, "
      "cat INT64 NOT NULL, amt INT64 NOT NULL);"
  )
  yield from _iter_insert_stmts(
      "mv_dim", (f"({i},{i % 4})" for i in range(20))
  )
  yield from _iter_insert_stmts(
      "mv_fact",
      (f"({i},{i % 20},{i % 5},{(i % 50) + 1})" for i in range(n_f)),
  )
  yield "ANALYZE TABLE mv_dim;"
  yield "ANALYZE TABLE mv_fact;"
  yield (
      "CREATE MATERIALIZED VIEW mv_sales AS "
      "SELECT d.region, f.cat, SUM(f.amt) AS total_amt, COUNT(*) AS cnt "
      "FROM mv_fact f JOIN mv_dim d ON f.d_id = d.id "
      "GROUP BY d.region, f.cat;"
  )


def _oracle_mv_spjg(scale: int) -> CaseOracle:
  n_f = 4_000 * scale
  sums: dict[tuple[int, int], int] = {}
  cnts: dict[tuple[int, int], int] = {}
  for i in range(n_f):
    region = i % 4
    if region < 1:
      continue
    key = (region, i % 5)
    sums[key] = sums.get(key, 0) + (i % 50) + 1
    cnts[key] = cnts.get(key, 0) + 1

  def _fmt(s_map: dict[tuple[int, int], int], c_map: dict[tuple[int, int], int]) -> tuple[str, ...]:
    return tuple(
        f"[{r}, {c}, {s_map[(r, c)]}, {c_map[(r, c)]}]"
        for r, c in sorted(s_map)
    )

  base_out = _fmt(sums, cnts)
  rollup_out = tuple(
      f"[{r}, {sum(sums[(r, c)] for c in range(5))}, "
      f"{sum(cnts[(r, c)] for c in range(5))}]"
      for r in (1, 2, 3)
  )
  post_sums = dict(sums)
  post_cnts = dict(cnts)
  post_sums[(1, 0)] += 10_000
  post_cnts[(1, 0)] += 1
  return CaseOracle(
      expected_rows=len(base_out),
      expected_output=base_out,
      ordered=True,
      mv_rollup_sql=(
          "SELECT d.region, SUM(f.amt) AS total_amt, COUNT(*) AS cnt "
          "FROM mv_fact f JOIN mv_dim d ON f.d_id = d.id "
          "WHERE d.region >= 1 GROUP BY d.region ORDER BY d.region"
      ),
      mv_rollup_output=rollup_out,
      mv_mutate_sql=f"INSERT INTO mv_fact VALUES ({n_f}, 1, 0, 10000);",
      mv_post_mutate_output=_fmt(post_sums, post_cnts),
      mv_refresh_sql="REFRESH MATERIALIZED VIEW mv_sales;",
      mv_drop_sql="DROP MATERIALIZED VIEW mv_sales;",
  )


def _setup_merge_forced_spill(scale: int) -> Iterator[str]:
  n = 2_000 * scale
  tgt_pad = "t" * 256
  src_pad = "s" * 256
  yield (
      "CREATE TABLE mg_tgt (id INT64 PRIMARY KEY, k INT64 NOT NULL, "
      "v INT64 NOT NULL, pad STRING NOT NULL);"
  )
  yield (
      "CREATE TABLE mg_src (id INT64 PRIMARY KEY, k INT64 NOT NULL, "
      "nv INT64 NOT NULL, pad STRING NOT NULL);"
  )
  yield from _iter_insert_stmts(
      "mg_tgt",
      (f"({i},{i},{(i % 100) + 1},'{tgt_pad}')" for i in range(n)),
      batch_size=200,
  )
  yield from _iter_insert_stmts(
      "mg_src",
      (f"({n + j},{j + n // 2},{(j % 50) + 1000},'{src_pad}')" for j in range(n)),
      batch_size=200,
  )
  yield "ANALYZE TABLE mg_tgt;"
  yield "ANALYZE TABLE mg_src;"


def _oracle_merge_forced_spill(scale: int) -> CaseOracle:
  n = 2_000 * scale
  half = n // 2
  kept_sum = sum((i % 100) + 1 for i in range(half))
  src_sum = sum((j % 50) + 1000 for j in range(n))
  return CaseOracle(
      expected_rows=1,
      expected_output=(f"[{n + half}, {kept_sum + src_sum}]",),
      ordered=True,
  )


def _setup_async_tier_up(scale: int) -> Iterator[str]:
  n = 20_000 * scale
  yield (
      "CREATE TABLE at_fact (id INT64 PRIMARY KEY, a INT64 NOT NULL, "
      "b INT64 NOT NULL, v INT64 NOT NULL);"
  )
  yield from _iter_insert_stmts(
      "at_fact",
      (f"({i},{i % 100},{(i * 7) % 100},{(i % 41) + 1})" for i in range(n)),
  )
  yield "ANALYZE TABLE at_fact;"


def _oracle_async_tier_up(scale: int) -> CaseOracle:
  n = 20_000 * scale
  cnt = 0
  s1 = 0
  s2 = 0
  for i in range(n):
    a = i % 100
    b = (i * 7) % 100
    if a + b < 100:
      continue
    v = (i % 41) + 1
    cnt += 1
    s1 += a * 3 + b * 7 + v
    if a % 5 == 0:
      s2 += v
  return CaseOracle(
      expected_rows=1,
      expected_output=(f"[{cnt}, {s1}, {s2}]",),
      ordered=True,
  )


def build_cases() -> tuple[CaseSpec, ...]:
  """Return the canonical 14-case Phase 4-5 frontier benchmark catalog."""
  return (
      CaseSpec(
          name="skip_scan_q32",
          family="IndexSkipScan",
          gate="G4",
          description="Q32-scale non-leading composite index (a, b) lookup (NDV(a)=5, b=42)",
          fixture_group="skip_scan_q32",
          sql="SELECT id FROM ss_fact WHERE b = 42 ORDER BY id",
          marker_pattern=r"\b(?:IndexSkipScan|SkipScan)\b",
          forbid_pattern=r"\bFullScan:\s*ss_fact\b",
          build_setup=_setup_skip_scan,
          build_oracle=_oracle_skip_scan,
      ),
      CaseSpec(
          name="iejoin_q46",
          family="IEJoin",
          gate="G4",
          description="Q46-scale 2-attribute 2-inequality join (t1 >= s1 AND t2 <= s2)",
          fixture_group="iejoin_q46",
          sql=(
              "SELECT COUNT(*), COALESCE(SUM(l.v + r.w), 0) "
              "FROM ie_left l JOIN ie_right r ON l.t1 >= r.s1 AND l.t2 <= r.s2"
          ),
          marker_pattern=r"\b(?:IEJoin|InequalityJoin)\b",
          forbid_pattern=r"\bBatchNestedLoopJoin\b",
          build_setup=_setup_iejoin,
          build_oracle=_oracle_iejoin,
      ),
      CaseSpec(
          name="vector_search_pre",
          family="VECTOR_SEARCH",
          gate="G4",
          description="VECTOR_SEARCH HNSW CBO with 1% selective predicate (pre-filter/exact)",
          fixture_group="vs_docs",
          sql=(
              f"SELECT id FROM VECTOR_SEARCH(TABLE vs_docs, 'v', {_VS_QUERY_LIT}, "
              "top_k => 5) WHERE cat = 0 ORDER BY distance ASC, id ASC"
          ),
          marker_pattern=(
              r"(?i)\b(?:pre[_-]?filter|filter_mode=pre|strategy=(?:pre|exact)"
              r"|vector_exact|exact_scan|approx=false)\b"
          ),
          approximate=True,
          build_setup=_setup_vs_docs,
          build_oracle=_oracle_vs_pre,
      ),
      CaseSpec(
          name="vector_search_post",
          family="VECTOR_SEARCH",
          gate="G4",
          description="VECTOR_SEARCH HNSW CBO with 80% unselective predicate (post-filter)",
          fixture_group="vs_docs",
          sql=(
              f"SELECT id FROM VECTOR_SEARCH(TABLE vs_docs, 'v', {_VS_QUERY_LIT}, "
              "top_k => 10) WHERE cat < 80 ORDER BY distance ASC, id ASC"
          ),
          marker_pattern=(
              r"(?i)\b(?:post[_-]?filter|filter_mode=post|strategy=post|hnsw_post)\b"
          ),
          approximate=True,
          build_setup=_setup_vs_docs,
          build_oracle=_oracle_vs_post,
      ),
      CaseSpec(
          name="vector_search_exact",
          family="VECTOR_SEARCH",
          gate="G4",
          description="Exact ORDER BY COSINE_DISTANCE LIMIT 10 (no implicit ANN substitution)",
          fixture_group="vs_docs",
          sql=(
              f"SELECT id FROM vs_docs ORDER BY COSINE_DISTANCE(v, {_VS_QUERY_LIT}) "
              "ASC, id ASC LIMIT 10"
          ),
          marker_pattern=r"\b(?:TopN|Sort)\b",
          forbid_pattern=r"\b(?:VectorIndexScan|HnswScan|approx=true)\b",
          build_setup=_setup_vs_docs,
          build_oracle=_oracle_vs_exact,
      ),
      CaseSpec(
          name="merge_forced_spill",
          family="MERGE",
          gate="G4",
          description="MERGE INTO (matched UPDATE + unmatched INSERT) under forced OOC spill",
          fixture_group="merge_spill",
          sql=(
              "MERGE INTO mg_tgt t USING mg_src s ON t.k = s.k "
              "WHEN MATCHED THEN UPDATE SET v = s.nv "
              "WHEN NOT MATCHED THEN INSERT (id, k, v, pad) "
              "VALUES (s.id, s.k, s.nv, s.pad)"
          ),
          verify_sql="SELECT COUNT(*), SUM(v) FROM mg_tgt",
          marker_pattern=r"\bMerge\b",
          is_dml=True,
          require_spill=True,
          env_overrides=(
              ("TINYLAMB_ALWAYS_SPILL", "1"),
              ("TINYLAMB_QUERY_MEMORY_BYTES", str(8 * 1024 * 1024)),
          ),
          build_setup=_setup_merge_forced_spill,
          build_oracle=_oracle_merge_forced_spill,
      ),
      CaseSpec(
          name="async_tier_up_parity",
          family="M12AsyncTierUp",
          gate="G4",
          description="M12 async Tier-up vs TINYLAMB_JIT_SYNC=1 parity and cold/warm latency",
          fixture_group="async_tier_up",
          sql=(
              "SELECT COUNT(*), SUM(a * 3 + b * 7 + v), "
              "SUM(CASE WHEN MOD(a, 5) = 0 THEN v ELSE 0 END) "
              "FROM at_fact WHERE a + b >= 100"
          ),
          marker_pattern=(
              r"(?i)(?:lamb_(?:agg_fused|for_jit|fused_jit|stage|dict_jit"
              r"|rle_jit|select_jit|project_jit|group_jit)_batches"
              r"|llvm_stages|jit_compiles)=[1-9]\d*|async_tier"
          ),
          compare_sync_env=True,
          build_setup=_setup_async_tier_up,
          build_oracle=_oracle_async_tier_up,
      ),
      CaseSpec(
          name="dhj_diamond",
          family="DHJ",
          gate="G5",
          description="N:M diamond join (a -> b [1:16], a -> c [1:16], b & c -> d, selective a & d)",
          fixture_group="dhj_diamond",
          sql=(
              "SELECT COUNT(*), COALESCE(SUM(b.bv + c.cv + d.dv), 0) "
              "FROM dhj_a a "
              "JOIN dhj_b b ON b.a_id = a.id "
              "JOIN dhj_c c ON c.a_id = a.id "
              "JOIN dhj_d d ON d.id = b.d_id AND d.id = c.d_id "
              "WHERE a.grp = 1 AND d.flag = 1"
          ),
          marker_pattern=(
              r"(?i)\b(?:DiamondHardened|DHJ|domain\.expand|HighRepeat"
              r"|LookupExpand|DeferredExpand)\b"
          ),
          build_setup=_setup_dhj_diamond,
          build_oracle=_oracle_dhj_diamond,
      ),
      CaseSpec(
          name="yannakakis_acyclic",
          family="Yannakakis+",
          gate="G5",
          description="5-table acyclic chain with 4x middle fanout and narrow endpoint overlap",
          fixture_group="yannakakis_acyclic",
          sql=(
              "SELECT COUNT(*), COALESCE(SUM(y1.v + y2.v + y3.v + y4.v + y5.v), 0) "
              "FROM y1 "
              "JOIN y2 ON y1.k1 = y2.k1 "
              "JOIN y3 ON y2.k2 = y3.k2 "
              "JOIN y4 ON y3.k3 = y4.k3 "
              "JOIN y5 ON y4.k4 = y5.k4 "
              "WHERE y1.tag = 1 AND y5.tag = 1"
          ),
          marker_pattern=r"(?i)\b(?:Yannakakis|FullReducer|full_reducer|exact_reducer)\b",
          build_setup=_setup_yannakakis,
          build_oracle=_oracle_yannakakis,
      ),
      CaseSpec(
          name="parachute_fk",
          family="Parachute",
          gate="G5",
          description="Fact table with 2 enforced REFERENCES FKs and selective dim filters",
          fixture_group="parachute_fk",
          sql=(
              "SELECT COUNT(*), COALESCE(SUM(f.amt + d1.v1 + d2.v2), 0) "
              "FROM pf_fact f "
              "JOIN pf_d1 d1 ON f.d1_id = d1.id "
              "JOIN pf_d2 d2 ON f.d2_id = d2.id "
              "WHERE d1.r1 = 0 AND d2.r2 = 0"
          ),
          marker_pattern=r"(?i)\b(?:Parachute|fk_fingerprint|sip_1pass)\b",
          needs_compact=True,
          build_setup=_setup_parachute_fk,
          build_oracle=_oracle_parachute_fk,
      ),
      CaseSpec(
          name="free_join_triangle",
          family="FreeJoin",
          gate="G5",
          description="Skewed-hub directed 3-cycle join (O(h^2) dead binary 2-paths)",
          fixture_group="free_join_triangle",
          sql=(
              "SELECT COUNT(*), COALESCE(SUM(e1.w + e2.w + e3.w), 0) "
              "FROM fj_edge e1 "
              "JOIN fj_edge e2 ON e1.dst = e2.src "
              "JOIN fj_edge e3 ON e2.dst = e3.src AND e3.dst = e1.src"
          ),
          marker_pattern=r"(?i)\b(?:FreeJoin|free_join|WcoJoin|TrieJoin)\b",
          build_setup=_setup_free_join_triangle,
          build_oracle=_oracle_free_join_triangle,
      ),
      CaseSpec(
          name="free_join_4clique",
          family="FreeJoin",
          gate="G5",
          description="Skewed-hub oriented 6-edge 4-clique cyclic join",
          fixture_group="free_join_4clique",
          sql=(
              "SELECT COUNT(*), COALESCE(SUM(e12.w + e13.w + e14.w + e23.w + e24.w + e34.w), 0) "
              "FROM fc_edge e12 "
              "JOIN fc_edge e13 ON e12.src = e13.src "
              "JOIN fc_edge e14 ON e12.src = e14.src "
              "JOIN fc_edge e23 ON e12.dst = e23.src AND e13.dst = e23.dst "
              "JOIN fc_edge e24 ON e12.dst = e24.src AND e14.dst = e24.dst "
              "JOIN fc_edge e34 ON e13.dst = e34.src AND e14.dst = e34.dst"
          ),
          marker_pattern=r"(?i)\b(?:FreeJoin|free_join|WcoJoin|TrieJoin)\b",
          build_setup=_setup_free_join_4clique,
          build_oracle=_oracle_free_join_4clique,
      ),
      CaseSpec(
          name="l1a_skew",
          family="L1a",
          gate="G5",
          description="Correlated 2-column join CE mis-estimate across sealed GroupAgg join",
          fixture_group="l1a_skew",
          sql=(
              "SELECT COUNT(*), COALESCE(SUM(ls.sv + rs.sw), 0) "
              "FROM ("
              "  SELECT a.k, SUM(a.v) AS sv FROM l1_a a "
              "  JOIN l1_b b ON a.k1 = b.k1 AND a.k2 = b.k2 GROUP BY a.k"
              ") ls "
              "JOIN ("
              "  SELECT k, SUM(w) AS sw FROM l1_right "
              "  WHERE r_flag = 1 GROUP BY k"
              ") rs ON ls.k = rs.k"
          ),
          marker_pattern=(
              r"(?i)\b(?:ExecutionPlanVersion|l1a|replan(?:ned|s)?"
              r"|adaptive_reopt|plan_version=[2-9]\d*)\b"
          ),
          build_setup=_setup_l1a_skew,
          build_oracle=_oracle_l1a_skew,
      ),
      CaseSpec(
          name="mv_spjg",
          family="MV",
          gate="G5",
          description="SPJG materialized view match + rollup + DML stale invalidation + REFRESH",
          fixture_group="mv_spjg",
          sql=(
              "SELECT d.region, f.cat, SUM(f.amt) AS total_amt, COUNT(*) AS cnt "
              "FROM mv_fact f JOIN mv_dim d ON f.d_id = d.id "
              "WHERE d.region >= 1 "
              "GROUP BY d.region, f.cat ORDER BY d.region, f.cat"
          ),
          marker_pattern=r"\bmv_sales\b",
          forbid_pattern=r"\b(?:FullScan|IndexScan):\s*mv_fact\b",
          is_mv_lifecycle=True,
          build_setup=_setup_mv_spjg,
          build_oracle=_oracle_mv_spjg,
      ),
  )


# ---------------------------------------------------------------------------
# CLI session formatting & parsing
# ---------------------------------------------------------------------------


def unwrap_cli_line(line: str) -> str:
  s = line.rstrip("\r\n")
  if len(s) >= 2 and s.startswith("[") and s.endswith("]"):
    s = s[1:-1]
    if len(s) >= 2 and s.startswith('"') and s.endswith('"'):
      s = s[1:-1].replace('\\"', '"').replace("\\\\", "\\")
  return s


def compute_q_error(est: float, act: float) -> float:
  e = max(est, 1.0)
  a = max(act, 1.0)
  return max(e / a, a / e)


def _percentile(values: Sequence[float], pct: float) -> float:
  ordered = sorted(values)
  if len(ordered) == 1:
    return ordered[0]
  pos = (len(ordered) - 1) * pct
  lo = int(math.floor(pos))
  hi = int(math.ceil(pos))
  if lo == hi:
    return ordered[lo]
  frac = pos - lo
  return ordered[lo] * (1.0 - frac) + ordered[hi] * frac


def _geomean(values: Sequence[float]) -> float | None:
  if not values or any(v <= 0.0 for v in values):
    return None
  return math.exp(sum(math.log(v) for v in values) / len(values))


def _is_pos(val: Any) -> bool:
  return isinstance(val, (int, float)) and math.isfinite(val) and val > 0.0


def compute_result_digest(rows: Sequence[str], *, ordered: bool) -> str:
  norm = [r.strip() for r in rows]
  if not ordered:
    norm.sort()
  payload = "\n".join(norm).encode("utf-8")
  return hashlib.sha256(payload).hexdigest()


def build_session_script(
    name: str,
    sql: str,
    *,
    warmup: int,
    runs: int,
    include_result: bool = True,
    result_last: bool = False,
) -> str:
  """Build a single read-only warm-session script with sentinel markers."""
  stmt = sql.strip().rstrip(";")
  lines = ["BEGIN READ ONLY;"]
  res_block = [
      f"SELECT '__FB_RES_BEGIN__{name}__';",
      f"{stmt};",
      f"SELECT '__FB_RES_END__{name}__';",
  ]
  if include_result and not result_last:
    lines.extend(res_block)
  for rep in range(warmup + runs):
    lines.append(f"SELECT '__FB_EA_BEGIN__{name}__{rep}__';")
    lines.append(f"EXPLAIN ANALYZE {stmt};")
    lines.append(f"SELECT '__FB_EA_END__{name}__{rep}__';")
  if include_result and result_last:
    lines.extend(res_block)
  lines.append("COMMIT;")
  return "\n".join(lines) + "\n"


def _copy_db_files(src_db: Path, dst_db: Path) -> None:
  """Copy all sidecar files belonging to `src_db` (exact name or `<name>.*`)."""
  prefix = f"{src_db.name}."
  dst_db.parent.mkdir(parents=True, exist_ok=True)
  for entry in src_db.parent.iterdir():
    if entry.name == src_db.name or entry.name.startswith(prefix):
      suffix = entry.name[len(src_db.name) :]
      target = dst_db.parent / f"{dst_db.name}{suffix}"
      if entry.is_dir():
        shutil.copytree(entry, target)
      else:
        shutil.copy2(entry, target)


def _run_dml_case_sessions(
    binary: Path,
    src_db: Path,
    work_dir: Path,
    case: CaseSpec,
    *,
    env: dict[str, str],
    warmup: int,
    runs: int,
    timeout_s: float,
) -> tuple[int, str, str, bool]:
  """Run DML verification and each EXPLAIN ANALYZE rep on a fresh DB copy.

  `main.cpp` clears `pending_output` on `ROLLBACK`, so cloning the fixture DB
  per autocommit invocation preserves identical base state while returning rows.
  """
  assert case.verify_sql is not None
  stmt = case.sql.strip().rstrip(";")
  vstmt = case.verify_sql.strip().rstrip(";")
  steps: list[tuple[str, str]] = [
      (
          "res",
          "\n".join([
              f"{stmt};",
              f"SELECT '__FB_RES_BEGIN__{case.name}__';",
              f"{vstmt};",
              f"SELECT '__FB_RES_END__{case.name}__';",
          ])
          + "\n",
      ),
  ]
  for rep in range(warmup + runs):
    steps.append((
        f"rep{rep}",
        "\n".join([
            f"SELECT '__FB_EA_BEGIN__{case.name}__{rep}__';",
            f"EXPLAIN ANALYZE {stmt};",
            f"SELECT '__FB_EA_END__{case.name}__{rep}__';",
        ])
        + "\n",
    ))

  outs: list[str] = []
  errs: list[str] = []
  for tag, script in steps:
    step_dir = work_dir / f"dml_{case.name}_{tag}"
    dst_db = step_dir / src_db.name
    _copy_db_files(src_db, dst_db)
    try:
      rc, out, err, timed_out = _run_cli(
          binary,
          dst_db,
          script,
          env=env,
          timeout_s=timeout_s,
      )
      outs.append(out)
      if err:
        errs.append(err)
      if timed_out or rc != 0 or _SQL_ERR_RE.search(f"{out}\n{err}"):
        return rc, "\n".join(outs), "\n".join(errs), timed_out
    finally:
      shutil.rmtree(step_dir, ignore_errors=True)
  return 0, "\n".join(outs), "\n".join(errs), False


def parse_session_sections(stdout: str) -> dict[str, list[str]]:
  """Extract sentinel-delimited `RES:<name>` and `EA:<name>:<rep>` blocks."""
  sections: dict[str, list[str]] = {}
  active_key: str | None = None
  for raw in stdout.splitlines():
    if (mb := _SENTINEL_BEGIN_RE.search(raw)):
      kind, name, rep = mb.group(1), mb.group(2), mb.group(3)
      active_key = f"{kind}:{name}" if rep is None else f"{kind}:{name}:{rep}"
      sections[active_key] = []
      continue
    if (me := _SENTINEL_END_RE.search(raw)):
      kind, name, rep = me.group(1), me.group(2), me.group(3)
      end_key = f"{kind}:{name}" if rep is None else f"{kind}:{name}:{rep}"
      if active_key == end_key:
        active_key = None
      continue
    if active_key is not None:
      sections[active_key].append(raw.rstrip("\r\n"))
  return sections


def parse_explain_block(raw_lines: Sequence[str]) -> dict[str, Any]:
  """Parse one `EXPLAIN ANALYZE` CLI block into structured metrics."""
  lines = [unwrap_cli_line(ln) for ln in raw_lines]
  est_rows: float | None = None
  actual_rows: int | None = None
  plan_ms: float | None = None
  exec_ms: float | None = None
  granted_bytes: int | None = None
  spill_bytes = 0
  spill_ops = 0
  async_tier_submits: int | None = None
  peak_tracked_bytes: int | None = None
  rss_bytes: int | None = None
  stage_count: int | None = None

  for ln in lines:
    st = ln.strip()
    if (m := _EST_RE.match(st)):
      est_rows = float(m.group(1))
    elif (m := _ACT_RE.match(st)):
      actual_rows = int(m.group(1))
    elif (m := _PLAN_MS_RE.match(st)):
      plan_ms = float(m.group(1))
    elif (m := _EXEC_MS_RE.match(st)):
      exec_ms = float(m.group(1))
    elif st.startswith("Pipeline:"):
      if (gm := _GRANTED_RE.search(st)):
        granted_bytes = max(granted_bytes or 0, int(gm.group(1)))
      if (sm := _SPILL_BYTES_RE.search(st)):
        spill_bytes = max(spill_bytes, int(sm.group(1)))
      if (am := _ASYNC_TIER_SUBMITS_RE.search(st)):
        val = int(am.group(1))
        async_tier_submits = (
            val if async_tier_submits is None else async_tier_submits + val
        )
      if (sk := _STAGES_KV_RE.search(st)):
        stage_count = int(sk.group(1))
      else:
        cnt = len(_STAGE_ITEM_RE.findall(st))
        if cnt > 0:
          stage_count = cnt
    elif st.startswith("Memory:"):
      if (pm := _PEAK_TRACKED_RE.search(st)):
        peak_tracked_bytes = int(pm.group(1))
      if (rm := _RSS_RE.search(st)):
        rss_bytes = int(rm.group(1))
    elif st.startswith("OOC:"):
      if (sm := _SPILL_BYTES_RE.search(st)):
        spill_bytes = max(spill_bytes, int(sm.group(1)))
      if (so := _SPILL_OPS_RE.search(st)):
        spill_ops = max(spill_ops, int(so.group(1)))

  q_err = (
      round(compute_q_error(est_rows, float(actual_rows)), 4)
      if (est_rows is not None and actual_rows is not None)
      else None
  )
  return {
      "text": "\n".join(lines),
      "est_rows": est_rows,
      "actual_rows": actual_rows,
      "q_error": q_err,
      "plan_ms": plan_ms,
      "exec_ms": exec_ms,
      "granted_bytes": granted_bytes,
      "spill_bytes": spill_bytes,
      "spill_ops": spill_ops,
      "async_tier_submits": async_tier_submits,
      "peak_tracked_bytes": peak_tracked_bytes,
      "rss_bytes": rss_bytes,
      "stage_count": stage_count,
  }


def check_plan_marker(
    explain_text: str, marker_pattern: str, forbid_pattern: str | None = None
) -> tuple[bool, bool, bool]:
  """Return `(marker_fired, matched_required, matched_forbidden)`."""
  matched_req = bool(re.search(marker_pattern, explain_text))
  matched_forbid = (
      bool(re.search(forbid_pattern, explain_text))
      if forbid_pattern is not None
      else False
  )
  return (matched_req and not matched_forbid), matched_req, matched_forbid


def is_unsupported_error(output: str) -> bool:
  return bool(_UNSUPPORTED_RE.search(output))


def verify_case_rows(
    rows: Sequence[str], oracle: CaseOracle
) -> dict[str, Any]:
  """Verify plain-SELECT CLI row lines against a `CaseOracle`."""
  clean = [r.strip() for r in rows if r.strip()]
  digest = compute_result_digest(clean, ordered=oracle.ordered)
  if oracle.ann_top_k is not None:
    ids: list[int] = []
    for ln in clean:
      m = _INT_ROW_RE.match(ln)
      if not m:
        return {
            "ok": False,
            "mismatch": f"unparseable ANN id row: {ln!r}",
            "row_count": len(clean),
            "result_digest": digest,
            "recall_at_k": None,
            "predicate_violations": 0,
        }
      ids.append(int(m.group(1)))
    violations = 0
    if oracle.ann_valid_predicate is not None:
      violations = sum(1 for rid in ids if not oracle.ann_valid_predicate(rid))
    dup_count = len(ids) - len(set(ids))
    exact_set = set(oracle.ann_exact_ids)
    recall = (
        round(len(set(ids) & exact_set) / len(exact_set), 4)
        if exact_set
        else 1.0
    )
    problems: list[str] = []
    if len(ids) > oracle.ann_top_k:
      problems.append(f"returned {len(ids)} rows > top_k={oracle.ann_top_k}")
    if violations > 0:
      problems.append(f"{violations} row(s) violated WHERE predicate")
    if dup_count > 0:
      problems.append(f"{dup_count} duplicate id(s) returned")
    return {
        "ok": not problems,
        "mismatch": "; ".join(problems) if problems else None,
        "row_count": len(clean),
        "result_digest": digest,
        "recall_at_k": recall,
        "predicate_violations": violations,
    }

  mismatch: str | None = None
  if oracle.expected_rows is not None and len(clean) != oracle.expected_rows:
    mismatch = f"row_count={len(clean)} != expected={oracle.expected_rows}"
  elif oracle.expected_output is not None:
    got = tuple(clean) if oracle.ordered else tuple(sorted(clean))
    exp = (
        oracle.expected_output
        if oracle.ordered
        else tuple(sorted(oracle.expected_output))
    )
    if got != exp:
      mismatch = f"output mismatch: got={list(got[:3])!r} expected={list(exp[:3])!r}"
  return {
      "ok": mismatch is None,
      "mismatch": mismatch,
      "row_count": len(clean),
      "result_digest": digest,
      "recall_at_k": None,
      "predicate_violations": 0,
  }


def classify_mv_post_mutate(
    rows: Sequence[str],
    explain_text: str,
    *,
    pre_output: tuple[str, ...],
    post_output: tuple[str, ...],
    marker_pattern: str,
) -> dict[str, Any]:
  """Check that DML invalidated the MV and did not leak stale rows."""
  clean = tuple(r.strip() for r in rows if r.strip())
  used_mv = bool(re.search(marker_pattern, explain_text))
  if clean == post_output:
    return {
        "stale_check": "ok",
        "stale_leak": False,
        "stale_used_mv": used_mv,
        "mismatch": None,
    }
  is_stale = clean == pre_output
  detail = (
      "stale MV result returned after base-table INSERT"
      if is_stale
      else f"post-INSERT mismatch: got={list(clean[:3])!r} expected={list(post_output[:3])!r}"
  )
  return {
      "stale_check": "stale_leak" if is_stale else "mismatch",
      "stale_leak": is_stale,
      "stale_used_mv": used_mv,
      "mismatch": detail,
  }


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------


def _run_cli(
    binary: Path,
    db: Path,
    sql: str,
    *,
    env: dict[str, str],
    timeout_s: float,
) -> tuple[int, str, str, bool]:
  try:
    proc = subprocess.run(
        [str(binary), str(db)],
        input=sql,
        capture_output=True,
        text=True,
        env=env,
        timeout=timeout_s,
    )
    return proc.returncode, proc.stdout, proc.stderr, False
  except subprocess.TimeoutExpired as exc:
    out = exc.stdout.decode("utf-8", "replace") if isinstance(exc.stdout, bytes) else (exc.stdout or "")
    err = exc.stderr.decode("utf-8", "replace") if isinstance(exc.stderr, bytes) else (exc.stderr or "")
    return -1, out, err, True


def _load_fixture(
    binary: Path,
    db: Path,
    stmts: Iterable[str],
    *,
    env: dict[str, str],
    timeout_s: float,
    compact_bin: Path | None = None,
) -> tuple[str | None, bool, bool]:
  """Load a fixture in <16 MiB stdin chunks; return `(err, unsupported, compacted)`."""
  for idx, chunk in enumerate(chunk_sql_statements(stmts)):
    rc, out, err, timed_out = _run_cli(
        binary, db, chunk, env=env, timeout_s=max(120.0, timeout_s * 4)
    )
    combined = f"{out}\n{err}"
    if timed_out:
      return f"setup chunk {idx} timed out", False, False
    if rc != 0 or _SQL_ERR_RE.search(combined):
      msg = (err or out).strip()[:600]
      return f"setup chunk {idx} failed (rc={rc}): {msg}", is_unsupported_error(combined), False

  compacted = False
  if compact_bin is not None:
    try:
      cp = subprocess.run(
          [str(compact_bin), str(db), "--compact-all"],
          capture_output=True,
          text=True,
          env=env,
          timeout=max(120.0, timeout_s * 4),
      )
    except subprocess.TimeoutExpired:
      return "compact-all timed out", False, False
    if cp.returncode != 0:
      msg = (cp.stderr or cp.stdout).strip()[:600]
      return f"compact-all failed (rc={cp.returncode}): {msg}", False, False
    compacted = True
  return None, False, compacted


def _run_mv_lifecycle_tail(
    binary: Path,
    db: Path,
    case: CaseSpec,
    oracle: CaseOracle,
    *,
    env: dict[str, str],
    timeout_s: float,
    raw_blocks: list[str],
) -> dict[str, Any]:
  """Execute MV rollup check, DML stale-invalidation check, REFRESH, and DROP."""
  info: dict[str, Any] = {
      "mv_rollup_ok": None,
      "mv_rollup_rewritten": None,
      "stale_check": None,
      "stale_leak": False,
      "stale_used_mv": None,
      "refresh_status": None,
      "post_refresh_marker_fired": None,
      "drop_status": None,
      "tail_error": None,
      "tail_mismatch": None,
  }

  # 1. Compensating rollup sub-query while MV is still fresh.
  if oracle.mv_rollup_sql:
    script = build_session_script(
        "mv_rollup", oracle.mv_rollup_sql, warmup=0, runs=1
    )
    rc, out, err, timed_out = _run_cli(binary, db, script, env=env, timeout_s=timeout_s)
    raw_blocks.append(f"=== {case.name}:rollup ===\n{out}")
    if timed_out or rc != 0 or _SQL_ERR_RE.search(f"{out}\n{err}"):
      info["tail_error"] = f"mv rollup failed: {(err or out).strip()[:400]}"
      return info
    secs = parse_session_sections(out)
    r_rows = [r.strip() for r in secs.get("RES:mv_rollup", []) if r.strip()]
    info["mv_rollup_ok"] = tuple(r_rows) == oracle.mv_rollup_output
    if not info["mv_rollup_ok"]:
      info["tail_mismatch"] = (
          f"mv rollup mismatch: got={r_rows!r} expected={list(oracle.mv_rollup_output)!r}"
      )
      return info
    ea_lines = secs.get("EA:mv_rollup:0", [])
    ea = parse_explain_block(ea_lines)
    fired, _, _ = check_plan_marker(
        ea["text"], case.marker_pattern, case.forbid_pattern
    )
    info["mv_rollup_rewritten"] = fired

  # 2. Mutate base table, then reopen and verify fresh (non-stale) result.
  assert oracle.mv_mutate_sql is not None
  assert oracle.expected_output is not None
  rc, out, err, timed_out = _run_cli(
      binary, db, oracle.mv_mutate_sql + "\n", env=env, timeout_s=timeout_s
  )
  if timed_out or rc != 0 or _SQL_ERR_RE.search(f"{out}\n{err}"):
    info["tail_error"] = f"mv base INSERT failed: {(err or out).strip()[:400]}"
    return info

  stale_script = build_session_script("mv_stale", case.sql, warmup=0, runs=1)
  rc, out, err, timed_out = _run_cli(
      binary, db, stale_script, env=env, timeout_s=timeout_s
  )
  raw_blocks.append(f"=== {case.name}:post_insert ===\n{out}")
  if timed_out or rc != 0 or _SQL_ERR_RE.search(f"{out}\n{err}"):
    info["tail_error"] = f"mv post-INSERT query failed: {(err or out).strip()[:400]}"
    return info
  secs = parse_session_sections(out)
  if "RES:mv_stale" not in secs or "EA:mv_stale:0" not in secs:
    info["tail_error"] = "mv post-INSERT missing sentinel section"
    return info
  ea_stale = parse_explain_block(secs["EA:mv_stale:0"])
  sc = classify_mv_post_mutate(
      secs["RES:mv_stale"],
      ea_stale["text"],
      pre_output=oracle.expected_output,
      post_output=oracle.mv_post_mutate_output,
      marker_pattern=case.marker_pattern,
  )
  info["stale_check"] = sc["stale_check"]
  info["stale_leak"] = sc["stale_leak"]
  info["stale_used_mv"] = sc["stale_used_mv"]
  if sc["mismatch"]:
    info["tail_mismatch"] = sc["mismatch"]
    return info

  # 3. REFRESH MATERIALIZED VIEW in a separate process (syntax error exits 1).
  assert oracle.mv_refresh_sql is not None
  rc, out, err, timed_out = _run_cli(
      binary, db, oracle.mv_refresh_sql + "\n", env=env, timeout_s=timeout_s
  )
  combined = f"{out}\n{err}"
  raw_blocks.append(f"=== {case.name}:refresh (rc={rc}) ===\n{combined}")
  if timed_out:
    info["refresh_status"] = "error"
    info["tail_error"] = "REFRESH MATERIALIZED VIEW timed out"
  elif rc != 0 or _SQL_ERR_RE.search(combined):
    if is_unsupported_error(combined):
      info["refresh_status"] = "unsupported"
    else:
      info["refresh_status"] = "error"
      info["tail_error"] = f"REFRESH failed (rc={rc}): {(err or out).strip()[:400]}"
  else:
    ref_script = build_session_script("mv_refreshed", case.sql, warmup=0, runs=1)
    rc2, out2, err2, to2 = _run_cli(
        binary, db, ref_script, env=env, timeout_s=timeout_s
    )
    raw_blocks.append(f"=== {case.name}:post_refresh ===\n{out2}")
    if to2 or rc2 != 0 or _SQL_ERR_RE.search(f"{out2}\n{err2}"):
      info["refresh_status"] = "error"
      info["tail_error"] = (
          f"post-REFRESH query failed: {(err2 or out2).strip()[:400]}"
      )
    else:
      secs2 = parse_session_sections(out2)
      got2 = tuple(
          r.strip() for r in secs2.get("RES:mv_refreshed", []) if r.strip()
      )
      if got2 != oracle.mv_post_mutate_output:
        info["refresh_status"] = "mismatch"
        info["tail_mismatch"] = (
            f"post-REFRESH mismatch: got={list(got2[:3])!r} "
            f"expected={list(oracle.mv_post_mutate_output[:3])!r}"
        )
      else:
        info["refresh_status"] = "ok"
        ea2 = parse_explain_block(secs2.get("EA:mv_refreshed:0", []))
        fired2, _, _ = check_plan_marker(
            ea2["text"], case.marker_pattern, case.forbid_pattern
        )
        info["post_refresh_marker_fired"] = fired2

  # 4. DROP MATERIALIZED VIEW cleanup check.
  if oracle.mv_drop_sql:
    rc_d, out_d, err_d, to_d = _run_cli(
        binary, db, oracle.mv_drop_sql + "\n", env=env, timeout_s=timeout_s
    )
    if to_d or rc_d != 0 or _SQL_ERR_RE.search(f"{out_d}\n{err_d}"):
      info["drop_status"] = "error"
      if info["tail_error"] is None:
        info["tail_error"] = (
            f"DROP MATERIALIZED VIEW failed: {(err_d or out_d).strip()[:400]}"
        )
    else:
      info["drop_status"] = "ok"

  return info


def run_suite(
    binary: Path,
    *,
    scale: int = 1,
    threads: int = 4,
    warmup: int = 1,
    runs: int = 3,
    timeout_s: float = 60.0,
    only_filter: str | None = None,
    compact_bin: Path | None = None,
    save_raw: Path | None = None,
) -> list[dict[str, Any]]:
  """Load fixtures and run every selected case in a reopened CLI process."""
  if scale < 1 or scale > _MAX_SCALE:
    raise ValueError(f"scale must be in [1, {_MAX_SCALE}], got {scale}")
  if threads < 1:
    raise ValueError(f"threads must be >= 1, got {threads}")
  if warmup < 0 or runs < 1:
    raise ValueError(f"require warmup >= 0 and runs >= 1, got {warmup}/{runs}")
  if not binary.is_file():
    raise FileNotFoundError(f"tinylamb binary not found: {binary}")
  if compact_bin is not None and not compact_bin.is_file():
    raise FileNotFoundError(f"compact binary not found: {compact_bin}")

  cases = list(build_cases())
  if only_filter:
    pat = re.compile(only_filter)
    cases = [c for c in cases if pat.search(c.name) or pat.search(c.family)]

  env = os.environ.copy()
  env["TINYLAMB_MAX_THREADS"] = str(threads)
  work = Path(tempfile.mkdtemp(prefix="tinylamb_frontier_"))
  fixtures: dict[str, tuple[Path, str | None, bool, bool]] = {}
  raw_blocks: list[str] = []
  results: list[dict[str, Any]] = []

  try:
    for case in cases:
      if case.fixture_group not in fixtures:
        db = work / f"db_{case.fixture_group}"
        cbin = compact_bin if case.needs_compact else None
        err_msg, unsup, compacted = _load_fixture(
            binary,
            db,
            case.build_setup(scale),
            env=env,
            timeout_s=timeout_s,
            compact_bin=cbin,
        )
        fixtures[case.fixture_group] = (db, err_msg, unsup, compacted)

      db, setup_err, setup_unsup, compacted = fixtures[case.fixture_group]
      base_rec: dict[str, Any] = {
          "name": case.name,
          "family": case.family,
          "gate": case.gate,
          "approximate": case.approximate,
          "needs_compact": case.needs_compact,
          "compacted": compacted,
          "require_spill": case.require_spill,
          "compare_sync_env": case.compare_sync_env,
          "is_mv_lifecycle": case.is_mv_lifecycle,
          "status": "error",
          "error": None,
          "mismatch": None,
          "unsupported_features": [],
          "marker_pattern": case.marker_pattern,
          "forbid_pattern": case.forbid_pattern,
          "marker_fired": False,
          "marker_required_matched": False,
          "marker_forbidden_matched": False,
          "actual_rows": None,
          "est_rows": None,
          "q_error": None,
          "result_rows": None,
          "result_digest": None,
          "recall_at_k": None,
          "min_recall": None,
          "predicate_violations": 0,
          "exec_ms_samples": [],
          "exec_ms_median": None,
          "exec_ms_min": None,
          "exec_ms_p90": None,
          "plan_ms_median": None,
          "granted_bytes": None,
          "spill_bytes": 0,
          "spill_ops": 0,
          "peak_tracked_bytes": None,
          "rss_bytes": None,
          "stage_count": None,
      }
      if setup_err is not None:
        base_rec["status"] = "unsupported" if setup_unsup else "error"
        base_rec["error"] = setup_err
        if setup_unsup:
          base_rec["unsupported_features"] = ["fixture_setup"]
        results.append(base_rec)
        continue

      oracle = case.build_oracle(scale)
      if oracle.ann_top_k is not None:
        base_rec["min_recall"] = oracle.ann_min_recall

      case_env = env
      if case.env_overrides:
        case_env = env.copy()
        for k, v in case.env_overrides:
          case_env[k] = v

      if case.is_dml:
        rc, out, err, timed_out = _run_dml_case_sessions(
            binary,
            db,
            work,
            case,
            env=case_env,
            warmup=warmup,
            runs=runs,
            timeout_s=timeout_s,
        )
      else:
        script = build_session_script(
            case.name,
            case.sql,
            warmup=warmup,
            runs=runs,
            include_result=True,
            result_last=case.compare_sync_env,
        )
        rc, out, err, timed_out = _run_cli(
            binary,
            db,
            script,
            env=case_env,
            timeout_s=timeout_s * max(1, 1 + warmup + runs),
        )
      raw_blocks.append(f"=== {case.name} (rc={rc}) ===\n{out}")
      combined = f"{out}\n{err}"
      if timed_out:
        base_rec["error"] = (
            f"timed out after {timeout_s * max(1, 1 + warmup + runs):.1f}s"
        )
        results.append(base_rec)
        continue
      if rc != 0 or _SQL_ERR_RE.search(combined):
        msg = (err or out).strip()[:600]
        if is_unsupported_error(combined):
          base_rec["status"] = "unsupported"
          base_rec["unsupported_features"] = [case.name]
        base_rec["error"] = f"query failed (rc={rc}): {msg}"
        results.append(base_rec)
        continue

      sections = parse_session_sections(out)
      res_key = f"RES:{case.name}"
      if res_key not in sections:
        base_rec["error"] = f"missing result sentinel section {res_key}"
        results.append(base_rec)
        continue

      ver = verify_case_rows(sections[res_key], oracle)
      base_rec["result_rows"] = ver["row_count"]
      base_rec["result_digest"] = ver["result_digest"]
      base_rec["recall_at_k"] = ver["recall_at_k"]
      base_rec["predicate_violations"] = ver["predicate_violations"]

      exec_samples: list[float] = []
      plan_samples: list[float] = []
      last_ea: dict[str, Any] | None = None
      max_spill = 0
      max_spill_ops = 0
      max_granted: int | None = None
      max_peak_tracked: int | None = None
      max_rss: int | None = None
      missing_rep: str | None = None

      cold_ea = (
          parse_explain_block(sections[f"EA:{case.name}:0"])
          if f"EA:{case.name}:0" in sections
          else None
      )
      for rep in range(warmup, warmup + runs):
        ea_key = f"EA:{case.name}:{rep}"
        if ea_key not in sections:
          missing_rep = f"missing EXPLAIN ANALYZE section {ea_key}"
          break
        ea = parse_explain_block(sections[ea_key])
        if ea["exec_ms"] is None:
          missing_rep = f"missing Execution Time in {ea_key}"
          break
        if (
            not case.approximate
            and not case.is_dml
            and ea["actual_rows"] is not None
            and ea["actual_rows"] != ver["row_count"]
        ):
          missing_rep = (
              f"EXPLAIN ANALYZE actual_rows={ea['actual_rows']} != "
              f"SELECT rows={ver['row_count']} on rep {rep}"
          )
          break
        exec_samples.append(ea["exec_ms"])
        if ea["plan_ms"] is not None:
          plan_samples.append(ea["plan_ms"])
        max_spill = max(max_spill, ea["spill_bytes"])
        max_spill_ops = max(max_spill_ops, ea["spill_ops"])
        if ea["granted_bytes"] is not None:
          max_granted = max(max_granted or 0, ea["granted_bytes"])
        if ea["peak_tracked_bytes"] is not None:
          max_peak_tracked = max(max_peak_tracked or 0, ea["peak_tracked_bytes"])
        if ea["rss_bytes"] is not None:
          max_rss = max(max_rss or 0, ea["rss_bytes"])
        last_ea = ea

      if missing_rep is not None or last_ea is None:
        base_rec["error"] = missing_rep or "no EXPLAIN ANALYZE samples"
        results.append(base_rec)
        continue

      fired, m_req, m_forbid = check_plan_marker(
          last_ea["text"], case.marker_pattern, case.forbid_pattern
      )
      base_rec.update({
          "marker_fired": fired,
          "marker_required_matched": m_req,
          "marker_forbidden_matched": m_forbid,
          "actual_rows": last_ea["actual_rows"],
          "est_rows": last_ea["est_rows"],
          "q_error": last_ea["q_error"],
          "exec_ms_samples": [round(x, 6) for x in exec_samples],
          "exec_ms_median": round(statistics.median(exec_samples), 6),
          "exec_ms_min": round(min(exec_samples), 6),
          "exec_ms_p90": round(_percentile(exec_samples, 0.9), 6),
          "plan_ms_median": (
              round(statistics.median(plan_samples), 6) if plan_samples else None
          ),
          "granted_bytes": max_granted,
          "spill_bytes": max_spill,
          "spill_ops": max_spill_ops,
          "peak_tracked_bytes": max_peak_tracked,
          "rss_bytes": max_rss,
          "stage_count": last_ea["stage_count"],
      })

      if not ver["ok"]:
        base_rec["status"] = "mismatch"
        base_rec["mismatch"] = ver["mismatch"]
        results.append(base_rec)
        continue

      base_rec["status"] = "ok"
      if case.compare_sync_env:
        sync_env = case_env.copy()
        sync_env["TINYLAMB_JIT_SYNC"] = "1"
        s_script = build_session_script(
            case.name,
            case.sql,
            warmup=warmup,
            runs=runs,
            include_result=True,
            result_last=True,
        )
        s_rc, s_out, s_err, s_to = _run_cli(
            binary,
            db,
            s_script,
            env=sync_env,
            timeout_s=timeout_s * max(1, 1 + warmup + runs),
        )
        raw_blocks.append(f"=== {case.name}:sync (rc={s_rc}) ===\n{s_out}")
        if s_to or s_rc != 0 or _SQL_ERR_RE.search(f"{s_out}\n{s_err}"):
          base_rec["status"] = "error"
          base_rec["error"] = (
              f"TINYLAMB_JIT_SYNC=1 run failed (rc={s_rc}): "
              f"{(s_err or s_out).strip()[:400]}"
          )
          results.append(base_rec)
          continue
        s_secs = parse_session_sections(s_out)
        if res_key not in s_secs:
          base_rec["status"] = "error"
          base_rec["error"] = f"sync run missing result sentinel {res_key}"
          results.append(base_rec)
          continue
        s_ver = verify_case_rows(s_secs[res_key], oracle)
        s_cold = (
            parse_explain_block(s_secs[f"EA:{case.name}:0"])["exec_ms"]
            if f"EA:{case.name}:0" in s_secs
            else None
        )
        s_warm_samples: list[float] = []
        async_submits: int | None = None
        sync_submits: int | None = None
        for rep in range(warmup + runs):
          ek = f"EA:{case.name}:{rep}"
          if ek in sections:
            av = parse_explain_block(sections[ek])["async_tier_submits"]
            if av is not None:
              async_submits = av if async_submits is None else async_submits + av
          if ek in s_secs:
            sv = parse_explain_block(s_secs[ek])["async_tier_submits"]
            if sv is not None:
              sync_submits = sv if sync_submits is None else sync_submits + sv
        for rep in range(warmup, warmup + runs):
          ek = f"EA:{case.name}:{rep}"
          if ek in s_secs:
            ms = parse_explain_block(s_secs[ek])["exec_ms"]
            if ms is not None:
              s_warm_samples.append(ms)
        a_cold = cold_ea["exec_ms"] if cold_ea is not None else None
        digest_match = s_ver["result_digest"] == ver["result_digest"]
        base_rec["async_tier_up"] = {
            "async_cold_ms": a_cold,
            "sync_cold_ms": s_cold,
            "cold_ratio": (
                round(a_cold / s_cold, 4)
                if (_is_pos(a_cold) and _is_pos(s_cold))
                else None
            ),
            "async_warm_ms": base_rec["exec_ms_median"],
            "sync_warm_ms": (
                round(statistics.median(s_warm_samples), 6)
                if s_warm_samples
                else None
            ),
            "async_tier_submits": async_submits,
            "sync_tier_submits": sync_submits,
            "sync_digest": s_ver["result_digest"],
            "digest_match": digest_match,
        }
        if not s_ver["ok"]:
          base_rec["status"] = "mismatch"
          base_rec["mismatch"] = f"sync run mismatch: {s_ver['mismatch']}"
          results.append(base_rec)
          continue
        if not digest_match:
          base_rec["status"] = "mismatch"
          base_rec["mismatch"] = (
              "async vs TINYLAMB_JIT_SYNC=1 digest mismatch: "
              f"async={str(ver['result_digest'])[:12]} "
              f"sync={str(s_ver['result_digest'])[:12]}"
          )
          results.append(base_rec)
          continue
      if case.is_mv_lifecycle:
        mv_info = _run_mv_lifecycle_tail(
            binary,
            db,
            case,
            oracle,
            env=env,
            timeout_s=timeout_s,
            raw_blocks=raw_blocks,
        )
        base_rec["mv"] = {
            k: v
            for k, v in mv_info.items()
            if k not in ("tail_error", "tail_mismatch")
        }
        base_rec["refresh_status"] = mv_info["refresh_status"]
        if mv_info["refresh_status"] == "unsupported":
          base_rec["unsupported_features"] = ["REFRESH MATERIALIZED VIEW"]
        if mv_info["tail_mismatch"]:
          base_rec["status"] = "mismatch"
          base_rec["mismatch"] = mv_info["tail_mismatch"]
        elif mv_info["tail_error"]:
          base_rec["status"] = "error"
          base_rec["error"] = mv_info["tail_error"]

      results.append(base_rec)
  finally:
    shutil.rmtree(work, ignore_errors=True)

  if save_raw is not None:
    save_raw.parent.mkdir(parents=True, exist_ok=True)
    save_raw.write_text("\n".join(raw_blocks) + "\n")
  return results


# ---------------------------------------------------------------------------
# Gate evaluation & A/B comparison
# ---------------------------------------------------------------------------


def evaluate_gate(
    results: Sequence[dict[str, Any]],
    *,
    gate: str | None = None,
    require_supported: bool = False,
) -> tuple[list[str], dict[str, Any]]:
  """Summarize results and evaluate optional `G4`/`G5` hard-gate assertions."""
  if gate is not None and gate not in GATES:
    raise ValueError(f"unknown gate: {gate!r}; valid: {', '.join(GATES)}")

  ok_count = sum(1 for r in results if r.get("status") == "ok")
  err_cases = [r["name"] for r in results if r.get("status") == "error"]
  mis_cases = [r["name"] for r in results if r.get("status") == "mismatch"]
  unsup_cases = [
      r["name"]
      for r in results
      if r.get("status") == "unsupported" or r.get("unsupported_features")
  ]
  fired_cases = [r["name"] for r in results if r.get("marker_fired")]
  exec_meds = [
      r["exec_ms_median"] for r in results if _is_pos(r.get("exec_ms_median"))
  ]
  geo_exec = _geomean(exec_meds)
  summary = {
      "total_cases": len(results),
      "ok_cases": ok_count,
      "errors": len(err_cases),
      "error_cases": err_cases,
      "mismatches": len(mis_cases),
      "mismatch_cases": mis_cases,
      "unsupported_count": len(unsup_cases),
      "unsupported_cases": unsup_cases,
      "markers_fired": len(fired_cases),
      "marker_fired_cases": fired_cases,
      "exec_ms_geomean": round(geo_exec, 4) if geo_exec is not None else None,
      "exec_ms_sum": round(sum(exec_meds), 4) if exec_meds else None,
      "total_spill_bytes": sum(int(r.get("spill_bytes") or 0) for r in results),
      "max_rss_bytes": max(
          (int(r.get("rss_bytes") or 0) for r in results), default=0
      ),
  }

  failures: list[str] = []
  if not results:
    if gate is not None or require_supported:
      failures.append("0 cases evaluated (check --only)")
    return failures, summary

  gate_num = int(gate[1:]) if gate is not None else None
  for r in results:
    name = r["name"]
    status = r.get("status")
    if status == "error":
      failures.append(f"{name}: error: {r.get('error')}")
      continue
    if status == "mismatch":
      failures.append(f"{name}: mismatch: {r.get('mismatch')}")
      continue

    case_gate_num = int(str(r.get("gate", "G5"))[1:])
    in_gate = gate_num is not None and case_gate_num <= gate_num
    unsup = list(r.get("unsupported_features") or [])
    if status == "unsupported" and not unsup:
      unsup = [name]
    if unsup and (require_supported or in_gate):
      failures.append(f"{name}: unsupported feature(s): {', '.join(unsup)}")
      if status == "unsupported":
        continue

    if not in_gate:
      continue

    if not r.get("marker_fired"):
      failures.append(
          f"{name}: expected {r.get('gate')} plan marker did not fire "
          f"(required={r.get('marker_required_matched')}, "
          f"forbidden={r.get('marker_forbidden_matched')})"
      )
    if r.get("approximate"):
      recall = r.get("recall_at_k")
      min_rec = r.get("min_recall", DEFAULT_MIN_ANN_RECALL)
      if recall is None or recall < min_rec:
        failures.append(
            f"{name}: recall@k={recall} < required {min_rec} at {gate}"
        )
    if gate_num >= 5 and r.get("needs_compact") and not r.get("compacted"):
      failures.append(
          f"{name}: requires TLCS compaction (--compact-bin) at {gate}"
      )
    if r.get("require_spill") and int(r.get("spill_bytes") or 0) <= 0:
      failures.append(
          f"{name}: expected spill_bytes > 0 under forced spill at {gate}"
      )
    if r.get("compare_sync_env"):
      at = r.get("async_tier_up")
      if not isinstance(at, dict):
        failures.append(f"{name}: missing async_tier_up telemetry at {gate}")
      else:
        if not at.get("digest_match"):
          failures.append(
              f"{name}: async vs TINYLAMB_JIT_SYNC=1 digest mismatch at {gate}"
          )
        if at.get("async_cold_ms") is None or at.get("sync_cold_ms") is None:
          failures.append(
              f"{name}: missing cold execution timing telemetry at {gate}"
          )
        a_sub = at.get("async_tier_submits")
        s_sub = at.get("sync_tier_submits")
        if a_sub is None or s_sub is None:
          failures.append(
              f"{name}: missing async_tier_submits telemetry at {gate}"
          )
        else:
          if int(a_sub) <= 0:
            failures.append(
                f"{name}: expected async_tier_submits > 0 in default mode at"
                f" {gate} (got {a_sub})"
            )
          if int(s_sub) != 0:
            failures.append(
                f"{name}: expected async_tier_submits == 0 under"
                f" TINYLAMB_JIT_SYNC=1 at {gate} (got {s_sub})"
            )
    mv = r.get("mv")
    if r.get("is_mv_lifecycle") and not isinstance(mv, dict):
      failures.append(f"{name}: missing MV lifecycle telemetry at {gate}")
    elif isinstance(mv, dict):
      if mv.get("mv_rollup_ok") is not True:
        failures.append(
            f"{name}: mv_rollup_ok={mv.get('mv_rollup_ok')!r} != True"
        )
      if mv.get("stale_leak") or mv.get("stale_used_mv") is not False:
        failures.append(
            f"{name}: stale MV referenced or unverified in post-INSERT plan "
            f"(stale_leak={mv.get('stale_leak')!r}, "
            f"stale_used_mv={mv.get('stale_used_mv')!r})"
        )
      if mv.get("refresh_status") != "ok":
        if "REFRESH MATERIALIZED VIEW" not in unsup:
          failures.append(
              f"{name}: refresh_status={mv.get('refresh_status')!r} != 'ok'"
          )
      elif not mv.get("post_refresh_marker_fired"):
        failures.append(f"{name}: MV rewrite did not re-fire after REFRESH")
      if not mv.get("mv_rollup_rewritten"):
        failures.append(f"{name}: MV rollup rewrite did not fire")
      if mv.get("drop_status") != "ok":
        failures.append(
            f"{name}: drop_status={mv.get('drop_status')!r} != 'ok'"
        )

  if gate_num is not None:
    gated_count = sum(
        1 for r in results if int(str(r.get("gate", "G5"))[1:]) <= gate_num
    )
    if gated_count == 0:
      failures.append(f"0 cases applicable to {gate} evaluated (check --only)")

  return failures, summary


def compare_reports(
    baseline: dict[str, Any], candidate: dict[str, Any]
) -> dict[str, Any]:
  """Compare two `frontier_bench` JSON reports (`ratio = cand / base`, <1 faster)."""
  errors: list[str] = []
  if baseline.get("scale") != candidate.get("scale"):
    errors.append(
        f"scale mismatch: baseline={baseline.get('scale')} "
        f"candidate={candidate.get('scale')}"
    )

  b_map = {r["name"]: r for r in baseline.get("cases", [])}
  c_map = {r["name"]: r for r in candidate.get("cases", [])}
  all_names = sorted(set(b_map) | set(c_map))
  if not all_names:
    errors.append("no cases present in baseline or candidate")

  per_case: dict[str, dict[str, Any]] = {}
  ratios: list[tuple[str, float, float, float]] = []
  result_diffs: list[str] = []
  marker_gained: list[str] = []
  marker_lost: list[str] = []

  for name in all_names:
    b = b_map.get(name)
    c = c_map.get(name)
    if b is None or c is None:
      per_case[name] = {
          "status": "missing_baseline" if b is None else "missing_candidate"
      }
      errors.append(f"{name}: {per_case[name]['status']}")
      continue

    approx = bool(b.get("approximate") or c.get("approximate"))
    diff_reason: str | None = None
    if b.get("status") != "ok" or c.get("status") != "ok":
      diff_reason = f"status base={b.get('status')} cand={c.get('status')}"
    elif not approx:
      if b.get("result_rows") != c.get("result_rows"):
        diff_reason = (
            f"row_count base={b.get('result_rows')} cand={c.get('result_rows')}"
        )
      elif b.get("result_digest") != c.get("result_digest"):
        diff_reason = (
            f"digest base={str(b.get('result_digest'))[:12]} "
            f"cand={str(c.get('result_digest'))[:12]}"
        )
    else:
      c_rec = c.get("recall_at_k")
      b_rec = b.get("recall_at_k")
      min_rec = c.get("min_recall", DEFAULT_MIN_ANN_RECALL)
      if (c.get("predicate_violations") or 0) > 0:
        diff_reason = f"ANN predicate_violations={c.get('predicate_violations')}"
      elif b_rec is not None and c_rec is None:
        diff_reason = f"ANN recall missing ({b_rec} -> None)"
      elif c_rec is not None and min_rec is not None and c_rec < min_rec:
        if b_rec is not None and c_rec < b_rec:
          diff_reason = f"ANN recall regressed {b_rec} -> {c_rec} (< {min_rec})"

    if diff_reason is not None:
      result_diffs.append(f"{name}: {diff_reason}")

    b_ms = b.get("exec_ms_median")
    c_ms = c.get("exec_ms_median")
    ratio = (
        (c_ms / b_ms)
        if (diff_reason is None and _is_pos(b_ms) and _is_pos(c_ms))
        else None
    )
    if ratio is not None:
      ratios.append((name, float(b_ms), float(c_ms), ratio))

    b_fired = bool(b.get("marker_fired"))
    c_fired = bool(c.get("marker_fired"))
    if not b_fired and c_fired:
      marker_gained.append(name)
    elif b_fired and not c_fired:
      marker_lost.append(name)

    b_spill = int(b.get("spill_bytes") or 0)
    c_spill = int(c.get("spill_bytes") or 0)
    b_rss = b.get("rss_bytes")
    c_rss = c.get("rss_bytes")
    per_case[name] = {
        "family": c.get("family") or b.get("family"),
        "gate": c.get("gate") or b.get("gate"),
        "approximate": approx,
        "baseline_exec_ms": b_ms,
        "candidate_exec_ms": c_ms,
        "ratio": round(ratio, 4) if ratio is not None else None,
        "baseline_marker": b_fired,
        "candidate_marker": c_fired,
        "baseline_recall": b.get("recall_at_k"),
        "candidate_recall": c.get("recall_at_k"),
        "ann_digest_changed": (
            approx and b.get("result_digest") != c.get("result_digest")
        ),
        "spill_delta_bytes": c_spill - b_spill,
        "rss_delta_bytes": (
            (int(c_rss) - int(b_rss))
            if (b_rss is not None and c_rss is not None)
            else None
        ),
        "diff": diff_reason,
    }

  r_vals = [x[3] for x in ratios]
  wins = sum(1 for r in r_vals if r < 1.0)
  losses = sum(1 for r in r_vals if r > 1.0)
  b_sum = sum(x[1] for x in ratios)
  c_sum = sum(x[2] for x in ratios)
  drop_best_geo: float | None = None
  drop_best_sum: float | None = None
  best_case: str | None = None
  if ratios:
    best_idx = min(range(len(ratios)), key=lambda i: ratios[i][3])
    best_case = ratios[best_idx][0]
    if len(ratios) >= 2:
      rem = [x for i, x in enumerate(ratios) if i != best_idx]
      g = _geomean([x[3] for x in rem])
      drop_best_geo = round(g, 4) if g is not None else None
      rb_sum = sum(x[1] for x in rem)
      rc_sum = sum(x[2] for x in rem)
      drop_best_sum = round(rc_sum / rb_sum, 4) if rb_sum > 0 else None

  geo = _geomean(r_vals)
  return {
      "baseline_scale": baseline.get("scale"),
      "candidate_scale": candidate.get("scale"),
      "total_cases": len(all_names),
      "compared_cases": len(ratios),
      "errors": errors,
      "result_diffs": result_diffs,
      "ok": not errors and not result_diffs,
      "baseline_sum_ms": round(b_sum, 4) if ratios else None,
      "candidate_sum_ms": round(c_sum, 4) if ratios else None,
      "sum_ratio": round(c_sum / b_sum, 4) if (ratios and b_sum > 0) else None,
      "geomean_ratio": round(geo, 4) if geo is not None else None,
      "median_ratio": round(statistics.median(r_vals), 4) if r_vals else None,
      "p90_ratio": round(_percentile(r_vals, 0.9), 4) if r_vals else None,
      "wins": wins,
      "losses": losses,
      "win_rate": round(wins / len(r_vals), 4) if r_vals else None,
      "best_case": best_case,
      "drop_best_1_geomean_ratio": drop_best_geo,
      "drop_best_1_sum_ratio": drop_best_sum,
      "marker_gained": marker_gained,
      "marker_lost": marker_lost,
      "cases": per_case,
  }


# ---------------------------------------------------------------------------
# Formatting & CLI
# ---------------------------------------------------------------------------


def _fmt_num(val: Any, spec: str = ".3f", suffix: str = "") -> str:
  if val is None or not isinstance(val, (int, float)):
    return "n/a"
  return f"{val:{spec}}{suffix}"


def format_run_markdown(report: dict[str, Any]) -> str:
  s = report["summary"]
  lines = [
      f"# Frontier Bench (scale={report['scale']}, threads={report['threads']}, "
      f"warmup={report['warmup']}, runs={report['runs']})",
      "",
      "| Case | Gate | Status | Marker | Exec med (ms) | Plan med (ms) | "
      "Rows | Q-err | Spill (B) | RSS (MiB) | Notes |",
      "| :--- | :---: | :---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |",
  ]
  for r in report["cases"]:
    notes: list[str] = []
    if r.get("recall_at_k") is not None:
      notes.append(f"recall={r['recall_at_k']:.2f}")
    if r.get("refresh_status") is not None:
      notes.append(f"refresh={r['refresh_status']}")
    if r.get("compacted"):
      notes.append("tlcs")
    if isinstance(at := r.get("async_tier_up"), dict):
      note = (
          f"cold={_fmt_num(at.get('async_cold_ms'), '.2f')}/"
          f"{_fmt_num(at.get('sync_cold_ms'), '.2f')}ms"
      )
      if (
          at.get("async_tier_submits") is not None
          or at.get("sync_tier_submits") is not None
      ):
        note += (
            f" submits={at.get('async_tier_submits')}/"
            f"{at.get('sync_tier_submits')}"
        )
      notes.append(note)
    if r.get("mismatch"):
      notes.append(str(r["mismatch"])[:80])
    elif r.get("error"):
      notes.append(str(r["error"])[:80])
    rss_mib = (
        r["rss_bytes"] / (1024.0 * 1024.0)
        if r.get("rss_bytes") is not None
        else None
    )
    lines.append(
        f"| {r['name']} | {r['gate']} | {r['status']} | "
        f"{'YES' if r.get('marker_fired') else 'no'} | "
        f"{_fmt_num(r.get('exec_ms_median'))} | "
        f"{_fmt_num(r.get('plan_ms_median'))} | "
        f"{r.get('result_rows') if r.get('result_rows') is not None else 'n/a'} | "
        f"{_fmt_num(r.get('q_error'), '.2f')} | "
        f"{r.get('spill_bytes', 0)} | {_fmt_num(rss_mib, '.1f')} | "
        f"{'; '.join(notes)} |"
    )
  lines.append("")
  lines.append(
      f"Summary: ok={s['ok_cases']}/{s['total_cases']} errors={s['errors']} "
      f"mismatches={s['mismatches']} unsupported={s['unsupported_count']} "
      f"markers={s['markers_fired']}/{s['total_cases']} "
      f"exec_geo={_fmt_num(s['exec_ms_geomean'], '.3f', 'ms')} "
      f"spill={s['total_spill_bytes']}B"
  )
  if report.get("gate_failures"):
    lines.append("")
    lines.append(f"Gate failures ({len(report['gate_failures'])}):")
    for f in report["gate_failures"]:
      lines.append(f"- {f}")
  return "\n".join(lines) + "\n"


def format_compare_markdown(diff: dict[str, Any]) -> str:
  lines = [
      f"# Frontier Bench Compare (scale={diff['baseline_scale']} vs {diff['candidate_scale']})",
      "",
      "| Case | Gate | Base (ms) | Cand (ms) | Ratio | Marker | Spill Δ (B) | RSS Δ (MiB) | Diff |",
      "| :--- | :---: | ---: | ---: | ---: | :---: | ---: | ---: | :--- |",
  ]
  for name, c in diff["cases"].items():
    if "status" in c:
      lines.append(f"| {name} | - | n/a | n/a | n/a | - | - | - | {c['status']} |")
      continue
    m_str = f"{'Y' if c['baseline_marker'] else 'n'}->{'Y' if c['candidate_marker'] else 'n'}"
    rss_d = (
        c["rss_delta_bytes"] / (1024.0 * 1024.0)
        if c.get("rss_delta_bytes") is not None
        else None
    )
    lines.append(
        f"| {name} | {c['gate']} | {_fmt_num(c['baseline_exec_ms'])} | "
        f"{_fmt_num(c['candidate_exec_ms'])} | "
        f"{_fmt_num(c['ratio'], '.3f', 'x')} | {m_str} | "
        f"{c['spill_delta_bytes']} | {_fmt_num(rss_d, '+.1f')} | "
        f"{c.get('diff') or ''} |"
    )
  lines.append("")
  lines.append(
      f"Aggregate (ratio = cand/base, <1x faster): "
      f"compared={diff['compared_cases']}/{diff['total_cases']} "
      f"geomean={_fmt_num(diff['geomean_ratio'], '.3f', 'x')} "
      f"median={_fmt_num(diff['median_ratio'], '.3f', 'x')} "
      f"p90={_fmt_num(diff['p90_ratio'], '.3f', 'x')} "
      f"win_rate={_fmt_num(diff['win_rate'], '.2f')} "
      f"drop_best_1_geo={_fmt_num(diff['drop_best_1_geomean_ratio'], '.3f', 'x')} "
      f"diffs={len(diff['result_diffs'])} errors={len(diff['errors'])}"
  )
  for msg in diff["errors"] + diff["result_diffs"]:
    lines.append(f"- FAIL: {msg}")
  return "\n".join(lines) + "\n"


def _cmd_list_cases(_: argparse.Namespace) -> int:
  for c in build_cases():
    print(f"{c.name:22s} {c.gate}  {c.family:14s} {c.description}")
  return 0


def _cmd_run(args: argparse.Namespace) -> int:
  results = run_suite(
      args.binary,
      scale=args.scale,
      threads=args.threads,
      warmup=args.warmup,
      runs=args.runs,
      timeout_s=args.timeout,
      only_filter=args.only,
      compact_bin=args.compact_bin,
      save_raw=args.save_raw,
  )
  failures, summary = evaluate_gate(
      results, gate=args.gate, require_supported=args.require_supported
  )
  report = {
      "schema_version": 1,
      "binary": str(args.binary),
      "scale": args.scale,
      "threads": args.threads,
      "warmup": args.warmup,
      "runs": args.runs,
      "gate": args.gate,
      "require_supported": args.require_supported,
      "summary": summary,
      "gate_failures": failures,
      "cases": results,
  }
  md = format_run_markdown(report)
  if args.json:
    args.json.parent.mkdir(parents=True, exist_ok=True)
    args.json.write_text(json.dumps(report, indent=2) + "\n")
  if args.markdown:
    args.markdown.parent.mkdir(parents=True, exist_ok=True)
    args.markdown.write_text(md)
  print(md, end="")
  return 1 if failures else 0


def _cmd_compare(args: argparse.Namespace) -> int:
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
  return 1 if (args.fail_on_diff and not diff["ok"]) else 0


def build_parser() -> argparse.ArgumentParser:
  ap = argparse.ArgumentParser(description=__doc__)
  sub = ap.add_subparsers(dest="command", required=True)

  lp = sub.add_parser("list-cases", help="Print the 14 synthetic frontier cases")
  lp.set_defaults(func=_cmd_list_cases)

  rp = sub.add_parser("run", help="Run synthetic frontier cases against tinylamb")
  rp.add_argument("--binary", type=Path, default=Path("build/tinylamb"))
  rp.add_argument("--scale", type=int, default=1, help="Integer scale factor >= 1")
  rp.add_argument("--threads", type=int, default=4, help="TINYLAMB_MAX_THREADS")
  rp.add_argument("--warmup", type=int, default=1, help="Warmup EXPLAIN ANALYZE reps")
  rp.add_argument("--runs", type=int, default=3, help="Measured EXPLAIN ANALYZE reps")
  rp.add_argument("--timeout", type=float, default=60.0, help="Per-rep timeout (s)")
  rp.add_argument("--only", default=None, help="Regex matching case name or family")
  rp.add_argument(
      "--compact-bin",
      type=Path,
      default=None,
      help="Optional tinylamb_tpcds_compare binary to run --compact-all for parachute_fk",
  )
  rp.add_argument("--gate", choices=GATES, default=None, help="Enforce G4 or G5 gate")
  rp.add_argument(
      "--require-supported",
      action="store_true",
      help="Fail if any case or sub-step (e.g. REFRESH MATERIALIZED VIEW) is unsupported",
  )
  rp.add_argument("--json", type=Path, default=None, help="Write JSON report")
  rp.add_argument("--markdown", type=Path, default=None, help="Write Markdown report")
  rp.add_argument("--save-raw", type=Path, default=None, help="Save raw CLI output")
  rp.set_defaults(func=_cmd_run)

  cp = sub.add_parser("compare", help="Compare two frontier_bench JSON reports")
  cp.add_argument("baseline", type=Path)
  cp.add_argument("candidate", type=Path)
  cp.add_argument("--json", type=Path, default=None, help="Write diff JSON")
  cp.add_argument("--markdown", type=Path, default=None, help="Write diff Markdown")
  cp.add_argument(
      "--fail-on-diff",
      action=argparse.BooleanOptionalAction,
      default=True,
      help="Exit 1 on scale mismatch, missing cases, or result/digest diffs (default: true)",
  )
  cp.set_defaults(func=_cmd_compare)
  return ap


def main(argv: Sequence[str] | None = None) -> int:
  parser = build_parser()
  args = parser.parse_args(argv)
  return int(args.func(args))


if __name__ == "__main__":
  raise SystemExit(main(sys.argv[1:]))
