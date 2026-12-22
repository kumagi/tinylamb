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
"""optimizer_probes: 49+4 probe EXPLAIN ANALYZE regression suite (plan §7.3).

Reproduces Report C Appendix A (`Q01`–`Q49`) plus the 4 §2.1 regression probes:
  - `P50_in_order_by_desc`    (`IN (1,2,3) ORDER BY x DESC LIMIT 6`, exact rows)
  - `P51_alias_order_by_limit` (`SELECT id AS x, v FROM dim ORDER BY x LIMIT 5`)
  - `P52_min_distinct`        (`SELECT v, MIN(DISTINCT id) FROM dim GROUP BY v`)
  - `P53_in_20_3way_join`     (3-table join with `IN (1..20)` — `join_enumeration`)

Loads and runs `ANALYZE TABLE` in one `tinylamb` process, then runs each probe
in a **separate reopened process** (`EXPLAIN ANALYZE`, plus raw result checks
for deterministic probes) to catch `layout_epoch` reopen regressions, wrong
results, SQL errors, q-error collapse, spurious spills, GiB memory
over-reservation, stage-count bloat, and `Plan nodes:` observability %.

`Q49_ce_oor_after_insert` runs last after appending 500 ascending rows
(`id = 10001..10500`) without re-running `ANALYZE`.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
from typing import Any

GATES = ("G0", "G1", "G2", "G3", "G4", "G5")

# 64 MiB cap for tiny 10k-row probe queries (catches 256 MiB / 1 GiB stale-stats
# over-reservation on Q01/Q07/Q26 while leaving generous headroom).
G0_MAX_GRANTED_BYTES = 64 * 1024 * 1024
G0_QERROR_PROBES = (
    "Q07_left_reorder_inner",
    "Q35_idx_join_right_filter",
    "Q42_ce_skew_join",
    "Q48_union_filter_push",
)
G0_NO_SPILL_PROBES = (
    "Q16_window_multi_sched",
    "Q31_sargable_arith_date",
)
G0_GRANT_CHECK_PROBES = (
    "Q01_star_join",
    "Q07_left_reorder_inner",
    "Q26_cte_multi_use",
)
G1_SCALE_JOIN_NAMES = (
    "S1_star_15way",
    "S2_join_100way",
)
# G2 CE improvements (G0 baseline: Q15=666.6, Q49=500.0).
G2_QERROR_LIMITS: dict[str, float] = {
    "Q15_window_unpart_topn": 5.0,
    "Q49_ce_oor_after_insert": 10.0,
}
# G3 single-Memo / decorrelation / pushdown probes (plan §6 G3).
G3_SINGLE_MEMO_PROBES = (
    "Q12_multi_count_distinct",
    "Q14_window_topn_qualify",
    "Q15_window_unpart_topn",
    "Q17_groupby_plus_window",
    "Q19_corr_or_exists",
    "Q20_corr_scalar_count_sel",
    "Q21_corr_nonequi_scalar",
    "Q22_corr_avg_q17",
    "Q23_corr_top1",
    "Q28_intersect_except",
    "Q45_rollup",
    "Q47_2level_corr",
    "Q48_union_filter_push",
)
G3_DECORRELATED_PROBES = (
    "Q19_corr_or_exists",
    "Q20_corr_scalar_count_sel",
    "Q21_corr_nonequi_scalar",
    "Q22_corr_avg_q17",
    "Q23_corr_top1",
    "Q47_2level_corr",
)


@dataclasses.dataclass(frozen=True)
class Probe:
  name: str
  sql: str
  expected_rows: int | None = None
  # Exact CLI row lines (ordered) verified via a separate plain SELECT run.
  expected_output: tuple[str, ...] | None = None
  # Optional check on SQL executed after setup (Q49 appends 500 rows first).
  pre_sql: str | None = None
  # If True, run `EXPLAIN` (plan-only smoke) instead of `EXPLAIN ANALYZE`.
  explain_only: bool = False


def build_setup_sql() -> str:
  """Generate deterministic DDL + data + ANALYZE matching Report C Appendix A."""
  stmts = [
      "CREATE TABLE dim (id INT64 PRIMARY KEY, cat INT64 NOT NULL, name STRING NOT NULL, ts INT64 NOT NULL, v INT64);",
      "CREATE TABLE dim2 (id INT64 PRIMARY KEY, region INT64 NOT NULL, label STRING NOT NULL);",
      "CREATE TABLE fact (id INT64 PRIMARY KEY, d_id INT64 NOT NULL, d2_id INT64 NOT NULL, a INT64 NOT NULL, b INT64 NOT NULL, c INT64, v INT64, ts INT64 NOT NULL, dt DATE NOT NULL, s STRING NOT NULL, pad STRING NOT NULL);",
      "CREATE TABLE fact_fk (id INT64 PRIMARY KEY, d_id INT64 NOT NULL REFERENCES dim(id), v INT64);",
      "CREATE TABLE probe_in_t (id INT64 PRIMARY KEY, x INT64 NOT NULL, pad INT64 NOT NULL);",
      "CREATE INDEX idx_fact_ab ON fact (a, b);",
      "CREATE INDEX idx_fact_c ON fact (c);",
      "CREATE INDEX idx_fact_did ON fact (d_id);",
      "CREATE INDEX idx_fact_s ON fact (s);",
      "CREATE INDEX idx_fact_dt ON fact (dt);",
      "CREATE INDEX idx_dim_cat ON dim (cat);",
      "CREATE INDEX idx_probe_in_x ON probe_in_t (x);",
  ]

  dim_vals = [
      f"({i}, {i % 10}, 'name_{i:04d}', {i * 10}, {i * 3})"
      for i in range(1, 201)
  ]
  stmts.append("INSERT INTO dim VALUES " + ",".join(dim_vals) + ";")

  dim2_vals = [f"({i}, {i % 5}, 'reg_{i:02d}')" for i in range(1, 51)]
  stmts.append("INSERT INTO dim2 VALUES " + ",".join(dim2_vals) + ";")

  pad = "x" * 80
  for start in range(1, 10001, 500):
    chunk = []
    for i in range(start, min(start + 500, 10001)):
      d_id = 1 if (i % 2 == 0) else ((i % 199) + 2)
      d2_id = (i % 50) + 1
      a = i % 5
      b = (i % 5) * 100 + (i % 100)
      c = "NULL" if (i % 20 == 0) else str(i % 500)
      v = i % 1000
      yr = 2020 + (i % 5)
      mo = (i % 12) + 1
      dy = (i % 28) + 1
      s = f"pfx_{i % 100:03d}_mid_{'needle' if i % 250 == 0 else 'other'}_{i}"
      chunk.append(
          f"({i}, {d_id}, {d2_id}, {a}, {b}, {c}, {v}, {i}, "
          f"DATE '{yr}-{mo:02d}-{dy:02d}', '{s}', '{pad}')"
      )
    stmts.append("INSERT INTO fact VALUES " + ",".join(chunk) + ";")

  for start in range(1, 1001, 500):
    chunk = [
        f"({i}, {(i % 200) + 1}, {i})"
        for i in range(start, min(start + 500, 1001))
    ]
    stmts.append("INSERT INTO fact_fk VALUES " + ",".join(chunk) + ";")

  # 5 rows each of x = 1..200 (1,000 rows) + non-covered `pad` column so
  # `x IN (1, 2, 3) ORDER BY x DESC LIMIT 6` picks multi-range `IndexScan`.
  in_vals = [
      f"({i}, {((i - 1) // 5) + 1}, {(((i - 1) // 5) + 1) * 10})"
      for i in range(1, 1001)
  ]
  stmts.append("INSERT INTO probe_in_t VALUES " + ",".join(in_vals) + ";")

  stmts.extend([
      "ANALYZE TABLE dim;",
      "ANALYZE TABLE dim2;",
      "ANALYZE TABLE fact;",
      "ANALYZE TABLE fact_fk;",
      "ANALYZE TABLE probe_in_t;",
  ])
  return "\n".join(stmts) + "\n"


def _compute_expected_q47_rows() -> int:
  """Compute exact expected row count for Q47 from the deterministic dataset."""
  # fact rows with v > 950 -> (d_id, d2_id)
  pairs: set[tuple[int, int]] = set()
  for i in range(1, 10001):
    if (i % 1000) > 950:
      d_id = 1 if (i % 2 == 0) else ((i % 199) + 2)
      d2_id = (i % 50) + 1
      pairs.add((d_id, d2_id))
  matched_d2 = 0
  for d2_id in range(1, 51):
    region = d2_id % 5
    if any((d_id % 10) == region and (d_id, d2_id) in pairs for d_id in range(1, 201)):
      matched_d2 += 1
  return matched_d2


def _compute_expected_p53_rows() -> int:
  return sum(
      1 for i in range(1, 10001)
      if (1 if (i % 2 == 0) else ((i % 199) + 2)) <= 20
  )


def _q49_append_sql() -> str:
  vals = ",".join(
      f"({i}, 1, 1, 0, 0, 1, 1, {i}, DATE '2025-01-01', 'new_{i}', 'pad')"
      for i in range(10001, 10501)
  )
  return f"INSERT INTO fact VALUES {vals};\n"


def build_probes() -> list[Probe]:
  """Return the 49 Report C probes (Q01–Q49) plus 4 §2.1 probes (P50–P53)."""
  in20 = ",".join(str(i) for i in range(1, 21))
  return [
      Probe("Q01_star_join", "SELECT f.id, d.name, d2.label FROM fact f JOIN dim d ON f.d_id = d.id JOIN dim2 d2 ON f.d2_id = d2.id WHERE d2.region = 0 AND d.cat = 3;", expected_rows=100),
      Probe("Q02_left_join_elim", "SELECT f.id, f.v FROM fact f LEFT JOIN dim d ON f.d_id = d.id;", expected_rows=10000),
      Probe("Q03_fk_inner_join_elim", "SELECT f.id, f.v FROM fact_fk f JOIN dim d ON f.d_id = d.id;", expected_rows=1000),
      Probe("Q04_self_join_pk_elim", "SELECT a.id, b.name FROM dim a JOIN dim b ON a.id = b.id WHERE a.cat = 1;", expected_rows=20),
      Probe("Q05_left_to_inner", "SELECT f.id, d.name FROM fact f LEFT JOIN dim d ON f.d_id = d.id WHERE d.cat = 1;", expected_rows=5480),
      Probe("Q06_left_to_anti", "SELECT f.id FROM fact f LEFT JOIN dim d ON f.d_id = d.id WHERE d.id IS NULL;", expected_rows=0),
      Probe("Q07_left_reorder_inner", "SELECT f.id, d.name, d2.label FROM fact f LEFT JOIN dim d ON f.d_id = d.id JOIN dim2 d2 ON f.d2_id = d2.id WHERE d2.id = 7;", expected_rows=200),
      Probe("Q08_eager_agg_plain", "SELECT d.cat, SUM(f.v), COUNT(*) FROM fact f JOIN dim d ON f.d_id = d.id GROUP BY d.cat;", expected_rows=10),
      Probe("Q09_eager_agg_having_ord_lim", "SELECT d.cat, SUM(f.v) AS sv FROM fact f JOIN dim d ON f.d_id = d.id GROUP BY d.cat HAVING SUM(f.v) > 10 ORDER BY sv DESC LIMIT 5;", expected_rows=5),
      Probe("Q10_groupby_fd_pk", "SELECT d.id, d.name, d.cat, SUM(f.v) FROM fact f JOIN dim d ON f.d_id = d.id GROUP BY d.id, d.name, d.cat;", expected_rows=200),
      Probe("Q11_groupby_unique_elim", "SELECT d.id, SUM(d.v), COUNT(*) FROM dim d GROUP BY d.id;", expected_rows=200),
      Probe("Q12_multi_count_distinct", "SELECT d_id, COUNT(DISTINCT a), COUNT(DISTINCT b) FROM fact GROUP BY d_id;", expected_rows=200),
      Probe("Q13_having_to_where", "SELECT d_id, SUM(v) FROM fact GROUP BY d_id HAVING d_id = 5 AND SUM(v) > 0;", expected_rows=1),
      Probe("Q14_window_topn_qualify", "SELECT id, d_id, v FROM (SELECT id, d_id, v, ROW_NUMBER() OVER (PARTITION BY d_id ORDER BY v DESC) AS rn FROM fact) WHERE rn <= 3;", expected_rows=600),
      Probe("Q15_window_unpart_topn", "SELECT id, v FROM (SELECT id, v, ROW_NUMBER() OVER (ORDER BY v DESC) AS rn FROM fact) WHERE rn <= 5;", expected_rows=5),
      Probe("Q16_window_multi_sched", "SELECT id, SUM(v) OVER (PARTITION BY a ORDER BY b), SUM(v) OVER (PARTITION BY c), COUNT(*) OVER (PARTITION BY a ORDER BY b, id) FROM fact;", expected_rows=10000),
      Probe("Q17_groupby_plus_window", "SELECT d.cat, SUM(f.v) AS sv, RANK() OVER (ORDER BY SUM(f.v) DESC) AS rk FROM fact f JOIN dim d ON f.d_id = d.id GROUP BY d.cat;", expected_rows=10),
      Probe("Q18_corr_exists", "SELECT d.id FROM dim d WHERE EXISTS (SELECT 1 FROM fact f WHERE f.d_id = d.id AND f.v > 900);", expected_rows=141),
      Probe("Q19_corr_or_exists", "SELECT d.id FROM dim d WHERE d.cat = 0 OR EXISTS (SELECT 1 FROM fact f WHERE f.d_id = d.id AND f.v > 990);", expected_rows=67),
      Probe("Q20_corr_scalar_count_sel", "SELECT d.id, (SELECT COUNT(*) FROM fact f WHERE f.d_id = d.id) AS cnt FROM dim d;", expected_rows=200),
      Probe("Q21_corr_nonequi_scalar", "SELECT d.id, (SELECT MAX(f.v) FROM fact f WHERE f.d_id = d.id AND f.ts < d.ts) AS mv FROM dim d;", expected_rows=200),
      Probe("Q22_corr_avg_q17", "SELECT f.id FROM fact f WHERE f.v > (SELECT AVG(f2.v) FROM fact f2 WHERE f2.d_id = f.d_id);", expected_rows=5000),
      Probe("Q23_corr_top1", "SELECT d.id, (SELECT f.v FROM fact f WHERE f.d_id = d.id ORDER BY f.ts DESC LIMIT 1) AS lv FROM dim d;", expected_rows=200),
      Probe("Q24_not_in_nullable", "SELECT d.id FROM dim d WHERE d.id NOT IN (SELECT f.c FROM fact f);", expected_rows=0, expected_output=()),
      Probe("Q25_in_groupby_having", "SELECT d.id FROM dim d WHERE d.id IN (SELECT f.d_id FROM fact f GROUP BY f.d_id HAVING SUM(f.v) > 5000);", expected_rows=200),
      Probe("Q26_cte_multi_use", "WITH c AS (SELECT d_id, SUM(v) AS sv FROM fact GROUP BY d_id) SELECT c1.d_id, c1.sv, c2.sv FROM c c1 JOIN c c2 ON c1.d_id = c2.d_id WHERE c1.d_id = 1 AND c2.d_id = 1;", expected_rows=1),
      Probe("Q27_union_all_ord_lim", "SELECT id, v FROM fact WHERE a = 0 UNION ALL SELECT id, v FROM fact WHERE a = 1 ORDER BY id LIMIT 5;", expected_rows=5),
      Probe("Q28_intersect_except", "SELECT d_id FROM fact WHERE a = 0 EXCEPT DISTINCT SELECT id FROM dim WHERE cat = 1;", expected_rows=180),
      Probe("Q29_range_simplify", "SELECT id FROM fact WHERE v > 5 AND v > 100 AND v < 50;", expected_rows=0, expected_output=()),
      Probe("Q30_range_merge_or", "SELECT id FROM fact WHERE (a >= 1 AND a <= 3) OR (a >= 2 AND a <= 4);", expected_rows=8000),
      Probe("Q31_sargable_arith_date", "SELECT id FROM fact WHERE a + 1 = 3 AND EXTRACT(YEAR FROM dt) = 2022 AND s LIKE 'pfx_005%';", expected_rows=0),
      Probe("Q32_idx_skip_nonlead", "SELECT id FROM fact WHERE b = 105;", expected_rows=0),
      Probe("Q33_idx_const_prefix_ord", "SELECT id, b FROM fact WHERE a = 2 ORDER BY b LIMIT 5;", expected_rows=5),
      Probe("Q34_idx_bitmap_or", "SELECT id FROM fact WHERE c = 10 OR d_id = 199;", expected_rows=45),
      Probe("Q35_idx_join_right_filter", "SELECT d.id, f.id FROM dim d JOIN fact f ON d.id = f.d_id WHERE d.id = 199 AND f.v > 500;", expected_rows=15),
      Probe("Q36_ec_order_limit", "SELECT f.id, d.id FROM fact f JOIN dim d ON f.d_id = d.id ORDER BY d.id LIMIT 10;", expected_rows=10),
      Probe("Q37_order_redundant_pk", "SELECT id, name FROM dim ORDER BY id, name;", expected_rows=200),
      Probe("Q38_ce_corr_and", "SELECT id FROM fact WHERE a = 2 AND b = 205;", expected_rows=0),
      Probe("Q39_ce_corr_contra", "SELECT id FROM fact WHERE a = 1 AND b = 205;", expected_rows=0),
      Probe("Q40_ce_col_lt_col", "SELECT id FROM fact WHERE a < b;", expected_rows=9900),
      Probe("Q41_ce_like_substr", "SELECT id FROM fact WHERE s LIKE '%needle%';", expected_rows=40),
      Probe("Q42_ce_skew_join", "SELECT f.id FROM fact f JOIN dim d ON f.d_id = d.id WHERE d.id = 1;", expected_rows=5000),
      Probe("Q43_ce_skew_join_nonmcv", "SELECT f.id FROM fact f JOIN dim d ON f.d_id = d.id WHERE d.id = 150;", expected_rows=25),
      Probe("Q44_ce_out_of_range", "SELECT id FROM fact WHERE id > 10000;", expected_rows=0),
      Probe("Q45_rollup", "SELECT a, d2_id, SUM(v) FROM fact GROUP BY ROLLUP(a, d2_id);", expected_rows=56),
      Probe("Q46_ineq_join", "SELECT f.id, d.id FROM fact f JOIN dim d ON f.ts >= d.ts AND f.ts <= d.ts + 5 WHERE d.cat = 1;", expected_rows=120),
      Probe("Q47_2level_corr", "SELECT d2.id FROM dim2 d2 WHERE EXISTS (SELECT 1 FROM dim d WHERE d.cat = d2.region AND EXISTS (SELECT 1 FROM fact f WHERE f.d_id = d.id AND f.d2_id = d2.id AND f.v > 950));", expected_rows=_compute_expected_q47_rows()),
      Probe("Q48_union_filter_push", "SELECT id FROM (SELECT id, a FROM fact WHERE v < 100 UNION ALL SELECT id, a FROM fact WHERE v > 900) u WHERE u.a = 0;", expected_rows=390),
      # Extra §2.1 regression probes (run BEFORE Q49 mutates `fact`).
      Probe(
          "P50_in_order_by_desc",
          "SELECT x, pad FROM probe_in_t WHERE x IN (1, 2, 3) ORDER BY x DESC LIMIT 6;",
          expected_rows=6,
          expected_output=(
              "[3, 30]", "[3, 30]", "[3, 30]", "[3, 30]", "[3, 30]", "[2, 20]",
          ),
      ),
      Probe(
          "P51_alias_order_by_limit",
          "SELECT id AS x, v FROM dim ORDER BY x LIMIT 5;",
          expected_rows=5,
          expected_output=("[1, 3]", "[2, 6]", "[3, 9]", "[4, 12]", "[5, 15]"),
      ),
      Probe(
          "P52_min_distinct",
          "SELECT v, MIN(DISTINCT id) FROM dim GROUP BY v;",
          expected_rows=200,
      ),
      Probe(
          "P53_in_20_3way_join",
          f"SELECT f.id, d.name, d2.label FROM fact f JOIN dim d ON f.d_id = d.id JOIN dim2 d2 ON f.d2_id = d2.id WHERE d.id IN ({in20});",
          expected_rows=_compute_expected_p53_rows(),
      ),
      # Q49 mutates `fact` (+500 rows without re-ANALYZE), so it MUST run last.
      Probe(
          "Q49_ce_oor_after_insert",
          "SELECT id FROM fact WHERE id > 10000;",
          expected_rows=500,
          pre_sql=_q49_append_sql(),
      ),
  ]


def build_scale_join_setup_sql() -> str:
  """Generate isolated DDL + data + ANALYZE for G1+ 15-star & N=100 probes."""
  fk_cols = ", ".join(f"k{i} INT64 NOT NULL" for i in range(1, 15))
  stmts = [
      f"CREATE TABLE s_fact (id INT64 PRIMARY KEY, {fk_cols}, v INT64 NOT NULL);"
  ]
  dim_vals = ",".join(f"({x}, {x})" for x in range(100))
  for i in range(1, 15):
    stmts.append(f"CREATE TABLE s_d{i:02d} (id INT64 PRIMARY KEY, v INT64 NOT NULL);")
    stmts.append(f"INSERT INTO s_d{i:02d} VALUES {dim_vals};")

  for start in range(0, 1000, 500):
    rows = []
    for r in range(start, min(start + 500, 1000)):
      ks = [str((r + i) % 100) for i in range(1, 14)]
      ks.append(str(r % 100))
      rows.append(f"({r}, {','.join(ks)}, {r})")
    stmts.append("INSERT INTO s_fact VALUES " + ",".join(rows) + ";")

  stmts.append(
      "CREATE TABLE j_node (id INT64 PRIMARY KEY, nxt INT64 NOT NULL, v INT64 NOT NULL);"
  )
  stmts.append(
      "INSERT INTO j_node VALUES (0, 0, 1), (1, 1, 2), (2, 2, 3), (3, 3, 4), (4, 4, 5);"
  )
  stmts.append("ANALYZE TABLE s_fact;")
  for i in range(1, 15):
    stmts.append(f"ANALYZE TABLE s_d{i:02d};")
  stmts.append("ANALYZE TABLE j_node;")
  return "\n".join(stmts) + "\n"


def build_scale_join_probes() -> list[Probe]:
  """Return G1+ large-join smoke probes (kept separate from the 53 core probes)."""
  star_joins = " ".join(
      f"JOIN s_d{i:02d} d{i:02d} ON f.k{i} = d{i:02d}.id" for i in range(1, 15)
  )
  chain_joins = " ".join(
      f"JOIN j_node t{i} ON t{i - 1}.nxt = t{i}.id" for i in range(1, 100)
  )
  return [
      Probe(
          "S1_star_15way",
          f"SELECT f.id FROM s_fact f {star_joins} WHERE d14.v = 0;",
          expected_rows=10,
      ),
      Probe(
          "S2_join_100way",
          f"SELECT t0.id, t99.v FROM j_node t0 {chain_joins} WHERE t0.v = 1;",
          expected_rows=None,
          explain_only=True,
      ),
  ]


# ---------------------------------------------------------------------------
# EXPLAIN ANALYZE parser
# ---------------------------------------------------------------------------

_EST_RE = re.compile(r"^Estimated rows:\s*rows~([0-9]+(?:\.[0-9]+)?)\s*$")
_ACT_RE = re.compile(r"^Actual Rows:\s*(\d+)\s*$")
_PLAN_MS_RE = re.compile(r"^Planning Time:\s*([0-9.eE+-]+)\s*ms\s*$")
_EXEC_MS_RE = re.compile(r"^Execution Time:\s*([0-9.eE+-]+)\s*ms\s*$")
_RULE_RE = re.compile(r"^Rule:\s*(.+?)\s*$")
_APPLIED_RE = re.compile(r"^Applied rules:\s*(.+?)\s*$")
_GRANTED_RE = re.compile(r"\bgranted=(\d+)B\b")
_OP_BUDGET_RE = re.compile(r"\bop_budget=(\d+)B\b")
_SPILL_BYTES_RE = re.compile(r"\bspill_bytes=(\d+)B\b")
_SPILL_OPS_RE = re.compile(r"\bspill_ops=(\d+)\b")
_PEAK_TRACKED_RE = re.compile(r"\bpeak_tracked=(\d+)B\b")
_RSS_RE = re.compile(r"\brss=(\d+)B\b")
_STAGES_KV_RE = re.compile(r"\bstages=(\d+)\b")
_STAGE_ITEM_RE = re.compile(r"\bStage\s+\d+\s*\(")
_NODE_LINE_RE = re.compile(r"^\s+[A-Za-z0-9_]+\s+est_rows=\d+.*\bactual_rows=(\d+|n/a)\b")
_SEARCH_GROUPS_RE = re.compile(r"\bgroups=(\d+)\b")
_SEARCH_COMPLEXITY_RE = re.compile(r"\bcomplexity=(\d+)\b")
_SEARCH_TRUNCATED_RE = re.compile(r"\btruncated=([^\s]+)")
_JOIN_KEYS_RE = re.compile(r"\bjoin_keys=\[([^\]]+)\]")
_PIPE_CALL_CAP_RE = re.compile(r"^PipelineIR\s+%\d+\s+call=%\d+.*\bcaptures=([1-9]\d*)\b")
_HIGH_CALL_CAP_RE = re.compile(r"^HighIR\s+.*\bcall=%\d+.*\bcapture=\[[^\]]+\]")
_APPLY_OP_RE = re.compile(r"\bApply(?:Plan|Executor)?\b")
_DERIVED_INPUT_RE = re.compile(r"\bDerivedInput\b")
_LEGACY_WG_RE = re.compile(r"\b__tinylamb_(?:wg|agg_win)\b")
_SKIP_SCAN_RE = re.compile(r"\b(?:IndexSkipScan|SkipScan)\b")
_FULL_SCAN_FACT_RE = re.compile(r"\bFullScan:\s*fact\b")
_IE_JOIN_RE = re.compile(r"\b(?:IEJoin|InequalityJoin)\b")
_BNLJ_RE = re.compile(r"\bBatchNestedLoopJoin\b")
_OUTER_UNION_SEL_RE = re.compile(r"\bSetOperation\s*->\s*(?:Rename\s*->\s*)?Selection\b")
_SQL_ERR_RE = re.compile(r"^\s*(?:SQL error:|Error:|ERROR:)\s", re.M)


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


def parse_explain_output(raw_stdout: str) -> dict[str, Any]:
  """Parse a single `EXPLAIN ANALYZE` CLI stdout into structured metrics."""
  lines = [unwrap_cli_line(ln) for ln in raw_stdout.splitlines()]
  est_rows: float | None = None
  actual_rows: int | None = None
  plan_ms: float | None = None
  exec_ms: float | None = None
  root_rule: str | None = None
  applied_rules: list[str] = []
  granted_bytes: int | None = None
  op_budget_bytes: int | None = None
  spill_bytes = 0
  spill_ops = 0
  peak_tracked_bytes: int | None = None
  rss_bytes: int | None = None
  stage_count: int | None = None
  nodes_total = 0
  nodes_observed = 0
  in_plan_nodes = False
  has_search = False
  search_groups: int | None = None
  search_complexity: int | None = None
  search_truncated: str | None = None
  has_step_budget_exhausted = False
  has_buffered_sort = False
  has_topn = False
  has_grouped_pipeline_fallback = False
  has_df_unsupported = False
  has_redundant_in_sel = False
  has_derived_input = False
  has_legacy_wg_wrapper = False
  has_correlated_subquery = False
  has_outer_union_filter = False
  pipeline_fact_scans = 0
  has_index_skip_scan = False
  has_full_scan_fact = False
  has_ie_join = False
  has_bnlj = False
  deepest_join_indent = -1
  deepest_join_keys: str | None = None

  def _scan_op_markers(text: str) -> None:
    nonlocal has_derived_input, has_legacy_wg_wrapper, has_index_skip_scan
    nonlocal has_full_scan_fact, has_ie_join, has_bnlj, has_correlated_subquery
    if _DERIVED_INPUT_RE.search(text):
      has_derived_input = True
    if _LEGACY_WG_RE.search(text):
      has_legacy_wg_wrapper = True
    if _SKIP_SCAN_RE.search(text):
      has_index_skip_scan = True
    if _FULL_SCAN_FACT_RE.search(text):
      has_full_scan_fact = True
    if _IE_JOIN_RE.search(text):
      has_ie_join = True
    if _BNLJ_RE.search(text):
      has_bnlj = True
    if (
        "EXISTS(...)" in text
        or "SCALAR_SUBQUERY(...)" in text
        or _PIPE_CALL_CAP_RE.search(text)
        or _HIGH_CALL_CAP_RE.search(text)
        or (
            not text.startswith(("Applied rules:", "Rule:", "HighIR ", "LambIR "))
            and _APPLY_OP_RE.search(text)
        )
    ):
      has_correlated_subquery = True

  for ln in lines:
    st = ln.strip()
    if st == "Plan nodes:":
      in_plan_nodes = True
      continue
    if in_plan_nodes:
      nm = _NODE_LINE_RE.match(ln)
      if nm:
        nodes_total += 1
        if nm.group(1) != "n/a":
          nodes_observed += 1
        _scan_op_markers(st)
        if (jkm := _JOIN_KEYS_RE.search(st)):
          indent = len(ln) - len(ln.lstrip(" "))
          if indent > deepest_join_indent:
            deepest_join_indent = indent
            deepest_join_keys = jkm.group(1)
        continue
      if st and not ln.startswith("  "):
        in_plan_nodes = False

    if (m := _EST_RE.match(st)):
      est_rows = float(m.group(1))
    elif (m := _ACT_RE.match(st)):
      actual_rows = int(m.group(1))
    elif (m := _PLAN_MS_RE.match(st)):
      plan_ms = float(m.group(1))
    elif (m := _EXEC_MS_RE.match(st)):
      exec_ms = float(m.group(1))
    elif (m := _RULE_RE.match(st)):
      root_rule = m.group(1)
    elif (m := _APPLIED_RE.match(st)):
      applied_rules = [t.strip() for t in m.group(1).split(",") if t.strip()]
    elif st.startswith("Search:"):
      has_search = True
      if (sg := _SEARCH_GROUPS_RE.search(st)):
        search_groups = int(sg.group(1))
      if (sc := _SEARCH_COMPLEXITY_RE.search(st)):
        search_complexity = int(sc.group(1))
      if (strunc := _SEARCH_TRUNCATED_RE.search(st)):
        search_truncated = strunc.group(1)
        if "step_budget_exhausted" in search_truncated.split(","):
          has_step_budget_exhausted = True
    elif st.startswith("Pipeline:"):
      pipeline_fact_scans += len(_FULL_SCAN_FACT_RE.findall(st))
      if _OUTER_UNION_SEL_RE.search(st):
        has_outer_union_filter = True
      if (gm := _GRANTED_RE.search(st)):
        granted_bytes = max(granted_bytes or 0, int(gm.group(1)))
      if (om := _OP_BUDGET_RE.search(st)):
        op_budget_bytes = int(om.group(1))
      if (sm := _SPILL_BYTES_RE.search(st)):
        spill_bytes = max(spill_bytes, int(sm.group(1)))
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

    if "BufferedSort" in st:
      has_buffered_sort = True
    if re.search(r"\bTopN\b", st):
      has_topn = True
    if "GroupedPipeline" in st:
      has_grouped_pipeline_fallback = True
    if "skipped=unsupported_key_type" in st:
      has_df_unsupported = True
    if "Selection:" in st and "__in_k" in st:
      has_redundant_in_sel = True
    if "Selection:" in st and re.search(r"\bu\.a\s*=\s*0\b", st):
      has_outer_union_filter = True
    _scan_op_markers(st)

  q_err = (
      round(compute_q_error(est_rows, float(actual_rows)), 4)
      if (est_rows is not None and actual_rows is not None)
      else None
  )
  return {
      "est_rows": est_rows,
      "actual_rows": actual_rows,
      "q_error": q_err,
      "plan_ms": plan_ms,
      "exec_ms": exec_ms,
      "root_rule": root_rule,
      "applied_rules": applied_rules,
      "has_search": has_search,
      "search_groups": search_groups,
      "search_complexity": search_complexity,
      "search_truncated": search_truncated,
      "has_step_budget_exhausted": has_step_budget_exhausted,
      "granted_bytes": granted_bytes,
      "op_budget_bytes": op_budget_bytes,
      "spill_bytes": spill_bytes,
      "spill_ops": spill_ops,
      "peak_tracked_bytes": peak_tracked_bytes,
      "rss_bytes": rss_bytes,
      "stage_count": stage_count,
      "nodes_total": nodes_total,
      "nodes_observed": nodes_observed,
      "has_buffered_sort": has_buffered_sort,
      "has_topn": has_topn,
      "has_grouped_pipeline_fallback": has_grouped_pipeline_fallback,
      "has_df_unsupported": has_df_unsupported,
      "has_redundant_in_sel": has_redundant_in_sel,
      "has_derived_input": has_derived_input,
      "has_legacy_wg_wrapper": has_legacy_wg_wrapper,
      "has_correlated_subquery": has_correlated_subquery,
      "has_outer_union_filter": has_outer_union_filter,
      "pipeline_fact_scans": pipeline_fact_scans,
      "has_index_skip_scan": has_index_skip_scan,
      "has_full_scan_fact": has_full_scan_fact,
      "has_ie_join": has_ie_join,
      "has_bnlj": has_bnlj,
      "deepest_join_keys": deepest_join_keys,
  }


def evaluate_probes(
    results: list[dict[str, Any]],
    gate: str | None = None,
    *,
    scale_results: list[dict[str, Any]] | None = None,
    require_scale_joins: bool = False,
) -> tuple[list[str], dict[str, Any]]:
  """Compute aggregate summary and optional gate failures (`G0`..`G5`)."""
  by_name = {r["name"]: r for r in results}
  errors = [r["name"] for r in results if r.get("error")]
  wrong_results = [r["name"] for r in results if r.get("result_mismatch")]
  qerrs = [r["q_error"] for r in results if r.get("q_error") is not None]
  nodes_total = sum(r.get("nodes_total", 0) for r in results)
  nodes_obs = sum(r.get("nodes_observed", 0) for r in results)
  obs_pct = round(100.0 * nodes_obs / nodes_total, 2) if nodes_total > 0 else None
  geo_q = (
      round(math.exp(sum(math.log(q) for q in qerrs) / len(qerrs)), 4)
      if qerrs
      else None
  )
  max_q = round(max(qerrs), 4) if qerrs else None
  spilled = [r["name"] for r in results if r.get("spill_bytes", 0) > 0]
  max_granted = max((r.get("granted_bytes") or 0 for r in results), default=0)
  total_stages = sum(r.get("stage_count") or 0 for r in results)

  summary = {
      "total_probes": len(results),
      "errors": len(errors),
      "error_probes": errors,
      "wrong_results": len(wrong_results),
      "wrong_result_probes": wrong_results,
      "q_error_count": len(qerrs),
      "q_error_geomean": geo_q,
      "q_error_max": max_q,
      "spilled_probes": spilled,
      "max_granted_bytes": max_granted,
      "total_stages": total_stages,
      "nodes_total": nodes_total,
      "nodes_observed": nodes_obs,
      "node_observability_pct": obs_pct,
  }
  if scale_results is not None:
    summary["scale_joins_total"] = len(scale_results)
    summary["scale_joins_ok"] = sum(
        1 for r in scale_results
        if not r.get("error") and not r.get("result_mismatch")
    )

  failures: list[str] = []
  if gate is None:
    return failures, summary
  if gate not in GATES:
    raise ValueError(f"unknown gate: {gate!r}")
  if not results and not scale_results:
    return [f"0 probes evaluated at {gate} (check --filter)"], summary
  g = int(gate[1:])

  for r in results:
    if r.get("error"):
      failures.append(f"{r['name']}: SQL/exec error: {r['error']}")
    if r.get("result_mismatch"):
      failures.append(f"{r['name']}: wrong result: {r['result_mismatch']}")

  # G0+: Q07/Q35/Q42/Q48 q-error <= 2.0.
  for pname in G0_QERROR_PROBES:
    r = by_name.get(pname)
    if r and not r.get("error"):
      qe = r.get("q_error")
      if qe is None or qe > 2.0:
        failures.append(f"{pname}: q_error={qe} (must be <= 2.0 at {gate})")

  # G0+: no spurious spill on Q16/Q31.
  for pname in G0_NO_SPILL_PROBES:
    r = by_name.get(pname)
    if r and not r.get("error") and r.get("spill_bytes", 0) > 0:
      failures.append(
          f"{pname}: spurious spill_bytes={r['spill_bytes']} "
          f"spill_ops={r.get('spill_ops', 0)} (must be 0 at {gate})"
      )

  # G0+: no 256 MiB / 1 GiB stale-stats over-reservation after reopen.
  for pname in G0_GRANT_CHECK_PROBES:
    r = by_name.get(pname)
    if r and not r.get("error"):
      gb = r.get("granted_bytes")
      if gb is None:
        pt = r.get("peak_tracked_bytes")
        failures.append(
            f"{pname}: missing granted_bytes telemetry at {gate}"
            + (f" (peak_tracked_bytes={pt})" if pt is not None else "")
        )
        if pt is not None and pt > G0_MAX_GRANTED_BYTES:
          failures.append(
              f"{pname}: peak_tracked_bytes={pt} exceeds "
              f"{G0_MAX_GRANTED_BYTES} (reopen over-reservation at {gate})"
          )
      elif gb > G0_MAX_GRANTED_BYTES:
        failures.append(
            f"{pname}: granted_bytes={gb} exceeds {G0_MAX_GRANTED_BYTES} "
            f"(reopen over-reservation at {gate})"
        )

  # G0+: Q07/Q18 INT64 dynamic filter must not be skipped as unsupported_key_type.
  for pname in ("Q07_left_reorder_inner", "Q18_corr_exists"):
    r = by_name.get(pname)
    if r and r.get("has_df_unsupported"):
      failures.append(f"{pname}: DynamicFilter skipped=unsupported_key_type")

  # G0+: Q25 redundant Selection(d.id = __in_k) removed.
  if (r := by_name.get("Q25_in_groupby_having")) and r.get("has_redundant_in_sel"):
    failures.append("Q25_in_groupby_having: redundant Selection on __in_k remains")

  # G0+: Q37 clustered order survives reopen (no BufferedSort).
  if (r := by_name.get("Q37_order_redundant_pk")) and r.get("has_buffered_sort"):
    failures.append("Q37_order_redundant_pk: BufferedSort after reopen (layout_epoch)")

  # G0+: P51 alias ORDER BY LIMIT does not degrade to TopN.
  if (r := by_name.get("P51_alias_order_by_limit")) and r.get("has_topn"):
    failures.append("P51_alias_order_by_limit: degraded to TopN on output alias")

  # G0+: P52 MIN(DISTINCT) stays on OptimizeGrouping (not GroupedPipeline fallback).
  if (r := by_name.get("P52_min_distinct")) and not r.get("error"):
    if r.get("has_grouped_pipeline_fallback") or not r.get("has_search"):
      failures.append("P52_min_distinct: fell back from OptimizeGrouping")

  # G0+: P53 IN (1..20) 3-table join keeps join_enumeration.
  if (r := by_name.get("P53_in_20_3way_join")) and not r.get("error"):
    if "join_enumeration" not in r.get("applied_rules", []):
      failures.append("P53_in_20_3way_join: join_enumeration did not fire")

  # G1+: 15-table star (no TryEmitTreeCuts cliff) + N=100 join plan smoke.
  if g >= 1:
    scale_by_name = {r["name"]: r for r in (scale_results or [])}
    if require_scale_joins:
      for sname in G1_SCALE_JOIN_NAMES:
        if sname not in scale_by_name:
          failures.append(f"{sname}: missing required scale-join probe at {gate}")
    for r in scale_results or []:
      sname = r["name"]
      if r.get("error"):
        failures.append(f"{sname}: SQL/exec error: {r['error']}")
        continue
      if r.get("result_mismatch"):
        failures.append(f"{sname}: wrong result: {r['result_mismatch']}")
      if not r.get("has_search"):
        failures.append(f"{sname}: missing Search: telemetry at {gate}")
      if "join_enumeration" not in r.get("applied_rules", []):
        failures.append(f"{sname}: join_enumeration did not fire at {gate}")
      if r.get("has_step_budget_exhausted"):
        failures.append(f"{sname}: hit step_budget_exhausted at {gate}")
      if r.get("has_bnlj"):
        failures.append(f"{sname}: fell back to BatchNestedLoopJoin at {gate}")
      if sname == "S1_star_15way":
        djk = r.get("deepest_join_keys")
        if djk is not None and "d14.id" not in djk:
          failures.append(
              f"{sname}: selective dim d14 (1/100) not joined first "
              f"(deepest_join_keys={djk!r}) at {gate}"
          )
      elif sname == "S2_join_100way":
        if r.get("plan_ms") is None:
          failures.append(f"{sname}: missing Planning Time telemetry at {gate}")
        sc = r.get("search_complexity")
        if sc is not None and sc < 100:
          failures.append(
              f"{sname}: search complexity={sc} < 100 (expected 100-table join) at {gate}"
          )

  # G2+: EXPLAIN ANALYZE node observability >= 90% and Q15/Q49 CE recovery.
  if g >= 2:
    if results and (obs_pct is None or obs_pct < 90.0):
      failures.append(
          f"node observability={obs_pct}% (must be >= 90.0% at {gate})"
      )
    for pname, limit in G2_QERROR_LIMITS.items():
      r = by_name.get(pname)
      if r and not r.get("error"):
        qe = r.get("q_error")
        if qe is None or qe > limit:
          failures.append(
              f"{pname}: q_error={qe} (must be <= {limit} at {gate})"
          )

  # G3+: single-Memo, decorrelation, and pushdown across Q12/Q14/Q15/Q17/Q19-23/Q28/Q45/Q47/Q48.
  if g >= 3:
    for pname in G3_SINGLE_MEMO_PROBES:
      r = by_name.get(pname)
      if not r or r.get("error"):
        continue
      if not r.get("has_search"):
        failures.append(f"{pname}: missing single-Memo Search: at {gate}")
      if r.get("has_grouped_pipeline_fallback"):
        failures.append(f"{pname}: still uses GroupedPipeline fallback at {gate}")
      if r.get("has_derived_input"):
        failures.append(f"{pname}: opaque DerivedInput sub-Memo remains at {gate}")
    for pname in G3_DECORRELATED_PROBES:
      r = by_name.get(pname)
      if r and not r.get("error") and r.get("has_correlated_subquery"):
        failures.append(f"{pname}: correlated subquery not decorrelated at {gate}")
    if (r := by_name.get("Q17_groupby_plus_window")) and not r.get("error"):
      if r.get("has_legacy_wg_wrapper"):
        failures.append(
            f"Q17_groupby_plus_window: legacy __tinylamb_wg/__tinylamb_agg_win wrapper remains at {gate}"
        )
    if (r := by_name.get("Q45_rollup")) and not r.get("error"):
      if r.get("pipeline_fact_scans", 0) > 1:
        failures.append(
            f"Q45_rollup: scans fact {r['pipeline_fact_scans']}x "
            f"(must be <= 1 via native GROUPING SETS / lattice at {gate})"
        )
    if (r := by_name.get("Q48_union_filter_push")) and not r.get("error"):
      if r.get("has_outer_union_filter"):
        failures.append(
            f"Q48_union_filter_push: outer filter u.a = 0 not pushed below SetOperation at {gate}"
        )

  # G4+: Q32 IndexSkipScan and Q46 IEJoin.
  if g >= 4:
    if (r := by_name.get("Q32_idx_skip_nonlead")) and not r.get("error"):
      if not r.get("has_index_skip_scan") or r.get("has_full_scan_fact"):
        failures.append(
            f"Q32_idx_skip_nonlead: expected IndexSkipScan without FullScan: fact "
            f"(skip_scan={r.get('has_index_skip_scan')}, "
            f"full_scan={r.get('has_full_scan_fact')}) at {gate}"
        )
    if (r := by_name.get("Q46_ineq_join")) and not r.get("error"):
      if not r.get("has_ie_join") or r.get("has_bnlj"):
        failures.append(
            f"Q46_ineq_join: expected IEJoin without BatchNestedLoopJoin "
            f"(ie_join={r.get('has_ie_join')}, bnlj={r.get('has_bnlj')}) at {gate}"
        )

  # G5: all G0-G4 assertions plus zero spills & <= 64 MiB grants across all
  # 53 tiny 10k-row probes (frontier-join/MV/L1a gates live in frontier_bench.py).
  if g >= 5:
    for r in results:
      if r.get("error"):
        continue
      if r.get("spill_bytes", 0) > 0 and r["name"] not in G0_NO_SPILL_PROBES:
        failures.append(
            f"{r['name']}: unexpected spill_bytes={r['spill_bytes']} at {gate}"
        )
      gb = r.get("granted_bytes")
      if (
          gb is not None
          and gb > G0_MAX_GRANTED_BYTES
          and r["name"] not in G0_GRANT_CHECK_PROBES
      ):
        failures.append(
            f"{r['name']}: granted_bytes={gb} exceeds {G0_MAX_GRANTED_BYTES} at {gate}"
        )

  return failures, summary


def _run_probe_list(
    binary: Path,
    setup_sql: str,
    probes: list[Probe],
    *,
    threads: int = 4,
    timeout_s: float = 30.0,
    raw_blocks: list[str] | None = None,
    prefix: str = "tinylamb_probes_",
) -> list[dict[str, Any]]:
  """Load + ANALYZE `setup_sql`, then run each probe in a reopened process."""
  if not probes:
    return []
  work = Path(tempfile.mkdtemp(prefix=prefix))
  db = work / "probe_db"
  env = os.environ.copy()
  env["TINYLAMB_MAX_THREADS"] = str(threads)
  results: list[dict[str, Any]] = []

  try:
    sp = subprocess.run(
        [str(binary), str(db)],
        input=setup_sql,
        capture_output=True,
        text=True,
        env=env,
        timeout=max(120.0, timeout_s * 4),
    )
    if sp.returncode != 0 or _SQL_ERR_RE.search(sp.stdout + "\n" + sp.stderr):
      raise RuntimeError(
          f"setup failed (rc={sp.returncode}): "
          f"{(sp.stderr or sp.stdout).strip()[:800]}"
      )

    for probe in probes:
      if probe.pre_sql:
        pp = subprocess.run(
            [str(binary), str(db)],
            input=probe.pre_sql,
            capture_output=True,
            text=True,
            env=env,
            timeout=timeout_s,
        )
        if pp.returncode != 0 or _SQL_ERR_RE.search(pp.stdout + "\n" + pp.stderr):
          results.append({
              "name": probe.name,
              "sql": probe.sql,
              "error": f"pre_sql failed: {(pp.stderr or pp.stdout).strip()[:400]}",
          })
          continue

      explain_kw = "EXPLAIN" if probe.explain_only else "EXPLAIN ANALYZE"
      try:
        rp = subprocess.run(
            [str(binary), str(db)],
            input=f"{explain_kw} {probe.sql}\n",
            capture_output=True,
            text=True,
            env=env,
            timeout=timeout_s,
        )
      except subprocess.TimeoutExpired:
        results.append({
            "name": probe.name,
            "sql": probe.sql,
            "error": f"timeout after {timeout_s}s",
        })
        continue

      if raw_blocks is not None:
        raw_blocks.append(
            f"===== {probe.name} (rc={rp.returncode}) =====\n"
            f"SQL: {probe.sql}\n{rp.stdout.strip()}\n"
            + (f"[STDERR] {rp.stderr.strip()}\n" if rp.stderr.strip() else "")
        )

      combined = rp.stdout + "\n" + rp.stderr
      if rp.returncode != 0 or _SQL_ERR_RE.search(combined):
        err_msg = (rp.stderr.strip() or rp.stdout.strip()).splitlines()
        results.append({
            "name": probe.name,
            "sql": probe.sql,
            "error": (err_msg[0] if err_msg else f"rc={rp.returncode}")[:400],
        })
        continue

      rec = parse_explain_output(rp.stdout)
      rec["name"] = probe.name
      rec["sql"] = probe.sql
      rec["expected_rows"] = probe.expected_rows
      rec["error"] = None
      rec["result_mismatch"] = None

      if probe.expected_rows is not None:
        if rec["actual_rows"] is None:
          rec["result_mismatch"] = (
              f"actual_rows=None (missing telemetry) != expected={probe.expected_rows}"
          )
        elif rec["actual_rows"] != probe.expected_rows:
          rec["result_mismatch"] = (
              f"actual_rows={rec['actual_rows']} != expected={probe.expected_rows}"
          )

      if probe.expected_output is not None and rec["result_mismatch"] is None:
        vp = subprocess.run(
            [str(binary), str(db)],
            input=f"{probe.sql}\n",
            capture_output=True,
            text=True,
            env=env,
            timeout=timeout_s,
        )
        vp_combined = vp.stdout + "\n" + vp.stderr
        if vp.returncode != 0 or _SQL_ERR_RE.search(vp_combined):
          rec["error"] = f"verify SELECT failed: {(vp.stderr or vp.stdout).strip()[:300]}"
        else:
          got_rows = tuple(
              ln.strip() for ln in vp.stdout.splitlines()
              if ln.strip().startswith("[") and ln.strip().endswith("]")
          )
          if got_rows != probe.expected_output:
            rec["result_mismatch"] = (
                f"got {list(got_rows)} != expected {list(probe.expected_output)}"
            )

      results.append(rec)
  finally:
    shutil.rmtree(work, ignore_errors=True)
  return results


def run_probes(
    binary: Path,
    *,
    threads: int = 4,
    timeout_s: float = 30.0,
    only_filter: str | None = None,
    save_raw: Path | None = None,
    raw_blocks: list[str] | None = None,
) -> list[dict[str, Any]]:
  """Load + ANALYZE, then execute every core probe in a separate reopened process."""
  probes = build_probes()
  if only_filter:
    pat = re.compile(only_filter)
    probes = [p for p in probes if pat.search(p.name)]
  blocks = raw_blocks if raw_blocks is not None else []
  results = _run_probe_list(
      binary,
      build_setup_sql(),
      probes,
      threads=threads,
      timeout_s=timeout_s,
      raw_blocks=blocks,
      prefix="tinylamb_probes_",
  )
  if save_raw is not None:
    save_raw.parent.mkdir(parents=True, exist_ok=True)
    save_raw.write_text("\n".join(blocks), encoding="utf-8")
  return results


def run_scale_join_probes(
    binary: Path,
    *,
    threads: int = 4,
    timeout_s: float = 30.0,
    only_filter: str | None = None,
    raw_blocks: list[str] | None = None,
) -> list[dict[str, Any]]:
  """Run G1+ 15-table star and N=100 join smoke probes in an isolated temp DB."""
  probes = build_scale_join_probes()
  if only_filter:
    pat = re.compile(only_filter)
    probes = [p for p in probes if pat.search(p.name)]
  return _run_probe_list(
      binary,
      build_scale_join_setup_sql(),
      probes,
      threads=threads,
      timeout_s=max(timeout_s, 30.0),
      raw_blocks=raw_blocks,
      prefix="tinylamb_scale_probes_",
  )


def main(argv: list[str] | None = None) -> int:
  parser = argparse.ArgumentParser(
      description="Run Report C 49+4 optimizer EXPLAIN ANALYZE probes (reopen)."
  )
  parser.add_argument(
      "--binary",
      type=Path,
      default=Path("build/tinylamb"),
      help="Built `tinylamb` CLI binary.",
  )
  parser.add_argument(
      "--gate",
      choices=GATES,
      default=None,
      help="Enforce gate assertions (omit for report-only).",
  )
  parser.add_argument("--threads", type=int, default=4)
  parser.add_argument("--timeout", type=float, default=30.0)
  parser.add_argument("--filter", default=None, help="Regex filter on probe name.")
  parser.add_argument("--json", type=Path, default=None, help="Output JSON path.")
  parser.add_argument("--save-raw", type=Path, default=None, help="Save raw EXPLAIN text.")
  parser.add_argument(
      "--include-scale-joins",
      action="store_true",
      help="Also run G1+ 15-table star & N=100 join smoke probes "
      "(auto-enabled for --gate G1..G5).",
  )
  parser.add_argument(
      "--list-probes",
      action="store_true",
      help="Print probe catalog and exit 0.",
  )
  args = parser.parse_args(argv)

  if args.list_probes:
    for p in build_probes():
      print(f"{p.name}\texpected_rows={p.expected_rows}\t{p.sql}")
    for p in build_scale_join_probes():
      mode = "explain_only" if p.explain_only else "explain_analyze"
      print(f"{p.name}\texpected_rows={p.expected_rows}\t[{mode}, G1+]")
    return 0

  if not args.binary.is_file():
    print(f"optimizer-probes error: binary not found: {args.binary}", file=sys.stderr)
    return 2

  gate_num = int(args.gate[1:]) if args.gate is not None else -1
  want_scale = args.include_scale_joins or gate_num >= 1
  raw_blocks: list[str] = []
  results = run_probes(
      args.binary,
      threads=args.threads,
      timeout_s=args.timeout,
      only_filter=args.filter,
      raw_blocks=raw_blocks,
  )
  scale_results: list[dict[str, Any]] | None = None
  if want_scale:
    scale_results = run_scale_join_probes(
        args.binary,
        threads=args.threads,
        timeout_s=args.timeout,
        only_filter=args.filter,
        raw_blocks=raw_blocks,
    )
  if args.save_raw is not None:
    args.save_raw.parent.mkdir(parents=True, exist_ok=True)
    args.save_raw.write_text("\n".join(raw_blocks), encoding="utf-8")

  failures, summary = evaluate_probes(
      results,
      gate=args.gate,
      scale_results=scale_results,
      require_scale_joins=(gate_num >= 1 and not args.filter),
  )
  report: dict[str, Any] = {
      "schema": 1,
      "ok": not failures,
      "gate": args.gate,
      "summary": summary,
      "failures": failures,
      "probes": results,
  }
  if scale_results is not None:
    report["scale_joins"] = scale_results
  if args.json is not None:
    args.json.parent.mkdir(parents=True, exist_ok=True)
    args.json.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

  tag = args.gate or "report-only"
  status = "PASS" if not failures else "FAIL"
  scale_tok = (
      f" scale_joins={summary['scale_joins_ok']}/{summary['scale_joins_total']}"
      if scale_results is not None
      else ""
  )
  print(
      f"optimizer-probes [{tag}] {status}: total={summary['total_probes']} "
      f"errors={summary['errors']} wrong={summary['wrong_results']} "
      f"q_geo={summary['q_error_geomean']} q_max={summary['q_error_max']} "
      f"spilled={len(summary['spilled_probes'])} "
      f"max_granted={summary['max_granted_bytes']}B "
      f"stages={summary['total_stages']} "
      f"obs={summary['node_observability_pct']}% "
      f"({summary['nodes_observed']}/{summary['nodes_total']}){scale_tok}"
  )
  for f in failures:
    print(f"  FAIL: {f}")
  return 0 if not failures else 1


if __name__ == "__main__":
  raise SystemExit(main())
