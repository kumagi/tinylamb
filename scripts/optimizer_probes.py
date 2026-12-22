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


@dataclasses.dataclass(frozen=True)
class Probe:
  name: str
  sql: str
  expected_rows: int | None = None
  # Exact CLI row lines (ordered) verified via a separate plain SELECT run.
  expected_output: tuple[str, ...] | None = None
  # Optional check on SQL executed after setup (Q49 appends 500 rows first).
  pre_sql: str | None = None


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
  has_buffered_sort = False
  has_topn = False
  has_grouped_pipeline_fallback = False
  has_df_unsupported = False
  has_redundant_in_sel = False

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
    elif st.startswith("Pipeline:"):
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
  }


def evaluate_probes(
    results: list[dict[str, Any]],
    gate: str | None = None,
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

  failures: list[str] = []
  if gate is None:
    return failures, summary
  if gate not in GATES:
    raise ValueError(f"unknown gate: {gate!r}")
  if not results:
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

  # G2+: EXPLAIN ANALYZE node observability >= 90%.
  if g >= 2 and (obs_pct is None or obs_pct < 90.0):
    failures.append(
        f"node observability={obs_pct}% (must be >= 90.0% at {gate})"
    )

  return failures, summary


def run_probes(
    binary: Path,
    *,
    threads: int = 4,
    timeout_s: float = 30.0,
    only_filter: str | None = None,
    save_raw: Path | None = None,
) -> list[dict[str, Any]]:
  """Load + ANALYZE, then execute every probe in a separate reopened process."""
  probes = build_probes()
  if only_filter:
    pat = re.compile(only_filter)
    probes = [p for p in probes if pat.search(p.name)]

  work = Path(tempfile.mkdtemp(prefix="tinylamb_probes_"))
  db = work / "probe_db"
  env = os.environ.copy()
  env["TINYLAMB_MAX_THREADS"] = str(threads)
  raw_blocks: list[str] = []
  results: list[dict[str, Any]] = []

  try:
    sp = subprocess.run(
        [str(binary), str(db)],
        input=build_setup_sql(),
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

      try:
        rp = subprocess.run(
            [str(binary), str(db)],
            input=f"EXPLAIN ANALYZE {probe.sql}\n",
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

  if save_raw is not None:
    save_raw.parent.mkdir(parents=True, exist_ok=True)
    save_raw.write_text("\n".join(raw_blocks), encoding="utf-8")
  return results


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
      "--list-probes",
      action="store_true",
      help="Print probe catalog and exit 0.",
  )
  args = parser.parse_args(argv)

  if args.list_probes:
    for p in build_probes():
      print(f"{p.name}\texpected_rows={p.expected_rows}\t{p.sql}")
    return 0

  if not args.binary.is_file():
    print(f"optimizer-probes error: binary not found: {args.binary}", file=sys.stderr)
    return 2

  results = run_probes(
      args.binary,
      threads=args.threads,
      timeout_s=args.timeout,
      only_filter=args.filter,
      save_raw=args.save_raw,
  )
  failures, summary = evaluate_probes(results, gate=args.gate)
  report = {
      "schema": 1,
      "ok": not failures,
      "gate": args.gate,
      "summary": summary,
      "failures": failures,
      "probes": results,
  }
  if args.json is not None:
    args.json.parent.mkdir(parents=True, exist_ok=True)
    args.json.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

  tag = args.gate or "report-only"
  status = "PASS" if not failures else "FAIL"
  print(
      f"optimizer-probes [{tag}] {status}: total={summary['total_probes']} "
      f"errors={summary['errors']} wrong={summary['wrong_results']} "
      f"q_geo={summary['q_error_geomean']} q_max={summary['q_error_max']} "
      f"spilled={len(summary['spilled_probes'])} "
      f"max_granted={summary['max_granted_bytes']}B "
      f"stages={summary['total_stages']} "
      f"obs={summary['node_observability_pct']}% "
      f"({summary['nodes_observed']}/{summary['nodes_total']})"
  )
  for f in failures:
    print(f"  FAIL: {f}")
  return 0 if not failures else 1


if __name__ == "__main__":
  raise SystemExit(main())
