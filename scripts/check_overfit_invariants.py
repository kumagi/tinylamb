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
"""overfit-invariants-lint: prevent new benchmark-overfit fast-path patterns.

Scans production *.hpp/*.cpp files under plan/, executor/, and query/
(excluding build*/, *_test*, *_fuzzer*, *_benchmark*, and fuzz query
generators) for four categories documented in overfit.md (§1.2, §8.4):
  - try_execute_dispatch: sequential `TryExecuteFoo(...)` fast-path calls or
    declarations that bypass unified candidate costing.
  - benchmark_vocab: non-#include string literals carrying internal benchmark
    magic prefixes (`__tpcds_`, `__tpch_`, `__ssb_`, `__clickbench_`, `__job_`)
    or benchmark schema table names (`store_sales`, `catalog_sales`,
    `web_sales`, `catalog_returns`, `store_returns`, `web_returns`,
    `customer_demographics`, `household_demographics`, `date_dim`, `lineitem`,
    `partsupp`).
  - exact_shape_arity: whole-query exact-arity guards (`== N` / `!= N` with
    `N >= 3`) on `Sources()`, `GroupBy()`, `SelectList()`, `OrderBy()`,
    `WithQueries()`, `UnionAll()`, `GroupingSets()`, or equivalent shape
    collections (`sources.size() != 11`, `GroupBy().size() != 3`, ...).
  - raw_row_threshold: inline comparisons of row-count expressions (`Rows()`,
    `TotalRows()`, `BackingColumnarRowCount()`, `*_rows`, `rows.size()`)
    against raw integer literals >= 10,000 outside calibrated cost models.

Existing legacy occurrences are frozen in DEFAULT_ALLOWLIST with exact per-file
upper bounds and may only shrink toward zero.
"""

import argparse
import os
import re
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

SCANNED_PREFIXES = ("plan/", "executor/", "query/")
IGNORED_FILES = frozenset({
    "query/sql_ooc_query_gen.cpp",
    "query/sql_ooc_query_gen.hpp",
})
BUILD_DIR_RE = re.compile(r"^(?:cmake-)?build(?:$|[-_.])")
TEST_PATTERN = re.compile(r"_test[\._]|_fuzzer|_benchmark\.")

TRY_EXECUTE_RE = re.compile(r"\bTryExecute[A-Z]\w*\s*\(")

BENCHMARK_VOCAB_RE = re.compile(
    r"(?:__tpcds_|__tpch_|__ssb_|__clickbench_|__job_|"
    r"\b(?:store_sales|catalog_sales|web_sales|catalog_returns|store_returns|"
    r"web_returns|customer_demographics|household_demographics|date_dim|"
    r"lineitem|partsupp)\b)",
    re.IGNORECASE,
)

SHAPE_ACCESSOR = (
    r"(?:(?:Sources|GroupBy|SelectList|OrderBy|WithQueries|UnionAll|"
    r"GroupingSets)\(\)"
    r"|\b(?:sources|tables|joins|group_by|select_list|left_indices|children|"
    r"predicates|conjuncts|relations|inputs|targets|aggregates|keys|columns))"
)
EXACT_SHAPE_ARITY_RE = re.compile(
    rf"(?:{SHAPE_ACCESSOR}\.size\(\)\s*(?:==|!=)\s*(?:[3-9]|\d{{2,}})[uUlL]*\b"
    rf"|\b(?:[3-9]|\d{{2,}})[uUlL]*\s*(?:==|!=)\s*{SHAPE_ACCESSOR}\.size\(\))"
)

ROW_EXPR = (
    r"(?:(?:Rows|TotalRows|BackingColumnarRowCount|AccessRowCount|"
    r"EmitRowCount)\(\)"
    r"|\b[A-Za-z_]\w*_rows(?:\s*\[[^\]]+\])?(?:\.size\(\))?"
    r"|\brows\.size\(\))"
)
BIG_INT = (
    r"(?<![0-9A-Za-z_xX.])[1-9][0-9']{4,}(?:[uUlL]{0,3})\b(?!\s*\.[0-9])"
)
RAW_ROW_THRESHOLD_RE = re.compile(
    rf"(?:{ROW_EXPR}\s*(?:<=|>=|<|>|==|!=)\s*{BIG_INT}"
    rf"|{BIG_INT}\s*(?:<=|>=|<|>|==|!=)\s*{ROW_EXPR})"
)

INCLUDE_DIRECTIVE_RE = re.compile(r"^#\s*include\b")

# Exact per-(relative_path, category) upper bounds for existing legacy debt.
# Shrink these numbers toward zero as overfit.md §9 migrates fast paths.
DEFAULT_ALLOWLIST = {
    ("executor/batch_nested_loop_join.cpp", "try_execute_dispatch"): 2,
    ("executor/batch_nested_loop_join.hpp", "try_execute_dispatch"): 1,
    ("executor/detail/analytics_factorized_join.cpp", "raw_row_threshold"): 14,
    ("executor/detail/build_input.cpp", "raw_row_threshold"): 34,
    ("executor/detail/build_input_joins.cpp", "raw_row_threshold"): 3,
    ("executor/detail/columnar_tlcs_fast_path.cpp", "raw_row_threshold"): 1,
    ("executor/detail/fused_dense_aggregates.cpp", "raw_row_threshold"): 1,
    ("executor/detail/fused_group_key_layout.cpp", "raw_row_threshold"): 3,
    ("executor/detail/fused_grouped_join.cpp", "raw_row_threshold"): 6,
    ("executor/detail/fused_grouped_join_stream.cpp", "raw_row_threshold"): 2,
    ("executor/detail/fused_raw_aggregates.cpp", "raw_row_threshold"): 2,
    ("executor/detail/fused_varchar_groups.cpp", "raw_row_threshold"): 1,
    ("executor/detail/inner_row_join.cpp", "raw_row_threshold"): 1,
    ("executor/detail/ooc/external_sorter.cpp", "exact_shape_arity"): 1,
    ("executor/detail/ordered_join_input.cpp", "raw_row_threshold"): 4,
    ("executor/detail/parallel_scan_filter.cpp", "raw_row_threshold"): 1,
    ("executor/detail/parallel_table_scan.cpp", "raw_row_threshold"): 1,
    ("executor/detail/relation.cpp", "raw_row_threshold"): 1,
    ("executor/detail/relational_fast_paths.hpp", "try_execute_dispatch"): 23,
    ("executor/detail/relational_rpt_transfer.cpp", "raw_row_threshold"): 3,
    ("executor/detail/scan_filter.cpp", "raw_row_threshold"): 4,
    ("executor/detail/scan_source.cpp", "raw_row_threshold"): 2,
    ("executor/detail/split_join.cpp", "exact_shape_arity"): 1,
    ("executor/detail/subquery_runtime.cpp", "raw_row_threshold"): 5,
    ("executor/detail/typed_stream_aggregate.cpp", "raw_row_threshold"): 5,
    ("executor/detail/typed_stream_aggregate_compact.cpp", "raw_row_threshold"): 4,
    ("executor/detail/typed_stream_aggregate_direct.cpp", "raw_row_threshold"): 2,
    ("executor/detail/window_eval.cpp", "raw_row_threshold"): 8,
    ("executor/relational.cpp", "raw_row_threshold"): 5,
    ("executor/relational.cpp", "try_execute_dispatch"): 26,
    ("executor/relational_group_thresholds.cpp", "exact_shape_arity"): 4,
    ("executor/relational_group_thresholds.cpp", "try_execute_dispatch"): 2,
    ("executor/relational_grouped_cte_joins.cpp", "exact_shape_arity"): 1,
    ("executor/relational_grouped_cte_joins.cpp", "try_execute_dispatch"): 1,
    ("executor/relational_intersect_counts.cpp", "exact_shape_arity"): 2,
    ("executor/relational_intersect_counts.cpp", "try_execute_dispatch"): 1,
    ("executor/relational_market_share.cpp", "exact_shape_arity"): 1,
    ("executor/relational_market_share.cpp", "try_execute_dispatch"): 2,
    ("executor/relational_ordered_fetch.cpp", "try_execute_dispatch"): 1,
    ("executor/relational_ordered_limits.cpp", "raw_row_threshold"): 1,
    ("executor/relational_ordered_limits.cpp", "try_execute_dispatch"): 3,
    ("executor/relational_preaggregation.cpp", "try_execute_dispatch"): 1,
    ("executor/relational_projection.cpp", "raw_row_threshold"): 2,
    ("executor/relational_quotient_set_counts.cpp", "exact_shape_arity"): 3,
    ("executor/relational_quotient_set_counts.cpp", "raw_row_threshold"): 1,
    ("executor/relational_quotient_set_counts.cpp", "try_execute_dispatch"): 2,
    ("executor/relational_return_counts.cpp", "exact_shape_arity"): 3,
    ("executor/relational_return_counts.cpp", "try_execute_dispatch"): 1,
    ("executor/relational_revenue_runs.cpp", "exact_shape_arity"): 3,
    ("executor/relational_revenue_runs.cpp", "try_execute_dispatch"): 1,
    ("executor/relational_scalar_counts.cpp", "raw_row_threshold"): 4,
    ("executor/relational_scalar_counts.cpp", "try_execute_dispatch"): 5,
    ("executor/relational_set_ops.cpp", "raw_row_threshold"): 1,
    ("executor/relational_witness_counts.cpp", "exact_shape_arity"): 1,
    ("executor/relational_witness_counts.cpp", "try_execute_dispatch"): 3,
    ("executor/set_operation.cpp", "raw_row_threshold"): 1,
    ("query/grouped_pipeline_lowering.cpp", "exact_shape_arity"): 3,
    ("query/select_grouped_rewrites.cpp", "benchmark_vocab"): 8,
    ("query/select_grouped_rewrites.cpp", "exact_shape_arity"): 2,
    ("query/select_grouped_rewrites.cpp", "raw_row_threshold"): 1,
    ("query/select_rewrites.cpp", "benchmark_vocab"): 2,
    ("query/select_set_and_join_rewrites.cpp", "benchmark_vocab"): 27,
    ("query/select_set_and_join_rewrites.cpp", "raw_row_threshold"): 4,
    ("query/sql_engine.cpp", "raw_row_threshold"): 3,
    ("query/tpch_select_rewrites.cpp", "benchmark_vocab"): 9,
    ("query/tpch_select_rewrites.cpp", "exact_shape_arity"): 2,
    ("query/tpch_select_rewrites.cpp", "raw_row_threshold"): 6,
}


def is_scanned_file(rel: Path) -> bool:
  s = rel.as_posix()
  if rel.suffix not in (".hpp", ".cpp"):
    return False
  if not s.startswith(SCANNED_PREFIXES):
    return False
  if s in IGNORED_FILES:
    return False
  if any(BUILD_DIR_RE.match(part) for part in rel.parts[:-1]):
    return False
  if TEST_PATTERN.search(s):
    return False
  return True


def tokenize_cpp(text: str) -> tuple[str, list[str]]:
  """Strips comments/strings from C++ source and extracts string literals.

  Applies C++ phase-2 backslash-newline splicing first, preserves digit
  separators (`1'000'000`) and character literals (`'\"'`), handles raw string
  literals (`R"delim(...)delim"`), and omits `#include "..."` paths from the
  returned literal list.
  """
  text = re.sub(r"\\\r?\n", "", text)
  out: list[str] = []
  literals: list[str] = []
  i = 0
  n = len(text)
  line_start = 0
  while i < n:
    ch = text[i]
    nxt = text[i + 1] if i + 1 < n else ""
    if ch == "\n":
      out.append("\n")
      i += 1
      line_start = i
    elif ch == "/" and nxt == "/":
      i += 2
      while i < n and text[i] != "\n":
        i += 1
    elif ch == "/" and nxt == "*":
      i += 2
      while i + 1 < n and not (text[i] == "*" and text[i + 1] == "/"):
        if text[i] == "\n":
          out.append("\n")
          line_start = i + 1
        i += 1
      i += 2
    elif ch == "'":
      prev = text[i - 1] if i > 0 else ""
      prefix = prev in ("L", "u", "U") or (i >= 2 and text[i - 2:i] == "u8")
      if prev.isalnum() and not prefix:
        out.append(ch)
        i += 1
        continue
      j = i + 1
      closing = -1
      while j < n and text[j] != "\n":
        if text[j] == "\\":
          j += 2
          continue
        if text[j] == "'":
          closing = j
          break
        j += 1
      if closing < 0:
        out.append(ch)
        i += 1
      else:
        out.append("''")
        i = closing + 1
    elif ch == '"':
      line_prefix = text[line_start:i].lstrip()
      is_include = bool(INCLUDE_DIRECTIVE_RE.match(line_prefix))
      is_raw = False
      if i > 0 and text[i - 1] == "R":
        r_pos = i - 1
        if r_pos >= 2 and text[r_pos - 2:r_pos] == "u8":
          prefix_start = r_pos - 2
        elif r_pos >= 1 and text[r_pos - 1] in ("L", "u", "U"):
          prefix_start = r_pos - 1
        else:
          prefix_start = r_pos
        if prefix_start == 0 or not (
            text[prefix_start - 1].isalnum() or text[prefix_start - 1] == "_"):
          d_end = i + 1
          while (d_end < n and d_end - (i + 1) <= 16 and
                 text[d_end] not in ("(", ")", "\\", " ", "\t", "\r", "\n",
                                     "\v", "\f")):
            d_end += 1
          if d_end < n and text[d_end] == "(":
            is_raw = True
            delim = text[i + 1:d_end]
            end_marker = ")" + delim + '"'
            close_idx = text.find(end_marker, d_end + 1)
            out.append('""')
            if close_idx < 0:
              body = text[d_end + 1:]
              out.append("\n" * body.count("\n"))
              i = n
            else:
              body = text[d_end + 1:close_idx]
              out.append("\n" * body.count("\n"))
              i = close_idx + len(end_marker)
            if not is_include:
              literals.append(body)
      if not is_raw:
        out.append('""')
        i += 1
        buf: list[str] = []
        while i < n and text[i] != '"':
          if text[i] == "\\" and i + 1 < n:
            buf.append(text[i:i + 2])
            i += 2
          else:
            if text[i] == "\n":
              out.append("\n")
              line_start = i + 1
            buf.append(text[i])
            i += 1
        i += 1
        if not is_include:
          literals.append("".join(buf))
    else:
      out.append(ch)
      i += 1
  return "".join(out), literals


def production_files(root: Path):
  for directory, dirs, files in os.walk(root):
    rel_dir = Path(directory).relative_to(root)
    dirs[:] = [
        name for name in dirs
        if not BUILD_DIR_RE.match(name) and name != ".git"
    ]
    for name in files:
      rel = rel_dir / name
      if is_scanned_file(rel) and (root / rel).is_file():
        yield root / rel


def scan_repo(root: Path) -> Counter:
  counts: Counter = Counter()
  for path in sorted(production_files(root)):
    rel_s = path.relative_to(root).as_posix()
    raw = path.read_text(encoding="utf-8", errors="replace")
    code, literals = tokenize_cpp(raw)
    if n := len(TRY_EXECUTE_RE.findall(code)):
      counts[(rel_s, "try_execute_dispatch")] += n
    if n := sum(1 for lit in literals if BENCHMARK_VOCAB_RE.search(lit)):
      counts[(rel_s, "benchmark_vocab")] += n
    if n := len(EXACT_SHAPE_ARITY_RE.findall(code)):
      counts[(rel_s, "exact_shape_arity")] += n
    if n := len(RAW_ROW_THRESHOLD_RE.findall(code)):
      counts[(rel_s, "raw_row_threshold")] += n
  return counts


def check_repo(root: Path, allowlist: dict | None = None,
               counts: Counter | None = None) -> list[str]:
  if allowlist is None:
    allowlist = DEFAULT_ALLOWLIST
  if counts is None:
    counts = scan_repo(root)
  errors: list[str] = []
  for (rel_s, cat), limit in sorted(allowlist.items()):
    if not (root / rel_s).is_file():
      errors.append(f"{rel_s}: stale allowlist entry for {cat}; file is missing")
    elif counts.get((rel_s, cat), 0) == 0:
      errors.append(
          f"{rel_s}: stale allowlist entry for {cat} (limit {limit}, actual 0)")
  for (rel_s, cat), count in sorted(counts.items()):
    allowed = allowlist.get((rel_s, cat), 0)
    if count > allowed:
      errors.append(
          f"{rel_s}: {cat} count {count} exceeds allowlist {allowed}")
  return errors


def main() -> int:
  parser = argparse.ArgumentParser(description=__doc__)
  parser.add_argument("--root", type=Path, default=ROOT)
  args = parser.parse_args()
  try:
    counts = scan_repo(args.root)
  except OSError as exc:
    location = f"{exc.filename}: " if exc.filename else ""
    print(f"Overfit lint could not scan repository: {location}{exc}",
          file=sys.stderr)
    return 1
  errors = check_repo(args.root, counts=counts)
  if errors:
    for err in errors:
      print(f"Overfit lint violation: {err}", file=sys.stderr)
    return 1
  total = sum(counts.values())
  print(f"overfit-invariants-lint OK ({total} allowlisted occurrences across "
        f"{len(counts)} entries)")
  return 0


if __name__ == "__main__":
  sys.exit(main())
