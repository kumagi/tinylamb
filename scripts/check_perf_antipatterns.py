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
"""perf-antipatterns-lint: prevent hot-path performance & governance regressions.

Scans production C++ sources (same scope as check_ooc_invariants.py) — plus
non-test Python tooling for undocumented env vars — for 5 governed patterns:

  1. quadratic_reserve:        self-referential `X.reserve(X.size() + ...)`
                               (use `ReserveGeometric` or pre-size outside loops)
  2. raw_getenv:               `std::getenv(` / `getenv(` outside
                               `common/platform/process.cpp` (use `platform::GetEnv`)
  3. raw_thread /              raw `std::thread` / `std::jthread` or direct
     raw_hardware_concurrency: `std::thread::hardware_concurrency()` outside
                               permitted runtime files (use `ParallelPool` /
                               `ParallelWorkerCount` / `CpuSet`)
  4. test_literal:             test-only literals (`"TESTENUM"`, etc.) in
                               production C++ sources
  5. undocumented_env_var:     quoted `TINYLAMB_*` runtime env var tokens not
                               documented in `docs/environment_variables.md`

Existing debt lives in DEFAULT_ALLOWLIST with exact per-(file, category) upper
bounds so new violations always exit 1 while Phase 1-3 debt paydown shrinks
counts cleanly (pass `--strict-stale` to fail on shrinkable allowlist entries,
or `--print-allowlist` to regenerate tightened bounds).
"""

from __future__ import annotations

import argparse
from collections import Counter
from pathlib import Path
import re
import sys

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
  sys.path.insert(0, str(SCRIPT_DIR))
import check_ooc_invariants as coi  # noqa: E402

ROOT = SCRIPT_DIR.parent

ALLOWED_RAW_GETENV_FILES = frozenset({"common/platform/process.cpp"})
ALLOWED_RAW_THREAD_FILES = frozenset({
    "common/parallel_work.cpp",
    "common/platform/cpu_affinity.cpp",
})

# CMake cache variable names read from CMakeCache.txt (not runtime env vars).
CMAKE_CACHE_VAR_NAMES = frozenset({
    "TINYLAMB_ALLOCATOR",
    "TINYLAMB_ARCH",
    "TINYLAMB_ENABLE_LTO",
    "TINYLAMB_ENABLE_RE2",
    "TINYLAMB_RE2_LIBRARY",
})

QUADRATIC_RESERVE_RE = re.compile(
    r"\b([A-Za-z_]\w*(?:(?:\.|->)[A-Za-z_]\w*)*)\s*(?:\.|->)\s*reserve\s*\(\s*"
    r"\1\s*(?:\.|->)\s*size\s*\(\s*\)\s*\+"
)
RAW_GETENV_RE = re.compile(r"\b(?:std::)?getenv\s*\(")
RAW_THREAD_RE = re.compile(
    r"\bstd::(?:jthread\b|thread\b(?!::(?:hardware_concurrency|id)\b))"
)
RAW_HWCONC_RE = re.compile(r"\bstd::thread::hardware_concurrency\s*\(")
TEST_LITERAL_RE = re.compile(
    r'"(?:TESTENUM|TEST_ONLY_LITERAL|FAKE_TEST_TABLE)"'
)
ENV_LITERAL_RE = re.compile(r"""["'](TINYLAMB_[A-Z0-9_]+)["']""")
DOC_ENV_TOKEN_RE = re.compile(r"\bTINYLAMB_[A-Z0-9_]+\b")

# Exact per-(relative_path, category) upper bounds recorded at Phase 0 head
# (e456fa09). Pay these down toward 0 across Phases 1-3; never raise them.
DEFAULT_ALLOWLIST: dict[tuple[str, str], int] = {
    ("cloud/flock/flock_exchange.cpp", "raw_thread"): 4,
    ("cloud/flock/flock_node.cpp", "raw_thread"): 1,
    ("common/platform/time_zone.cpp", "quadratic_reserve"): 2,
    ("common/spill/spill_store.cpp", "quadratic_reserve"): 2,
    ("database/database.cpp", "quadratic_reserve"): 1,
    ("executor/columnar_tlcs_scan_executor.cpp", "raw_hardware_concurrency"): 2,
    ("executor/columnar_tlcs_scan_executor.cpp", "test_literal"): 3,
    ("executor/data_chunk.cpp", "quadratic_reserve"): 5,
    ("executor/detail/build_input.cpp", "quadratic_reserve"): 1,
    ("executor/detail/build_input.cpp", "raw_thread"): 9,
    ("executor/detail/build_input.cpp", "raw_hardware_concurrency"): 7,
    ("executor/detail/build_input_joins.cpp", "raw_hardware_concurrency"): 1,
    ("executor/detail/columnar_join.cpp", "raw_hardware_concurrency"): 1,
    ("executor/detail/columnar_table.cpp", "quadratic_reserve"): 2,
    ("executor/detail/columnar_table.cpp", "raw_hardware_concurrency"): 3,
    ("executor/detail/columnar_table.hpp", "quadratic_reserve"): 1,
    ("executor/detail/columnar_tlcs_fast_path.cpp", "raw_hardware_concurrency"): 7,
    ("executor/detail/fused_grouped_join_stream.cpp", "raw_thread"): 1,
    ("executor/detail/fused_grouped_join_stream.cpp", "raw_hardware_concurrency"): 1,
    ("executor/detail/inner_row_join.cpp", "raw_hardware_concurrency"): 3,
    ("executor/detail/linear_chained_hash_table.cpp", "quadratic_reserve"): 1,
    ("executor/detail/ooc/external_sorter.cpp", "quadratic_reserve"): 1,
    ("executor/detail/ooc/recursive_partitioner.cpp", "quadratic_reserve"): 1,
    ("executor/detail/parallel_scan_filter.cpp", "quadratic_reserve"): 1,
    ("executor/detail/parallel_scan_filter.cpp", "raw_thread"): 1,
    ("executor/detail/parallel_scan_filter.cpp", "raw_hardware_concurrency"): 2,
    ("executor/detail/parallel_table_scan.cpp", "quadratic_reserve"): 4,
    ("executor/detail/parallel_table_scan.cpp", "raw_hardware_concurrency"): 3,
    ("executor/detail/partitioned_aggregate_topk.cpp", "raw_hardware_concurrency"): 2,
    ("executor/detail/pipeline/ooc_hash_join_sink.cpp", "quadratic_reserve"): 1,
    ("executor/detail/relation.cpp", "quadratic_reserve"): 1,
    ("executor/detail/relational_sort_limit.cpp", "test_literal"): 2,
    ("executor/detail/row_join.cpp", "raw_hardware_concurrency"): 1,
    ("executor/detail/row_join_internal.hpp", "quadratic_reserve"): 1,
    ("executor/detail/scan_filter.cpp", "raw_thread"): 3,
    ("executor/detail/scan_filter.cpp", "raw_hardware_concurrency"): 3,
    ("executor/detail/scan_source.cpp", "quadratic_reserve"): 1,
    ("executor/detail/scan_source.cpp", "raw_thread"): 1,
    ("executor/detail/scan_source.cpp", "raw_hardware_concurrency"): 1,
    ("executor/detail/subquery_runtime.cpp", "quadratic_reserve"): 2,
    ("executor/detail/subquery_runtime.cpp", "raw_thread"): 1,
    ("executor/detail/subquery_runtime.cpp", "raw_hardware_concurrency"): 2,
    ("executor/detail/subquery_runtime.hpp", "quadratic_reserve"): 1,
    ("executor/detail/typed_stream_aggregate.cpp", "raw_thread"): 1,
    ("executor/detail/typed_stream_aggregate.cpp", "raw_hardware_concurrency"): 4,
    ("executor/detail/typed_stream_aggregate_compact.cpp", "quadratic_reserve"): 1,
    ("executor/detail/typed_stream_aggregate_compact.cpp", "raw_hardware_concurrency"): 5,
    ("executor/detail/typed_stream_aggregate_direct.cpp", "raw_hardware_concurrency"): 2,
    ("executor/detail/typed_stream_aggregate_internal.hpp", "quadratic_reserve"): 1,
    ("executor/detail/typed_stream_aggregate_partitioned.cpp", "raw_hardware_concurrency"): 7,
    ("executor/detail/window_eval.cpp", "raw_hardware_concurrency"): 9,
    ("executor/detail/window_eval_columnar.cpp", "raw_hardware_concurrency"): 10,
    ("executor/grouped_aggregate.cpp", "raw_thread"): 1,
    ("executor/hash_join.cpp", "raw_thread"): 4,
    ("executor/hash_join.hpp", "raw_hardware_concurrency"): 3,
    ("executor/parallel_aggregation.cpp", "raw_thread"): 1,
    ("executor/parallel_aggregation.hpp", "raw_hardware_concurrency"): 1,
    ("executor/parallel_hash_join.hpp", "raw_hardware_concurrency"): 1,
    ("executor/parallel_index_scan.hpp", "raw_thread"): 1,
    ("executor/parallel_merge_join.cpp", "raw_thread"): 1,
    ("executor/parallel_merge_join.hpp", "raw_hardware_concurrency"): 1,
    ("executor/parallel_scan.cpp", "raw_thread"): 1,
    ("executor/parallel_scan.hpp", "raw_thread"): 1,
    ("executor/parallel_scan.hpp", "raw_hardware_concurrency"): 1,
    ("executor/pipeline_lowering.cpp", "raw_hardware_concurrency"): 1,
    ("executor/relational.cpp", "quadratic_reserve"): 1,
    ("executor/relational.cpp", "raw_thread"): 1,
    ("executor/relational.cpp", "raw_hardware_concurrency"): 1,
    ("executor/relational_factory.cpp", "raw_hardware_concurrency"): 9,
    ("executor/relational_projection.cpp", "raw_thread"): 1,
    ("executor/relational_projection.cpp", "raw_hardware_concurrency"): 2,
    ("executor/relational_scalar_counts.cpp", "raw_thread"): 2,
    ("executor/relational_scalar_counts.cpp", "raw_hardware_concurrency"): 3,
    ("executor/set_operation.cpp", "raw_hardware_concurrency"): 1,
    ("executor/sort.cpp", "raw_thread"): 1,
    ("executor/sort.cpp", "test_literal"): 3,
    ("executor/topn.cpp", "quadratic_reserve"): 1,
    ("expression/cast_expression.cpp", "quadratic_reserve"): 1,
    ("expression/proto_text.cpp", "test_literal"): 1,
    ("plan/cascades.cpp", "quadratic_reserve"): 1,
    ("plan/index_only_scan_plan.cpp", "test_literal"): 2,
    ("plan/index_scan_plan.cpp", "test_literal"): 1,
    ("plan/index_scan_plan.hpp", "test_literal"): 1,
    ("query/googlesql_compliance_file.cpp", "quadratic_reserve"): 3,
    ("query/googlesql_frontend.cpp", "raw_thread"): 4,
    ("query/select_grouped_rewrites.cpp", "quadratic_reserve"): 1,
    ("query/select_set_and_join_rewrites.cpp", "quadratic_reserve"): 2,
    ("query/sql_engine.cpp", "quadratic_reserve"): 1,
    ("query/sql_ooc_fuzz_main.cpp", "raw_thread"): 2,
    ("query/tpch_select_rewrites.cpp", "quadratic_reserve"): 2,
    ("recovery/checkpoint_manager.cpp", "raw_thread"): 2,
    ("recovery/checkpoint_manager.hpp", "raw_thread"): 1,
    ("recovery/logger.cpp", "raw_thread"): 1,
    ("recovery/logger.hpp", "raw_thread"): 1,
    ("recovery/recovery_manager.cpp", "raw_hardware_concurrency"): 1,
    ("server/postgres_server.cpp", "raw_thread"): 4,
    ("server/postgres_server.cpp", "raw_hardware_concurrency"): 2,
    ("server/postgres_server_main.cpp", "raw_thread"): 3,
    ("table/lstable_bridge.cpp", "raw_thread"): 1,
    ("table/lstable_bridge.cpp", "raw_hardware_concurrency"): 1,
    ("table/memtable/memtable.cpp", "quadratic_reserve"): 1,
    ("table/pax_chunk/pax_chunk_aggregate.cpp", "raw_hardware_concurrency"): 3,
    ("table/pax_chunk/pax_chunk_encode.cpp", "quadratic_reserve"): 3,
    ("table/pax_chunk/pax_chunk_scan.cpp", "quadratic_reserve"): 1,
    ("table/tlcs_file.cpp", "raw_hardware_concurrency"): 3,
    ("transaction/transaction_manager.cpp", "quadratic_reserve"): 1,
    ("transaction/transaction_manager.cpp", "raw_thread"): 2,
    ("transaction/transaction_manager.hpp", "raw_thread"): 3,
    ("type/collation.cpp", "test_literal"): 1,
    ("type/value.cpp", "quadratic_reserve"): 1,
}


def documented_env_vars(root: Path) -> set[str] | None:
  doc_path = root / "docs" / "environment_variables.md"
  if not doc_path.is_file():
    return None
  return set(DOC_ENV_TOKEN_RE.findall(doc_path.read_text(encoding="utf-8", errors="replace")))


def _python_env_files(root: Path):
  for sub in ("scripts", "benchmark/comparison"):
    base = root / sub
    if not base.is_dir():
      continue
    for path in sorted(base.rglob("*.py")):
      if path.name.endswith("_test.py") or path.name == "check_perf_antipatterns.py":
        continue
      yield path


def scan_repo(root: Path) -> tuple[Counter, dict[str, list[str]]]:
  """Scan root and return (counts[(rel, category)], undocumented_env_details[rel])."""
  counts: Counter = Counter()
  undoc_details: dict[str, list[str]] = {}
  doc_vars = documented_env_vars(root)

  for path in sorted(coi.production_files(root)):
    rel_s = path.relative_to(root).as_posix()
    raw = path.read_text(encoding="utf-8", errors="replace")
    stripped = coi.strip_comments_and_strings(raw)

    n_res = len(QUADRATIC_RESERVE_RE.findall(stripped))
    if n_res:
      counts[(rel_s, "quadratic_reserve")] += n_res

    if rel_s not in ALLOWED_RAW_GETENV_FILES:
      n_getenv = len(RAW_GETENV_RE.findall(stripped))
      if n_getenv:
        counts[(rel_s, "raw_getenv")] += n_getenv

    if rel_s not in ALLOWED_RAW_THREAD_FILES:
      n_thread = len(RAW_THREAD_RE.findall(stripped))
      if n_thread:
        counts[(rel_s, "raw_thread")] += n_thread
      n_hw = len(RAW_HWCONC_RE.findall(stripped))
      if n_hw:
        counts[(rel_s, "raw_hardware_concurrency")] += n_hw

    n_lit = len(TEST_LITERAL_RE.findall(raw))
    if n_lit:
      counts[(rel_s, "test_literal")] += n_lit

    if doc_vars is not None:
      missing = sorted({
          m.group(1)
          for m in ENV_LITERAL_RE.finditer(raw)
          if m.group(1) not in doc_vars and m.group(1) not in CMAKE_CACHE_VAR_NAMES
      })
      if missing:
        counts[(rel_s, "undocumented_env_var")] += len(missing)
        undoc_details[rel_s] = missing

  if doc_vars is not None:
    for path in _python_env_files(root):
      rel_s = path.relative_to(root).as_posix()
      raw = path.read_text(encoding="utf-8", errors="replace")
      missing = sorted({
          m.group(1)
          for m in ENV_LITERAL_RE.finditer(raw)
          if m.group(1) not in doc_vars and m.group(1) not in CMAKE_CACHE_VAR_NAMES
      })
      if missing:
        counts[(rel_s, "undocumented_env_var")] += len(missing)
        undoc_details[rel_s] = missing

  return counts, undoc_details


def check_repo(
    root: Path,
    allowlist: dict[tuple[str, str], int] | None = None,
    *,
    strict_stale: bool = False,
) -> tuple[list[str], list[str], Counter]:
  """Return (errors, stale_notes, counts)."""
  if allowlist is None:
    allowlist = DEFAULT_ALLOWLIST
  counts, undoc_details = scan_repo(root)
  errors: list[str] = []
  stale: list[str] = []

  for (rel_s, cat), limit in sorted(allowlist.items()):
    actual = counts.get((rel_s, cat), 0)
    if not (root / rel_s).is_file():
      stale.append(f"{rel_s}: allowlist entry for {cat} can be removed (file deleted)")
    elif actual < limit:
      stale.append(
          f"{rel_s}: allowlist entry for {cat} can be tightened ({limit} -> {actual})"
      )

  for (rel_s, cat), count in sorted(counts.items()):
    allowed = allowlist.get((rel_s, cat), 0)
    if count > allowed:
      extra = ""
      if cat == "undocumented_env_var" and rel_s in undoc_details:
        extra = f" [{', '.join(undoc_details[rel_s])}]"
      errors.append(
          f"{rel_s}: {cat} count {count} exceeds allowlist {allowed}{extra}"
      )

  if strict_stale:
    errors.extend(stale)
  return errors, stale, counts


def main(argv: list[str] | None = None) -> int:
  parser = argparse.ArgumentParser(description=__doc__)
  parser.add_argument("--root", type=Path, default=ROOT)
  parser.add_argument(
      "--strict-stale",
      action="store_true",
      help="Fail if any allowlist entry can be tightened or removed",
  )
  parser.add_argument(
      "--print-allowlist",
      action="store_true",
      help="Print regenerated DEFAULT_ALLOWLIST entries for current repo state",
  )
  args = parser.parse_args(argv)

  if args.print_allowlist:
    counts, _ = scan_repo(args.root)
    for (rel_s, cat), n in sorted(counts.items()):
      if cat != "undocumented_env_var":
        print(f"    ({rel_s!r}, {cat!r}): {n},")
    return 0

  errors, stale, counts = check_repo(args.root, strict_stale=args.strict_stale)
  if errors:
    for err in errors:
      print(f"perf-antipatterns-lint violation: {err}", file=sys.stderr)
    return 1

  by_cat: Counter = Counter()
  for (_, cat), n in counts.items():
    by_cat[cat] += n
  summary = ", ".join(f"{k}={v}" for k, v in sorted(by_cat.items()))
  print(
      f"perf-antipatterns-lint OK ({sum(counts.values())} allowlisted across "
      f"{len(counts)} entries: {summary})"
  )
  if stale:
    print(
        f"  note: {len(stale)} allowlist entry/entries can be tightened "
        "(run with --print-allowlist)"
    )
  return 0


if __name__ == "__main__":
  raise SystemExit(main())
