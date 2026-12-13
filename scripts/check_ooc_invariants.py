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
"""ooc-invariants-lint: prevent new unbudgeted / full-materialization calls.

Scans production *.hpp/*.cpp files (outside build*/, scripts/, docs/, benchmark/,
tools/, and excluding *_test*, *_fuzzer*, *_benchmark*, main.cpp) for:
  - forced_reserve: ReserveForced( / AddForced( (definition + legacy sites)
  - charge_add:     QueryMemoryCharge::Add( / <charge>.Add( (internally calls
                    ReserveForced; existing sites are allowlisted, new calls
                    must use TryAdd / TryReserve)
  - collect:        QueryResult::Collect( / .Collect( / ->Collect(
  - read_all_rows:  ReadAllRows( / ReadAllPositioned(
  - grant_blind_rows: (T36) inside executor/detail/ooc/ and
    executor/detail/pipeline/ only: std::vector<Row>/std::vector<DataChunk>/
    DataChunk member declarations in files that carry NO case-sensitive
    budget API vocabulary (QueryMemoryGrant / QueryMemoryBudget /
    QueryMemoryCharge / ProcessMemoryBudget / ScopedMemoryReservation /
    LocalBatchCache / TryConsume / TryReserve / ReserveForced).  Generic
    std::vector::reserve() and DataChunk::Reserve() do NOT count as budget
    accounting.

Per ooca-v2.md (P0 / ADR 0003 / ADR 0006), new production code must use
pre-reservation and chunk streaming. Existing legacy calls live in
DEFAULT_ALLOWLIST with exact per-file upper bounds and shrink over P1-P6.
"""

import argparse
import os
import re
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# Non-production directory prefixes; generated build directories are also
# excluded in `is_scanned_file` (matching `check_layering.py`), without
# excluding source directories like `builder/` or files like `builder.cpp`.
IGNORED_PREFIXES = ("scripts/", "docs/", ".git/", "benchmark/", "tools/")
BUILD_DIR_RE = re.compile(r"^(?:cmake-)?build(?:$|[-_.])")
TEST_PATTERN = re.compile(r"_test[\._]|_fuzzer|_benchmark\.")

PATTERNS = {
    "forced_reserve": re.compile(r"\b(?:ReserveForced|AddForced)\s*\("),
    "charge_add": re.compile(
        r"\b(?:[A-Za-z0-9_]*[Cc]harge\w*\s*(?:\.|->)\s*Add|"
        r"QueryMemoryCharge::Add)\s*\("),
    "collect": re.compile(r"(?:->|\.|::)Collect\s*\("),
    "read_all_rows": re.compile(r"\bReadAll(?:Rows|Positioned)\s*\("),
}

CHARGE_VAR_DECL = re.compile(r"\bQueryMemoryCharge\s*(?:[*&]\s*)?([A-Za-z_]\w*)")

# grant_blind_rows (bug 36): applies only under these prefixes.
GRANT_BLIND_DIRS = ("executor/detail/ooc/", "executor/detail/pipeline/")

ROW_ACCUMULATOR = re.compile(
    r"\b(?:std::(?:vector|deque)<\s*(?:std::(?:vector|deque)<\s*)?"
    r"(?:Row|DataChunk)\s*>?(?:\s*>)?|DataChunk)\s+[A-Za-z_]\w*\s*[;{=\[]")
ROW_ALIAS = re.compile(
    r"\busing\s+([A-Za-z_]\w*)\s*=\s*"
    r"std::(?:vector|deque)<\s*(?:std::(?:vector|deque)<\s*)?(?:Row|DataChunk)\s*>")
# Case-sensitive budget API vocabulary only (BLD-08): std::vector::reserve()
# and DataChunk::Reserve() must NOT exempt a file from grant_blind_rows.
BUDGET_VOCAB = re.compile(
    r"\b(?:TryConsume|LocalBatchCache|TryReserve|TryReserveWithReclaim|"
    r"ReserveForced|QueryMemoryGrant|QueryMemoryBudget|QueryMemoryCharge|"
    r"ProcessMemoryBudget|ScopedMemoryReservation)\b")

# Exact per-(relative_path, category) upper bounds for existing P0 legacy/infra
# occurrences. Shrink these numbers toward zero as P1-P6 migrate callers.
DEFAULT_ALLOWLIST = {
    ("common/memory_budget.hpp", "forced_reserve"): 2,
    ("common/memory_budget.cpp", "forced_reserve"): 4,
    ("executor/query_memory.hpp", "forced_reserve"): 1,
    ("executor/query_memory.cpp", "forced_reserve"): 4,
    ("executor/aggregation.cpp", "forced_reserve"): 1,
    ("executor/detail/relation.cpp", "forced_reserve"): 1,
    ("executor/detail/window_eval.cpp", "forced_reserve"): 1,
    ("executor/detail/columnar_table.hpp", "charge_add"): 3,
    ("executor/detail/columnar_tlcs_internal.hpp", "charge_add"): 1,
    ("executor/detail/planning_heuristics.cpp", "charge_add"): 4,
    ("executor/detail/relational_sort_limit.hpp", "charge_add"): 4,
    ("executor/detail/row_join_internal.hpp", "charge_add"): 1,
    ("executor/detail/typed_stream_aggregate_dict.cpp", "charge_add"): 4,
    ("executor/detail/typed_stream_aggregate_internal.hpp", "charge_add"): 1,
    ("executor/detail/typed_stream_aggregate_partitioned.cpp", "charge_add"): 3,
    ("executor/detail/window_eval.cpp", "charge_add"): 1,
    ("executor/grouped_aggregate.cpp", "charge_add"): 1,
    ("executor/hash_join.cpp", "charge_add"): 20,
    ("executor/incremental_sort.cpp", "charge_add"): 1,
    ("executor/merge_join.cpp", "charge_add"): 2,
    ("executor/parallel_hash_join.cpp", "charge_add"): 5,
    ("executor/parallel_merge_join.cpp", "charge_add"): 1,
    ("executor/parallel_scan.cpp", "charge_add"): 1,
    ("executor/query_memory.cpp", "charge_add"): 1,
    ("executor/sort.cpp", "charge_add"): 3,
    ("executor/window.cpp", "charge_add"): 2,
    ("query/sql_engine.hpp", "collect"): 1,  # declaration: std::vector<Row> Collect();
    ("query/sql_engine.cpp", "collect"): 1,  # definition: QueryResult::Collect()
    ("query/sql_oracle_checks.cpp", "collect"): 1,
    ("executor/spill_file.hpp", "read_all_rows"): 2,
    ("executor/spill_file.cpp", "read_all_rows"): 2,
    ("executor/hash_join.cpp", "read_all_rows"): 17,
    ("executor/window.cpp", "read_all_rows"): 1,
    ("executor/detail/ooc/chunk_codec.cpp", "grant_blind_rows"): 1,  # local DataChunk sub in codec splitter
    ("executor/detail/pipeline/pipeline_ops.cpp", "grant_blind_rows"): 1,  # BLD-08: previously masked by Reserve()/reserve()
}


def is_scanned_file(rel: Path) -> bool:
  s = rel.as_posix()
  if rel.suffix not in (".hpp", ".cpp"):
    return False
  if any(BUILD_DIR_RE.match(part) for part in rel.parts[:-1]):
    return False
  if any(s.startswith(p) for p in IGNORED_PREFIXES):
    return False
  if s == "main.cpp" or TEST_PATTERN.search(s):
    return False
  return True


def strip_comments_and_strings(text: str) -> str:
  # Apply C++ phase 2 line splicing first so backslash-newline inside tokens
  # (e.g. ReserveFor\\\nced(1)) cannot evade pattern matching.
  text = re.sub(r"\\\r?\n", "", text)
  # Preserve newlines while blanking // line comments, /* */ comments, and "".
  out = []
  i = 0
  n = len(text)
  while i < n:
    ch = text[i]
    nxt = text[i + 1] if i + 1 < n else ""
    if ch == "/" and nxt == "/":
      i += 2
      while i < n and text[i] != "\n":
        i += 1
    elif ch == "/" and nxt == "*":
      i += 2
      while i + 1 < n and not (text[i] == "*" and text[i + 1] == "/"):
        if text[i] == "\n":
          out.append("\n")
        i += 1
      i += 2
    elif ch == "'":
      # T2223: C++ character literals. Without this branch the double-quote
      # INSIDE `push_back('"')` / `L'"'` (e.g. common/json_string.hpp,
      # common/platform/process.cpp) opened a phantom string, blanking code
      # up to the next '"'; an odd number of them blanked the rest of the
      # file, silently dropping real invariant hits from the count.
      # Scan to the matching *unescaped* closing quote: multi-character
      # literals ('ab') and escapes ('\'', '\\') all end at that quote.
      # Leave `'` alone when it is a digit separator (1'000'000) or has no
      # closing quote on the line, so a stray quote cannot blank later code.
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
      # Handle C++ raw string literals: [u8|L|u|U]R"delim(...)delim".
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
              out.append("\n" * text[d_end + 1:].count("\n"))
              i = n
            else:
              out.append("\n" * text[d_end + 1:close_idx].count("\n"))
              i = close_idx + len(end_marker)
      if not is_raw:
        out.append('""')
        i += 1
        while i < n and text[i] != '"':
          if text[i] == "\\" and i + 1 < n:
            i += 2
          else:
            if text[i] == "\n":
              out.append("\n")
            i += 1
        i += 1
    else:
      out.append(ch)
      i += 1
  return "".join(out)


def production_files(root: Path):
  for directory, dirs, files in os.walk(root):
    rel_dir = Path(directory).relative_to(root)
    dirs[:] = [name for name in dirs if not BUILD_DIR_RE.match(name)
               and (rel_dir / name).as_posix() + "/" not in IGNORED_PREFIXES]
    for name in files:
      rel = rel_dir / name
      if is_scanned_file(rel) and (root / rel).is_file():
        yield root / rel


def scan_repo(root: Path) -> Counter:
  counts: Counter = Counter()
  for path in sorted(production_files(root)):
    rel = path.relative_to(root)
    content = strip_comments_and_strings(
        path.read_text(encoding="utf-8", errors="replace"))
    # Also scan declarations in headers (Collect() without qualifier in header
    # is matched specifically below).
    rel_s = rel.as_posix()
    for cat, pat in PATTERNS.items():
      matches = pat.findall(content)
      if matches:
        counts[(rel_s, cat)] += len(matches)
    # Catch QueryMemoryCharge variables whose name does not contain "charge".
    for var in set(CHARGE_VAR_DECL.findall(content)):
      if "charge" not in var.lower() and var != "QueryMemoryCharge":
        extra = re.findall(rf"\b{re.escape(var)}\s*(?:\.|->)\s*Add\s*\(", content)
        if extra:
          counts[(rel_s, "charge_add")] += len(extra)
    if rel_s == "query/sql_engine.hpp":
      # The generic PATTERNS['collect'] only sees qualified calls
      # (`x.Collect(`, `Foo::Collect(`); this header also declares an
      # unqualified `std::vector<Row> Collect(...)`.  Recompute the count as
      # the union of both forms and *assign* it instead of adding: a
      # qualified declaration is already counted by the generic pattern,
      # and incrementing again would spuriously exceed allowlist=1.
      counts[(rel_s, "collect")] = len(re.findall(
          r"(?:->|\.|::)Collect\s*\(|\bstd::vector<Row>\s+Collect\s*\(",
          content))
    if any(rel_s.startswith(d) for d in GRANT_BLIND_DIRS):
      if not BUDGET_VOCAB.search(content):
        n = len(ROW_ACCUMULATOR.findall(content))
        for alias in ROW_ALIAS.findall(content):
          n += len(re.findall(
              rf"\b{re.escape(alias)}\s+[A-Za-z_]\w*\s*[;{{=\[]", content))
        if n:
          counts[(rel_s, "grant_blind_rows")] += n
  return counts


def check_repo(root: Path, allowlist: dict | None = None,
               counts=None) -> list[str]:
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
  # One scan serves both the lint and the summary (T4628: the old code
  # walked the whole tree a second time just for the totals line).
  try:
    counts = scan_repo(args.root)
  except OSError as exc:
    location = f"{exc.filename}: " if exc.filename else ""
    print(f"OOC lint could not scan repository: {location}{exc}",
          file=sys.stderr)
    return 1
  errors = check_repo(args.root, counts=counts)
  if errors:
    for err in errors:
      print(f"OOC lint violation: {err}", file=sys.stderr)
    return 1
  total = sum(counts.values())
  print(f"ooc-invariants-lint OK ({total} allowlisted occurrences across "
        f"{len(counts)} entries)")
  return 0


if __name__ == "__main__":
  sys.exit(main())
