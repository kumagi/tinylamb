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
"""code-budget-lint: enforce non-increasing LOC ceilings on ADR-0006 frozen legacy files.

Freezes legacy fast-path and SQL rewrite translation units at their
`phase2-complete` (9f83f33e) line counts so legacy bloat can only shrink,
never grow:

  - executor/detail/fused_*.cpp
  - executor/detail/typed_stream_aggregate*.cpp
  - executor/relational_*.cpp
  - query/*_rewrites.cpp

Test files (`*_test.cpp`, `*_test_part*.cpp`) are excluded. Any file matching
those patterns that is NOT in DEFAULT_BASELINE fails as a newly added frozen
legacy file. Any tracked file exceeding its ceiling exits 1. Shrinking (or
deleting) a frozen file passes with an advisory note by default so parallel
cleanup branches merge cleanly; pass `--strict-stale` to fail on loose
ceilings, or `--print-baseline` to regenerate tightened counts.
"""

from __future__ import annotations

import argparse
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parent.parent

FROZEN_PATTERNS: tuple[str, ...] = (
    "executor/detail/fused_*.cpp",
    "executor/detail/typed_stream_aggregate*.cpp",
    "executor/relational_*.cpp",
    "query/*_rewrites.cpp",
)

TEST_FILE_RE = re.compile(r"_test(?:_part\d+)?\.cpp$")

# Exact per-file line-count ceilings locked after Wave 7 slimming:
# 7 files, 31,246 total lines. Never raise these values; shrink or delete
# entries as legacy code is consolidated.
DEFAULT_BASELINE: dict[str, int] = {
    "executor/detail/typed_stream_aggregate.cpp": 6371,
    "executor/detail/typed_stream_aggregate_partitioned.cpp": 5899,
    "executor/relational_derived.cpp": 1915,
    "executor/relational_factory.cpp": 1978,
    "executor/relational_projection.cpp": 6093,
    "executor/relational_set_ops.cpp": 2702,
    "query/select_rewrites.cpp": 6288,
}


def count_lines(path: Path) -> int:
  with path.open("rb") as fh:
    return sum(1 for _ in fh)


def scan_frozen_files(root: Path) -> dict[str, int]:
  """Return sorted mapping of repo-relative frozen legacy file -> line count."""
  found: dict[str, int] = {}
  for pattern in FROZEN_PATTERNS:
    for path in sorted(root.glob(pattern)):
      if not path.is_file():
        continue
      rel = path.relative_to(root).as_posix()
      if TEST_FILE_RE.search(rel):
        continue
      found[rel] = count_lines(path)
  return dict(sorted(found.items()))


def check_repo(
    root: Path,
    baseline: dict[str, int] | None = None,
    *,
    strict_stale: bool = False,
) -> tuple[list[str], list[str], dict[str, int]]:
  """Compare frozen legacy files against baseline ceilings.

  Returns (violations, advisories, actual_counts).
  """
  limits = DEFAULT_BASELINE if baseline is None else baseline
  actual = scan_frozen_files(root)
  violations: list[str] = []
  advisories: list[str] = []

  for rel, count in sorted(actual.items()):
    if rel not in limits:
      violations.append(
          f"NEW FROZEN FILE {rel}: {count} lines (ADR-0006 forbids adding new "
          f"legacy files matching FROZEN_PATTERNS)"
      )
    elif count > limits[rel]:
      delta = count - limits[rel]
      violations.append(
          f"GROWTH {rel}: {count} lines exceeds ceiling {limits[rel]} (+{delta})"
      )
    elif count < limits[rel]:
      delta = limits[rel] - count
      advisories.append(
          f"SHRUNK {rel}: {count} < {limits[rel]} (-{delta} lines)"
      )

  for rel, limit in sorted(limits.items()):
    if rel not in actual:
      advisories.append(f"REMOVED {rel}: was {limit} lines (delete from baseline)")

  if strict_stale:
    violations.extend(advisories)
    advisories = []

  return violations, advisories, actual


def main(argv: list[str] | None = None) -> int:
  parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
  parser.add_argument("--root", type=Path, default=ROOT, help="repository root")
  parser.add_argument(
      "--print-baseline",
      action="store_true",
      help="print tightened DEFAULT_BASELINE entries for current tree and exit 0",
  )
  parser.add_argument(
      "--strict-stale",
      action="store_true",
      help="fail if any frozen file shrank or was removed below its ceiling",
  )
  args = parser.parse_args(argv)

  if args.print_baseline:
    actual = scan_frozen_files(args.root)
    for rel, count in sorted(actual.items()):
      print(f'    "{rel}": {count},')
    return 0

  violations, advisories, actual = check_repo(
      args.root, strict_stale=args.strict_stale
  )
  for msg in violations:
    print(f"CODE-BUDGET VIOLATION {msg}", file=sys.stderr)
  if violations:
    print(
        f"code-budget-lint FAILED ({len(violations)} violation(s) across "
        f"{len(actual)} frozen file(s))",
        file=sys.stderr,
    )
    return 1

  total_lines = sum(actual.values())
  ceiling_lines = sum(DEFAULT_BASELINE.values())
  print(
      f"code-budget-lint OK ({len(actual)} frozen files, "
      f"{total_lines:,}/{ceiling_lines:,} lines)"
  )
  if advisories:
    print(
        f"  note: {len(advisories)} baseline entry/entries can be tightened "
        f"(run with --print-baseline)"
    )
  return 0


if __name__ == "__main__":
  sys.exit(main())
