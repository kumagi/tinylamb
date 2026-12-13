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
"""docs-links-lint: verify Markdown relative links and docs/ path references.

Scans tracked Markdown files (excluding `lean/` unless `--include-lean` is
passed) and enforces:
  1. Every relative Markdown link `[label](target)` resolves to an existing
     file or directory inside the repository (and never links into gitignored
     `build/` directories).
  2. No Markdown link points to an unreachable loopback host (`127.0.0.1` or
     `localhost`).
  3. Inside `docs/`, every backticked repo-relative source/doc path
     (`<dir>/...<ext>`) resolves to an existing path unless the surrounding
     line explicitly marks it as retired/deleted/historical.

Usage:
    python3 scripts/check_docs_links.py                # check repo (exit 0/1)
    python3 scripts/check_docs_links.py --root DIR     # check synthetic tree
    python3 scripts/check_docs_links.py --include-lean # also scan lean/
"""

from __future__ import annotations

import argparse
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parent.parent

BUILD_DIR_RE = re.compile(r"^(?:cmake-)?build(?:$|[-_.])")

# Matches either a standalone inline code span (skipped) OR a Markdown link
# whose label may itself contain inline code spans (`[`foo`](target)`).
INLINE_CODE_OR_LINK_RE = re.compile(
    r"`[^`]*`"
    r'|!?\[(?:`[^`]*`|[^\]])*\]\(([^)\s]+)(?:\s+"[^"]*")?\)'
)

LOOPBACK_URL_RE = re.compile(r"^https?://(?:127\.0\.0\.1|localhost)(?::\d+)?(?:/|$)", re.IGNORECASE)

KNOWN_REPO_DIRS = (
    "benchmark/",
    "cloud/",
    "cmake/",
    "common/",
    "database/",
    "docs/",
    "executor/",
    "expression/",
    "index/",
    "page/",
    "plan/",
    "query/",
    "recovery/",
    "scripts/",
    "server/",
    "storage/",
    "table/",
    "tlaplus/",
    "tools/",
    "transaction/",
    "type/",
)

BACKTICK_PATH_RE = re.compile(
    r"`([A-Za-z0-9_./-]+\.(?:hpp|cpp|h|c|py|sh|md|json|jsonl|tsv|yml|yaml|tla|cfg|cmake))`"
)

HISTORICAL_MARKERS = (
    "削除済み",
    "撤去済み",
    "廃止",
    "存在しない",
    "アーカイブ",
    "退役済み",
    "旧 ",
    "当時の",
    "既に無い",
    "retired",
    "removed",
    "deleted",
    "archived",
    "historical",
    "former",
    "gitignored",
)


def _iter_markdown_files(root: Path, *, include_lean: bool) -> list[Path]:
  """Return sorted Markdown files under root, using git ls-files when available."""
  root_resolved = root.resolve()
  if (root_resolved / ".git").exists():
    try:
      out = subprocess.check_output(
          ["git", "-C", str(root_resolved), "ls-files", "*.md"],
          text=True,
          stderr=subprocess.DEVNULL,
      )
      files: list[Path] = []
      for rel in sorted(out.splitlines()):
        if not rel:
          continue
        if not include_lean and rel.startswith("lean/"):
          continue
        p = root_resolved / rel
        if p.is_file():
          files.append(p)
      return files
    except (OSError, subprocess.CalledProcessError):
      pass

  files = []
  for p in sorted(root_resolved.rglob("*.md")):
    if not p.is_file():
      continue
    rel = p.relative_to(root_resolved).as_posix()
    parts = Path(rel).parts[:-1]
    if ".git" in parts or any(BUILD_DIR_RE.match(part) for part in parts):
      continue
    if not include_lean and rel.startswith("lean/"):
      continue
    files.append(p)
  return files


def _is_historical_context(lines: list[str], idx0: int) -> bool:
  parts = [lines[idx0]]
  cur = lines[idx0].lstrip()
  # Include the immediately preceding line only when the current line is a
  # wrapped paragraph continuation (not a new list item, table row, or heading).
  if idx0 > 0 and cur and not cur.startswith(("-", "*", "|", "#")):
    prev = lines[idx0 - 1].strip()
    if prev:
      parts.append(prev)
  # Include the next line only when it is a wrapped continuation of this item.
  if idx0 + 1 < len(lines):
    nxt = lines[idx0 + 1].lstrip()
    if nxt and not nxt.startswith(("-", "*", "|", "#")):
      parts.append(nxt)
  window = "\n".join(parts)
  low = window.lower()
  return any(marker in window or marker in low for marker in HISTORICAL_MARKERS)


def check_repo(root: Path, *, include_lean: bool = False) -> tuple[list[str], int]:
  """Check Markdown links and docs/ backticked paths; return (errors, scanned_count)."""
  root_resolved = root.resolve()
  md_files = _iter_markdown_files(root_resolved, include_lean=include_lean)
  errors: list[str] = []

  for path in md_files:
    rel = path.relative_to(root_resolved).as_posix()
    lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    in_fence = False

    for idx0, line in enumerate(lines):
      lineno = idx0 + 1
      stripped = line.lstrip()
      if stripped.startswith("```") or stripped.startswith("~~~"):
        in_fence = not in_fence
        continue
      if in_fence:
        continue

      # 1. Markdown links.
      for m in INLINE_CODE_OR_LINK_RE.finditer(line):
        raw_target = m.group(1)
        if not raw_target:
          continue
        raw_target = raw_target.strip()
        if LOOPBACK_URL_RE.match(raw_target):
          errors.append(f"{rel}:{lineno}: loopback URL in markdown link: {raw_target}")
          continue
        if raw_target.startswith(("#", "http://", "https://", "mailto:", "ftp:", "file:")):
          continue
        target = raw_target.split("#", 1)[0].split("?", 1)[0]
        if not target:
          continue
        resolved = (path.parent / target).resolve()
        try:
          rel_target = resolved.relative_to(root_resolved).as_posix()
        except ValueError:
          errors.append(f"{rel}:{lineno}: relative link escapes repo root: {raw_target}")
          continue
        target_parts = Path(rel_target).parts
        dir_parts = target_parts if resolved.is_dir() else target_parts[:-1]
        if any(BUILD_DIR_RE.match(part) for part in dir_parts):
          errors.append(f"{rel}:{lineno}: link targets gitignored build directory: {raw_target}")
          continue
        if not resolved.exists():
          errors.append(f"{rel}:{lineno}: broken relative link: {raw_target}")

      # 2. Backticked repo-relative source/doc path references inside docs/.
      if rel.startswith("docs/"):
        for m in BACKTICK_PATH_RE.finditer(line):
          cand = m.group(1)
          if not cand.startswith(KNOWN_REPO_DIRS):
            continue
          if any(ch in cand for ch in ("*", "{", "<", "...")):
            continue
          if (root_resolved / cand).exists():
            continue
          if _is_historical_context(lines, idx0):
            continue
          errors.append(f"{rel}:{lineno}: missing path reference `{cand}`")

  return errors, len(md_files)


def main(argv: list[str] | None = None) -> int:
  parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
  parser.add_argument("--root", type=Path, default=ROOT, help="repository root")
  parser.add_argument(
      "--include-lean",
      action="store_true",
      help="also scan markdown files under lean/",
  )
  args = parser.parse_args(argv)

  errors, scanned = check_repo(args.root, include_lean=args.include_lean)
  for err in errors:
    print(f"DOC-LINK ERROR {err}", file=sys.stderr)
  if errors:
    print(f"docs-links-lint FAILED ({len(errors)} issue(s) across {scanned} markdown files)", file=sys.stderr)
    return 1
  print(f"docs-links-lint OK ({scanned} markdown files checked, 0 broken links)")
  return 0


if __name__ == "__main__":
  sys.exit(main())
