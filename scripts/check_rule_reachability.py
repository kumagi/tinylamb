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
"""rule-reachability-gate: real-SQL rule firing & downgrade gate (plan §7.1).

Runs a real-SQL suite (default: `scripts/representative_sql_suite.sql`, no
synthetic Memo) through a built `tinylamb` CLI binary, OR parses pre-captured
`EXPLAIN` / `EXPLAIN ANALYZE` / `EXPLAIN (IR)` outputs (`--input`), and:

  1. Tabulates firing counts for:
       - `cbo`  (Cascades logical CBO rules)
       - `rbo`  (Stage 1a / Stage 1b RBO passes)
       - `phys` (physical implementation rules)
       - `expr` (expression rewrite rules)
       - `lamb` (Lamb-IR atomic rules)
     from:
       - `Rules fired: <cat>:<name>=<count>[,...]` (e.g. `expr:<name>=<count>`)
       - `LambIR rules: <id>=<count>[,...]`
       - `Applied rules: <csv>` (existing format: `rbo:<name>`, `expr:<name>`, or `<cbo_name>`)
       - `Rule: <name>` (existing root physical rule)
     (Pre-0-G `HighProgram::Explain()` markers such as `R3=removed`,
     `R7b=bounded`, `l12_chain=`, `empty_fold(rewritten=N)` are recorded
     separately under `legacy_markers` so they never masquerade as explicit
     firing counters.)
  2. Flags unexpected `ImportHigh` `downgrade=<op>:<reason>` tokens.
  3. With `--check-doc`, cross-checks `lamb` firing counts against the status
     column (`実態` / `状態` / `Status`) of `docs/ir/77-optimization-rules.md`
     (`実SQL発火済` / `部分` / `未接続` / `未着手`).
  4. With `--baseline <json>`, fails if any previously firing rule drops to 0,
     except explicit, reason+phase-annotated `EXPECTED_SHADOWED_RULES` entries
     (checked for re-firing or source deletion under `--strict-stale`, and for
     expiry under `--phase N`).
  5. With `--report-only`, always exits 0 (while still recording discrepancies).
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import dataclasses
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
from typing import Any, Iterable

SCRIPT_DIR = Path(__file__).resolve().parent
ROOT = SCRIPT_DIR.parent
DEFAULT_SUITE = SCRIPT_DIR / "representative_sql_suite.sql"
DEFAULT_DOC = ROOT / "docs" / "ir" / "77-optimization-rules.md"

CATEGORIES = ("cbo", "rbo", "phys", "expr", "lamb")
RESERVED_PARENT_IDS = frozenset({
    "R4", "R6", "R7", "R8", "E2", "E7", "K1", "K5", "L5", "L8",
})
ALLOWED_DOWNGRADES: frozenset[str] = frozenset()


@dataclasses.dataclass(frozen=True)
class ShadowedRule:
  """Explicitly shadowed rule permitted to drop from >0 to 0 vs `--baseline`."""

  due_phase: int
  source_file: str
  reason: str


# Explicit, phase-expiring allowlist for rules intentionally shadowed in the
# default optimizer stack (mirrors `kShadowedByJoinEnumeration` in
# `query/sql_rule_reachability_test.cpp`). No blanket waivers: `--strict-stale`
# fails if an entry re-fires in the suite or is deleted from `source_file`, and
# `--phase N` fails once `N >= due_phase`.
EXPECTED_SHADOWED_RULES: dict[str, ShadowedRule] = {}


@dataclasses.dataclass(frozen=True)
class MovedRule:
  """Rule moved/renamed to a canonical target; baseline passes only if target fires."""

  target: str
  old_source_file: str
  target_source_file: str
  reason: str


# Explicit moved-rule mappings for baseline monotonic checks. Zero relaxation:
# a baseline drop on the old key passes ONLY when `target` fires > 0x, and
# `--strict-stale` fails if the old key re-fires, still exists in
# `old_source_file`, or `target` is missing from `target_source_file`.
MOVED_RULES: dict[str, MovedRule] = {
    "cbo:right_to_left_outer_join": MovedRule(
        target="rbo:normalize_right_outer_join",
        old_source_file="plan/cascades.cpp",
        target_source_file="plan/normalize/rbo_passes.cpp",
        reason=(
            "3-C.7 moved RIGHT->LEFT normalization from Cascades CBO "
            "to Stage 1b RBO (6db837af)"
        ),
    ),
}

_CPP_COMMENT_OR_STR_RE = re.compile(
    r"""//[^\n]*|/\*.*?\*/|"(?:\\.|[^"\\\n])*"|(?<![0-9A-Za-z_])'(?:\\.|[^'\\\n])'""",
    re.S,
)


def _rule_defined_in_source(root: Path, rel_path: str, rule_name: str) -> bool:
  """Return True if `rule_name` appears as a non-comment string literal."""
  src = root / rel_path
  if not src.is_file():
    return False
  text = src.read_text(encoding="utf-8", errors="replace")
  target = f'"{rule_name}"'
  if target not in text:
    return False
  return any(m.group(0) == target for m in _CPP_COMMENT_OR_STR_RE.finditer(text))

_STATUS_MAP = {
    "実SQL発火済": "fired",
    "実SQL発火済み": "fired",
    "発火済": "fired",
    "fired": "fired",
    "部分": "partial",
    "部分発火": "partial",
    "partial": "partial",
    "未接続": "unwired",
    "unwired": "unwired",
    "未着手": "not_started",
    "not_started": "not_started",
    "planned": "not_started",
}
_STATUS_HEADER_NAMES = frozenset({
    "実態", "状態", "実sql状態", "実sql実態", "status", "reachability",
})

_RULE_ID_RE = re.compile(r"^`?([RCESKLM]\d+[a-d]?)`?$")
_RULES_FIRED_RE = re.compile(r"\bRules fired:\s*(.+)$")
_LAMB_RULES_RE = re.compile(r"\bLambIR rules:\s*(.+)$")
_APPLIED_RULES_RE = re.compile(r"^\s*Applied rules:\s*(.+)$")
_ROOT_RULE_RE = re.compile(r"^\s*Rule:\s*([A-Za-z0-9_.:-]+)\s*$")
_DOWNGRADE_RE = re.compile(r"\bdowngrade=([A-Za-z0-9_.:/-]+)")
_KV_RE = re.compile(r"^([A-Za-z0-9_.:-]+?)(?:=(\d+))?$")
_SQL_ERR_RE = re.compile(r"^\s*(?:SQL error:|Error:|ERROR:)\s", re.M)

_LEGACY_MARKER_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("R3", re.compile(r"\bR3=(?:contradiction|partial|removed)\b")),
    ("R7b", re.compile(r"\bR7b=bounded\b")),
    ("L12_explain", re.compile(r"\bl12_chain=\d+")),
    ("R1_identity_map", re.compile(r"\bidentity_map\(removed=([1-9]\d*)\)")),
    ("R4a_empty_fold", re.compile(r"\bempty_fold\(rewritten=([1-9]\d*)\)")),
    ("R4a_singleton", re.compile(r"\bSingletonReduce\b")),
    ("K11_group_join", re.compile(r"\bGroupJoin\b")),
    ("K8_surrogate", re.compile(r"\bsurrogate_dim(?:_id)?\b", re.I)),
    ("R8b_distinct_on_top1", re.compile(r"\bDistinctOnTop1\b")),
    ("jit_group_agg", re.compile(r"\bjit_group_agg=([1-9]\d*)")),
    ("lamb_dict_jit", re.compile(r"\blamb_dict_jit_batches=([1-9]\d*)")),
    ("lamb_rle_jit", re.compile(r"\blamb_rle_jit_batches=([1-9]\d*)")),
    ("lamb_for_jit", re.compile(r"\blamb_for_jit_batches=([1-9]\d*)")),
    ("lamb_fused_jit", re.compile(r"\blamb_fused_jit_batches=([1-9]\d*)")),
    ("lamb_agg_fused", re.compile(r"\blamb_agg_fused_batches=([1-9]\d*)")),
    ("stage_opt_fused", re.compile(r"\bfused=([1-9]\d*)")),
    ("stage_opt_unchecked", re.compile(r"\bunchecked=([1-9]\d*)")),
    ("stage_opt_in_range", re.compile(r"\bin_range=([1-9]\d*)")),
)

_BEGIN_RE = re.compile(r"__RR_BEGIN__([A-Za-z0-9_.-]+)__")
_END_RE = re.compile(r"__RR_END__([A-Za-z0-9_.-]+)__")


@dataclasses.dataclass(frozen=True)
class SuiteQuery:
  name: str
  sql: str
  tags: tuple[str, ...] = ()


@dataclasses.dataclass(frozen=True)
class DocRule:
  rule_id: str
  name: str
  raw_status: str | None
  status: str | None  # "fired" | "partial" | "unwired" | "not_started" | "unknown" | None


def unwrap_cli_line(line: str) -> str:
  """Strip outer `["..."]` or `[...]` row wrapper emitted by `tinylamb` CLI."""
  s = line.rstrip("\r\n")
  if len(s) >= 2 and s.startswith("[") and s.endswith("]"):
    s = s[1:-1]
    if len(s) >= 2 and s.startswith('"') and s.endswith('"'):
      s = s[1:-1].replace('\\"', '"').replace("\\\\", "\\")
  return s


def parse_sql_suite(text: str) -> tuple[str, list[SuiteQuery]]:
  """Parse a `-- @setup` / `-- @query <name> [tags=...]` SQL suite file."""
  setup_lines: list[str] = []
  queries: list[SuiteQuery] = []
  mode = "preamble"
  cur_name = ""
  cur_tags: tuple[str, ...] = ()
  cur_lines: list[str] = []

  def flush_query() -> None:
    nonlocal cur_name, cur_tags, cur_lines
    if mode == "query" and cur_name:
      sql = "\n".join(cur_lines).strip()
      if sql:
        queries.append(SuiteQuery(name=cur_name, sql=sql, tags=cur_tags))
    cur_name = ""
    cur_tags = ()
    cur_lines = []

  for raw in text.splitlines():
    stripped = raw.strip()
    if stripped.startswith("-- @setup"):
      flush_query()
      mode = "setup"
      continue
    if stripped.startswith("-- @query"):
      flush_query()
      rest = stripped[len("-- @query"):].strip().split()
      if not rest:
        raise ValueError(f"malformed -- @query directive: {raw!r}")
      cur_name = rest[0]
      tags: list[str] = []
      for tok in rest[1:]:
        if tok.startswith("tags="):
          tags.extend(t.strip() for t in tok[5:].split(",") if t.strip())
      cur_tags = tuple(tags)
      mode = "query"
      continue
    if mode == "setup":
      setup_lines.append(raw)
    elif mode == "query":
      if stripped.startswith("--"):
        continue
      cur_lines.append(raw)
  flush_query()
  return "\n".join(setup_lines).strip(), queries


def parse_explain_block(text: str) -> dict[str, Any]:
  """Parse one query's EXPLAIN / EXPLAIN ANALYZE / EXPLAIN (IR) output."""
  counts: dict[str, Counter[str]] = {c: Counter() for c in CATEGORIES}
  explicit_cats: set[str] = set()
  applied_seen: list[tuple[str, str]] = []
  root_rules: list[str] = []
  downgrades: Counter[str] = Counter()
  legacy_markers: Counter[str] = Counter()
  has_high_ir = False

  for raw in text.splitlines():
    line = unwrap_cli_line(raw)
    if line.lstrip().startswith("HighIR %") or line.lstrip().startswith("LambIR "):
      has_high_ir = True

    for dm in _DOWNGRADE_RE.finditer(line):
      downgrades[dm.group(1)] += 1

    rf = _RULES_FIRED_RE.search(line)
    if rf:
      for tok in rf.group(1).split(","):
        tok = tok.strip()
        if not tok:
          continue
        km = _KV_RE.match(tok)
        if not km:
          continue
        full, num_s = km.group(1), km.group(2)
        n = int(num_s) if num_s is not None else 1
        if n <= 0:
          continue
        if ":" in full:
          cat, rname = full.split(":", 1)
          cat = cat.lower()
          if cat in counts and rname:
            counts[cat][rname] += n
            explicit_cats.add(cat)
      continue

    lr = _LAMB_RULES_RE.search(line)
    if lr:
      for tok in lr.group(1).split(","):
        tok = tok.strip()
        if not tok:
          continue
        km = _KV_RE.match(tok)
        if not km:
          continue
        rid, num_s = km.group(1), km.group(2)
        n = int(num_s) if num_s is not None else 1
        if n > 0 and rid:
          counts["lamb"][rid] += n
          explicit_cats.add("lamb")
      continue

    ar = _APPLIED_RULES_RE.match(line)
    if ar:
      for tok in ar.group(1).split(","):
        tok = tok.strip()
        if not tok:
          continue
        if ":" in tok:
          cat, rname = tok.split(":", 1)
          cat = cat.lower()
          if cat in counts and rname:
            applied_seen.append((cat, rname))
          else:
            applied_seen.append(("cbo", tok))
        else:
          applied_seen.append(("cbo", tok))
      continue

    rr = _ROOT_RULE_RE.match(line)
    if rr:
      root_rules.append(rr.group(1))
      continue

    for mname, pat in _LEGACY_MARKER_PATTERNS:
      for mm in pat.finditer(line):
        if mm.lastindex:
          legacy_markers[mname] += int(mm.group(1))
        else:
          legacy_markers[mname] += 1

  # Merge legacy `Applied rules:` / `Rule:` only for categories not already
  # supplied via explicit `Rules fired:` in the same block (no double-counting).
  for cat, rname in applied_seen:
    if cat not in explicit_cats:
      counts[cat][rname] += 1
  if "phys" not in explicit_cats:
    for rname in root_rules:
      counts["phys"][rname] += 1

  return {
      "counts": {c: dict(counts[c]) for c in CATEGORIES},
      "downgrades": dict(downgrades),
      "legacy_markers": dict(legacy_markers),
      "has_high_ir": has_high_ir,
      "explicit_categories": sorted(explicit_cats),
  }


def parse_rules_doc(doc_path: Path) -> tuple[dict[str, DocRule], bool]:
  """Parse atomic Lamb-IR rules from `docs/ir/77-optimization-rules.md`.

  Returns `(rules_by_id, has_status_column)`.
  """
  text = doc_path.read_text(encoding="utf-8", errors="replace")
  rules: dict[str, DocRule] = {}
  has_status_col = False

  id_col: int | None = None
  name_col: int | None = None
  status_col: int | None = None
  in_rule_table = False

  def split_row(ln: str) -> list[str]:
    s = ln.strip()
    if s.startswith("|"):
      s = s[1:]
    if s.endswith("|"):
      s = s[:-1]
    # Split on unescaped `|`.
    return [c.strip() for c in re.split(r"(?<!\\)\|", s)]

  for raw in text.splitlines():
    s = raw.strip()
    if not s.startswith("|"):
      in_rule_table = False
      id_col = name_col = status_col = None
      continue
    cells = split_row(s)
    if not cells:
      continue
    # Separator row `|---|---|`.
    if all(re.match(r"^:?-{2,}:?$", c) for c in cells if c):
      continue
    if not in_rule_table:
      low = [c.lower() for c in cells]
      # Match §4.1–§4.7 atomic rule tables (`| ID | 区分 | 規則名 | ... |`),
      # explicitly skipping §4.0 `予約親 ID` and §2/§3 tables.
      if "id" in low and ("規則名" in cells or "name" in low or "rule" in low):
        id_col = low.index("id")
        if "規則名" in cells:
          name_col = cells.index("規則名")
        elif "name" in low:
          name_col = low.index("name")
        else:
          name_col = low.index("rule")
        status_col = None
        for idx, lc in enumerate(low):
          if lc in _STATUS_HEADER_NAMES:
            status_col = idx
            has_status_col = True
            break
        in_rule_table = True
      continue

    assert id_col is not None and name_col is not None
    if id_col >= len(cells) or name_col >= len(cells):
      continue
    rm = _RULE_ID_RE.match(cells[id_col])
    if not rm:
      continue
    rid = rm.group(1)
    if rid in RESERVED_PARENT_IDS:
      continue
    rname = cells[name_col].strip("` ")
    raw_st: str | None = None
    norm_st: str | None = None
    if status_col is not None and status_col < len(cells):
      raw_st = cells[status_col].strip("` ")
      # Allow brief parenthetical note after status token, e.g. `部分 (PAXのみ)`.
      head = re.split(r"[\s(（/]", raw_st, maxsplit=1)[0]
      norm_st = _STATUS_MAP.get(raw_st) or _STATUS_MAP.get(head) or _STATUS_MAP.get(head.lower()) or "unknown"
    rules[rid] = DocRule(rule_id=rid, name=rname, raw_status=raw_st, status=norm_st)

  return rules, has_status_col


def _explain_prefix(mode: str) -> str:
  return {
      "explain": "EXPLAIN",
      "analyze": "EXPLAIN ANALYZE",
      "ir": "EXPLAIN (IR)",
      "analyze_ir": "EXPLAIN (ANALYZE, IR)",
  }[mode]


def _probe_supports_explain_ir(binary: Path, db_path: Path, env: dict[str, str]) -> bool:
  proc = subprocess.run(
      [str(binary), str(db_path)],
      input="EXPLAIN (IR) SELECT 1;\n",
      capture_output=True,
      text=True,
      env=env,
      timeout=30,
  )
  combined = proc.stdout + "\n" + proc.stderr
  return proc.returncode == 0 and "not supported" not in combined.lower() and not _SQL_ERR_RE.search(combined)


def run_suite(
    binary: Path,
    suite_path: Path,
    *,
    explain_mode: str = "auto",
    only_tags: set[str] | None = None,
    threads: int = 4,
    timeout_s: float = 60.0,
    jit_dump_dir: Path | None = None,
    db_dir: Path | None = None,
) -> tuple[dict[str, str], list[dict[str, Any]], str]:
  """Execute `suite_path` against `binary` and return `(outputs, errors, used_mode)`."""
  setup_sql, queries = parse_sql_suite(suite_path.read_text(encoding="utf-8"))
  if only_tags:
    queries = [q for q in queries if only_tags.intersection(q.tags)]

  own_tmp = db_dir is None
  work = Path(tempfile.mkdtemp(prefix="tinylamb_rr_")) if own_tmp else db_dir
  assert work is not None
  work.mkdir(parents=True, exist_ok=True)
  db_path = work / "suite_db"

  base_env = os.environ.copy()
  base_env["TINYLAMB_MAX_THREADS"] = str(threads)
  # Do not pollute JIT dump dir with setup/INSERT compilation.
  setup_env = dict(base_env)
  setup_env.pop("TINYLAMB_JIT_DUMP_DIR", None)

  outputs: dict[str, str] = {}
  errors: list[dict[str, Any]] = []
  used_mode = explain_mode

  try:
    if setup_sql:
      sp = subprocess.run(
          [str(binary), str(db_path)],
          input=setup_sql + "\n",
          capture_output=True,
          text=True,
          env=setup_env,
          timeout=max(120.0, timeout_s),
      )
      if sp.returncode != 0 or _SQL_ERR_RE.search(sp.stdout + "\n" + sp.stderr):
        errors.append({
            "query": "@setup",
            "rc": sp.returncode,
            "message": (sp.stderr or sp.stdout).strip()[:600],
        })
        return outputs, errors, used_mode

    if explain_mode == "auto":
      used_mode = (
          "analyze_ir"
          if _probe_supports_explain_ir(binary, db_path, setup_env)
          else "analyze"
      )
    prefix = _explain_prefix(used_mode)

    run_env = dict(base_env)
    if jit_dump_dir is not None:
      jit_dump_dir.mkdir(parents=True, exist_ok=True)
      run_env["TINYLAMB_JIT_DUMP_DIR"] = str(jit_dump_dir)

    # Run all queries in a single reopened session (so JIT cache/stats are
    # cohesive and parser startup is amortized), bracketed by sentinel SELECTs.
    # Fall back to per-query execution only if the batched session fails.
    script_parts: list[str] = []
    for q in queries:
      sql = q.sql.rstrip().rstrip(";")
      script_parts.append(f"SELECT '__RR_BEGIN__{q.name}__';")
      script_parts.append(f"{prefix} {sql};")
      script_parts.append(f"SELECT '__RR_END__{q.name}__';")
    proc = subprocess.run(
        [str(binary), str(db_path)],
        input="\n".join(script_parts) + "\n",
        capture_output=True,
        text=True,
        env=run_env,
        timeout=max(timeout_s * max(1, len(queries) // 4), timeout_s),
    )
    cur_q: str | None = None
    buf: list[str] = []
    errored_in_batch: set[str] = set()
    for line in proc.stdout.splitlines():
      bm = _BEGIN_RE.search(line)
      if bm:
        cur_q = bm.group(1)
        buf = []
        continue
      em = _END_RE.search(line)
      if em and cur_q == em.group(1):
        body = "\n".join(buf)
        if _SQL_ERR_RE.search(body):
          errored_in_batch.add(cur_q)
          errors.append({
              "query": cur_q,
              "rc": proc.returncode,
              "message": body.strip()[:500],
          })
        else:
          outputs[cur_q] = body
        cur_q = None
        buf = []
        continue
      if cur_q is not None:
        buf.append(line)

    # Re-run any missing query (e.g. if CLI aborted on an earlier SQL error)
    # individually to capture exact per-query error messages.  Also re-run all
    # queries individually if the batch process failed or reported a SQL error
    # on stderr without aborting before `__RR_END__`.
    missing = [
        q for q in queries
        if q.name not in outputs and q.name not in errored_in_batch
    ]
    batch_failed = proc.returncode != 0 or bool(_SQL_ERR_RE.search(proc.stderr))
    rerun_all = batch_failed and not missing and not errored_in_batch
    if rerun_all:
      outputs.clear()
      missing = list(queries)
    for q in missing:
      sql = q.sql.rstrip().rstrip(";")
      qp = subprocess.run(
          [str(binary), str(db_path)],
          input=f"{prefix} {sql};\n",
          capture_output=True,
          text=True,
          env=run_env,
          timeout=timeout_s,
      )
      combined = (qp.stdout + "\n" + qp.stderr).strip()
      if qp.returncode != 0 or _SQL_ERR_RE.search(combined):
        errors.append({
            "query": q.name,
            "rc": qp.returncode,
            "message": (qp.stderr.strip() or qp.stdout.strip())[:500],
        })
      else:
        outputs[q.name] = qp.stdout
    if rerun_all and not errors:
      errors.append({
          "query": "<batch>",
          "rc": proc.returncode,
          "message": (proc.stderr.strip() or proc.stdout.strip())[:500],
      })
  finally:
    if own_tmp:
      shutil.rmtree(work, ignore_errors=True)

  return outputs, errors, used_mode


def load_input_blocks(paths: Iterable[Path]) -> dict[str, str]:
  """Load pre-captured EXPLAIN outputs from files or directories."""
  blocks: dict[str, str] = {}
  for p in paths:
    files = sorted(p.rglob("*")) if p.is_dir() else [p]
    for f in files:
      if not f.is_file():
        continue
      txt = f.read_text(encoding="utf-8", errors="replace")
      # Support `===== <name> =====` multi-query logs as well as 1-file-per-query.
      parts = re.split(r"^=====\s+([^\s=]+)[^\n]*=====\s*$", txt, flags=re.M)
      if len(parts) > 1:
        for i in range(1, len(parts), 2):
          blocks[parts[i]] = parts[i + 1]
      else:
        blocks[f.name] = txt
  return blocks


def evaluate_reachability(
    blocks: dict[str, str],
    *,
    query_errors: list[dict[str, Any]] | None = None,
    doc_path: Path | None = None,
    check_doc: bool = False,
    allowed_downgrades: set[str] | None = None,
    required_rules: Iterable[str] = (),
    baseline: dict[str, Any] | None = None,
    expected_shadowed: dict[str, ShadowedRule] | None = None,
    moved_rules: dict[str, MovedRule] | None = None,
    strict_stale: bool = False,
    phase: int | None = None,
    root: Path | None = ROOT,
) -> dict[str, Any]:
  """Aggregate per-query EXPLAIN blocks and evaluate gate checks."""
  totals: dict[str, Counter[str]] = {c: Counter() for c in CATEGORIES}
  queries_per_rule: dict[str, dict[str, list[str]]] = {
      c: defaultdict(list) for c in CATEGORIES
  }
  downgrades: Counter[str] = Counter()
  downgrade_queries: dict[str, list[str]] = defaultdict(list)
  legacy_markers: Counter[str] = Counter()
  high_ir_queries = 0

  for qname, text in sorted(blocks.items()):
    parsed = parse_explain_block(text)
    if parsed["has_high_ir"]:
      high_ir_queries += 1
    for cat in CATEGORIES:
      for rname, cnt in parsed["counts"][cat].items():
        totals[cat][rname] += cnt
        queries_per_rule[cat][rname].append(qname)
    for dg, cnt in parsed["downgrades"].items():
      downgrades[dg] += cnt
      downgrade_queries[dg].append(qname)
    for mk, cnt in parsed["legacy_markers"].items():
      legacy_markers[mk] += cnt

  failures: list[str] = []
  notes: list[str] = []

  if not blocks and not query_errors:
    failures.append(
        "0 EXPLAIN blocks and 0 query errors evaluated "
        "(check --input or --only-tag)"
    )

  for err in query_errors or []:
    failures.append(
        f"query {err['query']} failed (rc={err['rc']}): {err['message']}"
    )

  allow_dg = set(ALLOWED_DOWNGRADES) | (allowed_downgrades or set())
  unexpected_dg = {
      dg: {"count": cnt, "queries": downgrade_queries[dg]}
      for dg, cnt in sorted(downgrades.items())
      if dg not in allow_dg
  }
  for dg, info in unexpected_dg.items():
    failures.append(
        f"unexpected downgrade={dg} (count={info['count']}, "
        f"queries={','.join(info['queries'][:5])})"
    )

  for req in required_rules:
    if ":" not in req:
      failures.append(f"invalid --require-rule {req!r} (expected <cat>:<name>)")
      continue
    cat, rname = req.split(":", 1)
    if cat not in totals or totals[cat].get(rname, 0) == 0:
      failures.append(f"required rule did not fire: {req}")

  # Check reserved parent IDs are never emitted as atomic Lamb-IR rules.
  for rid in sorted(totals["lamb"]):
    if rid in RESERVED_PARENT_IDS:
      failures.append(f"reserved parent Lamb-IR rule ID emitted: {rid}")

  # Cross-check docs/ir/77-optimization-rules.md.
  doc_summary: dict[str, Any] | None = None
  if doc_path is not None and doc_path.is_file():
    doc_rules, has_status_col = parse_rules_doc(doc_path)
    unknown_fired = sorted(
        rid for rid in totals["lamb"]
        if rid not in doc_rules and rid not in RESERVED_PARENT_IDS
    )
    status_counts: Counter[str] = Counter()
    mismatches: list[str] = []
    partial_unfired: list[str] = []
    for rid, dr in sorted(doc_rules.items()):
      fired = totals["lamb"].get(rid, 0) > 0
      if dr.status is not None:
        status_counts[dr.status] += 1
        if dr.status == "unknown":
          mismatches.append(f"{rid}: unrecognized doc status {dr.raw_status!r}")
        elif dr.status == "fired" and not fired:
          mismatches.append(
              f"{rid} ({dr.name}): doc says {dr.raw_status!r} but 0 real-SQL firings"
          )
        elif dr.status in ("unwired", "not_started") and fired:
          mismatches.append(
              f"{rid} ({dr.name}): doc says {dr.raw_status!r} but fired "
              f"{totals['lamb'][rid]}x in real SQL"
          )
        elif dr.status == "partial" and not fired:
          partial_unfired.append(rid)
    for rid in unknown_fired:
      mismatches.append(f"{rid}: fired in EXPLAIN but missing from {doc_path.name}")

    doc_summary = {
        "path": str(doc_path),
        "atomic_rules": len(doc_rules),
        "has_status_column": has_status_col,
        "status_counts": dict(sorted(status_counts.items())),
        "fired_in_doc": sum(1 for rid in doc_rules if totals["lamb"].get(rid, 0) > 0),
        "partial_unfired": partial_unfired,
        "unknown_fired": unknown_fired,
        "mismatches": mismatches,
    }
    if not has_status_col:
      msg = (
          f"{doc_path.name} has no status column yet "
          "(expected 実態/状態/Status after 0-D)"
      )
      if check_doc:
        failures.append(msg)
      else:
        notes.append(msg)
    elif check_doc:
      failures.extend(f"doc mismatch: {m}" for m in mismatches)
    if partial_unfired:
      notes.append(
          f"{len(partial_unfired)} 'partial' rule(s) had 0 firings in suite: "
          f"{','.join(partial_unfired[:10])}"
      )
  elif check_doc:
    failures.append(f"rules doc not found: {doc_path}")

  shadowed_map = (
      EXPECTED_SHADOWED_RULES if expected_shadowed is None else expected_shadowed
  )
  moved_map = MOVED_RULES if moved_rules is None else moved_rules

  # Monotonic check against baseline (only explicit, unexpired
  # EXPECTED_SHADOWED_RULES entries, or MOVED_RULES whose target fires > 0,
  # may drop from >0 to 0).
  shadowed_suppressed: list[dict[str, Any]] = []
  moved_verified: list[dict[str, Any]] = []
  if baseline is not None:
    base_counts = baseline.get("counts", {})
    for cat in CATEGORIES:
      for rname, bcnt in sorted(base_counts.get(cat, {}).items()):
        if bcnt > 0 and totals[cat].get(rname, 0) == 0:
          key = f"{cat}:{rname}"
          entry = shadowed_map.get(key)
          moved = moved_map.get(key)
          if moved is not None:
            if ":" in moved.target:
              tcat, trname = moved.target.split(":", 1)
            else:
              tcat, trname = "", ""
            tcnt = totals[tcat].get(trname, 0) if tcat in totals and trname else 0
            if tcnt > 0:
              moved_verified.append({
                  "from": key,
                  "to": moved.target,
                  "baseline_count": bcnt,
                  "target_count": tcnt,
                  "reason": moved.reason,
              })
              notes.append(
                  f"moved rule verified: {key} ({bcnt} -> 0) -> "
                  f"{moved.target} ({tcnt}x): {moved.reason}"
              )
            else:
              failures.append(
                  f"rule reachability regressed: {key} ({bcnt} -> 0) "
                  f"moved to {moved.target} which also fired 0x"
              )
          elif entry is not None and (phase is None or phase < entry.due_phase):
            shadowed_suppressed.append({
                "rule": key,
                "baseline_count": bcnt,
                "due_phase": entry.due_phase,
                "source_file": entry.source_file,
                "reason": entry.reason,
            })
            notes.append(
                f"expected shadowed rule: {key} ({bcnt} -> 0, "
                f"due G{entry.due_phase}): {entry.reason}"
            )
          else:
            failures.append(
                f"rule reachability regressed: {key} ({bcnt} -> 0)"
            )

  # Staleness and phase-expiry checks for EXPECTED_SHADOWED_RULES.
  stale_shadowed: list[str] = []
  expired_shadowed: list[str] = []
  for key, entry in sorted(shadowed_map.items()):
    if ":" not in key:
      failures.append(f"invalid EXPECTED_SHADOWED_RULES key: {key!r}")
      continue
    cat, rname = key.split(":", 1)
    if cat not in totals or not rname:
      failures.append(f"invalid EXPECTED_SHADOWED_RULES key: {key!r}")
      continue
    if phase is not None and phase >= entry.due_phase:
      expired_shadowed.append(key)
      failures.append(
          f"expired EXPECTED_SHADOWED_RULES entry: {key} "
          f"(due G{entry.due_phase}, current phase G{phase})"
      )
    cur_cnt = totals[cat].get(rname, 0)
    if cur_cnt > 0:
      stale_shadowed.append(key)
      msg = (
          f"stale EXPECTED_SHADOWED_RULES entry: {key} re-fired {cur_cnt}x "
          "(remove from EXPECTED_SHADOWED_RULES)"
      )
      if strict_stale:
        failures.append(msg)
      else:
        notes.append(msg)
    elif root is not None and not _rule_defined_in_source(
        root, entry.source_file, rname
    ):
      stale_shadowed.append(key)
      msg = (
          f"stale EXPECTED_SHADOWED_RULES entry: {key} not found in "
          f"{entry.source_file} (deleted; remove from EXPECTED_SHADOWED_RULES)"
      )
      if strict_stale:
        failures.append(msg)
      else:
        notes.append(msg)

  # Staleness and integrity checks for MOVED_RULES.
  stale_moved: list[str] = []
  for key, moved in sorted(moved_map.items()):
    if ":" not in key or ":" not in moved.target:
      failures.append(f"invalid MOVED_RULES mapping: {key!r} -> {moved.target!r}")
      continue
    cat, rname = key.split(":", 1)
    tcat, trname = moved.target.split(":", 1)
    if cat not in totals or not rname or tcat not in totals or not trname:
      failures.append(f"invalid MOVED_RULES mapping: {key!r} -> {moved.target!r}")
      continue
    if key in shadowed_map:
      failures.append(f"MOVED_RULES entry {key!r} also in EXPECTED_SHADOWED_RULES")
    cur_cnt = totals[cat].get(rname, 0)
    if cur_cnt > 0:
      stale_moved.append(key)
      msg = (
          f"stale MOVED_RULES entry: {key} re-fired {cur_cnt}x "
          "(remove from MOVED_RULES)"
      )
      if strict_stale:
        failures.append(msg)
      else:
        notes.append(msg)
    elif root is not None and _rule_defined_in_source(
        root, moved.old_source_file, rname
    ):
      stale_moved.append(key)
      msg = (
          f"stale MOVED_RULES entry: {key} still defined in "
          f"{moved.old_source_file}"
      )
      if strict_stale:
        failures.append(msg)
      else:
        notes.append(msg)
    elif root is not None and not _rule_defined_in_source(
        root, moved.target_source_file, trname
    ):
      stale_moved.append(key)
      msg = (
          f"stale MOVED_RULES target: {moved.target} not found in "
          f"{moved.target_source_file}"
      )
      if strict_stale:
        failures.append(msg)
      else:
        notes.append(msg)

  return {
      "schema": 1,
      "ok": not failures,
      "queries_parsed": len(blocks),
      "high_ir_queries": high_ir_queries,
      "query_errors": query_errors or [],
      "distinct_fired": {c: len(totals[c]) for c in CATEGORIES},
      "counts": {c: dict(sorted(totals[c].items())) for c in CATEGORIES},
      "downgrades": dict(sorted(downgrades.items())),
      "unexpected_downgrades": unexpected_dg,
      "shadowed_suppressed": shadowed_suppressed,
      "stale_shadowed": stale_shadowed,
      "expired_shadowed": expired_shadowed,
      "moved_verified": moved_verified,
      "stale_moved": stale_moved,
      "legacy_markers": dict(sorted(legacy_markers.items())),
      "doc_check": doc_summary,
      "notes": notes,
      "failures": failures,
  }


def format_summary(report: dict[str, Any], *, report_only: bool = False) -> str:
  status = "REPORT" if report_only else ("PASS" if report["ok"] else "FAIL")
  df = report["distinct_fired"]
  cats = " ".join(f"{c}={df[c]}" for c in CATEGORIES)
  mode_tok = (
      f"mode={report['explain_mode']} " if report.get("explain_mode") else ""
  )
  lines = [
      f"rule-reachability [{status}] {mode_tok}queries={report['queries_parsed']} "
      f"high_ir={report['high_ir_queries']} errors={len(report['query_errors'])} "
      f"fired({cats}) downgrades={sum(report['downgrades'].values())} "
      f"unexpected_dg={len(report['unexpected_downgrades'])}"
  ]
  dc = report.get("doc_check")
  if dc is not None:
    lines.append(
        f"  doc: {dc['atomic_rules']} atomic rules, "
        f"status_col={dc['has_status_column']}, "
        f"fired={dc['fired_in_doc']}, mismatches={len(dc['mismatches'])}"
    )
  if report["legacy_markers"]:
    lm = " ".join(f"{k}={v}" for k, v in report["legacy_markers"].items())
    lines.append(f"  legacy_markers: {lm}")
  for n in report["notes"]:
    lines.append(f"  note: {n}")
  for f in report["failures"]:
    lines.append(f"  {'WARN' if report_only else 'FAIL'}: {f}")
  return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
  parser = argparse.ArgumentParser(
      description="Real-SQL optimizer & Lamb-IR rule reachability gate."
  )
  parser.add_argument(
      "--binary",
      type=Path,
      default=None,
      help="Built `tinylamb` CLI binary (runs --suite when set).",
  )
  parser.add_argument(
      "--suite",
      type=Path,
      default=DEFAULT_SUITE,
      help=f"SQL suite file (default: {DEFAULT_SUITE}).",
  )
  parser.add_argument(
      "--input",
      action="append",
      type=Path,
      default=[],
      help="Pre-captured EXPLAIN output file or directory (repeatable).",
  )
  parser.add_argument(
      "--explain-mode",
      choices=("auto", "explain", "analyze", "ir", "analyze_ir"),
      default="auto",
      help="EXPLAIN prefix when running --binary (default: auto).",
  )
  parser.add_argument(
      "--only-tag",
      action="append",
      default=[],
      help="Run only suite queries carrying this tag (repeatable, e.g. const_div).",
  )
  parser.add_argument(
      "--jit-dump-dir",
      type=Path,
      default=None,
      help="Set TINYLAMB_JIT_DUMP_DIR during suite query execution (excludes @setup).",
  )
  parser.add_argument("--threads", type=int, default=4)
  parser.add_argument("--timeout", type=float, default=60.0)
  parser.add_argument(
      "--doc",
      type=Path,
      default=DEFAULT_DOC,
      help="Path to docs/ir/77-optimization-rules.md.",
  )
  parser.add_argument(
      "--check-doc",
      action="store_true",
      help="Fail on missing status column or status mismatches vs --doc.",
  )
  parser.add_argument(
      "--allow-downgrade",
      action="append",
      default=[],
      help="Expected downgrade=<token> to allow (repeatable).",
  )
  parser.add_argument(
      "--require-rule",
      action="append",
      default=[],
      help="Require `<cat>:<name>` to fire at least once (repeatable).",
  )
  parser.add_argument(
      "--baseline",
      type=Path,
      default=None,
      help="Prior JSON report for monotonic reachability checks.",
  )
  parser.add_argument(
      "--root",
      type=Path,
      default=ROOT,
      help="Repository root for verifying EXPECTED_SHADOWED_RULES source files.",
  )
  parser.add_argument(
      "--strict-stale",
      action="store_true",
      help="Fail if any EXPECTED_SHADOWED_RULES entry re-fires or is deleted "
      "from its defining source file.",
  )
  parser.add_argument(
      "--phase",
      type=int,
      choices=(0, 1, 2, 3, 4, 5),
      default=None,
      help="Fail if any EXPECTED_SHADOWED_RULES entry has expired "
      "(phase >= due_phase).",
  )
  parser.add_argument(
      "--report-only",
      action="store_true",
      help="Always exit 0 while printing/recording all discrepancies.",
  )
  parser.add_argument("--json", type=Path, default=None, help="Output JSON path.")
  parser.add_argument(
      "--save-explain",
      type=Path,
      default=None,
      help="Save raw captured EXPLAIN outputs to this file.",
  )
  args = parser.parse_args(argv)

  if args.binary is None and not args.input:
    print(
        "rule-reachability error: pass --binary <tinylamb> and/or --input <path>",
        file=sys.stderr,
    )
    return 2

  blocks: dict[str, str] = {}
  q_errors: list[dict[str, Any]] = []
  used_mode: str | None = None

  if args.binary is not None:
    if not args.binary.is_file():
      print(f"rule-reachability error: binary not found: {args.binary}", file=sys.stderr)
      return 2
    out, q_errors, used_mode = run_suite(
        args.binary,
        args.suite,
        explain_mode=args.explain_mode,
        only_tags=set(args.only_tag) if args.only_tag else None,
        threads=args.threads,
        timeout_s=args.timeout,
        jit_dump_dir=args.jit_dump_dir,
    )
    blocks.update(out)

  if args.input:
    blocks.update(load_input_blocks(args.input))

  if args.save_explain is not None:
    args.save_explain.parent.mkdir(parents=True, exist_ok=True)
    raw_dump = "\n\n".join(
        f"===== {k} =====\n{v}" for k, v in sorted(blocks.items())
    )
    args.save_explain.write_text(raw_dump + "\n", encoding="utf-8")

  baseline = (
      json.loads(args.baseline.read_text(encoding="utf-8"))
      if args.baseline is not None
      else None
  )
  report = evaluate_reachability(
      blocks,
      query_errors=q_errors,
      doc_path=args.doc,
      check_doc=args.check_doc,
      allowed_downgrades=set(args.allow_downgrade),
      required_rules=args.require_rule,
      baseline=baseline,
      strict_stale=args.strict_stale,
      phase=args.phase,
      root=args.root,
  )
  report["explain_mode"] = used_mode

  if args.json is not None:
    args.json.parent.mkdir(parents=True, exist_ok=True)
    args.json.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

  print(format_summary(report, report_only=args.report_only))
  if args.report_only:
    return 0
  return 0 if report["ok"] else 1


if __name__ == "__main__":
  raise SystemExit(main())
