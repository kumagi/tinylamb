#!/usr/bin/env python3
"""Collects, extracts, and deduplicates failing SQL queries from fuzzing runs.

Scans a fuzz campaign directory (containing raw `.test`, `.report.txt`, and
libFuzzer `crash-*`/`timeout-*` artifacts plus `.crash.log` traces), extracts
standalone `.sql` reproduction scripts, groups findings by bug signature, and
writes `SUMMARY.md` and `findings.jsonl`.

The out-of-core campaign (`scripts/ooc_fuzz.py`, worker 5 of the supervisor)
buckets and minimizes its own findings under `findings/ooc/`; they are left
as they are and summarized in a section of `SUMMARY.md`.

Local store modes (see "Local findings store policy" below):
  --merge-from STAGE --findings-dir .fuzz_findings     add-only merge
  --retire ID... --reason {bug-absent,regression-test} --evidence TEXT
      --findings-dir .fuzz_findings                    the only way to delete
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import fcntl
import hashlib
import json
import os
import pathlib
import re
import shutil
import sys
import tempfile
import time
from typing import Any


ORACLE_TAG_RE = re.compile(r"\[([A-Z0-9_ -]*(?:MISMATCH|ERROR|THROW[A-Z0-9_-]*))\]")
FUZZ_SQL_RE = re.compile(r"^\[fuzz-sql\]\s+(.*)$")
SESSION_STMT_RE = re.compile(r"^\[session\]\[stmt\]\s+(.*)$")
SUMMARY_FRAME_RE = re.compile(
    r"SUMMARY:\s+\w+Sanitizer:\s+([^\n]+)|Assertion\s+`([^`]+)'\s+failed|"
    r"Check failed:\s+([^\n]+)|Fatal error[^\n]*"
)
STACK_FRAME_RE = re.compile(
    r"#\d+\s+0x[0-9a-f]+\s+in\s+([^\s(]+).*?((?:common|type|page|recovery|"
    r"transaction|index|table|database|expression|plan|executor|query|server)"
    r"/[^\s:]+:\d+)"
)
SESSION_PSEUDO_DDL_RE = re.compile(
    r"^CREATE\s+(?:UNIQUE\s+)?INDEX\b.*\bKEY\s*\(", re.IGNORECASE
)


def is_session_pseudo_ddl(statement: str) -> bool:
  return SESSION_PSEUDO_DDL_RE.match(statement.strip()) is not None


def normalize_sql_shape(sql: str) -> str:
  """Normalizes table names and literals for a human-readable SQL shape.

  The full normalized text is kept: truncating at 160 chars collapsed two
  failures that only differed past that point into one bug_id.
  """
  # Qualified column names (alias.column) are incidental to most findings;
  # masking them keeps the same root cause in one signature.
  s = re.sub(r"(?<=\.)[A-Za-z_][A-Za-z0-9_]*", "COL", sql)
  s = re.sub(r"\bt\d+(?:_j)?\b", "tbl", s)
  s = re.sub(r"\btbl\d+\b", "tbl", s)
  s = re.sub(r"\bidx_fuzz\d+\b", "idx", s)
  s = re.sub(r"'(?:[^']|'')*'", "'STR'", s)
  s = re.sub(r"\b-?\d+(?:\.\d+)?\b", "N", s)
  s = re.sub(r"\s+", " ", s).strip()
  return s


def parse_test_file(test_text: str) -> dict[str, Any]:
  """Extracts setup SQL and probe SQL from a tinylamb `.test` file."""
  setup: list[str] = []
  probes: dict[str, list[str]] = {}
  seed = None
  failure = ""

  for raw_line in test_text.splitlines():
    line = raw_line.strip()
    if not line.startswith("--"):
      continue
    body = line[2:].strip()
    if ":" not in body:
      if body in ("commit", "abort", "crash", "checkpoint", "begin2"):
        setup.append(f"-- {body};")
      continue
    key, val = body.split(":", 1)
    key = key.strip()
    val = val.strip()
    if key == "seed":
      seed = val
    elif key == "failure":
      failure = val
    elif key in ("setup", "stmt", "sql", "sql0", "sql1", "ddl", "ddl0", "ddl1",
                 "fail0", "fail1"):
      setup.append(val)
    elif key in ("tlp", "tlpagg", "unionall", "orpart", "subq", "ssub", "cqp",
                 "ddg", "piv", "lwn", "niv", "usp", "qualify", "dso", "notin",
                 "norec", "norecrow", "pqs", "pqsu", "idxddl", "idxprobe", "skip",
                 "window",
                 "topties", "dqe", "troc", "trocprobe", "setop", "orderby",
                 "ordinal_order", "ties", "having", "cte", "recursive",
                 "unnest", "guard", "xmode", "query", "mutation", "check_sql",
                 "predicate_sql", "index", "and", "or", "dis", "eq", "card",
                 "expect"):
      probes.setdefault(key, []).append(val)
  return {
      "seed": seed,
      "setup": setup,
      "probes": probes,
      "failure": failure,
  }


def extract_failing_queries_from_report(
    report_text: str, parsed_test: dict[str, Any]
) -> tuple[str, list[str]]:
  """Identifies the oracle tag and specific failing SQL query/queries."""
  tag_match = ORACLE_TAG_RE.search(report_text)
  if tag_match:
    oracle_tag = tag_match.group(1)
  elif "mismatch" in report_text.lower():
    # A report sidecar may be missing in transit; keep the generic mismatch
    # tag stable instead of falling back to LOGIC_MISMATCH and splitting the
    # same finding into two bug ids.
    oracle_tag = "MISMATCH"
  else:
    oracle_tag = "LOGIC_MISMATCH"

  failing_sqls: list[str] = []
  for raw_line in report_text.splitlines():
    line = raw_line.strip()
    for prefix in (
        "query:",
        "lhs:",
        "rhs:",
        "part1:",
        "part2:",
        "part3:",
        "orig:",
        "fast:",
        "slow:",
        "SQL:",
        "Query SQL:",
        "probe:",
        "left:",
        "right:",
    ):
      if line.startswith(prefix):
        q = line[len(prefix) :].strip()
        # Strip trailing row-count annotations like " (3 rows)"
        q = re.sub(r"\s+\(\d+\s+rows?\)\s*$", "", q)
        if q and q not in failing_sqls:
          failing_sqls.append(q)
    if line.startswith("[") and "]" in line:
      after = line.split("]", 1)[1].strip()
      if after.upper().startswith(("SELECT ", "WITH ", "UPDATE ", "DELETE ",
                                   "INSERT ", "MERGE ")):
        if after not in failing_sqls:
          failing_sqls.append(after)

  if not failing_sqls:
    # Check lines right after `[... MISMATCH]`
    lines = [l.strip() for l in report_text.splitlines() if l.strip()]
    for line in lines:
      if line.upper().startswith(("SELECT ", "WITH ", "UPDATE ", "DELETE ",
                                  "INSERT ", "MERGE ")):
        if line not in failing_sqls:
          failing_sqls.append(line)

  if not failing_sqls and parsed_test.get("probes"):
    for _, qlist in parsed_test["probes"].items():
      for q in qlist:
        if q not in failing_sqls:
          failing_sqls.append(q)
      if failing_sqls:
        break

  return oracle_tag, failing_sqls


def build_standalone_sql(
    fuzzer: str,
    seed: str,
    category: str,
    setup_sqls: list[str],
    failing_sqls: list[str],
    report_text: str,
) -> str:
  """Formats a self-contained `.sql` file reproducing the failure."""
  out: list[str] = [
      f"-- Fuzzer:   {fuzzer}",
      f"-- Seed:     {seed}",
      f"-- Category: {category}",
      "--",
      "-- Diagnostic Report:",
  ]
  for rline in report_text.strip().splitlines()[:40]:
    out.append(f"--   {rline}")
  out.append("")

  if setup_sqls:
    out.append("-- === Setup / Session Statements ===")
    for stmt in setup_sqls:
      s = stmt.strip()
      if not s:
        continue
      if is_session_pseudo_ddl(s):
        # Session fuzzers emit pseudo-DDL (KEY(slot)) interpreted by the C++
        # harness, not valid SQL. Comment it out instead of emitting a
        # statement that would abort a standalone replay.
        out.append("-- [harness-only pseudo-DDL] " + s)
        continue
      if not s.endswith(";") and not s.startswith("--"):
        s += ";"
      out.append(s)
    out.append("")

  if failing_sqls:
    out.append("-- === Failing Query / Probe ===")
    for q in failing_sqls:
      s = q.strip()
      if not s:
        continue
      if not s.endswith(";") and not s.startswith("--"):
        s += ";"
      out.append(s)
    out.append("")

  return "\n".join(out)


def parse_crash_log(crash_log: str) -> tuple[str, str, list[str], str]:
  """Extracts (category, signature_detail, traced_sqls, summary_snippet)."""
  traced_sqls: list[str] = []
  for raw_line in crash_log.splitlines():
    line = raw_line.strip()
    m = FUZZ_SQL_RE.match(line)
    if m:
      traced_sqls.append(m.group(1).strip())
      continue
    m2 = SESSION_STMT_RE.match(line)
    if m2:
      traced_sqls.append(m2.group(1).strip())

  # The harness may emit [fuzz-sql] twice, and the same statement can appear
  # both as [fuzz-sql] and [session][stmt]. Duplicate DDL makes the generated
  # standalone repro fail with "table already exists".
  seen_sqls: set[str] = set()
  unique_sqls: list[str] = []
  for sql in traced_sqls:
    if sql not in seen_sqls:
      seen_sqls.add(sql)
      unique_sqls.append(sql)
  traced_sqls = unique_sqls

  category = "CRASH"
  if "[fuzz-sigtrap]" in crash_log:
    category = "BOUNDS_TRAP"
  elif "AddressSanitizer" in crash_log:
    category = "ASAN"
  elif "UndefinedBehaviorSanitizer" in crash_log or "runtime error:" in crash_log:
    category = "UBSAN"
  elif "ERROR: libFuzzer: timeout" in crash_log:
    category = "TIMEOUT"
  elif "ERROR: libFuzzer: out-of-memory" in crash_log:
    category = "OOM"
  elif "Assertion `" in crash_log or "Check failed" in crash_log or "FATAL" in crash_log:
    category = "ASSERT_FATAL"
  elif "ERROR: libFuzzer: deadly signal" in crash_log or "SUMMARY: " in crash_log:
    category = "CRASH"
  # Do NOT infer a transient timeout from the mere presence of libFuzzer's
  # "Executed N runs in T sec(s)" summary line: virtually every crash log has
  # one, so a bare abort/exit(1) with no recognized death reason would be
  # silently skipped by the collector. An unclassified log stays a CRASH.

  # Prefer the first engine frame outside fuzz_scoped_db.hpp signal bridge
  frames = [
      m
      for m in STACK_FRAME_RE.finditer(crash_log)
      if "fuzz_scoped_db.hpp" not in m.group(2)
  ]
  frame_match = frames[0] if frames else STACK_FRAME_RE.search(crash_log)
  sum_match = SUMMARY_FRAME_RE.search(crash_log)
  if frame_match:
    sig_detail = f"{frame_match.group(1)}@{frame_match.group(2)}"
  elif sum_match:
    sig_detail = next((g for g in sum_match.groups() if g), sum_match.group(0))
  else:
    for line in crash_log.splitlines():
      if "runtime error:" in line or "FATAL" in line:
        sig_detail = line.strip()[:120]
        break
    else:
      sig_detail = "unknown_crash_site"

  # Keep last 45 lines of crash output for the report snippet
  tail_lines = [
      l for l in crash_log.splitlines()
      if not l.startswith(("[fuzz-sql]", "[session][stmt]"))
  ][-45:]
  return category, sig_detail, traced_sqls, "\n".join(tail_lines)


def discovered_at_utc(path: pathlib.Path) -> str:
  """Returns an ISO timestamp, or empty when filesystem metadata is invalid."""
  try:
    return dt.datetime.fromtimestamp(
        path.stat().st_mtime, tz=dt.timezone.utc
    ).isoformat()
  except (OSError, OverflowError, ValueError):
    return ""


def retired_ooc_buckets(records: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
  """Return {bucket_slug: record} for retired OOC buckets (`id: "ooc/<slug>"`)."""
  buckets: dict[str, dict[str, Any]] = {}
  for record in records:
    nested = record.get("record") or {}
    rec_id = record.get("id") or nested.get("id")
    if not isinstance(rec_id, str) or not rec_id.startswith("ooc/"):
      continue
    slug = rec_id[len("ooc/"):].strip("/")
    if slug.startswith("findings/"):
      slug = slug[len("findings/"):].strip("/")
    if slug:
      buckets[slug] = record
  return buckets


def ooc_summary(findings_dir: pathlib.Path) -> tuple[list[str], dict[str, int]]:
  """SUMMARY.md section and counters for the campaign under <findings>/ooc/."""
  ooc_dir = findings_dir / "ooc"
  counts = {"ooc_sessions": 0, "ooc_buckets": 0, "ooc_new_buckets": 0}
  if not ooc_dir.is_dir():
    return [], counts
  sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
  try:
    import ooc_fuzz  # pylint: disable=import-outside-toplevel
    summary = ooc_fuzz.load_summary(ooc_dir)
    rows = ooc_fuzz.bucket_rows(ooc_dir)
    slug_fn = ooc_fuzz.slug
  except Exception as error:  # pylint: disable=broad-except
    return [
        "## Out-of-Core Campaign (`sql_ooc_fuzz`)",
        "",
        f"> `ooc/` could not be summarized: {error}",
        "",
    ], counts
  finally:
    sys.path.pop(0)

  retired_ooc = retired_ooc_buckets(
      read_records_file(findings_dir / "retired.jsonl"))
  for row in rows:
    trace_parts = pathlib.Path(row.get("trace") or "").parts
    bucket_slug = (trace_parts[1]
                   if len(trace_parts) >= 2 and trace_parts[0] == "findings"
                   else slug_fn(row["signature"]))
    retired_rec = retired_ooc.get(bucket_slug) or retired_ooc.get(
        slug_fn(row["signature"]))
    row["retired"] = (retired_rec.get("reason") or "retired") if retired_rec else ""

  rows.sort(key=lambda r: (
      bool(r["known"]) or bool(r["retired"]),
      bool(r["retired"]),
      -r["count"],
      r["signature"],
  ))
  new_rows = [r for r in rows if not r["known"] and not r["retired"]]
  known_count = sum(1 for r in rows if r["known"])
  retired_count = sum(1 for r in rows if not r["known"] and r["retired"])
  counts = {
      "ooc_sessions": int(summary.get("sessions") or 0),
      "ooc_buckets": len(rows),
      "ooc_new_buckets": len(new_rows),
  }
  bucket_breakdown = (
      f"{len(new_rows)} new, {known_count} already filed in "
      "`query/testdata/ooc_open_findings/`"
  )
  if retired_count:
    bucket_breakdown += f", {retired_count} retired"
  lines = [
      "## Out-of-Core Campaign (`sql_ooc_fuzz`)",
      "",
      f"- **Sessions**: {counts['ooc_sessions']} "
      f"(last seed `{summary.get('last_seed')}`)",
      f"- **Signature Buckets**: {len(rows)} ({bucket_breakdown})",
      "- **Traces**: `ooc/findings/<bucket>/` — `minimized.test` (shrunk), "
      "`seed-N.test` (as generated), `*.report.txt`, `SIGNATURE`",
      "- **Replay**: `scripts/ooc_fuzz.py replay --bin build/sql_ooc_fuzz "
      "<trace-or-directory>` (see `docs/ooc_fuzzing.md`)",
      "",
  ]
  if not rows:
    lines.extend(["> No out-of-core finding yet.", ""])
    return lines, counts
  lines.extend([
      "| State | Sessions | Ops | Signature | Trace |",
      "| :--- | ---: | ---: | :--- | :--- |",
  ])
  for row in rows:
    state = ("known" if row["known"] else
             f"retired ({row['retired']})" if row["retired"] else
             "NEW, minimized" if row["minimized"] else
             "NEW, replay did not reproduce" if row.get("unreproduced")
             else "NEW")
    signature = row["signature"].replace("|", "\\|").replace("`", "'")
    trace = f"`ooc/{row['trace']}`" if row["trace"] else "-"
    lines.append(
        f"| {state} | {row['count']} | {row['ops']} | `{signature}` | "
        f"{trace} |"
    )
  lines.append("")
  return lines, counts


@contextlib.contextmanager
def _collect_lock(findings_dir: pathlib.Path):
  """Serialize concurrent collect_findings runs against the same findings dir."""
  findings_dir.mkdir(parents=True, exist_ok=True)
  lock_path = findings_dir / ".collect.lock"
  with open(lock_path, "a+", encoding="utf-8") as lock_file:
    fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
    try:
      yield
    finally:
      fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)


def collect_findings(campaign_dir: pathlib.Path) -> dict[str, Any]:
  with _collect_lock(campaign_dir / "findings"):
    return _collect_findings_locked(campaign_dir)


def _collect_findings_locked(campaign_dir: pathlib.Path) -> dict[str, Any]:
  raw_dir = campaign_dir / "findings" / "raw"
  sql_dir = campaign_dir / "findings" / "sql"
  tests_dir = campaign_dir / "findings" / "tests"
  reports_dir = campaign_dir / "findings" / "reports"
  crashes_out_dir = campaign_dir / "findings" / "crashes"

  for d in (raw_dir, sql_dir, tests_dir, reports_dir, crashes_out_dir):
    d.mkdir(parents=True, exist_ok=True)

  records: list[dict[str, Any]] = []

  # 1. Process all `.test` files in raw_dir
  for test_path in sorted(raw_dir.glob("*.test")):
    stem = test_path.stem
    report_path = raw_dir / f"{stem}.report.txt"
    try:
      test_text = test_path.read_text(encoding="utf-8", errors="replace")
    except OSError:
      continue
    if not test_text.strip():
      # 0-byte / empty .test files are truncated host ENOSPC artifacts, not
      # actionable bug reproductions.
      continue
    report_text = ""
    if report_path.exists():
      try:
        report_text = report_path.read_text(encoding="utf-8", errors="replace")
      except OSError:
        pass
    if ("Disk quota exceeded" in report_text or
        "No space left on device" in report_text):
      continue

    parsed = parse_test_file(test_text)
    fuzzer = stem.split("-repro-")[0] if "-repro-" in stem else "sql_fuzz"
    seed = parsed["seed"] or stem.partition("-repro-")[2] or "0"
    if not report_text and parsed["failure"]:
      report_text = parsed["failure"]

    oracle_tag, failing_sqls = extract_failing_queries_from_report(
        report_text, parsed
    )
    shape = normalize_sql_shape(failing_sqls[0]) if failing_sqls else "session"
    # The normalized shape deliberately erases literals and numbers, so on its
    # own it buckets genuinely distinct bugs (different constants, operators
    # or types) into one id. Carry a short digest of the unnormalized failing
    # SQL too: identical SQL still dedups, different SQL never collapses.
    # A report may contain several independent root causes; hash all failing
    # statements so distinct causes do not collapse into the first one's id.
    exact_payload = "\n".join(sql.strip() for sql in failing_sqls if sql.strip())
    exact = (hashlib.sha1(exact_payload.encode()).hexdigest()[:8]
             if exact_payload else "none")
    sig_raw = f"{fuzzer}|{oracle_tag}|{shape}|{exact}"
    tag_slug = re.sub(r"[^a-z0-9]+", "_", oracle_tag.lower()).strip("_")
    tag_slug = tag_slug or "unknown"
    bug_id = f"{fuzzer}_{tag_slug}_{hashlib.sha1(sig_raw.encode()).hexdigest()[:8]}"

    dest_test = tests_dir / test_path.name
    shutil.copy2(test_path, dest_test)

    dest_report = reports_dir / f"{stem}.report.txt"
    if report_text:
      write_text_atomic(dest_report, report_text)

    dest_sql = sql_dir / f"{stem}.sql"
    sql_content = build_standalone_sql(
        fuzzer=fuzzer,
        seed=str(seed),
        category=oracle_tag,
        setup_sqls=parsed["setup"],
        failing_sqls=failing_sqls,
        report_text=report_text,
    )
    write_text_atomic(dest_sql, sql_content)

    mtime = discovered_at_utc(test_path)
    records.append({
        "id": stem,
        "bug_id": bug_id,
        "kind": "logic_mismatch",
        "fuzzer": fuzzer,
        "seed": str(seed),
        "category": oracle_tag,
        "signature": sig_raw,
        "failing_queries": failing_sqls[:4],
        "setup_count": len(parsed["setup"]),
        "sql_file": f"sql/{dest_sql.name}",
        "test_file": f"tests/{dest_test.name}",
        "report_file": f"reports/{dest_report.name}" if report_text else None,
        "discovered_at": mtime,
        "report_preview": "\n".join(
            report_text.strip().splitlines()[:12]
        )[:600],
    })

  # 2. Process libFuzzer crash/timeout/oom artifacts in raw_dir/crashes/
  raw_crashes_root = raw_dir / "crashes"
  if raw_crashes_root.exists():
    for artifact in sorted(raw_crashes_root.rglob("*")):
      if not artifact.is_file():
        continue
      if artifact.name.endswith((".log", ".txt", ".sql", ".test")):
        continue
      if not artifact.name.startswith(("crash-", "timeout-", "oom-")):
        continue

      fuzzer = artifact.parent.name
      if fuzzer == raw_crashes_root.name:
          # Artifacts dropped directly into crashes/ (manual runs, other
          # tools) have no per-fuzzer parent; use the stable artifact kind
          # instead of the literal "crashes" so bug ids do not split by
          # placement.
          fuzzer = artifact.name.split("-", 1)[0]
      art_id = f"{fuzzer}-{artifact.name}"
      log_path = artifact.with_suffix(artifact.suffix + ".crash.log")
      tmp_log_path = artifact.with_suffix(artifact.suffix + ".crash.log.tmp")
      if tmp_log_path.exists() and not log_path.exists():
        # Replay is still in progress; wait until the atomic rename completes.
        # A supervisor killed mid-replay leaves the .tmp behind forever, so
        # only a fresh tmp counts as in-progress — a stale one is fair game.
        try:
          tmp_age = time.time() - tmp_log_path.stat().st_mtime
        except OSError:
          tmp_age = float("inf")
        if tmp_age < 3600:
          continue
      crash_log = ""
      if log_path.exists():
        try:
          crash_log = log_path.read_text(encoding="utf-8", errors="replace")
        except OSError:
          pass

      # Skip duplicate crash artifact if it already produced a `.test` file
      # (when abort() was called inside EmitFuzzFinding without CONTINUE=1).
      repro_match = re.search(
          r"regression test written to (.+?\.test)(?:[\r\n]|$)", crash_log
      )
      if repro_match and (tests_dir / pathlib.Path(repro_match.group(1)).name).exists():
        continue

      category, sig_detail, traced_sqls, snippet = parse_crash_log(crash_log)
      sig_raw = f"{fuzzer}|{category}|{sig_detail}"
      bug_id = f"{fuzzer}_{category.lower()}_{hashlib.sha1(sig_raw.encode()).hexdigest()[:8]}"

      dest_art = crashes_out_dir / art_id
      if not dest_art.exists():
        shutil.copy2(artifact, dest_art)

      dest_report = reports_dir / f"{art_id}.report.txt"
      if crash_log and not dest_report.exists():
        dest_report.write_text(crash_log, encoding="utf-8")

      # The last traced statement is the failing query, except when it is a
      # harness-only pseudo-DDL (KEY(slot)): a session trace can end with one,
      # and emitting it verbatim in the failing section aborts standalone
      # replay. Keep such a tail in setup, where it is commented out.
      setup_sqls = list(traced_sqls)
      failing_sqls: list[str] = []
      if setup_sqls and not is_session_pseudo_ddl(setup_sqls[-1]):
          failing_sqls = [setup_sqls.pop()]
      dest_sql = sql_dir / f"{art_id}.sql"
      sql_content = build_standalone_sql(
          fuzzer=fuzzer,
          seed=artifact.name,
          category=f"{category} ({sig_detail})",
          # Keep all setup statements: truncating to the last 50 can drop
          # the CREATE TABLE for the table the failing query touches.
          setup_sqls=setup_sqls,
          failing_sqls=failing_sqls,
          report_text=snippet,
      )
      write_text_atomic(dest_sql, sql_content)

      mtime = discovered_at_utc(artifact)
      records.append({
          "id": art_id,
          "bug_id": bug_id,
          "kind": "crash",
          "fuzzer": fuzzer,
          "seed": artifact.name,
          "category": category,
          "signature": sig_raw,
          "failing_queries": failing_sqls,
          "setup_count": len(setup_sqls),
          "sql_file": f"sql/{dest_sql.name}",
          "test_file": f"crashes/{dest_art.name}",
          "report_file": f"reports/{dest_report.name}",
          "discovered_at": mtime,
          "report_preview": snippet[:600],
      })

  return write_index(campaign_dir / "findings", records)


def write_index(findings_dir: pathlib.Path,
                records: list[dict[str, Any]]) -> dict[str, Any]:
  """Writes findings.jsonl and SUMMARY.md for `records` under findings_dir."""
  jsonl_path = findings_dir / "findings.jsonl"
  write_text_atomic(jsonl_path, "".join(
      json.dumps(r, ensure_ascii=False) + "\n" for r in records))

  # Group by bug_id for SUMMARY.md
  buckets: dict[str, list[dict[str, Any]]] = {}
  for r in records:
    buckets.setdefault(r["bug_id"], []).append(r)

  def representative(items):
    # records are gathered in filename order, which need not be discovery
    # order; pick the newest by timestamp for "Latest Seed"/"Discovered".
    return max(items, key=lambda r: r.get("discovered_at", ""))

  ooc_lines, ooc_counts = ooc_summary(findings_dir)

  now_str = dt.datetime.now(tz=dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
  summary_lines = [
      "# Tinylamb Continuous SQL Fuzzing — Collected Failing Queries",
      "",
      f"- **Updated**: {now_str}",
      f"- **Total Failing Runs Collected**: {len(records)}",
      f"- **Unique Bug Signatures (Deduplicated)**: {len(buckets)}",
  ]
  # Append the OOC roll-up to the header block while it is being built; a
  # fixed `summary_lines[5:5]` insertion would silently move this line if a
  # header line is ever added or removed.
  if ooc_lines:
    summary_lines.append(
        f"- **Out-of-Core Signature Buckets**: {ooc_counts['ooc_buckets']} "
        f"({ooc_counts['ooc_new_buckets']} new) — see the last section")
  summary_lines.append("")

  if not records:
    summary_lines.extend([
        "> No failing SQL queries discovered yet by the libFuzzer workers.",
        "",
    ])
  else:
    summary_lines.extend([
        "## Summary by Bug Signature",
        "",
        "| Bug ID | Fuzzer | Category | Count | Latest Seed | SQL Repro | Test / Artifact |",
        "| :--- | :--- | :--- | ---: | :--- | :--- | :--- |",
    ])
    for bug_id, items in sorted(
        buckets.items(), key=lambda kv: (-len(kv[1]), kv[0])
    ):
      rep = representative(items)
      summary_lines.append(
          f"| `{bug_id}` | `{rep['fuzzer']}` | `{rep['category']}` | "
          f"{len(items)} | `{rep['seed']}` | `{rep['sql_file']}` | "
          f"`{rep['test_file']}` |"
      )
    summary_lines.append("")
    summary_lines.append("## Detailed Failing Queries (Deduplicated)")
    summary_lines.append("")

    for bug_id, items in sorted(
        buckets.items(), key=lambda kv: (-len(kv[1]), kv[0])
    ):
      rep = representative(items)
      summary_lines.extend([
          f"### `{bug_id}` ({len(items)} occurrence(s))",
          f"- **Fuzzer**: `{rep['fuzzer']}`",
          f"- **Category**: `{rep['category']}`",
          f"- **Seed**: `{rep['seed']}` (Discovered: "
          f"{rep['discovered_at'] or 'unknown'})",
          f"- **Standalone SQL**: `{rep['sql_file']}`",
          ("- **Test / Artifact**: `" + rep['test_file'] + "` (crash artifacts "
           "are raw libFuzzer inputs, not committed .test regression files)"),
      ])
      if rep["failing_queries"]:
        summary_lines.append("- **Failing SQL**:")
        summary_lines.append("```sql")
        for q in rep["failing_queries"]:
          summary_lines.append(q)
        summary_lines.append("```")
      if rep["report_preview"]:
        summary_lines.append("- **Diagnostic Preview**:")
        summary_lines.append("```text")
        summary_lines.append(rep["report_preview"])
        summary_lines.append("```")
      summary_lines.append("")

  summary_lines.extend(ooc_lines)
  summary_path = findings_dir / "SUMMARY.md"
  write_text_atomic(summary_path, "\n".join(summary_lines))

  return {
      "total_findings": len(records),
      "unique_bugs": len(buckets),
      **ooc_counts,
      "summary_path": str(summary_path),
  }


# --------------------------------------------------------------------------
# Local findings store (.fuzz_findings/) policy
#
# The local store is append-only for every automated path: `merge` (used by
# scripts/oci_fuzz.sh collect/deploy) adds files that are missing and never
# deletes or overwrites an existing one, and rebuilds the index from the
# union of local and incoming records.  A finding leaves the store only
# through `retire`, run after an agent has confirmed the bug is gone or has
# turned the finding into a committed regression test; every retirement is
# logged to retired.jsonl with its reason and evidence.
# --------------------------------------------------------------------------

INDEX_FILES = {"findings.jsonl", "SUMMARY.md", "retired.jsonl",
               "ooc/summary.json"}
RETIRE_REASONS = ("bug-absent", "regression-test")


def write_text_atomic(path: pathlib.Path, text: str) -> None:
  path.parent.mkdir(parents=True, exist_ok=True)
  fd, tmp = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp",
                             dir=str(path.parent))
  try:
    with os.fdopen(fd, "w", encoding="utf-8") as out:
      out.write(text)
    # mkstemp defaults to 0600; these local indexes and summaries are shared
    # artifacts that must remain readable after the atomic replacement.
    os.chmod(tmp, 0o644)
    os.replace(tmp, path)
  finally:
    pathlib.Path(tmp).unlink(missing_ok=True)


def read_records(findings_dir: pathlib.Path) -> list[dict[str, Any]]:
  path = findings_dir / "findings.jsonl"
  records: list[dict[str, Any]] = []
  if not path.exists():
    return records
  for line_number, line in enumerate(
      path.read_text(encoding="utf-8", errors="replace").splitlines(), 1
  ):
    line = line.strip()
    if not line:
      continue
    try:
      record = json.loads(line)
    except ValueError as exc:
      raise ValueError(
          f"{path}:{line_number}: invalid JSONL finding record"
      ) from exc
    if not isinstance(record, dict):
      raise ValueError(
          f"{path}:{line_number}: finding record must be a JSON object"
      )
    records.append(record)
  return records


def _seed_sort_key(seed: Any) -> tuple[int, Any]:
  """Compare numeric seeds numerically (even if serialized as strings)."""
  if isinstance(seed, bool):
    return (0, str(seed))
  if isinstance(seed, int):
    return (1, seed)
  if isinstance(seed, str):
    stripped = seed.strip()
    try:
      return (1, int(stripped, 10))
    except ValueError:
      try:
        return (1, int(stripped, 0))
      except ValueError:
        return (0, seed)
  return (0, str(seed))


def _ooc_slug_fn():
  sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
  try:
    import ooc_fuzz  # pylint: disable=import-outside-toplevel
    return ooc_fuzz.slug
  except Exception:  # pylint: disable=broad-except
    return None
  finally:
    sys.path.pop(0)


def merge_ooc_summary(
    incoming: dict[str, Any],
    local: dict[str, Any],
    retired_ooc: dict[str, Any] | set[str] | None = None,
) -> dict[str, Any]:
  """Union of signature buckets: a bucket the remote no longer reports (it
  was drained or the campaign restarted) stays in the local summary. Missing
  incoming fields retain their local values; cumulative totals never rewind.
  Signatures whose bucket slug is in `retired_ooc` are excluded."""
  merged = dict(local)
  merged.update(incoming)
  for key in ("sessions", "seconds"):
    if key in local or key in incoming:
      merged[key] = max(local.get(key, 0) or 0, incoming.get(key, 0) or 0)
  seeds = [seed for seed in (local.get("last_seed"), incoming.get("last_seed"))
           if seed is not None]
  if seeds:
    merged["last_seed"] = max(seeds, key=_seed_sort_key)
  retired_set = set(retired_ooc) if retired_ooc else set()
  slug_fn = _ooc_slug_fn() if retired_set else None
  for key in ("buckets", "counts", "known"):
    union: dict[str, Any] = {}
    for src in (local.get(key) or {}, incoming.get(key) or {}):
      for sig, value in src.items():
        if retired_set and (sig in retired_set or
                            (slug_fn is not None and slug_fn(sig) in retired_set)):
          continue
        if key == "buckets":
          seeds = list(union.get(sig, []))
          seeds += [x for x in value if x not in seeds]
          union[sig] = seeds[:100]
        elif key == "counts":
          union[sig] = max(int(union.get(sig, 0)), int(value))
        else:
          union.setdefault(sig, value)
    if union or key in merged:
      merged[key] = union
  return merged


def retired_file_paths(records: list[dict[str, Any]]) -> set[str]:
  # retire() writes {"record": r}; hand-written / migrated entries may put the
  # file keys at top level. Check both so a retired finding cannot be revived.
  paths = set()
  for record in records:
    nested = record.get("record") or {}
    for key in ("sql_file", "test_file", "report_file"):
      if path := nested.get(key) or record.get(key):
        paths.add(path)
  return paths


def merge_into(incoming_dir: pathlib.Path,
               findings_dir: pathlib.Path) -> dict[str, Any]:
  """Adds incoming findings to the local store without removing anything."""
  if not incoming_dir.is_dir():
    raise SystemExit(f"merge source is not a directory: {incoming_dir}")
  with _collect_lock(findings_dir):
    return _merge_into_locked(incoming_dir, findings_dir)


def _merge_into_locked(incoming_dir: pathlib.Path,
                       findings_dir: pathlib.Path) -> dict[str, Any]:
  # Phase 1: validate and resolve all records and files before mutating
  # findings_dir, so a corrupt findings.jsonl line or symlink in incoming_dir
  # never leaves orphan artifacts copied into the add-only store without
  # corresponding index entries.
  retired_records = read_records_file(findings_dir / "retired.jsonl")
  retired = {r.get("id") for r in retired_records if r.get("id") is not None}
  retired_files = retired_file_paths(retired_records)
  retired_ooc = retired_ooc_buckets(retired_records)

  def _record_dedup_key(record: dict[str, Any]) -> tuple[str, Any]:
    rec_id = record.get("id")
    if rec_id is not None:
      return ("id", rec_id)
    return ("raw", json.dumps(record, sort_keys=True, separators=(",", ":")))

  local_records = read_records(findings_dir)
  incoming_records = read_records(incoming_dir)
  seen = {_record_dedup_key(r) for r in local_records}
  new_records = []
  for r in incoming_records:
    rec_id = r.get("id")
    if rec_id is not None and rec_id in retired:
      continue
    key = _record_dedup_key(r)
    if key in seen:
      continue
    seen.add(key)
    new_records.append(r)
  records = local_records + new_records

  to_copy: list[tuple[pathlib.Path, pathlib.Path]] = []
  kept = 0
  for src in sorted(incoming_dir.rglob("*")):
    if src.is_symlink():
      raise SystemExit(f"merge source contains a symlink: {src}")
    if not src.is_file():
      continue
    rel = src.relative_to(incoming_dir)
    if (rel.parts[0] == "raw" or rel.as_posix() in INDEX_FILES or
        rel.as_posix() in retired_files):
      continue
    if (len(rel.parts) >= 3 and rel.parts[0] == "ooc" and
        rel.parts[1] == "findings" and rel.parts[2] in retired_ooc):
      continue
    dest = findings_dir / rel
    if dest.exists():
      kept += 1
      continue
    to_copy.append((src, dest))

  # Phase 2: apply copies and atomic index updates.
  findings_dir.mkdir(parents=True, exist_ok=True)
  added = 0
  for src, dest in to_copy:
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, dest)
    added += 1

  incoming_ooc = incoming_dir / "ooc" / "summary.json"
  if incoming_ooc.exists():
    local_ooc = findings_dir / "ooc" / "summary.json"
    def load(path: pathlib.Path) -> dict[str, Any]:
      try:
        return json.loads(path.read_text(encoding="utf-8"))
      except (OSError, ValueError):
        return {}
    write_text_atomic(local_ooc, json.dumps(
        merge_ooc_summary(load(incoming_ooc), load(local_ooc),
                          retired_ooc=retired_ooc), indent=1))

  stats = write_index(findings_dir, records)
  stats.update({"files_added": added, "files_kept": kept,
                "records_added": len(new_records)})
  return stats


def merge_small_into(incoming_dir: pathlib.Path,
                     findings_dir: pathlib.Path) -> dict[str, Any]:
  """oci_small_fuzz variant: the remote writes its own SUMMARY.md.  Files are
  added only; the remote summary is kept, plus a section listing artifacts
  this store still holds that the remote no longer reports."""
  if not incoming_dir.is_dir():
    raise SystemExit(f"merge source is not a directory: {incoming_dir}")
  with _collect_lock(findings_dir):
    return _merge_small_into_locked(incoming_dir, findings_dir)


def _merge_small_into_locked(incoming_dir: pathlib.Path,
                             findings_dir: pathlib.Path) -> dict[str, Any]:
  findings_dir.mkdir(parents=True, exist_ok=True)
  excluded = retired_file_paths(read_records_file(findings_dir / "retired.jsonl"))
  excluded.update({"SUMMARY.md", "retired.jsonl"})
  added = kept = 0
  for src in sorted(incoming_dir.rglob("*")):
    if src.is_symlink():
      raise SystemExit(f"merge source contains a symlink: {src}")
    rel = src.relative_to(incoming_dir)
    if not src.is_file() or rel.as_posix() in excluded:
      continue
    dest = findings_dir / rel
    if dest.exists():
      kept += 1
      continue
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, dest)
    added += 1
  remote_summary = incoming_dir / "SUMMARY.md"
  text = (remote_summary.read_text(encoding="utf-8", errors="replace")
          if remote_summary.exists() else "# (remote wrote no SUMMARY.md)\n")
  # Match the *relative path* as a whole token.  A bare basename substring
  # test treats "a.test" as reported by an unrelated "ab.test" and hides
  # orphans that are genuinely no longer mentioned by the remote.
  orphan_paths = []
  for p in findings_dir.rglob("*"):
      if not p.is_file() or p.name in ("SUMMARY.md", "retired.jsonl"):
          continue
      if p.name.startswith("."):
          continue
      rel = p.relative_to(findings_dir).as_posix()
      pattern = r"(?<![0-9A-Za-z_./-])" + re.escape(rel) + r"(?![0-9A-Za-z_./-])"
      if re.search(pattern, text) is None:
          orphan_paths.append(rel)
  orphans = sorted(orphan_paths)
  if orphans:
    text = text.rstrip("\n") + "\n\n## Kept locally (no longer reported by the remote)\n\n"
    text += "".join(f"- `{o}`\n" for o in orphans)
  write_text_atomic(findings_dir / "SUMMARY.md", text)
  return {"files_added": added, "files_kept": kept,
          "kept_locally_only": len(orphans)}


def read_records_file(path: pathlib.Path) -> list[dict[str, Any]]:
  if not path.exists():
    return []
  out = []
  for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
    try:
      out.append(json.loads(line))
    except ValueError:
      continue
  return out


def retire(findings_dir: pathlib.Path, ids: list[str], bug_ids: list[str],
           reason: str, evidence: str) -> dict[str, Any]:
  """Removes verified findings from the local store and logs why."""
  if reason not in RETIRE_REASONS:
    raise SystemExit(f"--reason must be one of {RETIRE_REASONS}")
  if not evidence.strip():
    raise SystemExit("--evidence is required (test name, replay command, "
                     "commit, ...)")
  with _collect_lock(findings_dir):
    return _retire_locked(findings_dir, ids, bug_ids, reason, evidence)


def _retire_locked(findings_dir: pathlib.Path, ids: list[str],
                   bug_ids: list[str], reason: str,
                   evidence: str) -> dict[str, Any]:
  records = read_records(findings_dir)
  wanted_ids, wanted_bugs = set(ids), set(bug_ids)
  ooc_ids = {i for i in wanted_ids if i.startswith("ooc/")}
  normal_ids = wanted_ids - ooc_ids
  matched = [r for r in records
             if r.get("id") in normal_ids or r.get("bug_id") in wanted_bugs]
  missing = normal_ids - {r.get("id") for r in matched}
  ooc_buckets_to_remove: list[tuple[str, pathlib.Path]] = []
  ooc_findings_root = (findings_dir / "ooc" / "findings").resolve()
  for oid in sorted(ooc_ids):
    slug = oid[len("ooc/"):].strip("/")
    if slug.startswith("findings/"):
      slug = slug[len("findings/"):].strip("/")
    bucket_dir = (findings_dir / "ooc" / "findings" / slug).resolve()
    if (not slug or "/" in slug or
        ooc_findings_root not in bucket_dir.parents or not bucket_dir.is_dir()):
      missing.add(oid)
    else:
      ooc_buckets_to_remove.append((f"ooc/{slug}", bucket_dir))
  if missing:
    raise SystemExit(f"unknown finding id(s): {sorted(missing)}")
  missing_bugs = wanted_bugs - {r.get("bug_id") for r in matched}
  if missing_bugs:
    raise SystemExit(f"unknown bug id(s): {sorted(missing_bugs)}")
  if not matched and not ooc_buckets_to_remove:
    raise SystemExit("nothing matched; refusing to rewrite the index")
  root = findings_dir.resolve()
  now = dt.datetime.now(tz=dt.timezone.utc).isoformat()
  log_lines = []
  to_remove = []
  for r in matched:
    for key in ("sql_file", "test_file", "report_file"):
      rel = r.get(key)
      if not rel:
        continue
      rel_path = pathlib.Path(rel)
      if rel_path.is_absolute():
        continue  # index paths must stay relative to the findings store
      path = (findings_dir / rel_path).resolve()
      if root not in path.parents:
        continue  # never touch anything outside the store
      if path.is_file():
        to_remove.append(path)
    log_lines.append(json.dumps({"id": r.get("id"), "bug_id": r.get("bug_id"),
                                 "retired_at": now, "reason": reason,
                                 "evidence": evidence, "record": r},
                                ensure_ascii=False))
  for oid, _bucket_dir in ooc_buckets_to_remove:
    log_lines.append(json.dumps({"id": oid, "retired_at": now,
                                 "reason": reason, "evidence": evidence},
                                ensure_ascii=False))
  # Commit the audit trail BEFORE removing evidence files so an I/O failure
  # during logging never leaves deleted evidence without an audit record.
  log = findings_dir / "retired.jsonl"
  with log.open("a", encoding="utf-8") as f:
    for line in log_lines:
      f.write(line + "\n")
    f.flush()
    os.fsync(f.fileno())
  removed_files = 0
  for _oid, bucket_dir in ooc_buckets_to_remove:
    if bucket_dir.is_dir():
      removed_files += sum(1 for p in bucket_dir.rglob("*") if p.is_file())
      shutil.rmtree(bucket_dir)
  matched_ids = {r.get("id") for r in matched}
  stats = write_index(findings_dir,
                      [r for r in records if r.get("id") not in matched_ids])
  for path in to_remove:
    if path.is_file():
      path.unlink()
      removed_files += 1
  stats.update({"retired": len(matched) + len(ooc_buckets_to_remove),
                "files_removed": removed_files})
  return stats


def main() -> None:
  parser = argparse.ArgumentParser(description=__doc__)
  parser.add_argument(
      "--campaign-dir",
      default=os.path.expanduser("~/tinylamb/.fuzz_campaign"),
      help="Path to the fuzz campaign directory (remote collection mode)",
  )
  parser.add_argument(
      "--json",
      action="store_true",
      help="Print summary stats as JSON",
  )
  parser.add_argument(
      "--merge-from",
      metavar="DIR",
      help="Merge a staged copy of a remote findings/ directory into "
           "--findings-dir (adds only; never deletes or overwrites)",
  )
  parser.add_argument(
      "--merge-small-from",
      metavar="DIR",
      help="Like --merge-from for oci_small_fuzz findings (keeps the remote "
           "SUMMARY.md and lists locally kept artifacts)",
  )
  parser.add_argument(
      "--findings-dir",
      metavar="DIR",
      help="Local findings store (e.g. .fuzz_findings) for --merge-from / "
           "--retire",
  )
  parser.add_argument(
      "--retire",
      nargs="+",
      metavar="ID",
      default=None,
      help="Remove these finding ids (findings.jsonl `id`) from "
           "--findings-dir; requires --reason and --evidence",
  )
  parser.add_argument(
      "--retire-bug-id",
      nargs="+",
      metavar="BUG_ID",
      default=[],
      help="Like --retire, for every record of these bug_ids",
  )
  parser.add_argument("--reason", choices=RETIRE_REASONS,
                      help="Why the finding may leave the store")
  parser.add_argument("--evidence", default="",
                      help="How the absence / regression test was verified")
  args = parser.parse_args()
  merging = bool(args.merge_from or args.merge_small_from)
  retiring = args.retire is not None or bool(args.retire_bug_id)
  # Both branches mutate the findings store but only one can run (the merge
  # branch returns early). Silently dropping a --retire would leave findings
  # in the store while the caller believes they were retired.
  if merging and retiring:
    parser.error(
        "--merge-from/--merge-small-from and --retire/--retire-bug-id are "
        "mutually exclusive"
    )
  if args.merge_from and args.merge_small_from:
    parser.error("--merge-from and --merge-small-from are mutually exclusive")
  if (merging or retiring):
    if not args.findings_dir:
      parser.error("--findings-dir is required")
    findings_dir = pathlib.Path(args.findings_dir)
    if args.merge_from:
      stats = merge_into(pathlib.Path(args.merge_from), findings_dir)
    elif args.merge_small_from:
      stats = merge_small_into(pathlib.Path(args.merge_small_from),
                               findings_dir)
    else:
      if not args.reason:
        parser.error("--reason is required to retire findings")
      stats = retire(findings_dir, args.retire or [], args.retire_bug_id,
                     args.reason, args.evidence)
    print(json.dumps(stats) if args.json else f"[collector] {stats}")
    return
  stats = collect_findings(pathlib.Path(args.campaign_dir))
  if args.json:
    print(json.dumps(stats))
  else:
    print(
        f"[collector] total_findings={stats['total_findings']} "
        f"unique_bugs={stats['unique_bugs']} "
        f"ooc_buckets={stats['ooc_buckets']} "
        f"ooc_new_buckets={stats['ooc_new_buckets']} "
        f"-> {stats['summary_path']}"
    )


if __name__ == "__main__":
  main()
