#!/usr/bin/env python3
"""Cross-check the 1,000 StorageExecution Goals against parallel proof reports."""

from __future__ import annotations

import argparse
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
GOAL_DIR = ROOT / "lean/TinylambOpt/ResearchGoals/StorageExecution"
REPORT_DIR = ROOT / "lean/issues/research/storage-execution-results"
PREFIX = "TinylambOpt.ResearchGoals.StorageExecution."
SHARDS = [
    "BagKernelsA", "BagKernelsB",
    "BitLayoutsA", "BitLayoutsB",
    "ClusterOrderA", "ClusterOrderB",
    "DerivedZonesA", "DerivedZonesB",
    "FrameSelectionA", "FrameSelectionB",
    "GatherPlansA", "GatherPlansB",
    "GrammarScansA", "GrammarScansB",
    "OrderedFootersA", "OrderedFootersB",
    "PostingJoinsA", "PostingJoinsB",
    "RankedMasksA", "RankedMasksB",
]
GOAL_RE = re.compile(r"^\s*def\s+([A-Za-z0-9_'./]+\.Goal)\s*:\s*Prop\b")
GOAL_PENDING_COLON_RE = re.compile(r"^\s*def\s+([A-Za-z0-9_'./]+\.Goal)\s*:\s*$")
GOAL_PENDING_HEAD_RE = re.compile(r"^\s*def\s+([A-Za-z0-9_'./]+\.Goal)\s*$")
FULL_GOAL_RE = re.compile(rf"{re.escape(PREFIX)}[A-Za-z0-9_'./]+\.Goal")


def display_path(path: Path) -> str:
    try:
        return str(path.relative_to(ROOT))
    except ValueError:
        return str(path)


def goal_inventory() -> set[str]:
    goals: set[str] = set()
    for path in sorted(GOAL_DIR.glob("*.lean")):
        scopes: list[tuple[str, str | None]] = []
        pending_goal: tuple[str, bool] | None = None
        for raw in path.read_text(encoding="utf-8").splitlines():
            line = raw.split("--", 1)[0].strip()
            if not line:
                continue
            if pending_goal is not None:
                suffix, has_colon = pending_goal
                pending_goal = None
                if (has_colon and re.match(r"^Prop\b", line)) or (
                    not has_colon and re.match(r"^:\s*Prop\b", line)
                ):
                    ns_parts = [name for kind, name in scopes if kind == "namespace" and name]
                    full = ".".join([*ns_parts, suffix])
                    if not full.startswith(PREFIX):
                        raise ValueError(f"{path}: Goal outside prefix: {full}")
                    goals.add(full)
                    continue
            if line.startswith("namespace "):
                scopes.append(("namespace", line.removeprefix("namespace ").strip()))
            elif line == "section" or line.startswith("section "):
                sec_name = line.removeprefix("section").strip() or None
                scopes.append(("section", sec_name))
            elif line == "end":
                if not scopes:
                    raise ValueError(f"{path}: unbalanced bare end")
                scopes.pop()
            elif line.startswith("end "):
                ended = line.removeprefix("end ").strip()
                if not scopes or scopes[-1][1] != ended:
                    raise ValueError(f"{path}: unbalanced scope end {ended!r}")
                scopes.pop()
            else:
                match = GOAL_RE.match(line)
                if match:
                    suffix = match.group(1)
                    ns_parts = [name for kind, name in scopes if kind == "namespace" and name]
                    full = ".".join([*ns_parts, suffix])
                    if not full.startswith(PREFIX):
                        raise ValueError(f"{path}: Goal outside prefix: {full}")
                    goals.add(full)
                else:
                    m_colon = GOAL_PENDING_COLON_RE.match(line)
                    if m_colon:
                        pending_goal = (m_colon.group(1), True)
                    else:
                        m_head = GOAL_PENDING_HEAD_RE.match(line)
                        if m_head:
                            pending_goal = (m_head.group(1), False)
    return goals


def split_md_row(raw: str) -> list[str] | None:
    """Split a Markdown table row into trimmed cells, respecting escaped `\\|`."""
    stripped = raw.strip()
    if not stripped.startswith("|"):
        return None
    body = stripped[1:]
    if body.endswith("|") and not body.endswith("\\|"):
        body = body[:-1]
    cells: list[str] = []
    cur: list[str] = []
    i = 0
    n = len(body)
    while i < n:
        if body[i] == "\\" and i + 1 < n and body[i + 1] == "|":
            cur.append("|")
            i += 2
        elif body[i] == "|":
            cells.append("".join(cur).strip())
            cur = []
            i += 1
        else:
            cur.append(body[i])
            i += 1
    cells.append("".join(cur).strip())
    return cells


def is_separator_row(cells: list[str]) -> bool:
    return bool(cells) and all(re.fullmatch(r":?-{2,}:?", c) for c in cells)


def parse_status_value(cell: str) -> str | None:
    status = cell.strip("`* _").upper()
    if status in ("PROVEN", "REFUTED"):
        return status
    return None


def read_reports() -> tuple[dict[str, str], list[str]]:
    statuses: dict[str, str] = {}
    errors: list[str] = []
    for shard in SHARDS:
        path = REPORT_DIR / f"{shard}.md"
        if not path.exists():
            errors.append(f"missing report: {display_path(path)}")
            continue
        shard_seen: set[str] = set()
        goal_col = 0
        status_col = 1
        for lineno, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            cells = split_md_row(raw)
            if cells is None:
                goal_col = 0
                status_col = 1
                continue
            if is_separator_row(cells):
                continue
            lowered = [c.strip("`* _").lower() for c in cells]
            if "status" in lowered and any("goal" in c for c in lowered):
                status_col = lowered.index("status")
                goal_col = next(i for i, c in enumerate(lowered) if "goal" in c)
                continue
            if goal_col >= len(cells):
                continue
            names = FULL_GOAL_RE.findall(cells[goal_col])
            if not names:
                continue
            if len(names) > 1:
                errors.append(
                    f"{display_path(path)}:{lineno}: multiple Goals in Goal cell"
                )
                continue
            status = (
                parse_status_value(cells[status_col])
                if status_col < len(cells)
                else None
            )
            if status is None:
                errors.append(
                    f"{display_path(path)}:{lineno}: invalid or missing Status cell (expected PROVEN or REFUTED)"
                )
                continue
            name = names[0]
            if name in shard_seen:
                errors.append(f"{display_path(path)}:{lineno}: duplicate {name}")
            shard_seen.add(name)
            previous = statuses.get(name)
            if previous is not None and previous != status:
                errors.append(f"conflicting status for {name}: {previous} vs {status}")
            statuses[name] = status
        if len(shard_seen) != 50:
            errors.append(
                f"{display_path(path)}: expected 50 Goals, found {len(shard_seen)}"
            )
    return statuses, errors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()

    goals = goal_inventory()
    statuses, errors = read_reports()
    if len(goals) != 1000:
        errors.append(f"expected 1000 Goals, found {len(goals)}")
    missing = sorted(goals - statuses.keys())
    extra = sorted(statuses.keys() - goals)
    errors.extend(f"missing result: {name}" for name in missing)
    errors.extend(f"unknown Goal in report: {name}" for name in extra)

    by_domain: dict[str, Counter[str]] = defaultdict(Counter)
    for name, status in statuses.items():
        if name in goals:
            domain = name.removeprefix(PREFIX).split(".", 1)[0]
            by_domain[domain][status] += 1

    if errors:
        print(f"FAIL: {len(errors)} error(s)", file=sys.stderr)
        for error in errors[:100]:
            print(f"  {error}", file=sys.stderr)
        if len(errors) > 100:
            print(f"  ... and {len(errors) - 100} more", file=sys.stderr)
        return 1

    print(f"PASS: {len(goals)} Goals covered ({len(statuses)} reports)")
    for domain in sorted(by_domain):
        counts = by_domain[domain]
        print(f"  {domain}: {counts['PROVEN']} proven, {counts['REFUTED']} refuted")
    if args.verbose:
        for name in sorted(statuses):
            print(f"{statuses[name]} {name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
