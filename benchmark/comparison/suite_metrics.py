#!/usr/bin/env python3
"""Benchmark aggregation metrics and ORDER BY-aware result validation utilities.

Computes robust multi-query summary statistics beyond arithmetic sums:
- arithmetic sum and sum ratio (candidate / baseline)
- geometric mean ratio (geomean)
- median (p50) and tail (p90, p95) ratios
- win rate (candidate < baseline) and >=2x regression count
- drop-best-1 and drop-worst-1 trimmed sum ratios

Also provides SQL top-level ORDER BY detection and order-preserving row
summarization/validation so failed queries (None) are never silently dropped
from totals and ORDER BY bugs are not masked by unconditional sorting.
"""

from __future__ import annotations

import argparse
import datetime
from decimal import Decimal
import hashlib
import json
import math
from pathlib import Path
import re
import statistics
from typing import Any, Callable, Mapping, Sequence


def _strip_sql_comments_and_literals(sql: str) -> str:
    """Replace SQL comments and quoted literals with spaces for lexical scanning."""
    out: list[str] = []
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""
        if ch == "-" and nxt == "-":
            i += 2
            while i < n and sql[i] != "\n":
                i += 1
            out.append(" ")
        elif ch == "/" and nxt == "*":
            i += 2
            depth = 1
            while i < n and depth > 0:
                if sql[i] == "/" and i + 1 < n and sql[i + 1] == "*":
                    depth += 1
                    i += 2
                elif sql[i] == "*" and i + 1 < n and sql[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    i += 1
            out.append(" ")
        elif ch in ("'", '"', "`"):
            quote = ch
            i += 1
            while i < n:
                if sql[i] == "\\" and quote != '"':
                    i += 2
                    continue
                if sql[i] == quote:
                    if i + 1 < n and sql[i + 1] == quote:
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            out.append(" ")
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def has_top_level_order_by(sql: str) -> bool:
    """Return True if SQL contains a top-level (depth-0) ORDER BY clause.

    Ignores ORDER BY inside parenthesized subqueries, CTE bodies, or window
    OVER (ORDER BY ...) specifications, as well as comments and string literals.
    """
    cleaned = _strip_sql_comments_and_literals(sql)
    top_level_chars: list[str] = []
    depth = 0
    for ch in cleaned:
        if ch == "(":
            depth += 1
            top_level_chars.append(" ")
        elif ch == ")":
            depth = max(0, depth - 1)
            top_level_chars.append(" ")
        elif depth == 0:
            top_level_chars.append(ch)
    top_level = "".join(top_level_chars)
    return re.search(r"\bORDER\s+BY\b", top_level, flags=re.IGNORECASE) is not None


def normalize_cell(value: Any) -> Any:
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, float) and not math.isfinite(value):
        if math.isnan(value):
            return {"nonfinite": "nan"}
        return {"nonfinite": "inf" if value > 0 else "-inf"}
    if isinstance(value, (datetime.date, datetime.datetime)):
        return value.isoformat()
    if isinstance(value, (tuple, list)):
        return [normalize_cell(v) for v in value]
    return value


def cells_equal(a: Any, b: Any, *, rel_tol: float = 1e-9, abs_tol: float = 1e-7) -> bool:
    a = normalize_cell(a)
    b = normalize_cell(b)
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, bool) or isinstance(b, bool):
        return type(a) is type(b) and a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        if math.isnan(a) and math.isnan(b):
            return True
        if isinstance(a, int) and isinstance(b, int):
            return a == b
        return math.isclose(float(a), float(b), rel_tol=rel_tol, abs_tol=abs_tol)
    if isinstance(a, str) and isinstance(b, (int, float)):
        try:
            return math.isclose(float(a), float(b), rel_tol=rel_tol, abs_tol=abs_tol)
        except ValueError:
            return False
    if isinstance(b, str) and isinstance(a, (int, float)):
        try:
            return math.isclose(float(a), float(b), rel_tol=rel_tol, abs_tol=abs_tol)
        except ValueError:
            return False
    return a == b


def _hash_canonical_lines(lines: Sequence[str]) -> str:
    h = hashlib.sha256()
    for line in lines:
        h.update(line.encode("utf-8"))
        h.update(b"\n")
    return h.hexdigest()


def summarize_rows(rows: Sequence[Any], *, ordered: bool = False) -> dict[str, Any]:
    """Summarize result rows with both bag and order-preserving checksums.

    When ordered=True (e.g., query has top-level ORDER BY), the primary
    'checksum' is the order-preserving digest so reordering is detected rather
    than hidden by sorting. Both 'bag_checksum' and 'ordered_checksum' are
    always recorded.
    """
    norm_rows = [normalize_cell(r) for r in rows]
    ordered_lines = [
        json.dumps(r, sort_keys=True, separators=(",", ":"), default=str)
        for r in norm_rows
    ]
    bag_lines = sorted(ordered_lines)
    ordered_checksum = _hash_canonical_lines(ordered_lines)
    bag_checksum = _hash_canonical_lines(bag_lines)
    return {
        "row_count": len(norm_rows),
        "ordered": bool(ordered),
        "checksum": ordered_checksum if ordered else bag_checksum,
        "bag_checksum": bag_checksum,
        "ordered_checksum": ordered_checksum,
        "sample": norm_rows[:3],
    }


def compare_ordered_rows(
    actual: Sequence[Any],
    expected: Sequence[Any],
    *,
    cell_eq: Callable[[Any, Any], bool] = cells_equal,
) -> str | None:
    if len(actual) != len(expected):
        return f"row count mismatch: got {len(actual)}, expected {len(expected)}"
    for idx, (act_row, exp_row) in enumerate(zip(actual, expected)):
        if not isinstance(act_row, (list, tuple)) or len(act_row) != len(exp_row):
            return f"row {idx} width mismatch: got {act_row!r}, expected {exp_row!r}"
        if not all(cell_eq(a, b) for a, b in zip(act_row, exp_row)):
            return f"row {idx} mismatch (order-checked): got {act_row!r}, expected {exp_row!r}"
    return None


def compare_bag_rows(
    actual: Sequence[Any],
    expected: Sequence[Any],
    *,
    cell_eq: Callable[[Any, Any], bool] = cells_equal,
) -> str | None:
    if len(actual) != len(expected):
        return f"row count mismatch: got {len(actual)}, expected {len(expected)}"
    norm_a = [normalize_cell(r) for r in actual]
    norm_b = [normalize_cell(r) for r in expected]

    exact_buckets: dict[str, list[int]] = {}
    for idx, row in enumerate(norm_b):
        key = json.dumps(row, sort_keys=True, separators=(",", ":"), default=str)
        exact_buckets.setdefault(key, []).append(idx)

    used_b = [False] * len(norm_b)
    rem_a: list[Any] = []
    for row in norm_a:
        key = json.dumps(row, sort_keys=True, separators=(",", ":"), default=str)
        bucket = exact_buckets.get(key)
        if bucket:
            used_b[bucket.pop()] = True
        else:
            rem_a.append(row)
    if not rem_a:
        return None
    rem_b = [row for idx, row in enumerate(norm_b) if not used_b[idx]]

    # Augmenting-path bipartite match for float-tolerant remaining rows.
    n = len(rem_a)
    adj: list[list[int]] = []
    for row_a in rem_a:
        edges = []
        for j, row_b in enumerate(rem_b):
            if (
                isinstance(row_a, (list, tuple))
                and isinstance(row_b, (list, tuple))
                and len(row_a) == len(row_b)
                and all(cell_eq(x, y) for x, y in zip(row_a, row_b))
            ):
                edges.append(j)
        adj.append(edges)

    match_b = [-1] * n

    def augment(u: int, seen: set[int]) -> bool:
        for v in adj[u]:
            if v in seen:
                continue
            seen.add(v)
            if match_b[v] == -1 or augment(match_b[v], seen):
                match_b[v] = u
                return True
        return False

    for u in range(n):
        if not augment(u, set()):
            return f"unmatched row {rem_a[u]!r}"
    return None


def compare_result_rows(
    actual: Sequence[Any],
    expected: Sequence[Any],
    *,
    ordered: bool = False,
    cell_eq: Callable[[Any, Any], bool] = cells_equal,
) -> str | None:
    if ordered:
        return compare_ordered_rows(actual, expected, cell_eq=cell_eq)
    return compare_bag_rows(actual, expected, cell_eq=cell_eq)


def _is_valid_ms(value: Any) -> bool:
    return (
        value is not None
        and not isinstance(value, bool)
        and isinstance(value, (int, float))
        and math.isfinite(value)
        and value > 0
    )


def _nearest_rank_percentile(sorted_values: Sequence[float], pct: float) -> float | None:
    if not sorted_values:
        return None
    rank = max(1, math.ceil((pct / 100.0) * len(sorted_values)))
    return float(sorted_values[min(len(sorted_values) - 1, rank - 1)])


def summarize_engine_timings(
    per_q: Mapping[str, float | None],
    *,
    total_q: int | None = None,
) -> dict[str, Any]:
    """Aggregate one engine's query timings without silently ignoring failures.

    If any query failed (value is None or non-positive/non-finite) or fewer
    queries succeeded than total_q, 'complete' is False and 'total_s' is None
    so partial totals cannot masquerade as faster complete runs. The sum of
    succeeded queries is preserved separately under 'partial_total_s'.
    """
    expected_total = len(per_q) if total_q is None else int(total_q)
    valid = [float(v) for v in per_q.values() if _is_valid_ms(v)]
    ok = len(valid)
    failed = max(0, expected_total - ok)
    complete = expected_total > 0 and ok == expected_total
    partial_total_s = math.fsum(valid) / 1000.0 if valid else 0.0
    geomean_ms = (
        math.exp(statistics.fmean(math.log(v) for v in valid)) if valid else None
    )
    median_ms = statistics.median(valid) if valid else None
    return {
        "ok": ok,
        "failed": failed,
        "total_q": expected_total,
        "complete": complete,
        "total_s": partial_total_s if complete else None,
        "partial_total_s": partial_total_s,
        "geomean_ms": geomean_ms,
        "median_ms": median_ms,
    }


def compare_suite_timings(
    candidate_ms: Mapping[str, float | None],
    baseline_ms: Mapping[str, float | None],
    *,
    candidate_name: str = "tinylamb",
    baseline_name: str = "duckdb",
) -> dict[str, Any]:
    """Compare candidate vs baseline query timings (ratio = candidate / baseline).

    Ratios < 1.0 indicate the candidate is faster; > 1.0 indicate slower.
    Failed/missing (None) queries are explicitly counted and excluded from
    paired statistics while marking 'complete_common' False.
    """
    all_keys = sorted(set(candidate_ms) | set(baseline_ms))
    common_keys = [
        k
        for k in all_keys
        if _is_valid_ms(candidate_ms.get(k)) and _is_valid_ms(baseline_ms.get(k))
    ]
    cand_missing = [k for k in all_keys if not _is_valid_ms(candidate_ms.get(k))]
    base_missing = [k for k in all_keys if not _is_valid_ms(baseline_ms.get(k))]

    result: dict[str, Any] = {
        "candidate": candidate_name,
        "baseline": baseline_name,
        "total_queries": len(all_keys),
        "common_queries": len(common_keys),
        "candidate_missing": len(cand_missing),
        "baseline_missing": len(base_missing),
        "candidate_missing_queries": cand_missing,
        "baseline_missing_queries": base_missing,
        "complete_common": len(all_keys) > 0 and len(common_keys) == len(all_keys),
        "candidate_sum_s": None,
        "baseline_sum_s": None,
        "sum_ratio": None,
        "geomean_ratio": None,
        "median_ratio": None,
        "p90_ratio": None,
        "p95_ratio": None,
        "wins": 0,
        "losses": 0,
        "ties": 0,
        "win_rate": None,
        "slower_2x_count": 0,
        "best_query": None,
        "drop_best_1_candidate_sum_s": None,
        "drop_best_1_baseline_sum_s": None,
        "drop_best_1_sum_ratio": None,
        "worst_query": None,
        "drop_worst_1_sum_ratio": None,
    }
    if not common_keys:
        return result

    pairs = [
        (k, float(candidate_ms[k]), float(baseline_ms[k]))  # type: ignore[arg-type]
        for k in common_keys
    ]
    ratios = [c / b for _, c, b in pairs]
    sorted_ratios = sorted(ratios)

    cand_sum_ms = math.fsum(c for _, c, _ in pairs)
    base_sum_ms = math.fsum(b for _, _, b in pairs)
    wins = sum(1 for _, c, b in pairs if c < b)
    losses = sum(1 for _, c, b in pairs if c > b)
    ties = len(pairs) - wins - losses

    # Best query: largest absolute time advantage (baseline - candidate).
    best_k, best_c, best_b = max(pairs, key=lambda item: (item[2] - item[1], item[2] / item[1]))
    # Worst query: highest slowdown ratio (candidate / baseline).
    worst_k, worst_c, worst_b = max(pairs, key=lambda item: (item[1] / item[2], item[1] - item[2]))

    result.update(
        {
            "candidate_sum_s": cand_sum_ms / 1000.0,
            "baseline_sum_s": base_sum_ms / 1000.0,
            "sum_ratio": cand_sum_ms / base_sum_ms,
            "geomean_ratio": math.exp(statistics.fmean(math.log(r) for r in ratios)),
            "median_ratio": statistics.median(ratios),
            "p90_ratio": _nearest_rank_percentile(sorted_ratios, 90.0),
            "p95_ratio": _nearest_rank_percentile(sorted_ratios, 95.0),
            "wins": wins,
            "losses": losses,
            "ties": ties,
            "win_rate": wins / len(pairs),
            "slower_2x_count": sum(1 for r in ratios if r >= 2.0),
            "best_query": {
                "query": best_k,
                "candidate_ms": best_c,
                "baseline_ms": best_b,
                "ratio": best_c / best_b,
                "delta_ms": best_c - best_b,
            },
            "worst_query": {
                "query": worst_k,
                "candidate_ms": worst_c,
                "baseline_ms": worst_b,
                "ratio": worst_c / worst_b,
                "delta_ms": worst_c - worst_b,
            },
        }
    )

    if len(pairs) >= 2:
        rem_best_c = math.fsum(c for k, c, _ in pairs if k != best_k)
        rem_best_b = math.fsum(b for k, _, b in pairs if k != best_k)
        if rem_best_b > 0:
            result["drop_best_1_candidate_sum_s"] = rem_best_c / 1000.0
            result["drop_best_1_baseline_sum_s"] = rem_best_b / 1000.0
            result["drop_best_1_sum_ratio"] = rem_best_c / rem_best_b

        rem_worst_c = math.fsum(c for k, c, _ in pairs if k != worst_k)
        rem_worst_b = math.fsum(b for k, _, b in pairs if k != worst_k)
        if rem_worst_b > 0:
            result["drop_worst_1_sum_ratio"] = rem_worst_c / rem_worst_b

    return result


def load_per_query_suites(
    path: Path,
    *,
    candidate: str = "tinylamb",
    baseline: str = "duckdb",
) -> dict[str, tuple[dict[str, float | None], dict[str, float | None]]]:
    """Load suite timing dicts from either a per_query JSON file or an ADBC run dir."""
    if path.is_dir():
        summary_path = path / "summary.json"
        if not summary_path.is_file():
            raise FileNotFoundError(f"Expected summary.json in {path}")
        manifest = json.loads(summary_path.read_text())
        suites: dict[str, tuple[dict[str, float | None], dict[str, float | None]]] = {}
        for group in manifest.get("groups", []):
            suite = group["suite"]
            scale = group.get("scale")
            tag = f"{suite}-sf{scale:g}".replace(".", "_") if scale is not None else suite
            group_file = path / f"{tag}.json"
            data = json.loads(group_file.read_text())
            cand_map: dict[str, float | None] = {}
            base_map: dict[str, float | None] = {}
            for rec in data.get("records", []):
                mode = rec.get("mode")
                q_key = f"{rec['query']}:{mode}" if mode else str(rec["query"])
                ok = "error" not in rec and "validation_error" not in rec
                val = rec.get("median_ms") if ok else None
                if rec.get("engine") == candidate:
                    cand_map[q_key] = val
                elif rec.get("engine") == baseline:
                    base_map[q_key] = val
            suites[tag] = (cand_map, base_map)
        return suites

    payload = json.loads(path.read_text())
    if "suites" in payload and isinstance(payload["suites"], dict):
        cand_key = f"{candidate}_ms"
        base_key = f"{baseline}_ms"
        suites = {}
        for suite, body in payload["suites"].items():
            suites[suite] = (body.get(cand_key, {}), body.get(base_key, {}))
        return suites

    raise ValueError(f"Unrecognized benchmark JSON schema in {path}")


def compare_multi_suite(
    suites_data: Mapping[str, tuple[Mapping[str, float | None], Mapping[str, float | None]]],
    *,
    candidate: str = "tinylamb",
    baseline: str = "duckdb",
) -> dict[str, Any]:
    per_suite: dict[str, dict[str, Any]] = {}
    all_ratios: list[float] = []
    total_queries = 0
    total_common = 0
    total_wins = 0
    total_slower_2x = 0
    suites_winning_sum = 0
    suites_winning_drop_best_1 = 0

    for suite, (cand_ms, base_ms) in suites_data.items():
        stats = compare_suite_timings(
            cand_ms, base_ms, candidate_name=candidate, baseline_name=baseline
        )
        per_suite[suite] = stats
        total_queries += stats["total_queries"]
        total_common += stats["common_queries"]
        total_wins += stats["wins"]
        total_slower_2x += stats["slower_2x_count"]
        if stats["sum_ratio"] is not None and stats["sum_ratio"] < 1.0:
            suites_winning_sum += 1
        if (
            stats["drop_best_1_sum_ratio"] is not None
            and stats["drop_best_1_sum_ratio"] < 1.0
        ):
            suites_winning_drop_best_1 += 1
        for k in set(cand_ms) & set(base_ms):
            c, b = cand_ms[k], base_ms[k]
            if _is_valid_ms(c) and _is_valid_ms(b):
                all_ratios.append(float(c) / float(b))  # type: ignore[arg-type]

    overall = {
        "candidate": candidate,
        "baseline": baseline,
        "suites_count": len(per_suite),
        "total_queries": total_queries,
        "common_queries": total_common,
        "wins": total_wins,
        "win_rate": (total_wins / total_common) if total_common else None,
        "slower_2x_count": total_slower_2x,
        "pooled_geomean_ratio": (
            math.exp(statistics.fmean(math.log(r) for r in all_ratios))
            if all_ratios
            else None
        ),
        "pooled_median_ratio": statistics.median(all_ratios) if all_ratios else None,
        "suites_winning_sum": suites_winning_sum,
        "suites_winning_drop_best_1": suites_winning_drop_best_1,
    }
    return {"overall": overall, "suites": per_suite}


def _fmt_ratio(value: float | None) -> str:
    return "n/a" if value is None else f"{value:.2f}x"


def _fmt_sec(value: float | None) -> str:
    return "n/a" if value is None else f"{value:.2f}s"


def _fmt_pct(value: float | None) -> str:
    return "n/a" if value is None else f"{value * 100.0:.1f}%"


def format_comparison_markdown(report: Mapping[str, Any]) -> str:
    overall = report["overall"]
    cand = overall["candidate"]
    base = overall["baseline"]
    headers = [
        "Suite",
        "Common/Total",
        f"{cand} Sum",
        f"{base} Sum",
        "Sum Ratio",
        "Geomean",
        "Median",
        "p90",
        "Win Rate",
        ">=2x Slower",
        "Best Query",
        "Drop-Best-1",
    ]
    lines = [
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join(["---"] + ["---:"] * (len(headers) - 1)) + " |",
    ]
    for suite, s in report["suites"].items():
        best = s["best_query"]
        best_label = (
            f"{best['query']} ({best['delta_ms'] / 1000.0:+.2f}s)"
            if best is not None
            else "n/a"
        )
        miss_note = ""
        if s["candidate_missing"] or s["baseline_missing"]:
            miss_note = f" (miss {s['candidate_missing']}/{s['baseline_missing']})"
        row = [
            suite,
            f"{s['common_queries']}/{s['total_queries']}{miss_note}",
            _fmt_sec(s["candidate_sum_s"]),
            _fmt_sec(s["baseline_sum_s"]),
            _fmt_ratio(s["sum_ratio"]),
            _fmt_ratio(s["geomean_ratio"]),
            _fmt_ratio(s["median_ratio"]),
            _fmt_ratio(s["p90_ratio"]),
            f"{s['wins']}/{s['common_queries']} ({_fmt_pct(s['win_rate'])})",
            str(s["slower_2x_count"]),
            best_label,
            _fmt_ratio(s["drop_best_1_sum_ratio"]),
        ]
        lines.append("| " + " | ".join(row) + " |")

    lines.append(
        "| "
        + " | ".join(
            [
                "**TOTAL**",
                f"**{overall['common_queries']}/{overall['total_queries']}**",
                "—",
                "—",
                f"{overall['suites_winning_sum']}/{overall['suites_count']} suites <1x",
                f"**{_fmt_ratio(overall['pooled_geomean_ratio'])}**",
                f"**{_fmt_ratio(overall['pooled_median_ratio'])}**",
                "—",
                f"**{overall['wins']}/{overall['common_queries']} ({_fmt_pct(overall['win_rate'])})**",
                f"**{overall['slower_2x_count']}**",
                "—",
                f"**{overall['suites_winning_drop_best_1']}/{overall['suites_count']} suites <1x**",
            ]
        )
        + " |"
    )
    return "\n".join(lines) + "\n"


def main(argv: Sequence[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "input",
        type=Path,
        help="Path to per_query_*.json or run_12suites_adbc output directory",
    )
    ap.add_argument("--candidate", default="tinylamb")
    ap.add_argument("--baseline", default="duckdb")
    ap.add_argument("--json", action="store_true", dest="as_json", help="Print JSON output")
    args = ap.parse_args(argv)

    suites = load_per_query_suites(
        args.input, candidate=args.candidate, baseline=args.baseline
    )
    report = compare_multi_suite(
        suites, candidate=args.candidate, baseline=args.baseline
    )
    if args.as_json:
        print(json.dumps(report, indent=2))
    else:
        print(format_comparison_markdown(report), end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
