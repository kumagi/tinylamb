#!/usr/bin/env python3
"""Benchmark regression gate (P3-1).

Compares a new measurement file (JSON or TSV) against the newest baseline
section of BenchmarkHistory.md and exits 1 when any shared metric regresses
beyond --threshold-pct percent.

Baseline extraction (BenchmarkHistory.md):
  - Sections start with "## "; the file is maintained newest-first.  Each
    metric key is taken from the NEWEST section that contains it, so a
    section documenting a different workload (e.g. TPC-C) does not blind the
    gate to metrics that still have current baselines in older sections.
  - Metrics are harvested from two shapes:
      table rows:   | `tps` | 821.1 |
      bold bullets: - **Query sum (Q1-Q22):** **81.30 s**
                    - **Load:** 126.39 s total
  - A section that explicitly disclaims its numbers (e.g. "2026-10-31
    correction: ... retained as raw observations, not accepted as a correct
    ... score") is untrusted from that annotation onward: those values are
    raw observations, not gate baselines, and are skipped.
  - Keys are normalized: lowercased, every non-alphanumeric run -> "_",
    trimmed. e.g. "Query sum (Q1\u2013Q22)" -> "query_sum_q1_q22".

New results file:
  - *.json: flat object {"query_sum_q1_q22": 85.2, ...}
  - anything else: one "key<TAB>value" pair per line ("#" comments OK);
    whitespace-delimited lines are also accepted, with the value last.

Direction: keys with tps/qps/tpm/rps/ops as a complete token are
higher-is-better, unless the key also contains error/fail/drop; everything
else is treated as time (lower-is-better).

Exit codes: 0 pass, 1 regression / no comparable metric (unless
--allow-empty), 2 usage error or malformed/missing baseline data.
"""

import argparse
import hashlib
import json
import math
import random
import re
import sys
from pathlib import Path

HIGHER_IS_BETTER_TOKENS = ("tps", "qps", "tpm", "rps", "ops")

SQL_RESERVED_WORDS = frozenset({
    "all", "analyze", "and", "any", "array", "as", "asc", "avg", "between",
    "bigint", "binary", "bool", "boolean", "by", "case", "cast", "char",
    "character", "coalesce", "collate", "count", "create", "cross", "cume_dist",
    "current", "date", "day", "decimal", "default", "delete", "dense_rank",
    "desc", "distinct", "div", "double", "drop", "else", "end", "except",
    "exists", "explain", "extract", "false", "fetch", "filter", "first",
    "first_value", "float", "following", "for", "foreign", "from", "full",
    "group", "grouping", "groups", "having", "hour", "if", "ifnull", "ilike",
    "in", "index", "inner", "insert", "int", "int64", "integer", "intersect",
    "interval", "into", "is", "join", "key", "lag", "last", "last_value",
    "lateral", "lead", "left", "like", "limit", "lower", "max", "merge", "min",
    "minute", "mod", "month", "natural", "next", "no", "not", "nth_value",
    "ntile", "null", "nullif", "nulls", "numeric", "offset", "on", "only",
    "or", "order", "outer", "over", "partition", "percent_rank", "preceding",
    "primary", "qualify", "range", "rank", "recursive", "references", "right",
    "rollup", "row", "row_number", "rows", "sample", "second", "select", "semi",
    "set", "smallint", "some", "stddev", "stddev_pop", "stddev_samp", "string",
    "struct", "substr", "substring", "sum", "table", "tablesample", "temp",
    "temporary", "then", "ties", "time", "timestamp", "to", "true", " trim",
    "trim", "unbounded", "union", "unique", "unnest", "update", "upper",
    "using", "values", "var_pop", "var_samp", "varchar", "variance", "view",
    "when", "where", "window", "with", "year",
})

_SQL_TOKEN_RE = re.compile(
    r"'(?:''|[^'])*'"
    r'|"(?:""|[^"])*"'
    r"|`[^`]*`"
    r"|--[^\n]*"
    r"|/\*[\s\S]*?\*/"
    r"|[A-Za-z_][A-Za-z0-9_]*"
    r"|\d+(?:\.\d+)?"
    r"|\s+"
    r"|[^\s]",
)

_CLAUSE_BOUNDARY_WORDS = frozenset({
    "group", "having", "qualify", "window", "order", "limit", "offset",
    "fetch", "union", "intersect", "except",
})


def _hashed_identifier(name: str, seed: int) -> str:
    digest = hashlib.sha256(f"{seed}:{name.lower()}".encode("utf-8")).hexdigest()
    return f"id_{digest[:8]}"


def _permute_where_conjuncts(tokens: list[str], rng: random.Random) -> list[str]:
    out = []
    i = 0
    n = len(tokens)
    while i < n:
        tok = tokens[i]
        if tok.lower() != "where":
            out.append(tok)
            i += 1
            continue
        out.append(tok)
        i += 1
        # Collect top-level WHERE body until semicolon, closing paren at depth 0,
        # or next major SQL clause keyword at depth 0.
        depth = 0
        body_end = i
        between_pending = False
        conjuncts: list[list[str]] = []
        current_conj: list[str] = []
        seps: list[list[str]] = []
        while body_end < n:
            t = tokens[body_end]
            tl = t.lower()
            if t == "(":
                depth += 1
                current_conj.append(t)
            elif t == ")":
                if depth == 0:
                    break
                depth -= 1
                current_conj.append(t)
            elif depth == 0 and (t == ";" or tl in _CLAUSE_BOUNDARY_WORDS):
                break
            elif depth == 0 and tl == "between":
                between_pending = True
                current_conj.append(t)
            elif depth == 0 and tl == "and":
                if between_pending:
                    between_pending = False
                    current_conj.append(t)
                else:
                    conjuncts.append(current_conj)
                    current_conj = []
                    sep = [t]
                    if body_end + 1 < n and tokens[body_end + 1].isspace():
                        body_end += 1
                        sep.append(tokens[body_end])
                    seps.append(sep)
            else:
                current_conj.append(t)
            body_end += 1
        conjuncts.append(current_conj)
        if len(conjuncts) > 1:
            # Strip trailing whitespace off each conjunct so re-joining stays valid SQL.
            leading_ws = []
            while conjuncts[0] and conjuncts[0][0].isspace():
                leading_ws.append(conjuncts[0].pop(0))
            trailing_ws = []
            while conjuncts[-1] and conjuncts[-1][-1].isspace():
                trailing_ws.insert(0, conjuncts[-1].pop())
            trimmed = []
            for conj in conjuncts:
                c = list(conj)
                while c and c[0].isspace():
                    c.pop(0)
                while c and c[-1].isspace():
                    c.pop()
                trimmed.append(c)
            rng.shuffle(trimmed)
            out.extend(leading_ws)
            for idx, conj in enumerate(trimmed):
                if idx > 0:
                    out.extend([" ", "AND", " "])
                out.extend(conj)
            out.extend(trailing_ws)
        else:
            for conj in conjuncts:
                out.extend(conj)
        i = body_end
    return out


def perturb_sql(sql: str, seed: int = 2026) -> str:
    """Deterministically rename non-keyword identifiers and permute WHERE conjuncts.

    Preserves string literals, comments, numeric constants, and SQL keywords so
    query semantics remain identical while defeating benchmark-name and
    predicate-order overfitting (overfit.md §8.4#5).
    """
    raw_tokens = _SQL_TOKEN_RE.findall(sql)
    renamed_tokens = []
    for tok in raw_tokens:
        first = tok[0]
        if first in ("'", "-") or tok.startswith("/*"):
            renamed_tokens.append(tok)
        elif first in ('"', "`") and len(tok) >= 2:
            inner = tok[1:-1]
            if inner and inner.lower() not in SQL_RESERVED_WORDS:
                renamed_tokens.append(f"{first}{_hashed_identifier(inner, seed)}{first}")
            else:
                renamed_tokens.append(tok)
        elif first.isalpha() or first == "_":
            if tok.lower() in SQL_RESERVED_WORDS:
                renamed_tokens.append(tok)
            else:
                renamed_tokens.append(_hashed_identifier(tok, seed))
        else:
            renamed_tokens.append(tok)
    rng = random.Random(seed)
    permuted = _permute_where_conjuncts(renamed_tokens, rng)
    return "".join(permuted)

# A section may retract its own numbers as "raw observations, not accepted as
# a correct ... score" (e.g. the pre-C3 Q16 result).  From such an annotation
# onward the rest of that section must not contribute gate baselines.
SECTION_DISCLAIMER_RE = re.compile(
    r"correction:\*\*|not accepted as a correct|retained as raw observations",
    re.IGNORECASE,
)


def normalize_key(name: str) -> str:
    key = re.sub(r"[^0-9a-z]+", "_", name.lower())
    return key.strip("_")


def parse_number(text: str):
    try:
        value = float(text.replace(",", ""))
    except ValueError:
        return None
    # NaN compares false against everything, Inf silently passes ratio gates,
    # and negative values (e.g. -1 failure sentinels) would pass lower-is-better
    # gates; treat all of them as missing/invalid measurements.
    return value if math.isfinite(value) and value >= 0 else None


def extract_baseline(history_path: Path) -> dict:
    sections = []
    current = None
    for line in history_path.read_text(encoding="utf-8").splitlines():
        if line.startswith("## "):
            current = [line]
            sections.append(current)
        elif current is not None:
            current.append(line)
    metrics = {}
    # newest-first document: iterate oldest -> newest and let newer sections
    # overwrite, so each key resolves to its newest recorded baseline.
    for section in reversed(sections):
        # Drop everything from an explicit retraction onward.  Newest-first
        # documents may keep an old, already-corrected measurement in an
        # earlier section; harvesting it would resurrect a value the history
        # itself declared unfit as a performance baseline (and would also
        # give the gate a misleading ~97% safety margin).
        trusted_lines = []
        for line in section:
            if SECTION_DISCLAIMER_RE.search(line):
                break
            trusted_lines.append(line)
        body = "\n".join(trusted_lines)
        # "| `tps` | 821.1 |" style rows (first cell label, second cell number)
        for match in re.finditer(
                r"^\s*\|\s*`?([^|`]+)`?\s*\|\s*([0-9][0-9,]*(?:\.[0-9]+)?)\s*[.,;:]?\s*(?:\||$)",
                body, re.MULTILINE):
            value = parse_number(match.group(2))
            if value is not None:
                metrics[normalize_key(match.group(1))] = value

        # "- **Label:** **81.30 s**" / "- **Label:** 126.39 s total" bullets
        for match in re.finditer(
                r"\*\*([^*:]+):\*\*\s*(?:\*\*)?~?([0-9][0-9,]*(?:\.[0-9]+)?)\s*(?:\*\*)?\s*(ms|s)\b",
                body):
            value = parse_number(match.group(2))
            if value is None:
                continue
            if match.group(3) == "ms":
                value /= 1000.0
            metrics[normalize_key(match.group(1))] = value
    return metrics


def parse_results(path: Path) -> dict:
    text = path.read_text(encoding="utf-8")
    if path.suffix == ".json":
        try:
            data = json.loads(text)
        except json.JSONDecodeError as exc:
            raise ValueError(f"invalid JSON in {path}: {exc}") from exc
        if not isinstance(data, dict):
            raise ValueError(f"JSON results in {path} must be a flat object")
        parsed = {}
        for key, value in data.items():
            if isinstance(value, bool):
                continue
            num = value if isinstance(value, (int, float)) else parse_number(str(value))
            # json.loads accepts NaN/Infinity literals and negative sentinels;
            # reject all of them just like parse_number does for text files.
            if isinstance(num, (int, float)) and math.isfinite(num) and num >= 0:
                parsed[normalize_key(key)] = float(num)
        return parsed
    parsed = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if "\t" in line:
            fields = line.split("\t")
            if len(fields) != 2:
                # The documented format is exactly key<TAB>value; a wider
                # TSV would silently mis-key the metric under fields[0].
                continue
        else:
            fields = line.rsplit(None, 1)
        if len(fields) < 2:
            continue
        value = parse_number(fields[-1])
        if value is not None:
            parsed[normalize_key(fields[0])] = value
    return parsed


def is_higher_better(key: str) -> bool:
    # A token must be a full component at the start or after a delimiter, but
    # a following "_" is a legitimate compound-metric suffix (tps_p95,
    # qps_avg, tpm_total are all higher-is-better). Only error/failure counts
    # such as "ops_errors" invert the direction despite matching a token.
    lowered = key.lower()
    if any(word in lowered for word in ("error", "fail", "drop")):
        return False
    return any(re.search(rf"(?<![a-z0-9]){token}(?![a-z0-9])", lowered)
               for token in HIGHER_IS_BETTER_TOKENS)


def _relative_gain_pct(base_value: float, new_value: float,
                       higher_better: bool) -> float:
    if higher_better:
        return ((new_value - base_value) / base_value) * 100.0
    return ((base_value - new_value) / base_value) * 100.0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    repo_root = Path(__file__).resolve().parent.parent
    parser.add_argument("--history", type=Path, default=repo_root / "BenchmarkHistory.md",
                        help="baseline markdown (newest section first)")
    parser.add_argument("--results", type=Path, default=None,
                        help="new measurement (.json or TSV)")
    parser.add_argument("--perturbed-results", type=Path, default=None,
                        help="measurement on deterministically perturbed holdout queries")
    parser.add_argument("--perturbed-baseline", type=Path, default=None,
                        help="optional baseline (.json/TSV/md) for perturbed holdout metrics")
    parser.add_argument("--max-perturbation-gap-pct", type=float, default=15.0,
                        help="max allowed (nominal_gain_pct - perturbed_gain_pct) before "
                             "flagging an overfit specialization (default: 15)")
    parser.add_argument("--perturb-sql", type=Path, default=None,
                        help="emit deterministically perturbed SQL for the given file and exit")
    parser.add_argument("--seed", type=int, default=2026,
                        help="seed for --perturb-sql (default: 2026)")
    parser.add_argument("--threshold-pct", type=float, default=10.0,
                        help="allowed regression in percent (default: 10)")
    parser.add_argument("--allow-empty", action="store_true",
                        help="exit 0 when no metric is comparable")
    args = parser.parse_args(argv)

    if args.perturb_sql is not None:
        if not args.perturb_sql.is_file():
            print(f"error: SQL file not found: {args.perturb_sql}", file=sys.stderr)
            return 2
        sys.stdout.write(perturb_sql(args.perturb_sql.read_text(encoding="utf-8"),
                                     seed=args.seed))
        return 0

    if args.results is None:
        parser.error("the following arguments are required: --results")
    if not math.isfinite(args.threshold_pct):
        parser.error("--threshold-pct must be a finite number")
    if args.threshold_pct < 0:
        parser.error("--threshold-pct must be >= 0")
    if args.threshold_pct >= 100:
        parser.error("--threshold-pct must be < 100 (100+ disables the higher-is-better gate)")
    if not math.isfinite(args.max_perturbation_gap_pct) or args.max_perturbation_gap_pct < 0:
        parser.error("--max-perturbation-gap-pct must be a finite number >= 0")

    if not args.history.is_file():
        print(f"error: history not found: {args.history}", file=sys.stderr)
        return 2
    if not args.results.is_file():
        print(f"error: results not found: {args.results}", file=sys.stderr)
        return 2
    if args.perturbed_results is not None and not args.perturbed_results.is_file():
        print(f"error: perturbed results not found: {args.perturbed_results}",
              file=sys.stderr)
        return 2
    if args.perturbed_baseline is not None and not args.perturbed_baseline.is_file():
        print(f"error: perturbed baseline not found: {args.perturbed_baseline}",
              file=sys.stderr)
        return 2

    baseline = extract_baseline(args.history)
    if not baseline:
        print(f"error: no baseline metrics parsed from {args.history}", file=sys.stderr)
        return 2
    try:
        results = parse_results(args.results)
        perturbed_results = (
            parse_results(args.perturbed_results)
            if args.perturbed_results is not None else {}
        )
        if args.perturbed_baseline is not None:
            perturbed_base = (
                extract_baseline(args.perturbed_baseline)
                if args.perturbed_baseline.suffix.lower() == ".md"
                else parse_results(args.perturbed_baseline)
            )
        else:
            perturbed_base = {}
    except (ValueError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    # Also harvest inline `perturbed_<key>` pairs when passed inside a single
    # results/history payload.
    for k, v in list(results.items()):
        if k.startswith("perturbed_") and len(k) > len("perturbed_"):
            inner = k[len("perturbed_"):]
            perturbed_results.setdefault(inner, v)
    for k, v in list(baseline.items()):
        if k.startswith("perturbed_") and len(k) > len("perturbed_"):
            inner = k[len("perturbed_"):]
            perturbed_base.setdefault(inner, v)

    regressions = []
    overfit_gaps = []
    comparable = 0
    print(f"gate threshold: {args.threshold_pct:g}% "
          f"(history: {args.history}, results: {args.results})")
    for key in sorted(set(baseline) & set(results)):
        if key.startswith("perturbed_"):
            continue
        base_value = baseline[key]
        new_value = results[key]
        if base_value == 0:
            # A zero baseline makes the ratio gate meaningless: limit 0
            # fails every positive lower-is-better sample and passes every
            # higher-is-better one. Almost always a parse artifact.
            print(f"warning: {key}: zero baseline, skipping gate",
                  file=sys.stderr)
            continue
        comparable += 1
        higher_better = is_higher_better(key)
        limit = (base_value * (1 + args.threshold_pct / 100.0)
                 if not higher_better
                 else base_value * (1 - args.threshold_pct / 100.0))
        failed = new_value > limit if not higher_better else new_value < limit
        direction = "higher-is-better" if higher_better else "lower-is-better"
        status = "FAIL" if failed else "ok"
        print(f"  [{status}] {key}: baseline={base_value:.4f} new={new_value:.4f} "
              f"({direction}, limit={limit:.4f})")
        if failed:
            regressions.append(key)

        if key in perturbed_results:
            p_base = perturbed_base.get(key, base_value)
            p_new = perturbed_results[key]
            if p_base > 0:
                p_limit = (p_base * (1 + args.threshold_pct / 100.0)
                           if not higher_better
                           else p_base * (1 - args.threshold_pct / 100.0))
                p_failed = p_new > p_limit if not higher_better else p_new < p_limit
                if p_failed:
                    print(f"  [FAIL] perturbed:{key}: baseline={p_base:.4f} "
                          f"new={p_new:.4f} ({direction}, limit={p_limit:.4f})")
                    regressions.append(f"perturbed:{key}")
                nom_gain = _relative_gain_pct(base_value, new_value, higher_better)
                pert_gain = _relative_gain_pct(p_base, p_new, higher_better)
                if nom_gain > 0 and (nom_gain - pert_gain) > args.max_perturbation_gap_pct:
                    print(f"  [OVERFIT_GAP] {key}: nominal_gain={nom_gain:.2f}% "
                          f"perturbed_gain={pert_gain:.2f}% "
                          f"(gap={nom_gain - pert_gain:.2f}% > "
                          f"{args.max_perturbation_gap_pct:g}%)")
                    overfit_gaps.append(key)

    if comparable == 0 and not args.allow_empty:
        print("error: no comparable metrics between baseline and results",
              file=sys.stderr)
        return 1
    if regressions:
        print(f"REGRESSION: {', '.join(regressions)}", file=sys.stderr)
        return 1
    if overfit_gaps:
        print(f"OVERFIT_GAP: {', '.join(overfit_gaps)}", file=sys.stderr)
        return 1
    print("PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
