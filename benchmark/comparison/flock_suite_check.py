"""Check installed catalog queries over loopback TLS against a single snapshot.

Use coordinator.py for a multi-host placement. This differential test uses the
same native fragments and worker exchange, with already-downloaded images.
"""

import argparse
from collections import Counter
import re
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile

import analytics_bench as analytics

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "cloud/flock"))
from catalog_task import execute
from exchange import Exchange
from protocol import read_native_rows


def native_query(worker, reference, plans, sql):
    (plans / "1.sql").write_text(sql)
    with subprocess.Popen(
        [worker, reference, plans, "--batch", "1"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
    ) as proc:
        proc.stdin.write(b"1\n")
        proc.stdin.close()
        if json.loads(proc.stdout.readline()) != {"ready": 1}:
            raise ValueError("oracle startup failed")
        rows = [r for r, _ in read_native_rows(proc.stdout, None)]
        if proc.wait():
            raise ValueError("oracle failed")
        return rows


def difference(rows, expected, sql, oracle):
    diff = analytics.compare_rows(rows, expected)
    if diff is None or len(rows) != len(expected):
        return diff
    # ClickBench has LIMITs with non-unique sort keys and one unordered LIMIT.
    # Validate the actual tuples (including aggregates and multiplicity) against
    # the unlimited relation, and the ordered sort keys against the oracle top K.
    # Fail closed on any shape outside this family.
    match = re.search(r"\s+LIMIT\s+(\d+)\s*;?\s*$", sql, re.I)
    if not match or int(match[1]) != len(rows):
        return diff
    from sqlglot import parse_one, exp

    tree = parse_one(sql, read="bigquery")
    if not isinstance(tree, exp.Select) or not tree.args.get("group"):
        return diff
    order = tree.args.get("order")
    for term in order.expressions if order else ():
        cols = [
            i
            for i, c in enumerate(tree.expressions)
            if c.unalias() == term.this
            or (
                isinstance(term.this, exp.Column)
                and c.alias
                and c.alias.lower() == term.this.name.lower()
            )
        ]
        if len(cols) != 1 or not all(
            analytics.cell_equal(r[cols[0]], e[cols[0]]) for r, e in zip(rows, expected)
        ):
            return diff
    available = Counter(tuple(r) for r in oracle(sql[: match.start()]))
    return diff if Counter(tuple(r) for r in rows) - available else None


def expected_strategy(plan, ranks):
    strategy = plan["strategy"]
    if ranks:
        rank0 = ranks[0]
        if plan.get("count_threshold_limit") and "count_fallback" in rank0:
            strategy = (
                "count-threshold-gather-fallback"
                if rank0["count_fallback"]
                else "count-threshold-top-k"
            )
        if plan.get("group_shuffle_limit") and "owned_rows" in rank0:
            strategy = "hash-shuffle-final-top-k"
    return strategy


def verify_report(args):
    cases = json.loads(args.cases.read_text())
    raw = (args.image / "manifest.json").read_bytes()
    manifest = json.loads(raw)
    snapshot = hashlib.sha256(raw).hexdigest()
    if [p["sql"] for p in manifest["catalog"]] != [sql for _, sql, _ in cases]:
        raise ValueError("case catalog mismatch")
    report = [json.loads(line) for line in args.report.read_text().splitlines()]
    if [r["query"] for r in report] != list(range(1, len(cases) + 1)):
        raise ValueError("incomplete remote suite")
    with tempfile.TemporaryDirectory() as tmp:

        def oracle(sql):
            return native_query(args.worker, args.reference, Path(tmp), sql)

        for r, (name, sql, expected) in zip(report, cases):
            ranks = r["workers"]
            plan = manifest["catalog"][r["query"] - 1]
            if (
                r["snapshot"] != snapshot
                or r["strategy"] != expected_strategy(plan, ranks)
                or [w["rank"] for w in ranks] != list(range(len(manifest["images"])))
                or len(ranks) < 2
                or sum(w["map_rows"] for w in ranks) != ranks[0]["gather_rows"]
            ):
                raise ValueError("incomplete distributed map")
            diff = difference(
                r["rows"],
                expected if expected is not None else oracle(sql),
                sql,
                oracle,
            )
            print(json.dumps(dict(id=r["query"], name=name, error=diff)), flush=True)
            if diff:
                raise ValueError(diff)


def check(args):
    manifest = json.loads((args.image / "manifest.json").read_text())
    cases = json.loads(args.cases.read_text())
    catalog = manifest["catalog"]
    if [p["sql"] for p in catalog] != [sql for _, sql, _ in cases]:
        raise ValueError("case catalog mismatch")
    with tempfile.TemporaryDirectory(dir=args.scratch) as tmp, ExitStack() as stack:
        base = Path(tmp)
        ranks = []
        pool = stack.enter_context(ThreadPoolExecutor(len(manifest["images"])))
        for image in manifest["images"]:
            root = base / str(image["rank"])
            with tarfile.open(args.image / image["file"]) as tar:
                tar.extractall(root, filter="data")
            ranks.append(root)
        exchanges = [
            stack.enter_context(Exchange(i, len(ranks), "127.0.0.1", r, 180))
            for i, r in enumerate(ranks)
        ]
        endpoints = [ex.endpoint for ex in exchanges]
        list(pool.map(lambda ex: ex.connect(endpoints), exchanges))
        plans = base / "plans"
        plans.mkdir()
        failed = []
        for i, (plan, (name, _, expected)) in enumerate(
            zip(catalog, cases, strict=True), 1
        ):
            if args.only and i not in args.only:
                continue
            try:

                def rank(j):
                    return execute(exchanges[j], i, i, plan, args.worker, ranks[j])

                results = list(pool.map(rank, range(len(ranks))))
                rows = results[0][0]
                counts = [stats["map_rows"] for _, stats in results]
                if sum(counts) != results[0][1]["gather_rows"] or any(
                    batch for batch, _ in results[1:]
                ):
                    raise ValueError("incomplete gather")

                def oracle(sql):
                    return native_query(args.worker, args.reference, plans, sql)

                if expected is None:
                    expected = oracle(plan["sql"])
                diff = difference(rows, expected, plan["sql"], oracle)
                if diff:
                    failed.append(i)
                print(
                    json.dumps(
                        dict(
                            id=i,
                            name=name,
                            strategy=plan["strategy"],
                            map_rows=counts,
                            rows=len(rows),
                            error=diff,
                            **(
                                {"actual": rows[:3], "expected": expected[:3]}
                                if diff
                                else {}
                            ),
                        )
                    ),
                    flush=True,
                )
            except Exception as err:
                print(json.dumps(dict(id=i, name=name, error=str(err))), flush=True)
                raise

        if failed:
            raise ValueError(f"result mismatches at queries {failed}")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("image", type=Path)
    p.add_argument("cases", type=Path)
    p.add_argument(
        "reference", type=Path, help="private copy of the closed source DB prefix"
    )
    p.add_argument("--worker", required=True)
    p.add_argument("--scratch", type=Path)
    p.add_argument("--only", type=int, nargs="+")
    p.add_argument(
        "--report",
        type=Path,
        help="verify coordinator --all JSONL instead of rerunning fragments",
    )
    args = p.parse_args()
    (verify_report if args.report else check)(args)
