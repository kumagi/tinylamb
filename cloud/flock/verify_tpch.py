"""Compare a complete Flock run with DuckDB over the original importer inputs."""
import argparse
import json
import math
from pathlib import Path
import sys

from tpch import PLANS, queries

ROOT = Path(__file__).resolve().parents[2]
sys.path.append(str(ROOT/"benchmark/comparison"))
from workloads import adapt_sql


def agrees(a, b):
    if type(a) is float or type(b) is float:
        return isinstance(a, (int, float)) and isinstance(b, (int, float)) and math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-8)
    return a == b


def compare(q, rows, expected):
    # Canonicalize only within ORDER BY ties. Check the input ordering separately.
    order = PLANS[q].order
    def ordered(rs):
        out = sorted(rs, key=lambda r: tuple((x is not None, x) for x in r))
        for col in reversed(order):
            out.sort(key=lambda r: r[abs(col)-1], reverse=col < 0)
        return out

    actual = ordered(rows)
    reference = ordered(expected)
    if any(any(not agrees(a[abs(c)-1], b[abs(c)-1]) for c in order)
           for a, b in zip(rows, actual)):
        raise ValueError(f"Q{q}: ORDER BY")
    if len(actual) != len(reference) or any(
            len(a) != len(b) or not all(map(agrees, a, b))
            for a, b in zip(actual, reference)):
        raise ValueError(f"Q{q}: rows differ from DuckDB")


def verify(source, results, scale):
    import duckdb
    db = duckdb.connect()
    types = dict(I="BIGINT", S="VARCHAR", F="DOUBLE", D="DATE")
    for entry in (source/"schema.txt").read_text().splitlines():
        table, _, *fields = entry.split()
        columns = dict(zip(fields[::2], (types[k] for k in fields[1::2])))
        db.read_csv(str(source/(table+".tbl")), columns=columns, delimiter="|",
                    header=False, quotechar="", escapechar="").create(table)
    catalog = queries(ROOT/"benchmark/tpch_queries.hpp", scale)
    seen = set()
    snapshot = None
    with results.open() as f:
        for line in f:
            frame = json.loads(line)
            q = frame["query"]
            if q in seen or snapshot not in (None, frame["snapshot"]):
                raise ValueError("duplicate result or mixed snapshots")
            snapshot = frame["snapshot"]
            seen.add(q)
            expected = db.execute(adapt_sql(catalog[q], "duckdb")).fetchall()
            compare(q, frame["rows"], json.loads(json.dumps(expected, default=str)))
            print(f"Q{q:02} OK ({len(expected)} rows)")
    if seen != set(catalog):
        raise ValueError("incomplete TPC-H run")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("input", type=Path)
    p.add_argument("results", type=Path)
    p.add_argument("--scale", type=float, required=True)
    args = p.parse_args()
    verify(args.input, args.results, args.scale)
