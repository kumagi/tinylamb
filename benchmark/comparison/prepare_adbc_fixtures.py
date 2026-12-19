#!/usr/bin/env python3
"""Prepare fresh native/DuckDB pairs for run_12suites_adbc.py --dataset-root."""

import argparse
from pathlib import Path
import subprocess
from types import SimpleNamespace

import clickbench
import tpcds
import workloads


def prepare_tpch(root, scale, threads):
    import duckdb

    root.mkdir(parents=True)
    for engine in ("duckdb", "tinylamb"):
        (root / engine).mkdir()
        for name, sql in workloads.tpch_queries(scale).items():
            query = root / engine / f"q{int(name[1:])}.sql"
            query.write_text(workloads.adapt_sql(sql, engine))
    manifest = []
    with duckdb.connect(str(root / "reference.duckdb")) as db:
        db.execute(f"SET threads={threads}; LOAD tpch; CALL dbgen(sf={scale})")
        for name, ddl, fields in workloads.tpch_schema():
            columns = [row[0] for row in db.execute(f"DESCRIBE {name}").fetchall()]
            kinds = "".join(dict(Integer="I", Numeric="F", Date="D", String="S")[k] for k in fields)
            # Materialize both sides from the same binary64 columns.
            db.execute(f"ALTER TABLE {name} RENAME TO src")
            db.execute(ddl)
            db.execute(f"INSERT INTO {name} SELECT * FROM src")
            db.execute("DROP TABLE src")
            exprs = ",".join(f"hex({c})" if k == "S" else c
                             for c, k in zip(columns, kinds, strict=True))
            path = str(root / f"{name}.tsv").replace("'", "''")
            count = db.execute(
                f"COPY (SELECT {exprs} FROM {name}) TO '{path}' "
                r"(FORMAT CSV, DELIMITER '\t', HEADER false, NULL '\N', QUOTE '')"
            ).fetchone()[0]
            manifest.append(f"{name}\t{kinds}\t{count}\t{workloads.adapt_sql(ddl, 'tinylamb')}")
            db.execute("CHECKPOINT")
    (root / "manifest.tsv").write_text("\n".join(manifest) + "\n")


def prepare_clickbench(root, scale, args):
    import duckdb

    paths = [args.parquet / f"hits_{i}.parquet" for i in range(max(1, int(scale)))]
    if scale < 1:
        root.mkdir(parents=True)
        target = root / "sample.parquet"
        with duckdb.connect() as db:
            db.execute("SET threads=1")
            db.read_parquet(str(paths[0])).limit(round(scale * 1_000_000)).write_parquet(str(target))
        paths = [target]
    clickbench.prepare(SimpleNamespace(output=root, upstream=args.upstream,
                                       parquet=paths, queries_only=False))
    clickbench.init_duckdb(SimpleNamespace(dataset=root, duckdb=root / "reference.duckdb",
                                           threads=args.threads))


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset_root", type=Path)
    parser.add_argument("--loader", required=True, type=Path, help="tinylamb_tpcds_compare")
    parser.add_argument("--scales", type=float, nargs="+", default=[.1, .3, 1, 3, 10],
                        choices=workloads.ADBC_SCALES)
    parser.add_argument("--suites", nargs="+", choices=["tpch", "tpcds", "clickbench"],
                        default=["tpch", "tpcds", "clickbench"])
    parser.add_argument("--threads", type=int, default=6)
    parser.add_argument("--upstream", type=Path, help="pinned ClickBench checkout")
    parser.add_argument("--parquet", type=Path, help="directory containing hits_0.parquet etc.")
    return parser


def main():
    parser = build_parser()
    args = parser.parse_args()
    if "clickbench" in args.suites and not (args.parquet and args.upstream):
        parser.error("ClickBench needs --parquet and --upstream")
    if args.threads < 1:
        parser.error("threads must be positive")
    for suite in args.suites:
        for scale in args.scales:
            root = args.dataset_root.resolve() / suite / f"{scale:g}"
            if root.exists():
                parser.error(f"choose a fresh dataset directory, {root} already exists")
            if suite == "tpch":
                prepare_tpch(root, scale, args.threads)
            elif suite == "tpcds":
                tpcds.prepare(root, scale, args.threads)
            else:
                prepare_clickbench(root, scale, args)
            (root / "native").mkdir()
            subprocess.run([args.loader.resolve(), root / "native/tinylamb",
                            "--load-compact", root], check=True)


if __name__ == "__main__":
    main()
