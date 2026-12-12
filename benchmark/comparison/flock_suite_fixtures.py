"""Prepare the comparison runner's read-only workloads for a catalog Flock."""

import argparse
import csv
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

import analytics_bench as analytics
import cloud_bi_bench as cloud

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "cloud/flock"))
from catalog_snapshot import build


def cost_fixture():
    quotes = [row for b in range(cloud.BATCHES + 1) for row in cloud.quotes(b)]
    rollup = {}
    for batch, sym, bid in quotes:
        n, total = rollup.get((batch, sym), (0, 0))
        rollup[batch, sym] = n + 1, total + bid
    summary = [(b, k, *v) for (b, k), v in sorted(rollup.items())]
    cases = []
    for b in range(cloud.BATCHES + 1):
        cases.append(
            (
                f"refresh read {b}",
                "SELECT sym,COUNT(*),SUM(bid) FROM quotes "
                f"WHERE batch_id={b} GROUP BY sym",
                [r[1:] for r in summary if r[0] == b],
            )
        )
        if b:
            for i in range(cloud.READERS):
                k = (b + i) % 16
                rel, fields = (
                    ("quote_rollup", "SUM(n),SUM(total)")
                    if i % 2 == 0
                    else ("quotes", "COUNT(*),SUM(bid)")
                )
                values = [
                    price for batch, sym, price in quotes if batch < b and sym == k
                ]
                cases.append(
                    (
                        f"reader {b}/{i}",
                        f"SELECT {fields} FROM {rel} WHERE batch_id<{b} AND sym={k}",
                        [(len(values), sum(values))],
                    )
                )
    cases.append(
        (
            "final",
            "SELECT batch_id,sym,n,total FROM quote_rollup ORDER BY batch_id,sym",
            summary,
        )
    )
    return [
        (cloud.ints("quotes", "batch_id sym bid"), quotes),
        (cloud.ints("quote_rollup", "batch_id sym n total"), summary),
    ], cases


def _digest_files(paths):
    h = hashlib.sha256()
    for p in paths:
        h.update(p.name.encode() + b"\0")
        with p.open("rb") as f:
            for chunk in iter(lambda: f.read(1 << 20), b""):
                h.update(chunk)
    return h.hexdigest()


def _stamp_matches(path, digest):
    return path.exists() and path.read_text().strip() == digest


def csv_rows(path, table):
    with path.open(newline="") as f:
        reader = csv.reader(f)
        if next(reader) != [c.name for c in table.columns]:
            raise ValueError(f"wrong CSV header: {path}")
        yield from reader


def prepare(args):
    root, source = args.output, args.fixtures
    root.mkdir(parents=True, exist_ok=True)
    for suite in args.suites:
        work = root / (suite + "-source")
        work.mkdir(exist_ok=True)
        if suite in ("ds", "cb"):
            prefix = source / (suite + "-db") / "tinylamb"
            cases = [
                (f"Q{i}", (source / (suite + "-sql") / f"q{i}.sql").read_text(), None)
                for i in range(1, (99 if suite == "ds" else 43) + 1)
            ]
        else:
            if suite in analytics.FAMILY_BY_KEY:
                family = analytics.FAMILY_BY_KEY[suite]
                tables = [
                    (t, csv_rows(source / "analytics" / suite / (t.name + ".csv"), t))
                    for t in family.tables
                ]
                cases = [(q.name, q.sql, None) for q in family.queries]
            elif suite == "mlb":
                tables, cases = cloud.mlb_fixture(cloud.source(source, cloud.MLB))
            elif suite == "pbench":
                tables, cases = cloud.pbench_fixture(cloud.source(source, cloud.TRACE))
            elif suite == "iceberg":
                tables, cases = cloud.iceberg_fixture()
            elif suite == "cost":
                tables, cases = cost_fixture()
            else:
                raise ValueError(suite)
            prefix = work / "loaded" / "tinylamb"
            # Always regenerate the TSV inputs and reload when their digest
            # differs from the one recorded at the last load: reusing a loaded
            # DB from another fixture left new cases running against stale data
            # with no warning (#40015).
            for old in work.glob("*.tsv"):
                old.unlink()
            with (work / "manifest.tsv").open("w") as manifest:
                for table, rows in tables:
                    n = 0
                    kinds = "".join(c.kind for c in table.columns)
                    with (work / (table.name + ".tsv")).open("w") as f:
                        for row in rows:
                            cells = [
                                (
                                    r"\N"
                                    if v in (None, r"\N")
                                    else (
                                        str(v).encode().hex()
                                        if k == "S"
                                        else str(v)
                                    )
                                )
                                for k, v in zip(kinds, row, strict=True)
                            ]
                            print(*cells, sep="\t", file=f)
                            n += 1
                    print(
                        table.name,
                        kinds,
                        n,
                        table.ddl("tinylamb"),
                        sep="\t",
                        file=manifest,
                    )
            data_digest = _digest_files(sorted(work.glob("*.tsv")))
            stamp = work / "loaded.sha256"
            if not (
                prefix.with_suffix(".db").exists()
                and _stamp_matches(stamp, data_digest)
            ):
                if prefix.parent.exists():
                    print(f"{suite}: fixture data changed, reloading", file=sys.stderr)
                    shutil.rmtree(prefix.parent)
                with tempfile.TemporaryDirectory(dir=work) as tmp:
                    staging = Path(tmp) / "loaded"
                    staging.mkdir()
                    subprocess.run(
                        [args.loader, staging / "tinylamb", "--load-compact", work],
                        check=True,
                    )
                    staging.rename(prefix.parent)
                stamp.write_text(data_digest + "\n")
        if suite in ("ds", "cb"):
            db = prefix.with_suffix(".db")
            st = db.stat()
            data_digest = hashlib.sha256(
                f"{db.resolve()}\0{st.st_size}\0{st.st_mtime_ns}".encode()
            ).hexdigest()
        cases_json = json.dumps(cases)
        (work / "cases.json").write_text(cases_json)
        # The catalog snapshot depends on both the loaded data and the queries;
        # rebuild it when either changed since it was built (#40015).
        catalog_digest = hashlib.sha256(
            (data_digest + "\0" + cases_json).encode()
        ).hexdigest()
        catalog_stamp = root / (suite + ".catalog.sha256")
        if (root / suite).exists() and not _stamp_matches(
            catalog_stamp, catalog_digest
        ):
            print(f"{suite}: data or cases changed, rebuilding catalog", file=sys.stderr)
            shutil.rmtree(root / suite)
        if not (root / suite).exists():
            build(
                prefix,
                [sql for _, sql, _ in cases],
                root / suite,
                args.worker,
                args.workers,
            )
            catalog_stamp.write_text(catalog_digest + "\n")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("fixtures", type=Path)
    ap.add_argument("output", type=Path)
    ap.add_argument(
        "--suites",
        nargs="+",
        default=[
            "ds",
            "cb",
            *analytics.ALL_FAMILIES,
            "mlb",
            "pbench",
            "iceberg",
            "cost",
        ],
    )
    ap.add_argument("--loader", required=True)
    ap.add_argument("--worker", required=True)
    ap.add_argument("--workers", default=2, type=int)
    prepare(ap.parse_args())
