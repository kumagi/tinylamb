"""Build and verify a Tinylamb cold image from the staged TPC-H fixture."""

import argparse
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import tempfile
import time
import uuid

from psycopg.pq import ExecStatus

import store
from engine import Engine

SOURCE_BUCKET = "tinylamb-import-sources"
Q6 = """SELECT SUM(l_extendedprice * l_discount) FROM lineitem
        WHERE l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01'
        AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24"""


def stage(api, key, dest):
    with api.get_object(Bucket=SOURCE_BUCKET, Key=key)["Body"] as body:
        raw = body.read(1024 * 1024 + 1)
    if len(raw) > 1024 * 1024 or hashlib.sha256(raw).hexdigest() != Path(key).stem:
        raise ValueError("invalid input manifest")
    manifest = json.loads(raw)
    schema = dict(line.split(" ", 1) for line in
                  Path(__file__).with_name("tpch_schema.txt").read_text().splitlines())
    tables = manifest["tables"]
    if (manifest["format"] != 1 or manifest["fixture"] != "sf1-orders1000"
            or set(tables) != set(schema)):
        raise ValueError("expected sf1-orders1000 and its eight tables")
    counts = {}
    expected_revenue = 0.0
    with (dest / "schema.txt").open("x") as spec:
        for name, fields in schema.items():
            desc = tables[name]
            if any(type(desc[k]) is not int or desc[k] < 0 for k in ("rows", "length")):
                raise ValueError(f"{name}: invalid row count or length")
            counts[name] = desc["rows"]
            spec.write(f"{name} {counts[name]} {fields}\n")
            digest = hashlib.sha256()
            size = 0
            obj = api.get_object(Bucket=SOURCE_BUCKET, Key=desc["key"])
            with obj["Body"] as body, gzip.GzipFile(fileobj=body) as source, (
                    dest / (name + ".tbl")).open("xb") as out:
                def copy_chunks(read):
                    nonlocal size
                    for chunk in iter(lambda: read(1024 * 1024), b""):
                        size += len(chunk)
                        if size > desc["length"]:
                            raise ValueError(f"{name}: excessive input length")
                        digest.update(chunk)
                        out.write(chunk)
                        yield chunk

                if name == "lineitem":
                    # Verify revenue while staging the fixture. readline is
                    # bounded; every valid TPC-H lineitem fits within 1 MiB.
                    expected_revenue = math.fsum(q6_reference(copy_chunks(source.readline)))
                else:
                    for _ in copy_chunks(source.read):
                        pass
            if size != desc["length"] or digest.hexdigest() != desc["sha256"]:
                raise ValueError(f"{name}: input digest or length mismatch")
    return counts, expected_revenue


def q6_reference(rows):
    for row in rows:
        if not row.endswith(b"\n"):
            raise ValueError("oversized or unterminated lineitem")
        c = row.split(b"|")
        if (b"1994-01-01" <= c[10] < b"1995-01-01" and
                0.05 <= float(c[6]) <= 0.07 and float(c[4]) < 24):
            yield float(c[5]) * float(c[6])


def scalar(engine, sql):
    result = engine.conn.exec_(sql.encode())
    if result.status != ExecStatus.TUPLES_OK or result.ntuples != 1 or result.nfields != 1:
        raise ValueError(f"{sql}: invalid result {result.error_message!r}")
    return result.get_value(0, 0)


def run(binary, key, jobs=1):
    begin = time.monotonic()
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        counts, expected_revenue = stage(store.client("s3"), key, root)
        staged = time.monotonic()
        image = root / "image"
        subprocess.run([binary, "--jobs", str(jobs), root, image], check=True,
                       env=dict(os.environ, TINYLAMB_CHECKPOINT_SECONDS="0",
                                TINYLAMB_LOG_SEGMENT_BYTES="262144"))
        built = time.monotonic()
        manifest = store.upload(image, str(uuid.uuid4()))
    saved = time.monotonic()
    engine = Engine(manifest)
    try:
        for name, expected in counts.items():
            if int(scalar(engine, f"SELECT COUNT(*) FROM {name}")) != expected:
                raise ValueError(f"{name}: restored row count mismatch")
        joined = int(scalar(engine, "SELECT COUNT(*) FROM lineitem JOIN orders "
                                    "ON l_orderkey = o_orderkey"))
        revenue = float(scalar(engine, Q6))
        if joined != counts["lineitem"] or not math.isclose(revenue, expected_revenue,
                                                            rel_tol=1e-9):
            raise ValueError(f"restored JOIN or Q6 mismatch: {joined}, {revenue}")
    finally:
        engine.close()
    return dict(input=key, image=f"s3://{store.BUCKET}/{manifest}", counts=counts,
                join_count=joined, q6=revenue, stage_s=staged-begin, build_s=built-staged,
                upload_and_cleanup_s=saved-built, restore_check_s=time.monotonic()-saved)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("input_manifest")
    parser.add_argument("--jobs", type=int, choices=range(1, 65), default=1, metavar="1..64")
    args = parser.parse_args()
    print(json.dumps(run(args.binary.resolve(), args.input_manifest, args.jobs)))
