"""Time the current row-insert -> TLCS -> cold image path on the strobo fixture."""
import argparse
import gzip
import hashlib
import json
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

import store

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmark/comparison"))
from workloads import tpch_schema


def run(binary, key):
    api = store.client("s3")

    with api.get_object(Bucket="tinylamb-import-sources", Key=key)["Body"] as body:
        data = body.read(1024 * 1024 + 1)
    if len(data) > 1024 * 1024 or hashlib.sha256(data).hexdigest() != Path(key).stem:
        raise ValueError("invalid input manifest")
    tables = json.loads(data)["tables"]
    begin = time.monotonic()
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture, db, restored = (root / d for d in ("input", "build", "restore"))
        for d in (fixture, db, restored):
            d.mkdir()
        queries, expected = [], []
        with (fixture / "manifest.tsv").open("w") as manifest:
            for table, ddl, fields in tpch_schema():
                desc = tables[table]
                max_len = desc.get("length")
                if type(max_len) is not int or max_len < 0:
                    raise ValueError(f"{table}: invalid length")
                kinds = "".join({"Integer": "I", "Numeric": "F", "String": "S",
                                 "Date": "D"}[field] for field in fields)
                ddl = ddl.replace("VARCHAR(255)", "STRING").replace("BIGINT", "INT64")
                ddl = ddl.replace("DOUBLE PRECISION", "FLOAT64")
                manifest.write(f"{table}\t{kinds}\t{desc['rows']}\t{ddl}\n")
                digest = hashlib.sha256()
                size = 0
                obj = api.get_object(Bucket="tinylamb-import-sources", Key=desc["key"])
                with obj["Body"] as body, gzip.GzipFile(fileobj=body) as source, (
                        fixture / f"{table}.tsv").open("wb") as out:
                    for row in iter(lambda: source.readline(1024 * 1024), b""):
                        size += len(row)
                        if size > max_len:
                            raise ValueError(f"{table}: excessive input length")
                        digest.update(row)
                        if not row.endswith(b"\n"):
                            raise ValueError(f"{table}: oversized or unterminated row")
                        cells = row[:-1].split(b"|")
                        out.write(b"\t".join(cell.hex().encode() if k == "S" else cell
                                            for k, cell in zip(kinds, cells, strict=True)) + b"\n")
                if size != max_len or digest.hexdigest() != desc["sha256"]:
                    raise ValueError(f"{table}: digest or length mismatch")
                queries.append((table, f"SELECT COUNT(*) FROM {table}"))
                expected.append(desc["rows"])
        staged = time.monotonic()
        subprocess.run([binary, "data", "--load-compact", fixture], cwd=db, check=True)
        built = time.monotonic()
        project = str(uuid.uuid4())
        output = store.upload(db, project)
        uploaded = time.monotonic()
        store.restore(restored, output)
        queries.append(("join_count", "SELECT COUNT(*) FROM lineitem JOIN orders ON l_orderkey=o_orderkey"))
        expected.append(tables["lineitem"]["rows"])
        for name, sql in queries:
            (fixture / (name + ".sql")).write_text(sql)
        proc = subprocess.run([binary, "data", "--serve", fixture], cwd=restored,
                              input="".join(name + ".sql\n" for name, _ in queries),
                              text=True, stdout=subprocess.PIPE, check=True)
        results = [json.loads(line) for line in proc.stdout.splitlines()]
        if not results[0].get("ready") or [r.get("rows") for r in results[1:]] != [
                [[n]] for n in expected]:
            raise ValueError(f"restore verification failed: {results}")
        print(json.dumps(dict(input=key, manifest=output, fetch_convert_s=staged-begin,
                              native_load_s=built-staged, upload_s=uploaded-built,
                              restore_check_s=time.monotonic()-uploaded, counts=expected)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("input_manifest")
    args = parser.parse_args()
    run(args.binary.resolve(), args.input_manifest)
