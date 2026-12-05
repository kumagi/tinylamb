"""Stage an eight-table referentially closed sample of public SF1 on the emulator."""
import argparse
import gzip
import hashlib
import json
import os
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.request import urlopen

import boto3
from botocore.exceptions import ClientError

TABLES = ("orders", "lineitem", "customer", "partsupp", "part", "supplier", "nation", "region")
BUCKET = "tinylamb-import-sources"


def download(directory, table):
    url = f"https://clickhouse-datasets.s3.amazonaws.com/h/1/{table}.tbl"
    sha = hashlib.sha256()
    with urlopen(url, timeout=120) as response, tempfile.NamedTemporaryFile(dir=directory) as tmp:
        while block := response.read(1024 * 1024):
            tmp.write(block)
            sha.update(block)
        tmp.flush()
        if tmp.tell() != int(response.headers["Content-Length"]):
            raise ValueError(f"short download: {table}")
        digest = sha.hexdigest()
        path = directory / f"{digest}.tbl"
        if not path.exists():
            os.link(tmp.name, path)
        return table, (path, dict(url=url, etag=response.headers["ETag"], sha256=digest))


def stage(api, directory):
    directory.mkdir(parents=True, exist_ok=True)
    with ThreadPoolExecutor(max_workers=3) as workers:
        sources = dict(workers.map(lambda t: download(directory, t), TABLES))
    try:
        api.create_bucket(Bucket=BUCKET)
    except ClientError as err:
        if err.response["Error"]["Code"] != "BucketAlreadyOwnedByYou":
            raise

    def put(key, data):
        api.put_object(Bucket=BUCKET, Key=key, Body=data)
        with api.get_object(Bucket=BUCKET, Key=key)["Body"] as body:
            if body.read() != data:
                raise ValueError(f"readback failed: {key}")

    orders, customers, pairs, parts, suppliers = set(), set(), set(), set(), set()
    include = dict(lineitem=lambda f: f[0] in orders, customer=lambda f: f[0] in customers,
                   partsupp=lambda f: (f[0], f[1]) in pairs, part=lambda f: f[0] in parts,
                   supplier=lambda f: f[0] in suppliers)
    manifest = {}
    for table in TABLES:
        path, origin = sources[table]
        selected = bytearray()
        rows = 0
        with path.open("rb") as source:
            for row in source:
                fields = row.split(b"|", 4)
                if table == "orders":
                    if rows == 1000:
                        break
                    orders.add(fields[0])
                    customers.add(fields[1])
                elif table in include and not include[table](fields):
                    continue
                if table == "lineitem":
                    pairs.add((fields[1], fields[2]))
                    parts.add(fields[1])
                    suppliers.add(fields[2])
                selected.extend(row)
                rows += 1
        expected = dict(orders=1000, customer=len(customers), partsupp=len(pairs),
                        part=len(parts), supplier=len(suppliers), nation=25, region=5)
        if not rows or (table in expected and rows != expected[table]):
            raise ValueError(f"unexpected selected rows for {table}: {rows}")
        checksum = hashlib.sha256(selected).hexdigest()
        key = f"tpch/sf1-orders1000/data/{checksum}.tbl.gz"
        put(key, gzip.compress(selected, compresslevel=1, mtime=0))
        manifest[table] = dict(source=origin, rows=rows, length=len(selected),
                               key=key, sha256=checksum)
        print(table, rows, flush=True)
    data = json.dumps(dict(format=1, fixture="sf1-orders1000", tables=manifest),
                      separators=(",", ":"), sort_keys=True).encode()
    key = f"tpch/sf1-orders1000/manifests/{hashlib.sha256(data).hexdigest()}.json"
    put(key, data)
    print(f"s3://{BUCKET}/{key}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--emulator-endpoint", required=True)
    parser.add_argument("--source-directory", type=Path, required=True)
    args = parser.parse_args()
    stage(boto3.client("s3", endpoint_url=args.emulator_endpoint), args.source_directory)
