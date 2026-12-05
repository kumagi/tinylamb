"""Immutable cold images. WAL and snapshot bytes have separate namespaces."""

import gzip
import hashlib
import json
import os
import tempfile
import threading
import time
import zlib
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

BUCKET = "tinylamb-cloud-images"
BLOCK = 1024 * 1024
MAX_MANIFEST_BYTES = 16 * 1024 * 1024
MAX_COMPRESSED_BLOCK = BLOCK + 65536
USAGE_CACHE_TTL = float(os.environ.get("CLOUD_USAGE_CACHE_SECONDS", "30"))

_USAGE_CACHE = {}
_USAGE_LOCK = threading.Lock()


def client(service):
    return boto3.client(service, endpoint_url=os.environ["AWS_ENDPOINT_URL"])


def mirror_path(key):
    if not isinstance(key, str) or not key or key.startswith("/") or "\x00" in key:
        raise ValueError("invalid object key")
    parts = Path(key).parts
    if not parts or any(part in ("", ".", "..") for part in parts):
        raise ValueError("invalid object key")
    root = (Path(os.environ["CLOUD_STATE"]) / "emulator-backup").resolve()
    target = (root / key).resolve()
    if not target.is_relative_to(root) or target == root:
        raise ValueError("invalid object key")
    return target


def put(api, key, data):
    # The emulator stores its AWS resources in RAM. Keep a private disaster
    # recovery copy before publishing a reference in the PostgreSQL catalog.
    path = mirror_path(key)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_name = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
            tmp_name = f.name
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_name, path)
        tmp_name = None
    except BaseException:
        if tmp_name is not None:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
        raise
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    api.put_object(Bucket=BUCKET, Key=key, Body=data)


def recover(project, manifests):
    api = client("s3")
    existing = keys(project)

    def ensure(key):
        if key not in existing:
            api.put_object(Bucket=BUCKET, Key=key, Body=mirror_path(key).read_bytes())
            existing[key] = True

    for manifest in manifests:
        ensure(manifest)
        for chunks in read_manifest(api, manifest).values():
            for _, key in chunks:
                if key:
                    ensure(key)


def setup():
    try:
        client("s3").create_bucket(Bucket=BUCKET)
    except ClientError as err:
        if err.response["Error"]["Code"] not in (
            "BucketAlreadyOwnedByYou",
            "BucketAlreadyExists",
        ):
            raise


def prefix(project):
    return f"trees/{project}/"


def digest(data):
    return hashlib.sha256(data).hexdigest()


def keys(project):
    pages = (
        client("s3")
        .get_paginator("list_objects_v2")
        .paginate(Bucket=BUCKET, Prefix=prefix(project))
    )
    return {
        obj["Key"]: obj["Size"] for page in pages for obj in page.get("Contents", [])
    }


def invalidate_usage(project):
    with _USAGE_LOCK:
        _USAGE_CACHE.pop(str(project), None)


def usage(project):
    pid = str(project)
    now = time.monotonic()
    if USAGE_CACHE_TTL > 0:
        with _USAGE_LOCK:
            cached = _USAGE_CACHE.get(pid)
            if cached is not None and cached[0] > now:
                return cached[1], cached[2]
    objects = keys(project)
    wal_bytes = sum(v for k, v in objects.items() if "/wal/" in k)
    snapshot_bytes = sum(objects.values()) - wal_bytes
    if USAGE_CACHE_TTL > 0:
        with _USAGE_LOCK:
            _USAGE_CACHE[pid] = (time.monotonic() + USAGE_CACHE_TTL, wal_bytes, snapshot_bytes)
    return wal_bytes, snapshot_bytes


def upload(dbdir, project):
    api = client("s3")
    known = keys(project)
    files = {}
    for path in sorted(dbdir.iterdir()):
        if not path.is_file() or not path.name.startswith("data"):
            continue
        kind = (
            "wal"
            if path.name == "data.log" or path.name.startswith("data.log.")
            else "data"
        )
        blocks = []
        with path.open("rb") as stream:
            while raw := stream.read(BLOCK):
                if not raw.strip(b"\0"):
                    blocks.append([len(raw), None])
                    continue
                key = prefix(project) + kind + "/" + digest(raw)
                if key not in known:
                    packed = gzip.compress(raw, compresslevel=1, mtime=0)
                    put(api, key, packed)
                    known[key] = len(packed)
                blocks.append([len(raw), key])
        files[path.name] = blocks
    if not files:
        raise RuntimeError("engine produced no database files")
    data = json.dumps(files, separators=(",", ":"), sort_keys=True).encode()
    manifest = prefix(project) + "manifests/" + digest(data)
    if manifest not in known:
        put(api, manifest, data)
    invalidate_usage(project)
    return manifest


def _read_bounded(body, limit, label):
    try:
        data = body.read(limit + 1)
    finally:
        close = getattr(body, "close", None)
        if callable(close):
            close()
    if len(data) > limit:
        raise RuntimeError(f"{label} exceeds size limit")
    return data


def _decompress_block(compressed, expected_length):
    try:
        decomp = zlib.decompressobj(16 + zlib.MAX_WBITS)
        raw = decomp.decompress(compressed, expected_length + 1)
        if decomp.unconsumed_tail:
            raise RuntimeError("database block exceeds expected length")
        tail = decomp.flush(1)
        if tail or not decomp.eof or decomp.unused_data or len(raw) != expected_length:
            raise RuntimeError("invalid database block")
        return raw
    except zlib.error as exc:
        raise RuntimeError("invalid database block") from exc


def read_manifest(api, key):
    body = _read_bounded(
        api.get_object(Bucket=BUCKET, Key=key)["Body"],
        MAX_MANIFEST_BYTES,
        "manifest",
    )
    if digest(body) != key.rsplit("/", 1)[1]:
        raise RuntimeError("invalid manifest digest")
    return json.loads(body)


def restore(dbdir, manifest):
    api = client("s3")
    for name, chunks in read_manifest(api, manifest).items():
        if Path(name).name != name or not name.startswith("data"):
            raise RuntimeError("invalid database filename")
        with (dbdir / name).open("xb") as stream:
            for length, key in chunks:
                if type(length) is not int or not 0 <= length <= BLOCK:
                    raise RuntimeError("invalid database block length")
                if not key:
                    stream.seek(length, 1)
                    continue
                if length == 0:
                    raise RuntimeError("invalid database block length")
                compressed = _read_bounded(
                    api.get_object(Bucket=BUCKET, Key=key)["Body"],
                    MAX_COMPRESSED_BLOCK,
                    "compressed block",
                )
                raw = _decompress_block(compressed, length)
                if digest(raw) != key.rsplit("/", 1)[1]:
                    raise RuntimeError("invalid database block")
                stream.write(raw)
            stream.truncate()
