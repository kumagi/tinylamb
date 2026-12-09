"""SSH worker endpoint. Restore a pinned S3 image and run native fragments."""
import argparse
from contextlib import nullcontext
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import socket
import ssl
import subprocess
import sys
import tarfile
import tempfile
from urllib.request import urlopen
from urllib.parse import urlsplit

import join
from join_task import execute as execute_join
from exchange import Exchange
from protocol import MAX_EXCHANGE, PROTOCOL, catalog_id, read_native_rows, receive, send, send_rows
from tpch import PLANS, combine, fragments, queries


DATA_FILE = re.compile(r"data\.(?:db|log|last_checkpoint)(?:\.[A-Za-z0-9_]+)*")


def restore(root, url, ca, desc):
    if urlsplit(url).scheme != "https":
        raise ValueError("worker image requires HTTPS")
    with tempfile.TemporaryDirectory(dir=root, prefix=".restore-") as stage_dir:
        stage = Path(stage_dir)
        archive = stage/"download.tar"
        h = hashlib.sha256()
        size = 0
        with urlopen(url, context=ssl.create_default_context(cafile=ca), timeout=120) as src, archive.open("xb") as out:
            while data := src.read(1 << 20):
                size += len(data)
                if size > desc["bytes"]:
                    raise ValueError("oversized image")
                h.update(data)
                out.write(data)
        if size != desc["bytes"] or h.hexdigest() != desc["sha256"]:
            raise ValueError("image integrity check failed")
        extracted = []
        total_extracted = 0
        max_extracted = desc["bytes"]
        with tarfile.open(archive, "r:") as tar:
            for member in tar:
                if member.issparse() or not member.isfile() or not DATA_FILE.fullmatch(member.name):
                    raise ValueError("unexpected database archive member")
                if member.size < 0 or member.size > max_extracted or total_extracted + member.size > max_extracted:
                    raise ValueError("oversized extracted image")
                src_member = tar.extractfile(member)
                if src_member is None:
                    raise ValueError("unexpected database archive member")
                with src_member, (stage/member.name).open("xb") as file:
                    while chunk := src_member.read(1 << 20):
                        total_extracted += len(chunk)
                        if total_extracted > max_extracted:
                            raise ValueError("oversized extracted image")
                        file.write(chunk)
                extracted.append(member.name)
        if "data.db" not in extracted:
            raise ValueError("image has no checkpoint")
        for existing in list(root.iterdir()):
            if existing.is_file() and (existing.name == "download.tar" or DATA_FILE.fullmatch(existing.name)):
                existing.unlink()
        for name in extracted:
            os.replace(stage/name, root/name)


def native_rows(proc, query, *, unlimited=False):
    proc.stdin.write(f"{query}\n".encode())
    proc.stdin.flush()
    yield from read_native_rows(proc.stdout, None if unlimited else MAX_EXCHANGE)


def _shutdown_worker(proc, timeout=5.0):
    if proc is None:
        return
    try:
        if proc.stdin is not None:
            proc.stdin.close()
    except OSError:
        pass
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    else:
        proc.wait()


def run(stdin, stdout, header, binary, ca, root, peer_host=None):
    prepare, _ = receive(stdin)
    manifest = json.loads(prepare["manifest"])
    snapshot = hashlib.sha256(prepare["manifest"].encode()).hexdigest()
    rank = prepare["rank"]
    peers = len(manifest["images"])
    if (prepare["version"] != PROTOCOL or manifest["version"] != 1 or
            snapshot != prepare["snapshot"] or not 0 <= rank < peers or
            [i["rank"] for i in manifest["images"]] != list(range(peers))):
        raise ValueError("invalid snapshot assignment")
    desc = manifest["images"][rank]
    restore(root, prepare["url"], ca, desc)
    joins = {}
    generic = manifest.get("layout") == "catalog"
    runtime = {}
    if generic:
        if sys.byteorder != "little":
            raise ValueError("catalog row blocks require a little-endian worker")
        with binary.open("rb") as executable:
            h = hashlib.sha256()
            for block in iter(lambda: executable.read(1 << 20), b""):
                h.update(block)
        runtime = {"worker_sha256": h.hexdigest()}
        from catalog_task import execute as execute_catalog
        installed = {i: p for i,p in enumerate(manifest["catalog"],1)}
    elif manifest.get("layout") == "shards":
        joins, installed = join.install(prepare["sqls"], manifest)
    else:
        installed = fragments(queries(header, manifest["scale"]))
    plans = root/"plans"
    if plans.exists():
        shutil.rmtree(plans)
    plans.mkdir()
    for q, sql in ([] if generic else installed.items()):
        (plans/f"{q}.sql").write_text(sql)
    with Exchange(rank, peers, peer_host or socket.gethostname(), root, prepare["timeout"]) as exchange, (nullcontext(None) if generic else subprocess.Popen([binary, root/"data", plans, "--batch", *([str(len(installed))] if joins else [])], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, env=dict(os.environ,
                          TINYLAMB_LOG_SEGMENT_BYTES="262144", TINYLAMB_CHECKPOINT_SECONDS="0"))) as proc:
        try:
            if proc is not None and receive(proc.stdout)[0] != {"ready": 1}:
                raise ValueError("native worker startup failed")
            send(stdout, dict(**runtime, ready=rank, snapshot=snapshot, host=socket.gethostname(),
                              catalog=snapshot if generic else join.catalog_id(joins) if joins else catalog_id(installed), image_bytes=desc["bytes"], endpoint=exchange.endpoint))
            topology, _ = receive(stdin)
            exchange.connect(topology["endpoints"])
            send(stdout, dict(connected=rank))
            attempt = 0
            while True:
                start, _ = receive(stdin)
                if start == {"close": True}:
                    break
                attempt += 1
                q = start["query"]
                if start["attempt"] != attempt or q not in (installed if generic else joins or PLANS):
                    raise ValueError("out of sequence task")
                if generic:
                    plan = installed[q]
                    if "transfer" in start:
                        if plan["strategy"] != "sharded-transfer" or start["transfer"] not in ("off","forward","both"):
                            raise ValueError("invalid predicate transfer override")
                        plan = dict(plan, mode=start["transfer"])
                    result, stats = execute_catalog(exchange, attempt, q, plan, binary, root)
                elif joins:
                    result, stats = execute_join(exchange, attempt, joins[q], manifest["tables"],
                                                 proc, binary, native_rows)
                else:
                    incoming, stats = exchange.partition(q, attempt, native_rows(proc, q))
                    result = combine(q, incoming)
                send(stdout, dict(attempt=attempt, stats=stats))
                for first in range(0, len(result), 128):
                    send_rows(stdout, dict(attempt=attempt), result[first:first+128])
                send(stdout, dict(attempt=attempt, end=len(result)))
        finally:
            _shutdown_worker(proc)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary", type=Path, required=True)
    p.add_argument("--header", type=Path, required=True)
    p.add_argument("--ca", type=Path)
    p.add_argument("--peer-host", help="address to bind and advertise to other workers")
    args = p.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        run(sys.stdin.buffer, sys.stdout.buffer, args.header, args.binary.resolve(), args.ca, Path(tmp), args.peer_host)
