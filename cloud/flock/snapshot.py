"""Build immutable TPC-H worker images from tinylamb_import's input directory."""
from contextlib import ExitStack
import argparse
import hashlib
import json
import math
import os
import re
from pathlib import Path
import subprocess
import tarfile
import tempfile

from tpch import SHARD_KEY


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def split_tables(source, schema, ranks, schemas):
    """Round-robin by source ordinal; ownership is independent of the join key."""
    tables = {}
    for entry in schema.splitlines():
        table, expected, *fields = entry.split()
        cols = dict(zip(fields[::2], fields[1::2], strict=True))
        if (table in tables or not cols or len(cols) * 2 != len(fields)
                or any(not re.fullmatch(r"[a-z_][a-z0-9_]*", n) for n in (table, *cols))
                or any(t not in ("I", "S", "F", "D") for t in cols.values())):
            raise ValueError("invalid sharded schema")
        counts = [0] * len(ranks)
        widths = [0] * len(cols)
        with ExitStack() as files, (source / (table + ".tbl")).open("rb") as src:
            outs = [files.enter_context((root / (table + ".tbl")).open("xb")) for root in ranks]
            for i, line in enumerate(src):
                values = line.removesuffix(b"\n").split(b"|")
                if len(values) != len(widths):
                    raise ValueError(f"{table}: invalid field count at row {i + 1}")
                for c, value in enumerate(values):
                    widths[c] += len(value) + 1
                dest = i % len(outs)
                outs[dest].write(line)
                counts[dest] += 1
        if sum(counts) != int(expected):
            raise ValueError(f"{table}: schema row count mismatch")
        tables[table] = dict(columns=cols, rows=sum(counts), column_bytes=dict(zip(cols, widths)))
        for rank, count in enumerate(counts):
            schemas[rank].append(" ".join((table, str(count), *fields)))
    return tables


def build(args):
    if args.output.exists():
        raise FileExistsError(args.output)
    with tempfile.TemporaryDirectory(dir=args.output.parent) as tmp:
        images = Path(tmp)/"images"
        build_images(args,images)
        images.rename(args.output)


def build_images(args,output):
    source = args.input.resolve()
    if args.workers < 1 or args.workers > 64:
        raise ValueError("workers must be in 1..64")
    if not args.shards_only and (args.scale is None or not math.isfinite(args.scale) or args.scale <= 0):
        raise ValueError("invalid TPC-H scale")
    output.mkdir()
    images = []
    schema = (source / "schema.txt").read_text()
    with tempfile.TemporaryDirectory() as tmp:
        stage = Path(tmp)
        ranks = [stage / str(i) for i in range(args.workers)]
        schemas = [[] for _ in ranks]
        for root in ranks:
            root.mkdir()
        if args.shards_only:
            manifest = dict(version=1, layout="shards", tables=split_tables(source, schema, ranks, schemas))
            if getattr(args, "sql", None):
                from transfer_plan import sharded_plan
                table_schemas = {t: dict(spec, name=t) for t, spec in manifest["tables"].items()}
                manifest.update(layout="catalog", catalog=[
                    sharded_plan(path.read_text(), table_schemas, args.transfer) for path in args.sql])
        else:
            manifest = dict(version=1, scale=args.scale)
            tables = set()
            for entry in schema.splitlines():
                table, count, fields = entry.split(" ", 2)
                if table not in (*SHARD_KEY, "region", "nation") or table in tables:
                    raise ValueError("unexpected or duplicate table")
                tables.add(table)
                raw = source / (table + ".tbl")
                replica = stage / raw.name
                column = fields.split()[::2].index(SHARD_KEY[table]) if table in SHARD_KEY else None
                counts = [0] * len(ranks)
                total = 0
                with ExitStack() as files, raw.open("rb") as src, replica.open("xb") as full:
                    if column is not None:
                        shards = [files.enter_context((r / ("flock_"+raw.name)).open("xb")) for r in ranks]
                    for line in src:
                        full.write(line)
                        total += 1
                        if column is not None:
                            rank = int(line.split(b"|", column+1)[column]) % len(ranks)
                            shards[rank].write(line)
                            counts[rank] += 1
                if total != int(count):
                    raise ValueError(f"{table}: schema row count mismatch")
                for i, root in enumerate(ranks):
                    (root / raw.name).symlink_to(replica)
                    if column is not None:
                        schemas[i].append(f"flock_{table} {counts[i]} {fields}")
            if tables != set(SHARD_KEY) | {"nation", "region"}:
                raise ValueError("incomplete TPC-H schema")
        for rank, root in enumerate(ranks):
            prefix = "" if args.shards_only else schema.rstrip()+"\n"
            (root / "schema.txt").write_text(prefix+"\n".join(schemas[rank])+"\n")
            image = root / "image"
            subprocess.run([args.binary, "--jobs", str(args.jobs), root, image],
                           env=dict(os.environ, TINYLAMB_CHECKPOINT_SECONDS="0",
                                    TINYLAMB_LOG_SEGMENT_BYTES="262144"), check=True)
            archive = output / f"rank-{rank}.tar"
            with tarfile.open(archive, "w") as tar:
                for file in sorted(image.iterdir()):
                    tar.add(file, arcname=file.name)
            images.append(dict(rank=rank, file=archive.name, bytes=archive.stat().st_size,
                               sha256=digest(archive)))
    (output/"manifest.json").write_text(json.dumps(
        dict(**manifest, images=images), separators=(",", ":")))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--jobs", type=int, default=8)
    parser.add_argument("--scale", type=float)
    parser.add_argument("--shards-only", action="store_true", help="store each row on just one rank for distributed joins")
    parser.add_argument("--sql", type=Path, nargs="+", help="install acyclic scalar aggregate queries on sharded tables")
    parser.add_argument("--transfer", choices=("off","forward","both"), default="forward")
    args=parser.parse_args()
    if args.sql and not args.shards_only:
        parser.error("--sql requires --shards-only")
    build(args)
