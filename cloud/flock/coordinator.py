"""Run the repository's TPC-H SQL catalog on a pinned Flock snapshot."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import math
from pathlib import Path
import re
import subprocess
import sys
from threading import TIMEOUT_MAX, Timer
import time

import join
from protocol import MAX_EXCHANGE, PROTOCOL, catalog_id, receive, send
from tpch import finalize, fragments, queries


def tokens(sql):
    words = re.findall(r"'(?:''|[^'])*'|[A-Za-z_][A-Za-z_0-9]*|\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|<=|>=|<>|!=|\S", sql)
    if words[-1:] == [";"]:
        words.pop()
    return tuple(w if w.startswith("'") else w.lower() for w in words)


def collect(stream, attempt, budget):
    rows = []
    used = 0
    while True:
        frame, size = receive(stream)
        if frame.get("attempt") != attempt:
            raise ValueError("unexpected worker attempt")
        if set(frame) == {"attempt", "end"} and frame["end"] == len(rows):
            return rows
        if set(frame) != {"attempt", "rows"} or not isinstance(frame["rows"], list):
            raise ValueError("incomplete worker result")
        used += size
        if used > budget:
            raise ValueError("exchange exceeds coordinator budget")
        rows.extend(frame["rows"])


MAX_TIMEOUT_SECONDS = min(86400 * 365, int(TIMEOUT_MAX))


def _positive_int(value):
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"invalid positive integer: {value!r}") from exc
    if parsed <= 0 or parsed > MAX_TIMEOUT_SECONDS:
        raise argparse.ArgumentTypeError(
            f"must be an integer in 1..{MAX_TIMEOUT_SECONDS}, got {parsed}"
        )
    return parsed


def _load_json_file(path, label):
    try:
        return json.loads(path.read_text())
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        print(f"coordinator: invalid {label} file: {path}: {exc}", file=sys.stderr)
        raise SystemExit(2)


def _validate_cluster(commands):
    if (not isinstance(commands, list) or not commands or
            any(not isinstance(cmd, list) or not cmd or
                any(not isinstance(arg, (str, Path)) for arg in cmd)
                for cmd in commands)):
        raise ValueError("expected non-empty JSON array of worker argv arrays")


def _validate_snapshot(cap):
    if (not isinstance(cap, dict) or not isinstance(cap.get("manifest"), str) or
            not isinstance(cap.get("snapshot"), str) or
            not isinstance(cap.get("urls"), list)):
        raise ValueError("expected JSON object with manifest, snapshot, and urls")
    try:
        manifest = json.loads(cap["manifest"])
    except json.JSONDecodeError as exc:
        raise ValueError(f"invalid manifest JSON: {exc}") from exc
    if not isinstance(manifest, dict) or not isinstance(manifest.get("images"), list):
        raise ValueError("manifest must be a JSON object with an images list")
    return manifest


def run(commands, cap, header, sqls, timeout, transfer_mode=None):
    if (isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or
            not math.isfinite(timeout) or timeout <= 0 or
            timeout > MAX_TIMEOUT_SECONDS):
        raise ValueError(
            f"timeout must be a finite positive number <= {MAX_TIMEOUT_SECONDS}"
        )
    _validate_cluster(commands)
    manifest = _validate_snapshot(cap)
    digest = hashlib.sha256(cap["manifest"].encode()).hexdigest()
    n = len(commands)
    if (digest != cap["snapshot"] or not 1 <= n <= 64 or
            len(manifest["images"]) != n or len(cap["urls"]) != n):
        raise ValueError("snapshot and cluster disagree")
    joins = {}
    generic = manifest.get("layout") == "catalog"
    if generic:
        catalog = {i: p["sql"] for i,p in enumerate(manifest["catalog"],1)}
        # Exact installed text, preserving literal values, comments and tokens.
        if sqls is None:
            work = list(catalog)
        else:
            index = {}
            for q, s in catalog.items():
                index.setdefault(s.strip(), []).append(q)
            work = []
            for sql in sqls:
                matches = index.get(sql.strip())
                if not matches:
                    raise ValueError("SQL outside the installed catalog")
                if len(matches) > 1:
                    raise ValueError(f"ambiguous SQL in installed catalog (matches queries {matches})")
                work.append(matches[0])
        installed = digest
    elif manifest.get("layout") == "shards":
        joins, _ = join.install(sqls, manifest)
        installed = join.catalog_id(joins)
        work = list(joins)
    else:
        catalog = queries(header, manifest["scale"])
        installed = catalog_id(fragments(catalog))
        index = {tokens(s): q for q, s in catalog.items()}
        work = []
        for sql in (catalog.values() if sqls is None else sqls):
            q = index.get(tokens(sql))
            if q is None:
                raise ValueError("SQL outside the installed TPC-H catalog")
            work.append(q)
    if transfer_mode is not None and (transfer_mode not in ("off", "forward", "both") or not generic
            or any(manifest["catalog"][q-1]["strategy"] != "sharded-transfer" for q in work)):
        raise ValueError("transfer override requires an installed sharded join tree")
    peers = []

    def stop():
        for proc in peers:
            if proc.poll() is None:
                proc.kill()

    def stage(function):
        timer = Timer(timeout, stop)
        timer.start()
        try:
            with ThreadPoolExecutor(n) as pool:
                return list(pool.map(function, range(n)))
        finally:
            timer.cancel()
            timer.join()

    def prepare(rank):
        proc = peers[rank]
        send(proc.stdin, dict(version=PROTOCOL, timeout=timeout, rank=rank, snapshot=digest,
                              manifest=cap["manifest"], url=cap["urls"][rank],
                                 **({"sqls": sqls} if joins else {})))
        msg, _ = receive(proc.stdout)
        if (msg.get("ready") != rank or msg.get("snapshot") != digest or
                msg.get("catalog") != installed):
            raise ValueError("unexpected worker readiness")
        return msg

    try:
        for command in commands:
            peers.append(subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE))
        ready = stage(prepare)
        if generic and len({worker["worker_sha256"] for worker in ready}) != 1:
            raise ValueError("catalog exchange requires identical worker binaries")
        endpoints = [worker["endpoint"] for worker in ready]

        def connect(rank):
            proc = peers[rank]
            send(proc.stdin, dict(endpoints=endpoints))
            reply, _ = receive(proc.stdout)
            if reply != {"connected": rank}:
                raise ValueError("incomplete shuffle topology")

        stage(connect)
        for attempt, q in enumerate(work, 1):
            begin = time.monotonic()

            def execute(rank):
                proc = peers[rank]
                send(proc.stdin, dict(query=q, attempt=attempt, **({"transfer": transfer_mode} if transfer_mode else {})))
                report, _ = receive(proc.stdout)
                if report.get("attempt") != attempt:
                    raise ValueError("unexpected reducer report")
                stats = report["stats"]
                if stats["mapped"] != stats["cross"] + stats["local"]:
                    raise ValueError("inconsistent shuffle counters")
                return stats, collect(proc.stdout, attempt, MAX_EXCHANGE if generic and rank == 0 else MAX_EXCHANGE // n)

            gathered = stage(execute)
            if sum(s["mapped"] - s["received"] for s, _ in gathered) != 0:
                raise ValueError("incomplete shuffle")
            if sum(s["peer_bytes_sent"] - s["peer_bytes_received"] for s, _ in gathered) != 0:
                raise ValueError("inconsistent shuffle byte counts")
            rows = [row for _, batch in gathered for row in batch]
            details = {}
            if generic:
                if (sum(s["map_rows"] for s, _ in gathered) != gathered[0][0]["gather_rows"]
                        or any(s["gather_rows"] or batch for s, batch in gathered[1:])):
                    raise ValueError("incomplete distributed map result")
                plan = manifest["catalog"][q-1]
                details = dict(strategy=plan["strategy"])
                if "count_fallback" in gathered[0][0]:
                    details["strategy"] = ("count-threshold-gather-fallback" if gathered[0][0]["count_fallback"]
                                           else "count-threshold-top-k")
                elif gathered[0][0].get("count_threshold_inert"):
                    details["strategy"] = f"{plan['strategy']}-single-worker"
                    details["count_threshold_inert"] = gathered[0][0]["count_threshold_inert"]
                if "owned_rows" in gathered[0][0]:
                    if sum(s["shuffle_rows"] for s, _ in gathered) != sum(s["owned_rows"] for s, _ in gathered):
                        raise ValueError("incomplete group shuffle")
                    details["strategy"] = "hash-shuffle-final-top-k"
                elif gathered[0][0].get("group_shuffle_inert"):
                    details["strategy"] = f"{plan['strategy']}-single-worker"
                    details["group_shuffle_inert"] = gathered[0][0]["group_shuffle_inert"]
                if plan["strategy"] == "sharded-transfer":
                    details["transfer_mode"] = transfer_mode or plan["mode"]
            elif joins:
                for table in joins[q]["cols"]:
                    copies = n if (joins[q]["strategy"] == "broadcast" and
                                   table == joins[q]["build"]) else 1
                    expected = manifest["tables"][table]["rows"] * copies
                    receipts = sum(stats["inputs"][table]["received"] for stats, _ in gathered)
                    if expected != receipts:
                        raise ValueError("incomplete join input")
                details = dict(strategy=joins[q]["strategy"], build=joins[q]["build"])
                if joins[q]["count"]:
                    if any(len(batch) != 1 or len(batch[0]) != 1 or type(batch[0][0]) != int
                           for _, batch in gathered):
                        raise ValueError("missing local JOIN count")
                    rows = [[sum(row[0] for row in rows)]]
            else:
                rows = finalize(q, rows, manifest["scale"])
            yield dict(query=q, **details, snapshot=digest, rows=rows, seconds=time.monotonic()-begin,
                       workers=[dict(host=ready[i]["host"], rank=i, image_bytes=ready[i]["image_bytes"],
                                     reduced=len(batch), **stats)
                                for i, (stats, batch) in enumerate(gathered)])
        for proc in peers:
            send(proc.stdin, {"close": True})
        for proc in peers:
            if proc.wait(timeout=10):
                raise RuntimeError("worker shutdown failed")
    finally:
        stop()
        for proc in peers:
            proc.stdin.close()
            proc.stdout.close()
            proc.wait()


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--cluster", required=True, type=Path, help="JSON array of worker argv arrays")
    p.add_argument("--snapshot", required=True, type=Path, help="publish.py capability file")
    p.add_argument("--header", type=Path, default=Path(__file__).resolve().parents[2]/"benchmark/tpch_queries.hpp")
    p.add_argument("--timeout", type=_positive_int, default=180, help="seconds per exchange stage (positive integer)")
    g = p.add_mutually_exclusive_group(required=True)
    g.add_argument("--sql", action="append", help="one SQL file per request, or - for stdin")
    g.add_argument("--all", action="store_true")
    p.add_argument("--transfer", choices=("off","forward","both"), help="override predicate transfer for a sharded join tree")
    args = p.parse_args(argv)
    commands = _load_json_file(args.cluster, "cluster")
    try:
        _validate_cluster(commands)
    except ValueError as exc:
        print(f"coordinator: invalid cluster file: {args.cluster}: {exc}", file=sys.stderr)
        raise SystemExit(2)
    cap = _load_json_file(args.snapshot, "snapshot")
    try:
        _validate_snapshot(cap)
    except ValueError as exc:
        print(f"coordinator: invalid snapshot file: {args.snapshot}: {exc}", file=sys.stderr)
        raise SystemExit(2)
    if args.all:
        sqls = None
    else:
        sqls = []
        for f in args.sql:
            if f == "-":
                sqls.append(sys.stdin.read())
            else:
                try:
                    sqls.append(Path(f).read_text())
                except (OSError, UnicodeDecodeError) as exc:
                    print(f"coordinator: invalid sql file: {f}: {exc}", file=sys.stderr)
                    raise SystemExit(2)
    for result in run(commands, cap, args.header, sqls, args.timeout, args.transfer):
        print(json.dumps(result, allow_nan=False), flush=True)


if __name__ == "__main__":
    main()
