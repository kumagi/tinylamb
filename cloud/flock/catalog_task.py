"""Exchange native row blocks for an installed partitioned SELECT."""

from contextlib import ExitStack, contextmanager, nullcontext
import json
import math
import base64
import os
import shutil
from pathlib import Path
import struct
import subprocess
import tempfile
from threading import Lock
from time import monotonic

from protocol import MAX_EXCHANGE, read_native_rows, receive

LENGTH = struct.Struct("<I")


def finish_environment(root, strategy, spool_bytes, rows, columns):
    # Plain TLCS can expand nullable numeric columns and string offsets. Keep
    # headroom for other queries and SQL spill on this worker's filesystem.
    controls = ("TINYLAMB_FORCE_SCHEME", "TINYLAMB_TLCS_ZSTD_LEVEL",
                "TINYLAMB_DISABLE_TLCS_COMPRESSION")
    if strategy not in ("partitioned-scan", "filtered-scan") or any(
        name in os.environ for name in controls
    ):
        return None
    try:
        free = shutil.disk_usage(root).free
    except OSError:
        return None
    estimate = spool_bytes + rows * columns * 9
    if estimate > free // 2:
        return None
    return dict(os.environ, TINYLAMB_DISABLE_TLCS_COMPRESSION="1")


@contextmanager
def gather_input(root, work, binary, direct):
    commands = []
    if direct and direct.get("kind") != "scan":
        (work / "layout").write_text(
            " ".join(map(str, [direct["width"], *direct["slots"]])) + "\n" +
            "".join(" ".join(pair) + "\n" for pair in direct["types"])
        )
        for key in ("build", "reduce"):
            (work / ("source-" + key)).write_text(direct[key])
        commands.append(["--exchange-source", root / "data", work / "layout",
                         work / "source-build", work / "source-reduce"])
    if direct:
        commands.append(["--exchange-scan", root / "data", work / "fields", work / "reduce"])
    for command in commands:
        with subprocess.Popen(
            [binary, *command],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE
        ) as consumer:
            try:
                ready = consumer.stdout.readline()
                if ready == b"1\n":
                    yield consumer.stdin, consumer
                    return
                if ready != b"0\n" or consumer.wait():
                    raise ValueError("exchange source preparation failed")
            finally:
                if consumer.poll() is None:
                    consumer.kill()
    with tempfile.TemporaryFile(dir=root) as spool:
        yield spool, None


def certified_keys(groups, limit, ranks):
    # Local kth <= global kth. Include ties at ceil(local kth / ranks).
    kth = groups[limit - 1][-1] if len(groups) >= limit else 0
    floor = (kth + ranks - 1) // ranks
    if (len(groups) < 1025 or groups[-1][-1] < floor) and all(
        key is None or isinstance(key, str) or type(key) is int and -(1 << 63) <= key < (1 << 63)
        for row in groups for key in row[:-1]
    ):
        return list({tuple(row[:-1]) for row in groups if row[-1] >= floor})
    return None


def global_max(exchange, attempt, q, stream):
    rows = [row for row, _ in read_native_rows(stream, MAX_EXCHANGE)]
    if len(rows) != 1 or len(rows[0]) != 1:
        raise ValueError("expected a single partial MAX")
    replies, stats = exchange.partition(q, attempt, [(rows[0], len(json.dumps(rows[0])))],
                                        route="broadcast", one_per_source=True)
    values = [v for v, in replies if v is not None]
    if any(type(v) not in (int, float) or not math.isfinite(v) for v in values):
        raise ValueError("invalid floating point MAX")
    literal = repr(float(max(values))) if values else "NULL"
    return f"CAST({literal} AS FLOAT64)", stats


def candidate_predicate(fields, keys):
    predicates = []
    for i, field in enumerate(fields):
        values = {key[i] for key in keys}
        terms = []
        if None in values:
            terms.append(field + " IS NULL")
            values.remove(None)
        if values:
            members = ",".join(json.dumps(v, ensure_ascii=False) for v in sorted(values))
            # Long literal lists are evaluated row by row on the mapper.
            if len(values) >= 10:
                members = f"SELECT allowed FROM UNNEST([{members}]) AS allowed"
            terms.append(f"{field} IN ({members})")
        predicates.append("(" + " OR ".join(terms) + ")" if terms else "FALSE")
    return "(" + " AND ".join(predicates) + ")"


def candidate_map(exchange, attempt, q, plan, binary, root, work):
    """Each global top-K group has a sufficiently frequent member on some rank."""
    spec = plan["count_candidates"]
    sql = spec["sql"]
    if "having_floor" in spec:
        marker = "__tlflock_local_floor__"
        if sql.count(marker) != 1:
            raise ValueError("expected a single having_floor marker in candidate SQL")
        sql = sql.replace(marker, str(spec["having_floor"] // exchange.size), 1)
    (work / "1.sql").write_text(sql)
    with subprocess.Popen([binary, root / "data", work, "--batch", "1"],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        try:
            if receive(proc.stdout)[0] != {"ready": 1}:
                raise ValueError("candidate scan failed to start")
            proc.stdin.write(b"1\n")
            proc.stdin.close()
            groups = [row for row, _ in read_native_rows(proc.stdout, MAX_EXCHANGE)]
            if proc.wait():
                raise ValueError("candidate scan failed")
        finally:
            if proc.poll() is None:
                proc.kill()
    if "having_floor" in spec:
        candidates = [row[:-1] for row in groups] if len(groups) < 1025 else None
    else:
        candidates = certified_keys(groups, spec["limit"], exchange.size)
    if len(json.dumps(candidates)) > 64 << 10:
        candidates = None
    envelope = [candidates]
    replies, stats = exchange.partition(q, attempt, [(envelope, len(json.dumps(envelope)))],
                                        route="broadcast", one_per_source=True)
    if any(keys is None for keys, in replies):
        return None, stats
    keys = {tuple(key) for reply, in replies for key in reply}
    if len(keys) > 2048:
        return None, stats
    if "map_key_slot" in spec:
        (work / "map-keys").write_text("".join(json.dumps(k, ensure_ascii=False) + "\n" for k, in keys))
        return plan["map"], stats
    fields = spec.get("keys") or [spec["key"]]
    predicate = candidate_predicate(fields, keys)
    return spec["template"].replace("__tlflock_candidate_predicate__", predicate), stats


def gather_group_winners(exchange, attempt, q, limit, result, stats, mapped, owned):
    if len(result) > limit:
        raise ValueError("group reducer exceeded its local Top K")
    start = monotonic()
    candidates, final = exchange.partition(q, attempt, (
        (row, len(json.dumps(row).encode())) for row in result
    ), route="gather")
    for key in ("mapped", "cross", "local", "received", "peer_bytes_sent", "peer_bytes_received"):
        stats[key] += final[key]
    stats.update(shuffle_rows=mapped, owned_rows=owned, map_rows=len(result),
                 gather_rows=len(candidates), top_k_seconds=monotonic()-start)
    return sorted(candidates, key=lambda row: row[1], reverse=True)[:limit], stats


def select_pair_winners(exchange, attempt, q, proc, limit):
    offer, _ = receive(proc.stdout)
    from threshold_task import accumulate

    replies, stats = exchange.partition(q, attempt, [([offer], len(json.dumps(offer)) + 2)],
                                        route="gather", one_per_source=True)
    decision = []
    if exchange.rank == 0:
        winners = None
        if all(groups is not None for groups, in replies):
            totals = {}
            for groups, in replies:
                for key, count in groups:
                    totals[key] = totals.get(key, 0) + count
            winners = sorted(totals, key=lambda key: (-totals[key], key))[:limit]
        decision.append(([winners], len(json.dumps(winners)) + 2))
    rows, phase = exchange.partition(q, attempt, decision, route="broadcast")
    accumulate(stats, phase)
    if len(rows) != 1:
        raise ValueError("missing pair winner decision")
    winners, = rows[0]
    stats["pruned"] = winners is not None
    if winners is None:
        proc.stdin.write(b"all\n")
    else:
        proc.stdin.write(b"keys\n" + b"".join(k.encode() + b"\n" for k in winners))
    proc.stdin.close()
    return stats


def execute(exchange, attempt, q, plan, binary, root):
    rows, stats = execute_plan(exchange, attempt, q, plan, binary, root)
    if "leading_constant" in plan:
        rows = [[plan["leading_constant"], *row] for row in rows]
    return rows, stats


def execute_plan(exchange, attempt, q, plan, binary, root):
    if plan["strategy"] == "sharded-transfer":
        from transfer_task import execute as execute_tree
        return execute_tree(exchange,attempt,q,plan,binary,root)
    with tempfile.TemporaryDirectory(dir=root) as tmp, ExitStack() as stack:
        work = Path(tmp)
        candidate_stats = None
        candidate_start = monotonic()
        if "count_candidates" in plan:
            mapper, candidate_stats = candidate_map(exchange, attempt, q, plan, binary, root, work)
            if mapper is None:
                plan = {**plan, **plan["candidate_fallback"]}
            else:
                plan = dict(plan, map=mapper)
            candidate_stats["pruned"] = mapper is not None
        if plan.get("owner_key"):
            key = plan["owner_key"]
            size = exchange.size
            owner = f"MOD(MOD(COALESCE({key}, 0), {size}) + {size}, {size}) = {exchange.rank}"
            plan = dict(plan, map=plan["map"].replace("__tlflock_group_owner__", owner))
        candidate_seconds = monotonic() - candidate_start
        scalar_stats = None
        for k in ("map", "reduce"):
            (work / k).write_text(plan[k])
        (work / "fields").write_text(
            "".join(" ".join(f) + "\n" for f in plan["fields"])
        )
        retained = None
        threshold_stats = {}
        if plan.get("count_threshold_limit") and exchange.count_threshold:
            from threshold_task import LocalCounts, accumulate, threshold_top_k
            start = monotonic()
            limit = plan["count_threshold_limit"]
            counts = LocalCounts(stack, binary, root / "data", work / "map", limit, plan.get("count_prefix", False))
            result, threshold_stats = threshold_top_k(exchange, counts, attempt, q, limit, start)
            retained = counts.cursor
            if result is not None:
                return result, threshold_stats
        binary_frames = exchange.binary_gather
        shuffle_limit = plan.get("group_shuffle_limit") if exchange.group_shuffle else None
        reduces = bool(shuffle_limit) or exchange.rank == 0
        sent_rows = received_rows = 0
        lock = Lock()
        prepare = monotonic()
        with gather_input(root, work, binary, plan.get("exchange_source") if reduces else None) as (spool, consumer):
            prepared = monotonic()

            def sink(batch):
                nonlocal received_rows
                for item in batch:
                    block = item if binary_frames else base64.b64decode(item[0], validate=True)
                    if shuffle_limit:
                        block = memoryview(block)[4:]
                    rows, payload = struct.unpack_from("<II", block)
                    if not 0 < rows <= 1024 or len(block) != payload + 8:
                        raise ValueError("invalid map block")
                    with lock:
                        spool.write(LENGTH.pack(len(block)))
                        spool.write(block)
                        received_rows += rows

            nonempty = plan.get("nonempty_column")
            scan = nonempty or plan["strategy"] == "partitioned-scan"
            gather_start = monotonic()
            maps = plan.get("dependent_maps") or plan.get("branch_maps")
            if maps:
                paths = []
                for i, sql in enumerate(maps):
                    path = work / f"branch-{i}.sql"
                    path.write_text(sql)
                    paths.append(path)
                if plan.get("scalar_max"):
                    (work / "peak").write_text(plan["scalar_max"])
                    command = [binary, "--dependent-map", root / "data", work / "peak", *paths, work / "threshold"]
                else:
                    command = [binary, "--map-branches", root / "data", *paths]
            elif "pair_count_slot" in plan:
                command = [binary, "--pair-winners", root / "data", work / "map", str(plan["pair_count_slot"])]
            elif (work / "map-keys").exists():
                command = [binary, "--map-selected", root / "data", work / "map", work / "map-keys",
                           str(plan["count_candidates"]["map_key_slot"])]
            else:
                command = [
                    binary,
                    "--partition-map" if shuffle_limit else "--scan-nonempty" if nonempty else "--scan" if scan else "--map",
                    root / "data",
                    work / ("fields" if scan else "map"),
                    *([str(exchange.size)] if shuffle_limit else [nonempty] if nonempty else []),
                ]
            with (nullcontext(retained) if retained else subprocess.Popen(
                command,
                stdin=subprocess.PIPE if plan.get("scalar_max") or "pair_count_slot" in plan else None,
                stdout=subprocess.PIPE,
            )) as proc:

                def blocks():
                    nonlocal sent_rows
                    while True:
                        header = proc.stdout.read(4)
                        if len(header) != 4:
                            raise ValueError(
                                f"mapper terminated before End (exit {proc.wait()})"
                            )
                        (size,) = LENGTH.unpack(header)
                        if size == 0:
                            if proc.stdout.read(1) or proc.wait():
                                raise ValueError("native mapper failed")
                            return
                        if not 8 <= size <= 4 << 20:
                            raise ValueError("invalid native block length")
                        data = proc.stdout.read(size)
                        if len(data) != size:
                            raise ValueError("truncated map block")
                        sent_rows += LENGTH.unpack_from(data, 4 if shuffle_limit else 0)[0]
                        block = data if binary_frames else [base64.b64encode(data).decode("ascii")]
                        yield block, size

                try:
                    if "pair_count_slot" in plan:
                        candidate_stats = select_pair_winners(exchange, attempt, q, proc, plan["pair_limit"])
                        candidate_seconds = monotonic() - gather_start
                    if plan.get("scalar_max"):
                        literal, scalar_stats = global_max(exchange, attempt, q, proc.stdout)
                        scalar_stats["scalar_seconds"] = monotonic() - gather_start
                        (work / "threshold").write_text(plan["scalar_threshold"].replace("tlflock_peak_value", literal))
                        proc.stdin.write(b"start\n")
                        proc.stdin.close()
                    _, stats = exchange.partition(
                        q, attempt, blocks(), route="group-blocks" if shuffle_limit else "gather", sink=sink, binary=binary_frames
                    )
                finally:
                    if proc.poll() is None:
                        proc.kill()
            gather_end = monotonic()
            if retained:
                accumulate(threshold_stats, stats)
                stats.update(threshold_stats)
            if candidate_stats is not None:
                for k in ("mapped", "cross", "local", "received", "peer_bytes_sent", "peer_bytes_received"):
                    stats[k] += candidate_stats[k]
                stats["candidate_seconds"] = candidate_seconds
                stats["candidate_pruned"] = candidate_stats["pruned"]
            if scalar_stats is not None:
                stats["scalar_seconds"] = scalar_stats["scalar_seconds"]
                for key in ("peer_bytes_sent", "peer_bytes_received"):
                    stats[key] += scalar_stats[key]
            stats["gather_seconds"] = gather_end - gather_start
            if exchange.size == 1:
                if plan.get("count_threshold_limit") and not exchange.count_threshold:
                    stats["count_threshold_inert"] = "single-worker"
                if plan.get("group_shuffle_limit") and not exchange.group_shuffle:
                    stats["group_shuffle_inert"] = "single-worker"
            result = []
            if reduces:
                spool.write(LENGTH.pack(0))
                if consumer:
                    spool.close()
                    result = [row for row, _ in read_native_rows(consumer.stdout, MAX_EXCHANGE, stats, expected_input=received_rows)]
                    if consumer.wait():
                        raise ValueError("exchange source finalizer failed")
                    stats.update(exchange_source=True, exchange_spool_bytes=0,
                                 prepare_seconds=prepared-prepare, finish_seconds=monotonic()-gather_end)
                    if shuffle_limit:
                        return gather_group_winners(exchange, attempt, q, shuffle_limit, result, stats, sent_rows, received_rows)
                    return result, dict(stats, map_rows=sent_rows, gather_rows=received_rows)
                spool_bytes = spool.tell()
                finish_env = finish_environment(
                    root, plan["strategy"], spool_bytes, received_rows, len(plan["fields"])
                )
                stats["exchange_spool_bytes"] = spool_bytes
                stats["fast_tlcs"] = (finish_env is not None or
                                      "TINYLAMB_DISABLE_TLCS_COMPRESSION" in os.environ)
                spool.seek(0)
                with subprocess.Popen(
                    [
                        binary,
                        "--finish",
                        root / "data",
                        work / "fields",
                        work / "reduce",
                    ],
                    env=finish_env,
                    stdin=spool,
                    stdout=subprocess.PIPE,
                ) as proc:
                    try:
                        result = [
                            row
                            for row, _ in read_native_rows(proc.stdout, MAX_EXCHANGE)
                        ]
                        if proc.wait():
                            raise ValueError("native finalizer failed")
                    finally:
                        if proc.poll() is None:
                            proc.kill()
                stats["finish_seconds"] = monotonic() - gather_end
            if shuffle_limit:
                return gather_group_winners(exchange, attempt, q, shuffle_limit, result, stats, sent_rows, received_rows)
            return result, dict(stats, map_rows=sent_rows, gather_rows=received_rows)
