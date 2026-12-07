"""Certify grouped COUNT Top K from bounded prefixes or retained native cursors."""

import json
import subprocess
from contextlib import contextmanager
from time import monotonic

from protocol import read_native_rows, receive


PREFIX_SIZE = 32


@contextmanager
def native_process(command):
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.kill()


class LocalCounts:
    """Try a bounded SQL Top N first. Open the retained cursor once, on demand."""
    def __init__(self, stack, binary, db, sql, limit, probe):
        self.stack, self.binary, self.db, self.sql = stack, binary, db, sql
        self.limit = limit
        self.cursor = None
        self.reason = None
        self.known = {}
        self.complete = False
        self.last_count = 0
        if not probe:
            self.kth = self.expand("retained")
            return

        (sql.parent / "1.sql").write_text(sql.read_text() + f" ORDER BY 2 DESC LIMIT {PREFIX_SIZE}")
        size = 0
        with native_process([binary, db, sql.parent, "--batch", "1"]) as proc:
            if receive(proc.stdout)[0] != {"ready": 1}:
                raise ValueError("count prefix failed to start")
            proc.stdin.write(b"1\n")
            proc.stdin.close()
            n = 0
            for (key, count), _ in read_native_rows(proc.stdout, None):
                token = json.dumps(key, ensure_ascii=False)
                n += 1
                if (n > PREFIX_SIZE or type(count) is not int or count < 1
                        or (n > 1 and count > self.last_count) or token in self.known):
                    raise ValueError("invalid count prefix")
                self.last_count = count
                size += len(token.encode())
                if size <= 64 << 10:
                    self.known[token] = count
            if proc.wait():
                raise ValueError("count prefix failed")
        self.complete = n < PREFIX_SIZE
        if size > 64 << 10:
            self.kth = self.expand("prefix-bytes")
        elif not self.complete and limit > PREFIX_SIZE:
            self.kth = self.expand("kth")
        else:
            self.kth = list(self.known.values())[limit - 1] if n >= limit else 0

    def expand(self, reason):
        self.reason = reason
        self.cursor = self.stack.enter_context(native_process(
            [self.binary, "--threshold-count", self.db, self.sql, str(self.limit)]))
        return receive(self.cursor.stdout)[0]

    def cursor_offer(self, cutoff):
        self.cursor.stdin.write(f"{cutoff}\n".encode())
        self.cursor.stdin.flush()
        return receive(self.cursor.stdout)[0]

    def offer(self, cutoff):
        if self.cursor is None:
            # Equality at the boundary can hide another qualifying tied key.
            if self.complete or self.last_count < cutoff:
                return [(k, v) for k, v in self.known.items() if v >= cutoff]
            self.expand("boundary")
        return self.cursor_offer(cutoff)

    def open_for_decision(self, cutoff, reason):
        if self.cursor is None:
            self.expand(reason)
            self.cursor_offer(cutoff)

    def exact(self, keys, offered, cutoff):
        counts = {**self.known, **offered}
        missing = [k for k in keys if k not in counts]
        if self.cursor is None and (not missing or self.complete):
            return [counts.get(k, 0) for k in keys]
        self.open_for_decision(cutoff, "missing-count")
        self.cursor.stdin.write(f"find {len(missing)}\n".encode())
        for token in missing:
            self.cursor.stdin.write(token.encode() + b"\n")
        self.cursor.stdin.close()
        values, _ = receive(self.cursor.stdout)
        if (len(values) != len(missing) or any(type(n) is not int or n < 0 for n in values)
                or self.cursor.stdout.read(1) or self.cursor.wait()):
            raise ValueError("invalid exact count lookup")
        counts.update(zip(missing, values))
        return [counts[k] for k in keys]


def accumulate(stats, phase):
    for key in ("mapped", "cross", "local", "received", "peer_bytes_sent", "peer_bytes_received"):
        stats[key] = stats.get(key, 0) + phase[key]


def threshold_top_k(exchange, counts, attempt, q, limit, start):
    stats = {}

    def collective(value, route):
        # One validated contribution per source, including empty ranks.
        rows, phase = exchange.partition(q, attempt, [([value], len(json.dumps(value)) + 2)],
                                         route=route, one_per_source=True)
        accumulate(stats, phase)
        return [v for v, in rows]

    kth = counts.kth
    stats["local_top_k_seconds"] = monotonic() - start
    bounds = collective(kth, "broadcast")
    if any(type(v) is not int or v < 0 for v in bounds):
        raise ValueError("invalid local count bound")
    cutoff = max(1, (max(bounds) + exchange.size - 1) // exchange.size)
    sample = counts.offer(cutoff)
    local = dict(sample or [])
    tokens = list(local) if sample is not None else None
    if len(json.dumps(tokens)) > 64 << 10:
        tokens = None
    offers = collective(tokens, "broadcast")
    stats.update(count_cutoff=cutoff, local_kth=kth, local_candidates=len(local))
    if any(keys is None for keys in offers):
        keys = None
    else:
        # Identical order on all ranks permits returning only numeric counts.
        keys = sorted({key for offer in offers for key in offer})
    if keys is None or len(keys) > 2048:
        counts.open_for_decision(cutoff, "gather")
        counts.cursor.stdin.write(b"all\n")
        counts.cursor.stdin.close()
        stats["count_expansion"] = counts.reason
        stats["count_fallback"] = True
        return None, stats

    lookup_keys = sum(key not in local for key in keys)
    gathered = collective(counts.exact(keys, local, cutoff), "gather")
    result = []
    if exchange.rank == 0:
        if any(len(row) != len(keys) for row in gathered):
            raise ValueError("incomplete count vectors")
        totals = [sum(col) for col in zip(*gathered)]
        if any(n > (1 << 63) - 1 for n in totals):
            raise OverflowError("grouped count exceeds INT64")
        winners = sorted(range(len(keys)), key=totals.__getitem__, reverse=True)[:limit]
        result = [[json.loads(keys[i]), totals[i]] for i in winners]
    stats.update(count_fallback=False, candidate_keys=len(keys), lookup_keys=lookup_keys,
                 count_expansion=counts.reason,
                 map_rows=len(keys), gather_rows=len(keys)*len(gathered),
                 threshold_seconds=monotonic()-start)
    return result, stats
