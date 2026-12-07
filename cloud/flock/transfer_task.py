"""Execute a pinned INT64 join tree with full-domain barriers between edges."""

import base64
from contextlib import ExitStack
import hashlib
from pathlib import Path
import struct
import subprocess
import tempfile
from time import monotonic

from join_task import execute as join
from protocol import read_native_rows, receive

WORD = struct.Struct("<q")
EXACT_LIMIT = 2048
BLOOM_BYTES = 65536


class Domain:
    """One hash contract per protocol version; all ranks can OR these bitmaps."""

    def __init__(self):
        self.keys = set()
        self.bits = None

    def positions(self, key):
        a, b = struct.unpack(
            "<QQ", hashlib.blake2b(WORD.pack(key), digest_size=16).digest()
        )
        for i in range(5):
            yield (a + i * (b | 1)) % (BLOOM_BYTES * 8)

    def add(self, key):
        if self.bits is None:
            self.keys.add(key)
            if len(self.keys) > EXACT_LIMIT:
                self.promote()
        else:
            for bit in self.positions(key):
                self.bits[bit // 8] |= 1 << (bit % 8)

    def promote(self):
        if self.bits is None:
            self.bits = bytearray(BLOOM_BYTES)
            for key in self.keys:
                self.add(key)
            self.keys.clear()

    def contains(self, key):
        if self.bits is None:
            return key in self.keys
        return all(self.bits[b // 8] & (1 << (b % 8)) for b in self.positions(key))

    def encode(self):
        bloom = self.bits is not None
        raw = self.bits if bloom else b"".join(WORD.pack(k) for k in sorted(self.keys))
        return ["bloom" if bloom else "exact", base64.b64encode(raw).decode()]

    def merge(self, part):
        kind, data = part
        raw = base64.b64decode(data, validate=True)
        if kind == "exact" and len(raw) <= 8 * EXACT_LIMIT:
            for (k,) in WORD.iter_unpack(raw):
                self.add(k)
        elif kind == "bloom" and len(raw) == BLOOM_BYTES:
            self.promote()
            self.bits = bytearray(
                (
                    int.from_bytes(self.bits, "little") | int.from_bytes(raw, "little")
                ).to_bytes(BLOOM_BYTES, "little")
            )
        else:
            raise ValueError("invalid transfer domain")


class Rows:
    """Disk-backed fixed-width projected rows, including join intermediates."""

    def __init__(self, root, columns):
        self.file = tempfile.TemporaryFile(dir=root)
        self.columns = columns
        self.record = struct.Struct("<" + "q" * len(columns))
        self.count = 0

    def append(self, row):
        self.file.write(self.record.pack(*row))
        self.count += 1

    def __iter__(self):
        self.file.seek(0)
        while data := self.file.read(self.record.size * 512):
            yield from self.record.iter_unpack(data)


def execute(exchange, attempt, q, plan, binary, root):
    reports = []

    def record(stage, counters, begin, **more):
        reports.append(
            dict(stage=stage, seconds=monotonic() - begin, **counters, **more)
        )

    with tempfile.TemporaryDirectory(dir=root) as tmp, ExitStack() as stack:

        def new(cols):
            rel = Rows(tmp, cols)
            stack.callback(rel.file.close)
            return rel

        tables = {}
        for i, sql in enumerate(plan["scans"].values(), 1):
            (Path(tmp) / f"{i}.sql").write_text(sql)
        with subprocess.Popen(
            [binary, root / "data", tmp, "--batch", str(len(plan["scans"]))],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
        ) as proc:
            try:
                if receive(proc.stdout)[0] != {"ready": 1}:
                    raise ValueError("scan worker not ready")
                for i, alias in enumerate(plan["scans"], 1):
                    rel = tables[alias] = new(
                        [(alias, c) for c in plan["columns"][alias]]
                    )
                    proc.stdin.write(f"{i}\n".encode())
                    proc.stdin.flush()
                    for row, _ in read_native_rows(proc.stdout, None):
                        rel.append(row)
                proc.stdin.close()
                if proc.wait():
                    raise ValueError("scan worker failed")
            finally:
                if proc.poll() is None:
                    proc.kill()

        edges = [(tuple(p), tuple(c)) for p, c in plan["edges"]]

        def transfer(source, target, direction):
            start = monotonic()
            src, dst = tables[source[0]], tables[target[0]]
            domain = Domain()
            pos = src.columns.index(source)
            for row in src:
                domain.add(row[pos])
            part = domain.encode()
            tag = f"{q}/{direction}/{source}/{target}"
            parts, stats = exchange.partition(
                tag,
                attempt,
                [(part, len(part[1]) + 32)],
                route="broadcast",
                one_per_source=True,
            )
            # End from every participating rank precedes the first probe.
            if len(parts) != exchange.size:
                raise ValueError("incomplete transfer domain")
            combined = Domain()
            for part in parts:
                combined.merge(part)
            keep = new(dst.columns)
            pos = dst.columns.index(target)
            for row in dst:
                if combined.contains(row[pos]):
                    keep.append(row)
            tables[target[0]] = keep
            dst.file.close()
            record(
                tag,
                stats,
                start,
                before=dst.count,
                after=keep.count,
                encoding="exact" if combined.bits is None else "bloom",
            )

        if plan["mode"] != "off":
            for p, c in reversed(edges):
                transfer(c, p, "forward")
        if plan["mode"] == "both":
            for p, c in edges:
                transfer(p, c, "reverse")

        current = tables[plan["root"]]
        measures = [tuple(key) for _, key in plan["aggregates"] if key]
        for i, (p, c) in enumerate(edges):
            start = monotonic()
            child = tables[c[0]]
            inputs = {}
            layout = []
            widths = {}
            sizes = {}
            for name, rel, key in (("probe", current, p), ("build", child, c)):
                cols = [key] + [x for x in rel.columns if x != key]
                indices = [rel.columns.index(x) for x in cols]
                inputs[name] = (rel, indices)
                widths[name] = list(range(len(cols)))
                sizes[name] = rel.count * rel.record.size
                layout.extend(cols)
            needed = set(measures) | {key for edge in edges[i + 1 :] for key in edge}
            retained = [x for x in layout if x in needed] or layout[:1]
            output = new(retained)

            def source(_, name, unlimited):
                rel, order = inputs[name]
                for row in rel:
                    yield [row[j] for j in order], rel.record.size

            spec = dict(
                build="build",
                probe="probe",
                cols=widths,
                count=False,
                strategy="shuffle",
                sizes=sizes,
                projection=[layout.index(x) for x in retained],
                ids={n: n for n in inputs},
            )
            meta = {
                n: dict(columns=dict.fromkeys(widths[n], "I"), rows=r.count)
                for n, (r, _) in inputs.items()
            }
            _, stats = join(
                exchange,
                f"{attempt}/{q}/{i}",
                spec,
                meta,
                None,
                binary,
                source,
                output.append,
            )
            record(f"join/{i}", stats, start, output_rows=output.count)
            current.file.close()
            child.file.close()
            current = output

        offsets = [
            current.columns.index(tuple(k)) if k else None
            for _, k in plan["aggregates"]
        ]
        sums = [0] * len(offsets)
        for row in current:
            for i, col in enumerate(offsets):
                sums[i] += 1 if col is None else row[col]
        start = monotonic()
        partial = [current.count, *sums]
        parts, stats = exchange.partition(
            f"{q}/final",
            attempt,
            [(partial, 32 * len(partial))],
            route="gather",
            one_per_source=True,
        )
        record("gather", stats, start)
        result = []
        if exchange.rank == 0:
            if len(parts) != exchange.size:
                raise ValueError("missing aggregate state")
            count, *values = map(sum, zip(*parts, strict=True))
            if any(not -(1 << 63) <= v < 1 << 63 for v in values):
                raise OverflowError("INT64 aggregate overflow")
            result = [
                [
                    None if kind == "sum" and count == 0 else v
                    for (kind, _), v in zip(plan["aggregates"], values)
                ]
            ]
        totals = {
            k: sum(r[k] for r in reports)
            for k in (
                "mapped",
                "cross",
                "local",
                "received",
                "peer_bytes_sent",
                "peer_bytes_received",
            )
        }
        return result, dict(totals, map_rows=1, gather_rows=len(parts), stages=reports)
