"""Feed exchange batches directly to the native build and probe pipeline."""
from concurrent.futures import ThreadPoolExecutor
import struct
import subprocess
from threading import Lock

from protocol import MAX_EXCHANGE, read_native_rows


def batch_payload(types, batch):
    payload = bytearray(struct.pack("<I", len(batch)))
    integers = struct.Struct("<" + "q" * len(types)) if "S" not in types else None
    for row in batch:
        if integers:
            payload.extend(integers.pack(*row))
        else:
            for kind, value in zip(types, row, strict=True):
                if kind == "I":
                    payload.extend(struct.pack("<q", value))
                else:
                    text = value.encode("utf-8")
                    payload.extend(struct.pack("<I", len(text)))
                    payload.extend(text)
    return payload


def execute(exchange, attempt, spec, tables, source, binary, native_rows, output_sink=None):
    build, probe = spec["build"], spec["probe"]
    types = {t: "".join(tables[t]["columns"][c] for c in spec["cols"][t]) for t in (build, probe)}
    projection = "count" if spec["count"] else ",".join(map(str, spec["projection"]))
    # Admission estimate includes decoded Value cells, the Row, position,
    # and hash-index slots. The native grant and spill limits remain binding.
    row_overhead = 96 + 32 * len(types[build])
    estimate = spec["sizes"][build] + row_overhead * tables[build]["rows"]
    if spec["strategy"] == "shuffle":
        estimate = (estimate + exchange.size - 1) // exchange.size
    args = [binary, "--join", types[build], types[probe], projection, str(estimate)]
    inputs, stats = {}, {}
    with subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as local:
        def collect():
            try:
                rows = read_native_rows(local.stdout, None if output_sink else MAX_EXCHANGE, stats)
                if output_sink is None:
                    return [row for row, _ in rows]
                for row, _ in rows:
                    output_sink(row)
                return []
            except BaseException:
                # Wake senders blocked on the input pipe if output exceeds budget.
                local.kill()
                raise

        with ThreadPoolExecutor(1) as pool:
            reader = pool.submit(collect)
            try:
                for table in (build, probe):
                    route = "hash"
                    if spec["strategy"] == "broadcast":
                        route = "broadcast" if table == build else "local"
                    lock = Lock()

                    def sink(batch):
                        data = batch_payload(types[table], batch)
                        with lock:
                            local.stdin.write(data)

                    rows = native_rows(source, spec["ids"][table], unlimited=True)
                    _, counters = exchange.partition(table, attempt, rows, route=route, sink=sink)
                    inputs[table] = counters
                    local.stdin.write(struct.pack("<IQ", 0, counters["received"]))
                    local.stdin.flush()
                local.stdin.close()
                result = reader.result()
                if local.wait() != 0:
                    raise ValueError("native join failed")
            finally:
                if local.poll() is None:
                    local.kill()
    for counters in inputs.values():
        for key, value in counters.items():
            stats[key] = stats.get(key, 0) + value
    return result, dict(stats, inputs=inputs)
