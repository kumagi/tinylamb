"""Bounded JSON frames for ordered control and shuffle streams."""
import hashlib
import json
from pathlib import Path

MAX_FRAME = 8 << 20
MAX_EXCHANGE = 64 << 20
PROTOCOL = 2


class FrameTooLarge(ValueError):
    pass


def send(stream, message):
    frame = json.dumps(message, separators=(",", ":"), allow_nan=False).encode()
    if len(frame) > MAX_FRAME:
        raise FrameTooLarge("Flock frame exceeds limit")
    stream.write(frame + b"\n")
    stream.flush()
    return len(frame) + 1


def send_rows(stream, tag, rows):
    """Split a wide batch without splitting a row across protocol frames."""
    try:
        return send(stream, dict(**tag, rows=rows))
    except FrameTooLarge:
        if len(rows) < 2:
            raise
    mid = len(rows) // 2
    return send_rows(stream, tag, rows[:mid]) + send_rows(stream, tag, rows[mid:])


def receive(stream):
    line = stream.readline(MAX_FRAME + 2)
    if not line or not line.endswith(b"\n") or len(line) > MAX_FRAME + 1:
        raise ValueError("missing, truncated or oversized Flock frame")
    return json.loads(line), len(line)


def catalog_id(sql):
    h = hashlib.sha256(Path(__file__).with_name("tpch.py").read_bytes())
    for text in sql.values():
        h.update(b"\x00")
        h.update(text.encode())
    return h.hexdigest()


def read_native_rows(stream, budget, metrics=None, *, expected_input=None):
    count = used = 0
    while True:
        frame, length = receive(stream)
        if "end" in frame:
            if type(frame["end"]) is not int or frame["end"] != count:
                raise ValueError("native task lost rows")
            if expected_input is not None and (type(frame.get("input_rows")) is not int
                                               or frame["input_rows"] != expected_input):
                raise ValueError("exchange source lost rows")
            if metrics is not None and expected_input is not None:
                if type(frame.get("input_spilled")) is not bool:
                    raise ValueError("missing exchange spill status")
                metrics["exchange_input_spilled"] = frame["input_spilled"]
            elif metrics is not None:
                spill = frame.get("spill_bytes")
                if type(spill) is not int or spill < 0:
                    raise ValueError("invalid join spill metrics")
                metrics["spill_bytes"] = spill
            return
        if "row" in frame:
            rows, sizes = [frame["row"]], [length]
        else:
            rows, sizes = frame.get("rows"), frame.get("sizes")
            if (length > 64 << 10 or not isinstance(rows, list) or not isinstance(sizes, list)
                    or not 1 <= len(rows) == len(sizes) <= 128
                    or any(type(n) is not int or n < 11 for n in sizes)):
                raise ValueError("invalid native batch")
        count += len(rows)
        used += sum(sizes)
        if budget is not None and used > budget:
            raise ValueError("map result exceeds prototype budget")
        yield from zip(rows, sizes)
