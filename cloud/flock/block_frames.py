"""Binary frames for a stream of native catalog RowBlocks over peer TLS."""
import struct

from protocol import MAX_FRAME

HEADER = struct.Struct("!4sIIQI")
LENGTH = struct.Struct("!I")
MAGIC = b"TLB1"
MAX_BLOCK = 4 << 20


def send_blocks(stream, tag, blocks):
    if not 0 < len(blocks) <= 128:
        raise ValueError("invalid native block count")
    size = sum(LENGTH.size + len(block) for block in blocks)
    if size > MAX_FRAME:
        if len(blocks) < 2:
            raise ValueError("oversized native block batch")
        mid = len(blocks) // 2
        return send_blocks(stream, tag, blocks[:mid]) + send_blocks(stream, tag, blocks[mid:])
    payload = bytearray()
    for block in blocks:
        if not 8 <= len(block) <= MAX_BLOCK:
            raise ValueError("invalid native block size")
        payload.extend(LENGTH.pack(len(block)))
        payload.extend(block)
    stream.write(HEADER.pack(MAGIC, tag["query"], tag["attempt"], len(blocks), len(payload)))
    stream.write(payload)
    stream.flush()
    return HEADER.size + len(payload)


def send_end(stream, message):
    stream.write(HEADER.pack(MAGIC, message["query"], message["attempt"], message["end"], 0))
    stream.flush()
    return HEADER.size


def receive_blocks(stream):
    header = stream.read(HEADER.size)
    if len(header) != HEADER.size:
        raise ValueError("truncated native block header")
    magic, query, attempt, count, size = HEADER.unpack(header)
    if magic != MAGIC or size > MAX_FRAME:
        raise ValueError("invalid native block header")
    tag = dict(query=query, attempt=attempt)
    if not size:
        return dict(**tag, end=count), HEADER.size
    if not 0 < count <= 128:
        raise ValueError("invalid native block count")
    payload = memoryview(stream.read(size))
    if len(payload) != size:
        raise ValueError("truncated native block batch")
    blocks = []
    pos = 0
    for _ in range(count):
        if pos + LENGTH.size > size:
            raise ValueError("missing native block length")
        (length,) = LENGTH.unpack_from(payload, pos)
        pos += LENGTH.size
        if not 8 <= length <= MAX_BLOCK or pos + length > size:
            raise ValueError("invalid native block boundary")
        blocks.append(payload[pos:pos + length])
        pos += length
    if pos != size:
        raise ValueError("trailing bytes in native block batch")
    return dict(**tag, rows=blocks), HEADER.size + size
