"""Compare the native IPC modes against the same immutable table."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def check(root, importer, worker):
    source = root / "input"
    plans = root / "plans"
    source.mkdir()
    plans.mkdir()
    (source / "schema.txt").write_text("t 257 id I memo S\n")
    normal = 'あ"\\' * 200
    (source / "t.tbl").write_text("".join(
        f"{i}|{normal if i < 256 else 'x' * 32760}\n" for i in range(257)))
    image = root / "image"
    env = dict(os.environ, TINYLAMB_LOG_SEGMENT_BYTES="262144")
    subprocess.run([importer, source, image], env=env, check=True)
    sql = ["SELECT id FROM t ORDER BY id", "SELECT id FROM t WHERE id < 0",
           "SELECT memo FROM t ORDER BY id",
           "SELECT memo, memo, memo FROM t WHERE id = 256"]
    for i in range(22):
        (plans / f"{i+1}.sql").write_text(sql[i % len(sql)])

    def frames(*args):
        output = subprocess.check_output([worker, image / "data", plans, *args],
                                         input=b"1\n2\n3\n4\n", env=env)
        ready, *lines = output.splitlines(keepends=True)
        assert json.loads(ready) == {"ready": 1}
        return lines

    legacy = frames()
    decoded = []
    counts = []
    for line in frames("--batch"):
        msg = json.loads(line)
        if "rows" in msg:
            assert len(line) <= 65536
            assert 1 <= len(msg["rows"]) == len(msg["sizes"]) <= 128
            decoded.extend(({"row": row}, size) for row, size in zip(msg["rows"], msg["sizes"]))
            counts.append(len(msg["rows"]))
        else:
            if "row" in msg:
                assert len(line) > 65536
            decoded.append((msg, len(line)))

    assert decoded == [(json.loads(line), len(line)) for line in legacy]
    assert [m["end"] for m, _ in decoded if "end" in m] == [257, 0, 257, 1]
    assert counts[:3] == [128, 128, 1] and 1 < counts[3] < 128
    assert max(size for _, size in decoded) > 65536


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        check(Path(directory), *sys.argv[1:])
