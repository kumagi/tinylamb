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

    # Non-22 fragment directories work in both non---batch and --batch forms.
    small = root / "small_plans"
    small.mkdir()
    (small / "1.sql").write_text("SELECT id FROM t WHERE id = 0")
    (small / "2.sql").write_text("SELECT id FROM t WHERE id = 1")
    out_auto = subprocess.check_output([worker, image / "data", small],
                                       input=b"1\n2\n", env=env).splitlines()
    assert [json.loads(line) for line in out_auto] == [
        {"ready": 1}, {"row": [0]}, {"end": 1}, {"row": [1]}, {"end": 1},
    ]
    out_batch_auto = subprocess.check_output([worker, image / "data", small, "--batch"],
                                             input=b"1\n2\n", env=env).splitlines()
    assert json.loads(out_batch_auto[0]) == {"ready": 1}
    assert [json.loads(line)["end"] for line in out_batch_auto[1:] if "end" in json.loads(line)] == [1, 1]

    # Non---batch form also accepts an explicit FRAGMENT_COUNT.
    out_explicit = subprocess.check_output([worker, image / "data", small, "1"],
                                           input=b"1\n", env=env).splitlines()
    assert [json.loads(line) for line in out_explicit] == [
        {"ready": 1}, {"row": [0]}, {"end": 1},
    ]
    rejected = subprocess.run([worker, image / "data", small, "1"],
                              input=b"2\n", env=env, capture_output=True)
    assert rejected.returncode != 0

    # A gap in fragment numbering is still rejected.
    gapped = root / "gapped_plans"
    gapped.mkdir()
    (gapped / "1.sql").write_text("SELECT id FROM t WHERE id = 0")
    (gapped / "3.sql").write_text("SELECT id FROM t WHERE id = 1")
    failed = subprocess.run([worker, image / "data", gapped],
                            input=b"1\n", env=env, capture_output=True)
    assert failed.returncode != 0


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        check(Path(directory), *sys.argv[1:])
