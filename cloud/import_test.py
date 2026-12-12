"""Offline import must publish all tables together, including on parse errors."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def check(binary, root, jobs):
    source = root / "input"
    source.mkdir()
    image = root / "output"
    spec = source / "schema.txt"
    spec.write_text("empty 0 id I\nsales 2 id I amount F day D memo S\n")
    (source / "empty.tbl").touch()
    data = source / "sales.tbl"

    def invoke():
        return subprocess.run([binary, "--jobs", str(jobs), source, image], capture_output=True,
                              env=dict(os.environ, TINYLAMB_LOG_SEGMENT_BYTES="262144"))

    valid = b"1|0.25|2000-02-29| leading and trailing \n2|0|1999-01-01|\n"
    for invalid in (valid[:-1], valid.replace(b"0.25", b"1x"),
                    valid.replace(b"2000-02-29", b"2001-02-29"),
                    valid.replace(b" trailing ", b"|trailing"),
                    valid.replace(b" leading", b' "x|y"'), valid.splitlines(True)[0],
                    valid.replace(b" trailing ", b"a" * 65536)):
        data.write_bytes(invalid)
        assert invoke().returncode != 0, repr(invalid[:80])
        assert not image.exists()
        assert not (root / "output.building").exists()

    # A malformed final block must discard even the blocks already encoded.
    if jobs > 1:
        spec.write_text("sales 200001 id I amount F day D memo S\n")
        data.write_bytes(valid * 100000 + b"bad|0|1999-01-01|\n")
        assert invoke().returncode != 0
        assert not image.exists()
        assert not (root / "output.building").exists()
        spec.write_text("empty 0 id I\nsales 2 id I amount F day D memo S\n")

    data.write_bytes(valid)
    proc = invoke()
    assert proc.returncode == 0, proc.stderr
    assert (image / "data.db").is_file()
    assert len(list(image.glob("*.tlcs.*"))) >= 2
    before = {p.name: p.stat().st_mtime_ns for p in image.iterdir()}
    assert invoke().returncode != 0
    assert {p.name: p.stat().st_mtime_ns for p in image.iterdir()} == before


def check_pipe(binary, root):
    # A pipe cannot be rewound, mmap'ed, or indexed by file size. The last
    # string in a row straddles a read boundary; EOF follows a partial wave.
    source = root / "input"
    source.mkdir()
    (source / "t.tbl").symlink_to("/dev/stdin")
    row = b"123|abcdefghijklmnopqrstuvwxyz\n"
    rows = 5 * 32768 + 3
    payload = row * rows
    image = root / "image"
    for expected, data, valid in ((rows + 1, payload, False),
                                  (rows - 1, payload, False),
                                  (rows, payload[:-1], False),
                                  (rows, payload, True)):
        (source / "schema.txt").write_text(f"t {expected} id I memo S\n")
        result = subprocess.run([binary, "--jobs", "2", source, image],
                                input=data, capture_output=True, timeout=20)
        assert (result.returncode == 0) == valid, result.stderr
        assert image.exists() == valid
        assert not (root / "image.building").exists()


if __name__ == "__main__":
    for jobs in (1, 2, 16):
        with tempfile.TemporaryDirectory() as temp:
            check(sys.argv[1], Path(temp), jobs)

    if Path("/dev/stdin").exists():
        with tempfile.TemporaryDirectory() as temp:
            check_pipe(sys.argv[1], Path(temp))
