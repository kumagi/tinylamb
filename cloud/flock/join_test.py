"""End-to-end sharded snapshots, worker TLS exchange and native joins."""
import argparse
from collections import Counter
import functools
import hashlib
import http.server
import json
import os
from pathlib import Path
import ssl
import subprocess
import struct
import sys
import tempfile
import threading

from coordinator import run
from join_task import batch_payload
from snapshot import build

HERE = Path(__file__).resolve().parent


def check_pipe(worker):
    def end(n):
        return struct.pack("<IQ", 0, n)

    # More than a pipe buffer of output while the probe is still arriving.
    text = 'a"雪' * 40
    build = batch_payload("IS", [[-42, text]] * 20) + end(20)
    probe = batch_payload("I", [[-42]] * 128)
    args = [worker, "--join", "IS", "I", "2,0,2", "1048576"]
    valid = build + probe * 2 + end(256)
    output = subprocess.check_output(args, input=valid, timeout=10)
    frames = list(map(json.loads, output.splitlines()))
    assert frames[-1]["end"] == 5120
    assert all(row == [text, -42, text] for f in frames[:-1] for row in f["rows"])
    for invalid in (valid[:-1], valid + b"x", build + probe + end(127),
                    build[:-1], struct.pack("<I", 129), end(0) + probe):
        result = subprocess.run(args, input=invalid, capture_output=True, timeout=10)
        assert result.returncode != 0
        assert all("end" not in json.loads(line) for line in result.stdout.splitlines())


def check(root, importer, worker):
    # Both inputs have duplicates and unmatched keys. Empty, escaped and
    # Unicode payloads exercise the shuffle -> native input round trip.
    data = {"a": [(i % 5, f'a"{i}雪') for i in range(25)],
            "b": [((i+2) % 5, (f'a"{i}雪' if i % 3 == 0 else f'b\\{i}雪')) for i in range(25)],
            "tiny": [(2, ""), (2, "x"), (-7, "unmatched")], "vacant": []}
    for t in ("a", "b"):
        data[t] = [(k, text + "雪" * 384) for k, text in data[t]]
    schema = []
    for name, rows in data.items():
        schema.append(f"{name} {len(rows)} k I v S")
        (root/(name+".tbl")).write_text("".join(f"{k}|{v}\n" for k,v in rows))
    (root/"schema.txt").write_text("\n".join(schema)+"\n")
    images = root/"images"
    build(argparse.Namespace(input=root, output=images, workers=2, jobs=2,
                             binary=importer, shards_only=True))
    manifest = (images/"manifest.json").read_text()
    pem, key = root/"ca.pem", root/"key.pem"
    subprocess.run(["openssl","req","-x509","-newkey","ec","-pkeyopt","ec_paramgen_curve:P-256",
                    "-nodes","-days","1","-subj","/CN=localhost","-addext","subjectAltName=IP:127.0.0.1",
                    "-out",pem,"-keyout",key], check=True, capture_output=True)
    handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=images)
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(pem,key)
        server.socket = ctx.wrap_socket(server.socket, server_side=True)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        cap = dict(manifest=manifest, snapshot=hashlib.sha256(manifest.encode()).hexdigest(),
                   urls=[f"https://127.0.0.1:{server.server_port}/rank-{i}.tar" for i in range(2)])
        node = [sys.executable,str(HERE/"node.py"),"--header","unused","--binary",worker,
                "--ca",pem,"--peer-host","127.0.0.1"]
        try:
            work = ["SELECT a.v,b.v FROM a JOIN b ON b.k = a.k",
                    "SELECT tiny.v,a.v FROM tiny INNER JOIN a ON tiny.k = a.k",
                    "SELECT COUNT(*) FROM a JOIN tiny ON a.k = tiny.k",
                    "SELECT COUNT(*) FROM vacant JOIN a ON a.k = vacant.k",
                    "SELECT * FROM a JOIN b ON a.v = b.v",
                    "SELECT a.v FROM a JOIN b ON a.k = b.k"]
            results = list(run([node,node],cap,None,work,20))
        finally:
            server.shutdown()
    assert [r["strategy"] for r in results[:4]] == ["shuffle","broadcast","broadcast","broadcast"]
    def pairs(left,right):
        return Counter((v,w) for k,v in data[left] for j,w in data[right] if k==j)
    for r,left,right in zip(results,["a","tiny"],["b","a"]):
        assert Counter(map(tuple,r["rows"])) == pairs(left,right)
        assert sum(w["cross"] for w in r["workers"]) > 0
    assert Counter(map(tuple, results[4]["rows"])) == Counter(
        (k, v, j, w) for k, v in data["a"] for j, w in data["b"] if v == w)
    assert results[5]["strategy"] == "broadcast"
    assert Counter(row[0] for row in results[5]["rows"]) == Counter(
        v for k, v in data["a"] for j, w in data["b"] if k == j)
    assert all(w["spill_bytes"] > 0 for w in results[0]["workers"])
    assert results[2]["rows"] == [[10]] and results[3]["rows"] == [[0]]


if __name__ == "__main__":
    check_pipe(sys.argv[2])
    os.environ["TINYLAMB_ALWAYS_SPILL"] = "1"
    with tempfile.TemporaryDirectory() as temp:
        check(Path(temp), *sys.argv[1:])
