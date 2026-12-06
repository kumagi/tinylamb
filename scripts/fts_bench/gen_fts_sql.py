#!/usr/bin/env python3
"""Synthetic ingest workload for the search-index WAL A/B.

usage: gen_fts_sql.py OUT.sql ROWS ROWS_PER_COMMIT <index|noindex>
Bodies are ~200 random Japanese characters (kana + 2000 common CJK), with an
ASCII word every so often, separated by ideographic or ASCII spaces.
"""
import random
import sys

if len(sys.argv) != 5:
    sys.exit("usage: gen_fts_sql.py OUT.sql ROWS ROWS_PER_COMMIT <index|noindex>")

out = sys.argv[1]
try:
    rows = int(sys.argv[2])
    per_commit = int(sys.argv[3])
except ValueError as exc:
    sys.exit(f"gen_fts_sql.py: invalid integer argument: {exc}")
mode = sys.argv[4]

if rows < 0:
    sys.exit(f"gen_fts_sql.py: ROWS must be >= 0 (got {rows})")
if per_commit <= 0:
    sys.exit(f"gen_fts_sql.py: ROWS_PER_COMMIT must be > 0 (got {per_commit})")
if mode not in ("index", "noindex"):
    sys.exit(f"gen_fts_sql.py: mode must be 'index' or 'noindex' (got {mode!r})")
rng = random.Random(20261206)
kana = [chr(c) for c in range(0x3041, 0x3097)] + [chr(c) for c in range(0x30A1, 0x30F7)]
cjk = [chr(0x4E00 + i) for i in range(2000)]
words = ["disk", "timeout", "error", "query", "index", "tinylamb", "search"]


def body():
    parts = []
    length = 0
    while length < 200:
        r = rng.random()
        if r < 0.05:
            w = rng.choice(words)
        else:
            n = rng.randint(2, 12)
            w = "".join(rng.choice(kana) if rng.random() < 0.6 else rng.choice(cjk) for _ in range(n))
        parts.append(w)
        parts.append(rng.choice(["　", " ", ""]))
        length += len(w) + 1
    return "".join(parts)


with open(out, "w", encoding="utf-8") as f:
    f.write("BEGIN;\nCREATE TABLE docs (id INT64 PRIMARY KEY, body STRING(MAX));\n")
    if mode == "index":
        f.write("CREATE SEARCH INDEX docs_body ON docs(body);\n")
    f.write("COMMIT;\n")
    next_id = 0
    while next_id < rows:
        n = min(per_commit, rows - next_id)
        values = ", ".join(f"({next_id + i}, '{body()}')" for i in range(n))
        # The CLI otherwise runs the whole script as one transaction.
        f.write(f"BEGIN;\nINSERT INTO docs VALUES {values};\nCOMMIT;\n")
        next_id += n
