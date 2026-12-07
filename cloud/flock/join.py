"""Plan the supported two-relation INNER JOIN over disjoint snapshot shards."""
import hashlib
import json
import re

IDENT = r"[a-z_][a-z0-9_]*"
COLUMN = rf"{IDENT}\s*\.\s*{IDENT}"
JOIN = re.compile(
    rf"\s*select\s+(count\s*\(\s*\*\s*\)|\*|{COLUMN}(?:\s*,\s*{COLUMN})*)"
    rf"\s+from\s+({IDENT})\s+(?:inner\s+)?join\s+({IDENT})\s+on\s+"
    rf"({COLUMN})\s*=\s*({COLUMN})\s*;?\s*", re.ASCII | re.IGNORECASE)
BROADCAST_BUILD_BYTES = 16 << 20


def plan(sql, tables, peers):
    match = JOIN.fullmatch(sql)
    if not match:
        raise ValueError("expected a two-table equality join with COUNT(*), * or qualified columns")
    select, left, right, a, b = (v.lower() for v in match.groups())
    if left == right or any(t not in tables for t in (left, right)):
        raise ValueError("join requires two distinct sharded tables")
    count = select.startswith("count") and "(" in select

    def column(s):
        t, c = (name.strip() for name in s.split("."))
        if t not in (left, right) or c not in tables[t]["columns"]:
            raise ValueError("unknown join column")
        return t, c

    keys = dict(map(column, (a, b)))
    if set(keys) != {left, right}:
        raise ValueError("expected a join key from each table")
    types = {tables[t]["columns"][k] for t, k in keys.items()}
    if len(types) != 1 or not types <= {"I", "S"}:
        raise ValueError("join keys must both be INT64 or both be text")
    outputs = []
    if select == "*":
        outputs = [(t, c) for t in (left, right) for c in tables[t]["columns"]]
    elif not count:
        outputs = [column(s) for s in select.split(",")]
    cols = {t: list(dict.fromkeys([keys[t]] + [c for rel, c in outputs if rel == t]))
            for t in (left, right)}
    if any(tables[t]["columns"][c] not in ("I", "S") for t in cols for c in cols[t]):
        raise ValueError("projected join columns must be INT64 or text")
    sizes = {t: sum(tables[t]["column_bytes"][c] for c in cols[t]) for t in cols}
    build = min(cols, key=sizes.get)
    # Estimate remote traffic under uniform key ownership. Bound replicated
    # hash-table overhead separately, even for narrow duplicate keys.
    broadcast = (sizes[build] + 32 * tables[build]["rows"] <= BROADCAST_BUILD_BYTES
                 and sizes[build] * peers < sum(sizes.values()))
    probe = right if build == left else left
    layout = [(t, c) for t in (probe, build) for c in cols[t]]
    return dict(cols=cols, build=build, probe=probe, strategy="broadcast" if broadcast else "shuffle",
                sizes=sizes, count=count, projection=[layout.index(col) for col in outputs])


def install(sqls, manifest):
    if not sqls or len(sqls) > 2048:
        raise ValueError("submit 1..2048 explicit join queries")
    plans, fragments = {}, {}
    for q, sql in enumerate(sqls, 1):
        spec = plan(sql, manifest["tables"], len(manifest["images"]))
        ids = {}
        for t, cols in spec["cols"].items():
            ids[t] = len(fragments) + 1
            fields = ", ".join(f"`{c}`" for c in cols)
            fragments[ids[t]] = f"SELECT {fields} FROM `{t}`"
        spec["ids"] = ids
        plans[q] = spec
    return plans, fragments


def catalog_id(plans):
    # A mismatch in projection order or routing is as important as a
    # mismatch in scan SQL. Include ordered input phases in the contract.
    data = json.dumps(["join-v2", plans], separators=(",", ":")).encode()
    return hashlib.sha256(data).hexdigest()
