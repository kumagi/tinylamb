"""Fixed-parameter TPC-H fragment catalog and algebra of the exchanged states."""
from dataclasses import dataclass
from json.encoder import encode_basestring
from pathlib import Path
import hashlib
import json
import math
import re


# The driving input is disjoint on these integer keys. Other references,
# including correlated subqueries, can read complete replicated relations.
SHARD_KEY = {"part": "p_partkey", "supplier": "s_suppkey", "customer": "c_custkey",
             "orders": "o_orderkey", "lineitem": "l_orderkey", "partsupp": "ps_suppkey"}


@dataclass(frozen=True)
class Plan:
    # None: each final group belongs to just one mapper. Otherwise the first
    # 'keys' cells identify a group; the remaining cells are additive states.
    keys: int | None
    order: tuple = ()  # one-based ordinals, negative for descending
    limit: int | None = None


PLANS = {
    1: Plan(2, (1, 2)), 2: Plan(None, (-1, 3, 2, 4), 100),
    3: Plan(None, (-2, 3), 10), 4: Plan(1, (1,)), 5: Plan(1, (-2,)),
    6: Plan(0), 7: Plan(3, (1, 2, 3)), 8: Plan(1, (1,)),
    9: Plan(2, (1, -2)), 10: Plan(None, (-3,), 20), 11: Plan(1, (-2,)),
    12: Plan(1, (1,)), 13: Plan(1, (-2, -1)), 14: Plan(0),
    15: Plan(4, (1,)), 16: Plan(3, (-4, 1, 2, 3)), 17: Plan(0),
    18: Plan(None, (-5, 4), 100), 19: Plan(0), 20: Plan(None, (1,)),
    21: Plan(1, (-2, 1), 100), 22: Plan(1, (1,)),
}


def queries(header, scale):
    if not math.isfinite(scale) or scale <= 0:
        raise ValueError("invalid scale")
    texts = re.findall(r'R"sql\((.*?)\)sql"', Path(header).read_text(), re.S)
    if len(texts) != 22:
        raise ValueError("unexpected TPC-H catalog")
    texts[10] = texts[10].replace("0.0001000000", format(0.0001 / scale, ".17g"))
    return dict(enumerate(texts, 1))


def replace(sql, old, new):
    if old not in sql:
        raise ValueError(f"fragment catalog out of sync at {old!r}")
    return sql.replace(old, new, 1)


def fragments(original):
    # Replacements target a specific relation occurrence in a trusted template.
    # In particular Q17 and Q22 keep the scalar subquery on the full relation.
    driving = {
        1: "FROM lineitem", 2: "FROM part,", 3: "orders, lineitem",
        4: "FROM orders", 5: "orders, lineitem", 6: "FROM lineitem",
        7: "supplier, lineitem", 8: "supplier, lineitem", 9: "supplier, lineitem",
        10: "FROM customer", 11: "FROM partsupp", 12: "orders, lineitem",
        13: "FROM customer", 14: "FROM lineitem", 16: "FROM partsupp",
        17: "FROM lineitem", 18: "customer, orders", 19: "FROM lineitem",
        20: "FROM supplier", 21: "supplier, lineitem l1", 22: "FROM customer",
    }
    out = {}
    for q, sql in original.items():
        if q == 15:
            out[q] = """SELECT s_suppkey,s_name,s_address,s_phone,
                SUM(l_extendedprice*(1-l_discount)) FROM flock_lineitem,supplier
                WHERE s_suppkey=l_suppkey AND l_shipdate>=DATE '1997-05-01'
                AND l_shipdate<DATE '1997-08-01'
                GROUP BY s_suppkey,s_name,s_address,s_phone"""
            continue
        clause = driving[q]
        table = re.findall(r'\b(?:part|partsupp|supplier|lineitem|orders|customer)\b', clause)[-1]
        sql = replace(sql, clause, re.sub(r'\b'+table+r'\b', 'flock_'+table, clause))
        if q == 1:
            sql = replace(sql, "avg(l_quantity) AS avg_qty, avg(l_extendedprice) AS avg_price,",
                          "")
            sql = replace(sql, "avg(l_discount)", "sum(l_discount)")
        elif q == 8:
            sql = replace(sql, "/ sum(volume)", ", sum(volume)")
        elif q == 11:
            sql = sql[:sql.index("HAVING")]
        elif q == 14:
            sql = replace(sql, "100.00 *", "")
            sql = replace(sql, "/ sum(l_extendedprice", ", sum(l_extendedprice")
        elif q == 17:
            sql = replace(sql, " / 7.0", "")
        elif q == 21:
            sql = replace(sql, " LIMIT 100", "")
        out[q] = sql
    return out


def encode_shuffle_key(key):
    """Compact UTF-8 JSON, byte-identical to the generic encoder on every path."""
    if len(key) == 1 and type(key[0]) is int:
        return f"[{key[0]}]".encode("ascii")
    if (len(key) == 3 and type(key[0]) is str and type(key[1]) is str
            and type(key[2]) is int):
        first, second, number = key
        return f"[{encode_basestring(first)},{encode_basestring(second)},{number}]".encode("utf-8")
    return json.dumps(key, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def owner(key, count):
    raw = encode_shuffle_key(key)
    return int.from_bytes(hashlib.sha256(raw).digest()[:8], "big") % count


def combine(q, rows):
    keys = PLANS[q].keys
    if keys is None:
        return rows
    groups = {}
    for row in rows:
        key = tuple(row[:keys])
        values = row[keys:]
        if key not in groups:
            groups[key] = values.copy()
        else:
            state = groups[key]
            if len(state) != len(values):
                raise ValueError("incompatible partial states")
            for i, v in enumerate(values):
                if v is not None:
                    state[i] = v if state[i] is None else state[i] + v
    return [list(key) + values for key, values in groups.items()]


def finalize(q, rows, scale):
    if q == 1:  # TPC-H quantity, price and discount are non-null.
        rows = [r[:6] + [r[2]/r[7], r[3]/r[7], r[6]/r[7], r[7]] for r in rows]
    elif q in (8, 14):
        factor = 100 if q == 14 else 1
        rows = [r[:-2] + [None if r[-2] is None or not r[-1] else
                           factor*r[-2]/r[-1]] for r in rows]
    elif q == 11:
        threshold = math.fsum(r[1] for r in rows) * (0.0001 / scale)
        rows = [r for r in rows if r[1] > threshold]
    elif q == 15 and rows:
        highest = max(r[-1] for r in rows)
        rows = [r for r in rows if r[-1] == highest]
    elif q == 17:
        rows = [[None if r[0] is None else r[0]/7.0] for r in rows]
    for column in reversed(PLANS[q].order):
        rows.sort(key=lambda r: r[abs(column)-1], reverse=column < 0)
    return rows[:PLANS[q].limit]
