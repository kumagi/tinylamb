"""Bind scan predicates and join keys for catalog Gather and sharded joins."""

import re
from datetime import date
from typing import Callable, NamedTuple

from sqlglot import exp, parse_one

from exchange_plan import conjuncts


LOCAL_PREDICATE_NODES = (
    exp.Paren, exp.Column, exp.Identifier, exp.Literal, exp.Null, exp.Boolean,
    exp.And, exp.Or, exp.Not, exp.EQ, exp.NEQ, exp.LT, exp.LTE, exp.GT, exp.GTE,
    exp.Is, exp.Like, exp.In, exp.Neg, exp.Between, exp.Add, exp.Sub,
)


def row_predicate(term):
    return all(isinstance(node, LOCAL_PREDICATE_NODES) for node in term.walk())


def literal_date(node):
    # A validated literal DATE cast can be evaluated before a join even if
    # the join would otherwise discard every row that reaches the cast.
    if (type(node) is not exp.Cast or not node.to.is_type("date")
            or not isinstance(node.this, exp.Literal) or not node.this.is_string
            or any(v and k not in ("this", "to") for k, v in node.args.items())
            or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", node.this.this)):
        return False
    try:
        date.fromisoformat(node.this.this)
    except ValueError:
        return False
    return True


def lookup_predicate(term):
    return all(isinstance(n, LOCAL_PREDICATE_NODES) or literal_date(n)
               for n in term.walk(prune=lambda n: isinstance(n, exp.Cast)))


def required_when_true(term, bind):
    """Relations whose NULL extension makes this condition unable to pass WHERE."""
    term = term.unnest()
    if isinstance(term, (exp.And, exp.Or)):
        left = required_when_true(term.this, bind)
        right = required_when_true(term.expression, bind)
        return left | right if isinstance(term, exp.And) else left & right
    if isinstance(term, exp.Not) and isinstance(term.this, exp.Is) and isinstance(term.this.expression, exp.Null):
        operands = [term.this.this]
    elif isinstance(term, (exp.EQ, exp.NEQ, exp.GT, exp.GTE, exp.LT, exp.LTE, exp.Like)):
        operands = [term.this, term.expression]
    elif isinstance(term, (exp.Between, exp.In)):
        operands = [term.this]
    else:
        return set()
    return {key[0] for operand in operands if (key := bind(operand))}


class JoinGraph(NamedTuple):
    tables: dict
    local: dict[str, list[str]]
    edges: list
    bind: Callable


def relations(tree, schemas, *, filter_only=False):
    if (
        not isinstance(tree, exp.Select)
        or (not filter_only and len(list(tree.find_all(exp.Select))) != 1)
        or (not filter_only and tree.args.get("with_"))
        or tree.args.get("laterals")
        or tree.args.get("match")
    ):
        return None
    joins = tree.args.get("joins") or []
    if not joins or not tree.args.get("from_"):
        return None
    refs = [tree.args["from_"].this, *(j.this for j in joins)]
    if any(
        not isinstance(t, exp.Table)
        or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", t.alias_or_name)
        or t.alias_column_names
        or t.catalog
        or t.db
        or t.name.lower() not in schemas
        or any(
            k not in ("this", "alias", "db", "catalog") and v for k, v in t.args.items()
        )
        for t in refs
    ):
        return None
    tables = {t.alias_or_name.lower(): schemas[t.name.lower()] for t in refs}
    inner_joins = joins
    if filter_only:
        if any(j.side not in ("", "LEFT") or j.method or j.args.get("using")
               or (j.side == "LEFT" and j.kind not in ("", "OUTER")) for j in joins):
            return None
        inner_joins = [j for j in joins if not j.side]
    required = {tree.args["from_"].this.alias_or_name.lower(),
                *(j.this.alias_or_name.lower() for j in inner_joins)}
    if len(tables) != len(refs) or any(
        j.side
        or j.method
        or j.args.get("using")
        or j.kind not in ("", "INNER", "CROSS")
        for j in inner_joins
    ):
        return None

    def bind(c):
        if not isinstance(c, exp.Column) or c.db or c.catalog:
            return None
        choices = [
            (a, n)
            for a, t in tables.items()
            for n in t["columns"]
            if n.lower() == c.name.lower() and (not c.table or c.table.lower() == a)
        ]
        return choices[0] if len(choices) == 1 else None

    where = tree.args.get("where")
    if filter_only and where:
        required.update(required_when_true(where.this, bind))
    # A rejected NULL extension makes that LEFT JOIN's ON conditions
    # necessary for every surviving row, including the preserved input.
    matched = [j for j in joins if j.this.alias_or_name.lower() in required]
    local = {a: [] for a in tables}
    edges = []
    clauses = [j.args.get("on") for j in matched]
    if tree.args.get("where"):
        clauses.append(tree.args["where"].this)
    for clause in filter(None, clauses):
        for term in conjuncts(clause):
            term = term.unnest()
            if isinstance(term, exp.EQ):
                l, r = bind(term.left), bind(term.right)
                if l and r and l[0] != r[0] and {l[0], r[0]} <= required:
                    edges.append((l, r))
                    continue
            # Re-evaluated predicates must be deterministic and row-local.
            cols = [bind(c) for c in term.find_all(exp.Column)]
            if (
                not cols
                or None in cols
                or cols[0][0] not in required
                or len({c[0] for c in cols}) != 1
                or not lookup_predicate(term)
            ):
                if filter_only:
                    continue
                return None
            local[cols[0][0]].append(term.sql("bigquery"))
    return JoinGraph(tables, local, edges, bind)


def filter_graph(scope, filter_input, schemas):
    # Derived sources participate in name binding but cannot supply an
    # independent mapper-side lookup. Require a complete explicit projection.
    bindings = dict(schemas)
    inline = {}
    for bound_alias, (ref, bound) in scope.selected_sources.items():
        if isinstance(bound, exp.Table):
            continue
        names = bound.expression.named_selects
        lookup = ref.name if isinstance(ref, exp.Table) else bound_alias
        if (not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", lookup) or lookup.lower() in schemas or not all(names) or not names or "*" in names
                or bound.outer_columns or len(names) != len(bound.expression.selects)):
            return None
        bindings[lookup.lower()] = dict(name=lookup, columns=names, derived=True, rows=0)
        if not isinstance(ref, exp.Table):
            inline[bound_alias.lower()] = lookup
    if inline:
        # Model inline views only as column providers in the join graph.
        # Their contents still run in the original reducer scope.
        filter_input = filter_input.copy()
        for clause in [filter_input.args["from_"], *filter_input.args.get("joins", [])]:
            source = clause.this
            if isinstance(source, exp.Subquery) and source.alias.lower() in inline:
                if source.alias_column_names or any(v and k not in ("this", "alias") for k, v in source.args.items()):
                    return None
                clause.set("this", exp.to_table(inline[source.alias.lower()]))
    return relations(filter_input, bindings, filter_only=True)


def replica_filter(tree, schemas, drive):
    graph = relations(tree, schemas, filter_only=True)
    return membership_filters(graph, drive) if graph else []


def membership_filters(graph, drive, *, smaller_direct=False):
    tables, local, edges, _ = graph
    directed = [pair for l, r in edges for pair in ((l, r), (r, l))]

    def membership(l, r, predicates):
        name = tables[r[0]]["name"]
        return (f"`{l[1]}` IN (SELECT `{r[1]}` FROM `{name}` AS `{r[0]}` WHERE "
                + " AND ".join("(" + term + ")" for term in predicates) + ")")

    neighbors = [(l, r) for l, r in directed if l[0] == drive and not tables[r[0]].get("derived")]
    if smaller_direct:
        neighbors = [(l, r) for l, r in neighbors if tables[r[0]]["rows"] < tables[drive]["rows"]]
    direct = [membership(l, r, local[r[0]]) for l, r in neighbors if local[r[0]]]
    if direct or smaller_direct:
        return direct
    filters = []
    limit = min(100000, tables[drive]["rows"] // 16)
    for l, r in neighbors:
        if tables[r[0]]["rows"] > limit:
            continue
        for mid, end in directed:
            if (mid[0] == r[0] and end[0] != drive and local[end[0]]
                    and not tables[end[0]].get("derived") and tables[end[0]]["rows"] <= limit):
                filters.append(membership(l, r, [membership(mid, end, local[end[0]])]))
    return filters


def sharded_plan(sql, schemas, mode):
    tree = parse_one(sql, read="bigquery")
    graph = relations(tree, schemas)
    if (
        not graph
        or mode not in ("off", "forward", "both")
        or any(
            k not in ("expressions", "from_", "joins", "where") and v
            for k, v in tree.args.items()
        )
    ):
        raise ValueError("expected scalar aggregates over a tree of inner equijoins")
    tables, local, edges, bind = graph
    root = max(tables, key=lambda a: tables[a]["rows"])
    order = []
    seen = {root}
    while len(seen) < len(tables):
        # Grow a connected left-deep plan; prefer the smaller available build.
        choices = [
            (p, c)
            for edge in edges
            for p, c in (edge, edge[::-1])
            if p[0] in seen and c[0] not in seen
        ]
        if not choices or len(edges) != len(tables) - 1:
            raise ValueError("transfer requires a connected single-key join tree")
        p, c = min(choices, key=lambda pair: tables[pair[1][0]]["rows"])
        seen.add(c[0])
        order.append([list(p), list(c)])
    columns = {a: [] for a in tables}

    def include(key):
        a, c = key
        if tables[a]["columns"][c] != "I":
            raise ValueError("sharded transfer requires signed INT64 exchange columns")
        if c not in columns[a]:
            columns[a].append(c)

    for edge in edges:
        for key in edge:
            include(key)
    aggs = []
    for item in tree.expressions:
        val = item.unalias()
        if (
            isinstance(val, exp.Count)
            and isinstance(val.this, exp.Star)
            and not val.expressions
        ):
            aggs.append(["count", None])
            continue
        zero = isinstance(val, exp.Coalesce) and [v.sql() for v in val.expressions] == [
            "0"
        ]
        val = val.this if zero else val
        key = bind(val.this) if isinstance(val, exp.Sum) else None
        if not key:
            raise ValueError(
                "expected COUNT(*), SUM(integer column), or COALESCE(SUM(...),0)"
            )
        include(key)
        aggs.append(["sum0" if zero else "sum", list(key)])
    scans = {}
    for a, t in tables.items():
        fields = ", ".join(f"`{a}`.`{c}`" for c in columns[a])
        scans[a] = f"SELECT {fields} FROM `{t['name']}` AS `{a}`"
        if local[a]:
            scans[a] += " WHERE " + " AND ".join(local[a])
    return dict(
        sql=sql,
        strategy="sharded-transfer",
        mode=mode,
        root=root,
        edges=order,
        columns=columns,
        scans=scans,
        aggregates=aggs,
    )
