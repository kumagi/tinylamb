"""Plan dependent grouped CTEs on fact shards owned by their integer join keys."""

from sqlglot import exp
from sqlglot.optimizer.scope import traverse_scope

from exchange_plan import conjuncts


def owned_group(scope, drive, schemas, scalar=None):
    """Prove one fact FK determines one of the original GROUP BY columns."""
    stmt = scope.expression
    if (
        not isinstance(stmt, exp.Select)
        or not stmt.args.get("group")
        or any(
            v and k not in ("expressions", "from_", "joins", "where", "group", "having")
            for k, v in stmt.args.items()
        )
        or any(v and k != "expressions" for k, v in stmt.args["group"].args.items())
        or any(
            j.side
            or j.method
            or j.kind not in ("", "INNER", "CROSS")
            or j.args.get("using")
            for j in stmt.args.get("joins", [])
        )
    ):
        return None
    # Derived dimension projections can add a label (e.g. SUBSTRING) but
    # the ownership proof uses an unmodified signed integer from its star.
    sources = {}
    facts = []
    for alias, (node, source) in scope.selected_sources.items():
        if source is scalar:
            sources[alias] = {c.lower(): None for c in source.expression.named_selects}
            continue
        base = source
        extra = []
        if not isinstance(base, exp.Table):
            projection = base.expression
            if (
                not isinstance(projection, exp.Select)
                or not projection.args.get("from_")
                or any(
                    v and k not in ("expressions", "from_")
                    for k, v in projection.args.items()
                )
                or not isinstance(node.parent, exp.Subquery)
                or node.parent.alias_column_names
                or sum(
                    isinstance(e, exp.Star) and not any(e.args.values())
                    for e in projection.expressions
                )
                != 1
                or len(base.selected_sources) != 1
            ):
                return None
            base = next(iter(base.selected_sources.values()))[1]
            if not isinstance(base, exp.Table):
                return None
            extra = [
                e.alias_or_name.lower()
                for e in projection.expressions
                if not isinstance(e, exp.Star)
            ]
        schema = schemas.get(base.name.lower())
        if not schema or base.alias_column_names or base.db or base.catalog:
            return None
        cols = {
            c.lower(): schema.get("plain_numbers", {}).get(c) for c in schema["columns"]
        }
        if set(extra) & cols.keys():
            return None
        cols.update(dict.fromkeys(extra))
        sources[alias] = cols
        if base is source and base.name.lower() == drive.lower():
            facts.append((alias, base))
    if len(facts) != 1:
        return None
    fact, table = facts[0]

    def bind(col):
        if not isinstance(col, exp.Column) or col.db or col.catalog:
            return None
        matches = [
            (n, col.name.lower())
            for n, cols in sources.items()
            if (not col.table or col.table.lower() == n.lower())
            and col.name.lower() in cols
        ]
        return matches[0] if len(matches) == 1 else None

    group = stmt.args["group"].expressions
    # GROUP BY can bind a projection alias. Only direct, unambiguous input
    # keys imply that an entire output group resides on one rank.
    aliases = {e.alias.lower(): e.unalias() for e in stmt.expressions if e.alias}
    if any(
        not isinstance(c, exp.Column)
        or not bind(c)
        or (
            not c.table
            and c.name.lower() in aliases
            and bind(aliases[c.name.lower()]) != bind(c)
        )
        for c in group
    ):
        return None
    clauses = [j.args["on"] for j in stmt.args.get("joins", []) if j.args.get("on")]
    if stmt.args.get("where"):
        clauses.append(stmt.args["where"].this)
    for clause in clauses:
        for eq in conjuncts(clause):
            if not isinstance(eq, exp.EQ):
                continue
            for a, b in ((eq.this, eq.expression), (eq.expression, eq.this)):
                fk, dim = bind(a), bind(b)
                if (
                    not fk
                    or not dim
                    or fk[0] != fact
                    or dim[0] == fact
                    or any(sources[n][c] != "int" for n, c in (fk, dim))
                    or dim not in map(bind, group)
                ):
                    continue
                copy = stmt.copy()
                index = next(
                    i for i, t in enumerate(stmt.find_all(exp.Table)) if t is table
                )
                target = list(copy.find_all(exp.Table))[index]
                name = schemas[drive.lower()]["name"]
                key = next(
                    c for c in schemas[drive.lower()]["columns"] if c.lower() == fk[1]
                )
                if not target.alias:
                    target.set("alias", exp.TableAlias(this=target.this.copy()))
                target.set(
                    "this",
                    exp.to_identifier(
                        f"tlflock_owned_{len(name)}_{name}_{key}", quoted=True
                    ),
                )
                outputs = [
                    e.alias_or_name
                    for e in stmt.expressions
                    if bind(e.unalias()) == dim
                ]
                return copy, key, outputs
    return None


def double_sum(stmt, item, schemas):
    # Exchange only ordinary FLOAT64 sums. Keep exact decimal on the
    # ordinary SQL path. Require simple, unambiguous physical operands.
    op = item.unalias()
    if not isinstance(op, exp.Sum):
        return False
    terms = op.this
    args = [terms.this, terms.expression] if isinstance(terms, exp.Mul) else [terms]
    types = []
    for col in args:
        if not isinstance(col, exp.Column):
            return False
        matches = [
            schemas[t.name.lower()].get("plain_numbers", {}).get(c)
            for t in stmt.find_all(exp.Table)
            if t.name.lower() in schemas
            and (not col.table or t.alias_or_name.lower() == col.table.lower())
            for c in schemas[t.name.lower()]["columns"]
            if c.lower() == col.name.lower()
        ]
        if len(matches) != 1 or matches[0] not in ("int", "double"):
            return False
        types.append(matches[0])
    return "double" in types


def owned_aggregate(tree, drive, schemas):
    with_ = tree.args.get("with_")
    if (
        not with_
        or with_.args.get("recursive")
        or len(with_.expressions) != 3
        or any(c.alias_column_names for c in with_.expressions)
        or any(
            i.name.lower().startswith("tlflock_") for i in tree.find_all(exp.Identifier)
        )
    ):
        return None
    freq, peak, best = with_.expressions
    scopes = list(traverse_scope(tree))
    by_node = {id(s.expression): s for s in scopes}

    def users(cte):
        return [
            (s, alias, node)
            for s in scopes
            for alias, (node, source) in s.selected_sources.items()
            if getattr(source, "expression", None) is cte.this
        ]

    # Restrict the detachable subplans to deterministic, noncorrelated SPJ
    # aggregates. In particular LIMIT, windows, grouping sets and sampling
    # inside an owned aggregate cannot be evaluated independently per rank.
    allowed = set(
        "select alias identifier star from join table tablealias subquery group where having "
        "count sum max column literal substring add sub mul div paren and in eq gt gte lt lte".split()
    )
    if any(n.key not in allowed for c in (freq, peak, best) for n in c.this.walk()):
        return None
    if any(
        s.is_correlated_subquery
        for s in scopes
        if s.expression in (freq.this, peak.this, best.this)
    ):
        return None
    p = peak.this
    if (
        not isinstance(p, exp.Select)
        or not p.args.get("from_")
        or any(v and k not in ("expressions", "from_") for k, v in p.args.items())
        or len(p.expressions) != 1
    ):
        return None
    agg = p.expressions[0].unalias()
    sub = p.args["from_"].this
    if (
        not isinstance(sub, exp.Subquery)
        or not isinstance(sub.this, exp.Select)
        or sub.alias_column_names
        or not isinstance(agg, exp.Max)
        or not isinstance(agg.this, exp.Column)
        or not p.expressions[0].alias
    ):
        return None
    peak_users = users(peak)
    if len(peak_users) != 1 or peak_users[0][0].expression is not best.this:
        return None
    # No implicit uses (e.g. a SEMI JOIN excluded from selected_sources).
    for c in (freq, peak):
        if sum(
            t.name.lower() == c.alias.lower() for t in tree.find_all(exp.Table)
        ) != len(users(c)):
            return None
    if any(id(stmt) not in by_node for stmt in (freq.this, sub.this, best.this)):
        return None
    parts = [
        owned_group(
            by_node[id(stmt)],
            drive,
            schemas,
            by_node[id(peak.this)] if stmt is best.this else None,
        )
        for stmt in (freq.this, sub.this, best.this)
    ]
    if not all(parts):
        return None
    (f, fkey, fout), (m, mkey, _), (b, bkey, bout) = parts
    if mkey != bkey or len(fout) != 1 or len(bout) != 1:
        return None

    peak_inputs = [
        e
        for e in sub.this.expressions
        if e.alias_or_name.lower() == agg.this.name.lower()
    ]
    values = [e for e in best.this.expressions if e.alias_or_name != bout[0]]
    if (
        len(peak_inputs) != 1
        or not double_sum(sub.this, peak_inputs[0], schemas)
        or len(best.this.expressions) != 2
        or len(values) != 1
        or not values[0].alias
        or not double_sum(best.this, values[0], schemas)
    ):
        return None
    # DISTINCT is valid only for an IN consumer of the projected key.
    for s, alias, node in users(freq):
        stmt = s.expression
        if (
            not isinstance(stmt, exp.Select)
            or len(s.selected_sources) != 1
            or any(
                v and k not in ("expressions", "from_") for k, v in stmt.args.items()
            )
            or len(stmt.expressions) != 1
            or not isinstance(stmt.expressions[0], exp.Column)
            or stmt.expressions[0].name.lower() != fout[0].lower()
            or not isinstance(stmt.parent, exp.Subquery)
            or not isinstance(stmt.parent.parent, exp.In)
            or node.alias_column_names
        ):
            return None
    if not users(freq) or not users(best):
        return None

    # A node reading the generic map field alone can compute the scalar
    # from the complete pinned replica and still emit the same membership.
    fallback_best = b.with_(peak.alias_or_name, as_=p.copy())
    local_peak = p.copy()
    local_peak.args["from_"].this.set("this", m)
    param = "tlflock_peak_value"
    # The scalar CTE is a one-row cross join. Compute the independent
    # customer SUM before the barrier; the worker only waits to compare it.
    having = b.args.get("having")
    if (
        not having
        or not isinstance(having.this, exp.GT)
        or having.this.this != values[0].unalias()
    ):
        return None
    rhs = having.this.expression.copy()
    maxima = list(rhs.find_all(exp.Max))
    if len(maxima) != 1 or not isinstance(maxima[0].this, exp.Column):
        return None
    col = maxima[0].this
    scalar_alias = peak_users[0][1]
    if col.name.lower() != p.expressions[0].alias.lower() or (
        col.table and col.table.lower() != scalar_alias.lower()
    ):
        return None
    # Every other scalar operand must be a constant. Evaluate the original
    # arithmetic in Tinylamb after the global MAX is known.
    if isinstance(rhs, exp.Max):
        rhs = exp.column(param)
    else:
        maxima[0].replace(exp.column(param))
    if any(isinstance(n, exp.Literal) and n.is_string for n in rhs.walk()):
        return None
    if any(
        not isinstance(
            n,
            (
                exp.Paren,
                exp.Add,
                exp.Sub,
                exp.Div,
                exp.Mul,
                exp.Literal,
                exp.Identifier,
                exp.Column,
            ),
        )
        for n in rhs.walk()
    ) or any(c.name != param for c in rhs.find_all(exp.Column)):
        return None
    joins = b.args.get("joins", [])
    scalar_join = [
        j
        for j in joins
        if isinstance(j.this, exp.Table) and j.this.alias_or_name == scalar_alias
    ]
    if (
        len(scalar_join) != 1
        or scalar_join[0].args.get("on")
        or scalar_join[0].args.get("using")
    ):
        return None
    b.set("joins", [j for j in joins if j is not scalar_join[0]])
    b.set("having", None)
    if any(
        c.table.lower() == scalar_alias.lower() or c.name.lower() == col.name.lower()
        for c in b.find_all(exp.Column)
    ):
        return None

    def project(stmt, key, value, tag):
        return exp.select(
            exp.alias_(exp.column(key, quoted=True), "member"),
            exp.alias_(value, "amount"),
            exp.alias_(exp.Literal.number(tag), "kind"),
        ).from_(stmt.subquery("owned_groups"))

    fm = project(f, fout[0], exp.cast(exp.Null(), "DOUBLE"), 0).distinct()
    bm = project(b, bout[0], exp.column(values[0].alias, quoted=True), 1)

    def result(tag, *cols):
        return (
            exp.select(*cols)
            .from_("tlflock_exchange")
            .where(exp.column("kind").eq(tag))
        )

    freq.set("this", result(0, exp.alias_(exp.column("member"), fout[0], quoted=True)))
    best.set(
        "this",
        result(
            1,
            *(
                exp.alias_(
                    exp.column("member" if e.alias_or_name == bout[0] else "amount"),
                    e.alias_or_name,
                    quoted=True,
                )
                for e in best.this.expressions
            ),
        ),
    )
    with_.set("expressions", [freq, best])
    return dict(
        strategy="owned-dependent-aggregate",
        owned_shards=[[drive, k] for k in sorted({fkey, mkey})],
        scalar_threshold=exp.select(rhs).sql("bigquery"),
        scalar_max=local_peak.sql("bigquery"),
        dependent_maps=[fm.sql("bigquery"), bm.sql("bigquery")],
        map=fm.union(
            project(
                fallback_best, bout[0], exp.column(values[0].alias, quoted=True), 1
            ),
            distinct=False,
        ).sql("bigquery"),
        reduce=tree.sql("bigquery"),
        fields=[["-", "-", "member"], ["-", "double", "amount"], ["-", "-", "kind"]],
    )
