"""Split a grouped subquery over one shard and replicated inner-join dimensions."""

from sqlglot import exp
from sqlglot.optimizer.scope import traverse_scope

from exchange_plan import conjuncts


def nested_aggregate(tree, candidates, drive, schemas):
    if any(i.name.lower() == "tlflock_exchange" for i in tree.find_all(exp.Identifier)):
        return None
    from owned_aggregate import owned_aggregate
    owned = owned_aggregate(tree, drive, schemas)
    if owned:
        return owned
    combined = union_aggregate(tree, candidates, drive, schemas)
    if combined:
        return combined
    for scope, alias, src in candidates:
        if src.name.lower() != drive.lower() or scope.expression is tree:
            continue
        plan = split_group(scope, alias, src, schemas)
        if plan:
            mapper, merged, fields = plan
            scope.expression.replace(merged)
            return dict(
                strategy="nested-partial-aggregate",
                map=mapper.sql("bigquery"),
                reduce=tree.sql("bigquery"),
                fields=fields,
            )
    return None


def union_aggregate(tree, candidates, drive, schemas):
    """Use one exchange when UNION ALL branches share a final aggregate and
    have distinct literal channel labels. Grouping by the label preserves bags.
    """
    for cte in tree.find_all(exp.CTE):
        union = cte.this
        if not isinstance(union, exp.Union):
            continue
        leaves = []

        def flatten(node):
            if isinstance(node, exp.Select):
                leaves.append(node)
                return True
            return (
                isinstance(node, exp.Union)
                and node.args.get("distinct") is False
                and not any(
                    v and k not in ("this", "expression") for k, v in node.args.items()
                )
                and flatten(node.this)
                and flatten(node.expression)
            )

        if not flatten(union):
            continue
        branches = []
        for leaf in leaves:
            for scope, alias, src in candidates:
                if scope.expression is leaf:
                    part = split_group(scope, alias, src, schemas)
                    if part:
                        branches.append((src.name, *part))
                        break
        if len(branches) != len(leaves) or drive.lower() not in {
            b[0].lower() for b in branches
        }:
            continue

        # Match exchange types and reducer ASTs after lifting the one label
        # column. Unrelated source keys may share a slot only for plain INT64.
        def layout(fields):
            result = []
            for table, column, name in fields:
                origin = (table, column)
                if (
                    table != "-"
                    and schemas[table.lower()].get("plain_numbers", {}).get(column)
                    == "int"
                ):
                    origin = ("-", "int")
                result.append((origin, name))
            return result

        labels = set()
        maps = []
        first = None
        fields = branches[0][3]
        tag = "tl_channel"
        for _, mapper, reducer, cols in branches:
            literals = [
                i
                for i in reducer.expressions
                if isinstance(i.unalias(), exp.Literal) and i.unalias().is_string
            ]
            if len(literals) != 1 or layout(cols) != layout(fields):
                break
            item = literals[0]
            label = item.unalias()
            if label.this in labels:
                break
            labels.add(label.this)
            mapper = mapper.select(exp.alias_(label.copy(), tag))
            tag_column = exp.column(tag, table="tlflock_exchange")
            item.this.replace(tag_column.copy())
            reducer = reducer.group_by(tag_column)
            if first is None:
                first = reducer
            elif first != reducer:
                break
            maps.append(mapper)
        else:
            maps = restrict_union_keys(tree, cte, maps, first, fields, schemas)
            mapped = maps[0]
            for mapper in maps[1:]:
                mapped = mapped.union(mapper, distinct=False)
            union.replace(first)
            return dict(
                strategy="union-partial-aggregate",
                drives=sorted({b[0] for b in branches}),
                map=mapped.sql("bigquery"),
                branch_maps=[m.sql("bigquery") for m in maps],
                reduce=tree.sql("bigquery"),
                fields=[*fields, ["-", "string", tag]],
            )
    return None


def restrict_union_keys(tree, cte, maps, reducer, fields, schemas):
    """Every use must constrain the same grouped integer column in its WHERE.
    The union of the required values is a safe prefilter for every branch.
    """
    if (
        not isinstance(tree, exp.Select)
        or cte.alias_column_names
        or not tree.args.get("where")
    ):
        return maps
    uses = [
        (owner.expression, alias.lower())
        for owner in traverse_scope(tree)
        for alias, (_, source) in owner.selected_sources.items()
        if getattr(source, "expression", None) is cte.this
    ]
    references = [
        t for t in tree.find_all(exp.Table) if t.name.lower() == cte.alias.lower()
    ]
    if (
        len(uses) != len(references)
        or any(
            t.alias_column_names
            or any(v and k not in ("this", "alias") for k, v in t.args.items())
            for t in references
        )
        or not uses
        or any(owner is not tree for owner, _ in uses)
    ):
        return maps
    # With outer joins, removing a match may introduce a NULL-extended row.
    if any(
        j.side or j.method or j.kind not in ("", "INNER", "CROSS")
        for j in tree.args.get("joins", [])
    ):
        return maps
    terms = list(conjuncts(tree.args["where"].this))
    for i, (table, col, slot) in enumerate(fields):
        if (
            table == "-"
            or schemas[table.lower()].get("plain_numbers", {}).get(col) != "int"
        ):
            continue
        key = exp.column(slot, table="tlflock_exchange")
        if key not in reducer.args["group"].expressions:
            continue
        outputs = {e.alias.lower() for e in reducer.expressions if e.unalias() == key}
        needed = {}
        for term in terms:
            if not isinstance(term, exp.EQ):
                continue
            c, value = term.this, term.expression
            if (
                not isinstance(c, exp.Column)
                or c.db
                or c.catalog
                or c.name.lower() not in outputs
            ):
                continue
            if isinstance(value, exp.Literal) and value.is_int:
                n = int(value.this)
            elif isinstance(value, exp.Add) and all(
                isinstance(t, exp.Literal) and t.is_int
                for t in (value.this, value.expression)
            ):
                n = int(value.this.this) + int(value.expression.this)
            else:
                continue
            if 0 <= n < 2**63:
                needed[c.table.lower()] = n
        if all(alias in needed for _, alias in uses):
            values = sorted({needed[alias] for _, alias in uses})
            maps = [
                m.where(m.expressions[i].unalias().copy().isin(*values)) for m in maps
            ]
    return maps


def split_group(scope, alias, src, schemas):
    stmt = scope.expression
    if (
        not isinstance(stmt, exp.Select)
        or not stmt.args.get("group")
        or any(
            v and k not in ("expressions", "from_", "joins", "where", "group")
            for k, v in stmt.args.items()
        )
        or any(v and k != "expressions" for k, v in stmt.args["group"].args.items())
        or any(
            j.side
            or j.method
            or j.kind not in ("", "CROSS", "INNER")
            or any(v and k not in ("this", "kind", "on") for k, v in j.args.items())
            for j in stmt.args.get("joins", [])
        )
    ):
        return None
    sources = {}
    for name, (_, t) in scope.selected_sources.items():
        if (
            not isinstance(t, exp.Table)
            or t.name.lower() not in schemas
            or t.alias_column_names
            or any(v and k not in ("this", "alias") for k, v in t.args.items())
        ):
            return None
        sources[name.lower()] = t
    fact = alias.lower()

    def bind(c):
        if not isinstance(c, exp.Column) or c.db or c.catalog:
            return None
        matches = [
            (n, col)
            for n, t in sources.items()
            if not c.table or c.table.lower() == n
            for col in schemas[t.name.lower()]["columns"]
            if col.lower() == c.name.lower()
        ]
        return matches[0] if len(matches) == 1 else None

    groups = stmt.args["group"].expressions
    group_keys = [bind(c) for c in groups]
    # An unqualified GROUP BY may bind a projected alias before an input
    # column with the same name. Only accept identical bindings here.
    aliases = {e.alias.lower(): e.unalias() for e in stmt.expressions if e.alias}
    if any(
        not c.table and c.name.lower() in aliases and bind(aliases[c.name.lower()]) != k
        for c, k in zip(groups, group_keys)
        if isinstance(c, exp.Column)
    ):
        return None
    if not groups or None in group_keys or len(set(group_keys)) != len(groups):
        return None
    where = stmt.args.get("where")
    clauses = [j.args["on"] for j in stmt.args.get("joins", []) if j.args.get("on")]
    if where:
        clauses.append(where.this)
    terms = [term for clause in clauses for term in conjuncts(clause)]
    # Keep local filtering dimensions with the mapper. A dimension providing
    # only group labels and one equijoin can be joined after partial SUM/COUNT.
    edges = {}
    allowed = (
        exp.Column,
        exp.Identifier,
        exp.Literal,
        exp.Paren,
        exp.EQ,
        exp.NEQ,
        exp.And,
        exp.Or,
        exp.In,
        exp.Between,
        exp.LT,
        exp.LTE,
        exp.GT,
        exp.GTE,
        exp.Neg,
        exp.Add,
        exp.Sub,
    )
    for term in terms:
        if any(not isinstance(n, allowed) for n in term.walk()):
            return None
        if any(bind(c) is None for c in term.find_all(exp.Column)):
            return None
        eq = term.unnest()
        if isinstance(eq, exp.EQ):
            left, right = bind(eq.this), bind(eq.expression)
            if right and right[0] == fact:
                left, right = right, left
            if left and right and left[0] == fact and right[0] != fact:
                edges[right[0]] = (term, left, right)
    if set(edges) != set(sources) - {fact}:
        return None
    late = {
        n
        for n in edges
        if n in {k[0] for k in group_keys}
        and all(
            t is edges[n][0] or all(bind(c)[0] != n for c in t.find_all(exp.Column))
            for t in terms
        )
    }
    # A label that differs from the joined dimension key (e.g. year)
    # can collapse many fact keys locally. Retain small such dimensions;
    # defer wide customer labels and simple join-key projections.
    late = {
        n
        for n in late
        if edges[n][2] in group_keys or sum(k[0] == n for k in group_keys) > 1
    }

    # Group on an exact key before joining labels. Collations and implicit
    # casts could make grouping equivalence differ from join equivalence.
    def plain_number(key):
        name, col = key
        return schemas[sources[name].name.lower()].get("plain_numbers", {}).get(col)

    late = {n for n in late if all(plain_number(k) == "int" for k in edges[n][1:])}
    if not late:
        return None

    def numeric(n):
        if isinstance(n, exp.Column):
            key = bind(n)
            if key and key[0] == fact:
                return plain_number(key)
        if isinstance(n, exp.Literal) and n.is_int:
            return "int"
        if isinstance(n, exp.Paren):
            return numeric(n.this)
        if isinstance(n, exp.Div) and not (
            isinstance(n.expression, exp.Literal)
            and n.expression.is_int
            and int(n.expression.this) != 0
        ):
            return None
        if isinstance(n, (exp.Add, exp.Sub, exp.Mul, exp.Div)):
            a, b = numeric(n.this), numeric(n.expression)
            if a and b and ("double" in (a, b) or not isinstance(n, exp.Div)):
                return "double" if "double" in (a, b) else "int"
        return None

    projected, fields, mapping, by = [], [], {}, []

    def column(k):
        return exp.column(k[1], table=k[0], quoted=True)

    def state(expr, origin):
        name = f"tlc{len(fields)}"
        fields.append([*origin, name])
        projected.append(exp.alias_(expr.copy(), name))
        return exp.column(name, table="tlflock_exchange")

    def key_state(k):
        if k not in mapping:
            c = column(k)
            mapping[k] = state(c, [schemas[sources[k[0]].name.lower()]["name"], k[1]])
            by.append(c)
        return mapping[k].copy()

    def merged_key(k):
        return column(k) if k[0] in late else key_state(k)

    final = []
    agg_count = 0
    for item in stmt.expressions:
        expr = item.unalias()
        if isinstance(expr, exp.Column) and bind(expr) in group_keys:
            out = merged_key(bind(expr))
        elif isinstance(expr, exp.Literal):
            out = expr.copy()
        elif isinstance(expr, exp.Sum) and numeric(expr.this) == "double":
            out = exp.Sum(this=state(expr, ["-", "double"]))
            agg_count += 1
        elif (
            isinstance(expr, exp.Count)
            and isinstance(expr.this, exp.Star)
            and not any(expr.this.args.values())
        ):
            out = exp.Sum(this=state(expr, ["-", "-"]))
            agg_count += 1
        else:
            return None
        if not item.alias_or_name or not (isinstance(expr, exp.Column) or item.alias):
            return None
        final.append(exp.alias_(out, item.alias_or_name, quoted=True))
    if not agg_count or len({i.alias.lower() for i in final}) != len(final):
        return None
    reducer = exp.select(*final).from_("tlflock_exchange")
    for n in sources:
        if n in late:
            _, left, right = edges[n]
            reducer = reducer.join(
                sources[n].copy(), on=key_state(left).eq(column(right))
            )
    reducer = reducer.group_by(*(merged_key(k) for k in group_keys))
    shard = src.copy()
    shard.set(
        "alias", exp.TableAlias(this=exp.to_identifier(src.alias_or_name, quoted=True))
    )
    shard.set(
        "this",
        exp.to_identifier(
            "tlflock_shard_" + schemas[src.name.lower()]["name"], quoted=True
        ),
    )
    mapper = exp.select(*projected).from_(shard)
    for n, t in sources.items():
        if n != fact and n not in late:
            mapper = mapper.join(t.copy(), join_type="CROSS")
    conditions = [t.copy() for t in terms if all(t is not edges[n][0] for n in late)]
    if conditions:
        mapper = mapper.where(*conditions)
    return mapper.group_by(*by), reducer, fields
