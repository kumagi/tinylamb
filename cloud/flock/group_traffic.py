"""Narrow candidate and winner exchanges for grouped Top K on pinned catalog images."""

from sqlglot import exp, parse_one

from transfer_plan import row_predicate

MARKER = "__tlflock_candidate_predicate__"


def ordered_slot(stmt):
    order = stmt.args["order"].expressions
    if len(order) != 1 or not order[0].args.get("desc"):
        return None
    ref = order[0].this
    matches = [
        i
        for i, item in enumerate(stmt.expressions)
        if ref == item.unalias()
        or (
            isinstance(ref, exp.Column)
            and not ref.table
            and item.alias
            and ref.name.lower() == item.alias.lower()
        )
    ]
    return matches[0] if len(matches) == 1 else None


def constant_count_top_k(stmt):
    """Remove a projected integral constant referenced by GROUP BY ordinal."""
    if (
        not isinstance(stmt, exp.Select)
        or len(stmt.expressions) != 3
        or not stmt.args.get("group")
        or not stmt.args.get("order")
    ):
        return None
    value, key, count = [e.unalias() for e in stmt.expressions]
    group = stmt.args["group"]
    if (
        not isinstance(value, exp.Literal)
        or not value.is_int
        or not value.this.isdecimal()
        or int(value.this) >= 1 << 63
        or not isinstance(key, exp.Column)
        or not isinstance(count, exp.Count)
        or not isinstance(count.this, exp.Star)
        or group.expressions != [exp.Literal.number(1), key]
        or any(v and k != "expressions" for k, v in group.args.items())
        or ordered_slot(stmt) != 2
    ):
        return None
    normalized = stmt.copy()
    normalized.set("expressions", normalized.expressions[1:])
    normalized.set("group", exp.Group(expressions=[key.copy()]))
    return normalized.sql("bigquery"), int(value.this)


def reduce_traffic(plan, schemas):
    if plan["strategy"] not in ("partitioned-scan", "filtered-scan", "partial-expression-aggregate"):
        return
    stmt = parse_one(plan["sql"], read="bigquery")
    if (
        not isinstance(stmt, exp.Select)
        or not all(stmt.args.get(k) for k in ("group", "order", "limit", "from_"))
        or any(
            v and k not in ("expressions", "from_", "where", "group", "having", "order", "limit")
            for k, v in stmt.args.items()
        )
        or any(v and k != "expressions" for k, v in stmt.args["group"].args.items())
        or len(list(stmt.find_all(exp.Select))) != 1
    ):
        return
    src = stmt.args["from_"].this
    limit = stmt.args["limit"].expression
    where = stmt.args.get("where")
    if (
        not isinstance(src, exp.Table)
        or any(v and k not in ("this", "alias") for k, v in src.args.items())
        or src.alias_column_names
        or not isinstance(limit, exp.Literal)
        or not limit.is_int
        or not 1 <= int(limit.this) <= 128
        or where
        and not row_predicate(where.this)
        or MARKER in stmt.sql("bigquery")
    ):
        return
    schema = schemas[src.name.lower()]
    cols = {c.lower(): c for c in schema["columns"]}

    def field(x):
        if (
            isinstance(x, exp.Column)
            and not x.db
            and not x.catalog
            and (not x.table or x.table.lower() == src.alias_or_name.lower())
        ):
            return cols.get(x.name.lower())
        return None

    slot = ordered_slot(stmt)
    if slot is None:
        return
    items = [item.unalias() for item in stmt.expressions]
    groups = stmt.args["group"].expressions
    partial = parse_one(plan["map"], read="bigquery")
    n = int(limit.this)
    if any(
        isinstance(item, exp.Count)
        and (item.expressions or isinstance(item.this, exp.Star) and any(item.this.args.values()))
        for item in items
    ):
        return
    ranked = items[slot]
    if "count_candidates" in plan:
        set_replica_fallback(plan, schema, stmt, groups[0], items, slot, n, field)
    elif stmt.args.get("having"):
        if plan["strategy"] == "partial-expression-aggregate" and len(groups) == 1:
            nominate_having_groups(plan, schema, partial, stmt.args["having"].this, field)
    elif plan["strategy"] in ("partitioned-scan", "filtered-scan"):
        plan_distinct_pairs(plan, schema, partial, groups, items, slot, ranked, n, field)


def set_replica_fallback(plan, schema, stmt, key, items, slot, n, field):
    # When a candidate prefix is all ties, gathering the raw input can
    # dwarf the output. Each catalog image also has the full pinned table.
    # Assign entire groups by one signed key before aggregating that replica.
    numbers = schema.get("plain_numbers", {})
    if numbers.get(field(key)) != "int":
        return
    fields = []
    for i, item in enumerate(items):
        if item in stmt.args["group"].expressions and field(item):
            origin = [schema["name"], field(item)]
        elif isinstance(item, exp.Count) and isinstance(item.this, exp.Star):
            origin = ["-", "-"]
        elif isinstance(item, exp.Sum) and numbers.get(field(item.this)) == "int":
            origin = ["-", "-"]
        elif (
            isinstance(item, exp.Avg) and isinstance(item.this, exp.Cast) and item.this.to.is_type("double")
        ):
            origin = ["-", "double"]
        else:
            return
        fields.append([*origin, f"tlo{i}"])
    marker = "__tlflock_group_owner__"
    if marker in plan["sql"]:
        return
    plan["candidate_fallback"] = dict(
        strategy="replica-owned-top-k",
        fields=fields,
        map=stmt.where(exp.Var(this=marker)).sql("bigquery"),
        owner_key=key.sql("bigquery"),
        reduce=f"SELECT * FROM tlflock_exchange ORDER BY {slot + 1} DESC LIMIT {n}",
    )


def nominate_having_groups(plan, schema, partial, term, field):
    if (
        not isinstance(term, exp.GT)
        or not isinstance(term.this, exp.Count)
        or not isinstance(term.this.this, exp.Star)
        or not isinstance(term.expression, exp.Literal)
        or not term.expression.is_int
        or not 0 < int(term.expression.this) < 1 << 63
    ):
        return
    key = partial.args["group"].expressions[0]
    if not (
        field(key) in schema.get("shuffle_key_columns", [])
        or (isinstance(key, exp.RegexpReplace) and field(key.this) in schema.get("shuffle_key_columns", []))
    ):
        return
    marker = "__tlflock_local_floor__"
    probe = (
        partial.select(key, exp.Count(this=exp.Star()), append=False)
        .having(f"COUNT(*) > {marker}")
        .limit(1025)
    )
    probe_sql = probe.sql("bigquery")
    if probe_sql.count(marker) != 1:
        return
    slot = next((i for i, item in enumerate(partial.expressions) if item.unalias() == key), None)
    if slot is None:
        return
    plan["count_candidates"] = dict(
        sql=probe_sql, having_floor=int(term.expression.this), map_key_slot=slot
    )
    plan["candidate_fallback"] = {k: plan[k] for k in ("map", "fields", "reduce", "strategy")}


def plan_distinct_pairs(plan, schema, partial, groups, items, slot, ranked, n, field):
    distinct = [v for v in items if isinstance(v, exp.Count) and isinstance(v.this, exp.Distinct)]
    if (
        len(groups) != 1
        or len(distinct) != 1
        or len(distinct[0].this.expressions) != 1
        or not field(distinct[0].this.expressions[0])
        or not isinstance(ranked, exp.Count)
        or not (ranked == distinct[0] or isinstance(ranked.this, exp.Star))
    ):
        return
    key, user = groups[0], distinct[0].this.expressions[0]
    if field(key) not in schema.get("shuffle_key_columns", []):
        return
    values = [key, user]
    fields = [[schema["name"], field(key), "g"], [schema["name"], field(user), "u"]]
    merged = ["g", "u"]
    final = []
    for item in items:
        if item == key:
            final.append("g")
        elif item == distinct[0]:
            final.append("COUNT(u)")
        else:
            if isinstance(item, exp.Count) and isinstance(item.this, exp.Star):
                op, origin = "SUM", ["-", "-"]
            elif isinstance(item, (exp.Min, exp.Max)) and field(item.this):
                op, origin = item.key.upper(), [schema["name"], field(item.this)]
            else:
                return
            label = f"p{len(fields)}"
            fields.append([*origin, label])
            values.append(item)
            merged.append(f"{op}({label}) AS {label}")
            final.append(f"{op}({label})")
    # The first GROUP BY merges all copies of (group,user) across ranks,
    # preserving NULL users for COUNT(*) but ignoring them in COUNT(u).
    pairs = partial.select(*values, append=False).group_by(key, user)
    reduce = (
        "SELECT "
        + ", ".join(final)
        + " FROM (SELECT "
        + ", ".join(merged)
        + " FROM tlflock_exchange GROUP BY g,u) AS pairs GROUP BY g"
        + f" ORDER BY {slot + 1} DESC LIMIT {n}"
    )
    fallback = dict(
        strategy="partial-distinct-pairs", map=pairs.sql("bigquery"), reduce=reduce, fields=fields
    )
    plan.pop("nonempty_column", None)
    if isinstance(ranked.this, exp.Star):
        plan.update(fallback, pair_count_slot=values.index(ranked), pair_limit=n)
        return
    probe = partial.select(key, ranked, append=False).group_by(key).order_by("2 DESC").limit(1025)
    plan.update(
        fallback,
        candidate_fallback=fallback,
        count_candidates=dict(
            sql=probe.sql("bigquery"),
            keys=[key.sql("bigquery")],
            limit=n,
            template=pairs.where(exp.Var(this=MARKER)).sql("bigquery"),
        ),
    )
