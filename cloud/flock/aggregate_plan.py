"""Merge decomposable aggregate states for a single sharded base table."""

from sqlglot import exp


def expression_aggregate(tree, src, schema, shard):
    allowed = {"expressions", "from_", "where", "group", "having", "order", "limit", "offset"}
    if (not isinstance(tree, exp.Select) or not tree.args.get("from_")
            or tree.args["from_"].this is not src
            or any(v and k not in allowed for k, v in tree.args.items())
            or len(list(tree.find_all(exp.Select))) != 1
            or any(v and k not in ("this", "alias") for k, v in src.args.items())
            or src.alias_column_names):
        return None
    columns = {c.lower(): c for c in schema["columns"]}
    group = tree.args.get("group")
    if group and any(v and k != "expressions" for k, v in group.args.items()):
        return None
    items = [x.unalias() for x in tree.expressions]

    def position(ref):
        matches = [i for i, (item, projected) in enumerate(zip(items, tree.expressions))
                   if ref == item or (isinstance(ref, exp.Column) and not ref.table
                                      and ref.name.lower() not in columns
                                      and projected.alias and projected.alias.lower() == ref.name.lower())]
        return matches[0] if len(matches) == 1 else None

    group_ids = [position(ref) for ref in group.expressions] if group else []
    if None in group_ids or len(set(group_ids)) != len(group_ids):
        return None

    def origin(node):
        if isinstance(node, exp.Column) and node.name.lower() in columns:
            return [schema["name"], columns[node.name.lower()]]
        if isinstance(node, exp.Cast) and node.to.this == exp.DataType.Type.DOUBLE and origin(node.this):
            return ["-", "double"]
        if isinstance(node, exp.ByteLength) and isinstance(node.this, exp.Column):
            return ["-", "-"]
        if (isinstance(node, exp.TimestampTrunc) and isinstance(node.this, exp.Column)
                and all(not v or k in ("this", "unit") for k, v in node.args.items())):
            return origin(node.this)
        if (isinstance(node, exp.Case) and not node.this and len(node.args["ifs"]) == 1
                and isinstance(node.args.get("default"), exp.Literal)
                and node.args["default"].is_string and node.args["default"].this == ""):
            arm = node.args["ifs"][0]
            if (isinstance(arm.args.get("true"), exp.Column) and
                    all(isinstance(n, (exp.Paren, exp.And, exp.Or, exp.EQ, exp.Column,
                                       exp.Identifier, exp.Literal)) for n in arm.this.walk())):
                return origin(arm.args["true"])
        if isinstance(node, exp.Extract) and isinstance(node.expression, exp.Column):
            return ["-", "-"]
        if (isinstance(node, exp.RegexpReplace) and isinstance(node.this, exp.Column)
                and all(isinstance(v, exp.Literal) for k, v in node.args.items() if k != "this")):
            return ["-", "string"]
        if (isinstance(node, (exp.Add, exp.Sub)) and isinstance(node.this, exp.Column)
                and isinstance(node.expression, exp.Literal) and node.expression.is_int):
            return origin(node.this)
        return None

    mapper, fields, final = [], [], []

    def state(expr, source):
        label = f"tlc{len(fields)}"
        fields.append([*source, label])
        mapper.append(exp.alias_(expr.copy(), label))
        return label

    group_labels = []
    for i, item in enumerate(items):
        if i in group_ids and (source := origin(item)):
            label = state(item, source)
            group_labels.append(label)
            final.append(label)
        elif isinstance(item, exp.Count) and (isinstance(item.this, exp.Star) or origin(item.this)):
            if item.expressions or (isinstance(item.this, exp.Star) and any(item.this.args.values())):
                return None
            final.append(f"SUM({state(item, ['-', '-'])})")
        elif isinstance(item, (exp.Min, exp.Max, exp.Sum)) and (source := origin(item.this)):
            if item.expressions:
                return None
            final.append(f"{item.key.upper()}({state(item, source)})")
        elif isinstance(item, exp.Avg) and origin(item.this) == ["-", "double"]:
            total = state(exp.Sum(this=item.this.copy()), ["-", "double"])
            count = state(exp.Count(this=item.this.copy()), ["-", "-"])
            final.append(f"SUM({total}) / NULLIF(SUM({count}), 0)")
        else:
            return None
    if len(group_ids) == len(items):
        return None
    partial = tree.copy()
    source = partial.args["from_"].this
    if not source.alias:
        source.set("alias", exp.TableAlias(this=src.this.copy()))
    source.set("this", exp.to_identifier(shard))
    partial.set("expressions", mapper)
    if group:
        partial.set("group", exp.Group(expressions=[items[i].copy() for i in group_ids]))
    for key in ("having", "order", "limit", "offset"):
        partial.set(key, None)
    reduce = "SELECT " + ", ".join(final) + " FROM tlflock_exchange"
    if group_labels:
        reduce += " GROUP BY " + ", ".join(group_labels)
    having = tree.args.get("having")
    if having:
        term = having.this
        if (not isinstance(term, (exp.GT, exp.GTE, exp.LT, exp.LTE, exp.EQ))
                or (idx := position(term.this)) is None
                or not isinstance(term.expression, exp.Literal) or not term.expression.is_int):
            return None
        reduce += " HAVING " + term.transform(
            lambda n: exp.Var(this=final[idx]) if n == term.this else n).sql("bigquery")
    order = tree.args.get("order")
    if order:
        order = order.copy()
        for term in order.expressions:
            idx = position(term.this)
            if idx is None:
                return None
            term.set("this", exp.Literal.number(idx + 1))
        reduce += " " + order.sql("bigquery")
    for key in ("limit", "offset"):
        if tree.args.get(key):
            reduce += " " + tree.args[key].sql("bigquery")
    plan = dict(strategy="partial-expression-aggregate", fields=fields,
                map=partial.sql("bigquery"), reduce=reduce)
    # An integer grouping column can safely filter a whole group. Certify the
    # candidate superset before adding the predicate to the normal partial SQL.
    limit = tree.args.get("limit")
    if (group_ids and order and len(order.expressions) == 1 and limit and not tree.args.get("offset")
            and not having and order.expressions[0].args.get("desc")
            and (not tree.args.get("where") or all(isinstance(node, (
                exp.Where, exp.Column, exp.Identifier, exp.Literal, exp.NEQ, exp.EQ,
                exp.And, exp.Or, exp.GTE, exp.LTE, exp.GT, exp.LT)) for node in tree.args["where"].walk()))
            and isinstance(limit.expression, exp.Literal) and limit.expression.is_int):
        integer_columns = {c.lower() for c in schema.get("integer_columns", [])}
        keys = [items[i] for i in group_ids if isinstance(items[i], exp.Column)
                and items[i].name.lower() in integer_columns][:2]
        sort_item = items[int(order.expressions[0].this.this) - 1]
        if (keys and isinstance(sort_item, exp.Count) and isinstance(sort_item.this, exp.Star)
                and 1 <= int(limit.expression.this) <= 128):
            probe = partial.copy()
            probe.set("expressions", [*(key.copy() for key in keys), exp.Count(this=exp.Star())])
            probe = probe.order_by(exp.Ordered(this=exp.Literal.number(len(keys) + 1), desc=True)).limit(1025)
            plan["count_candidates"] = dict(sql=probe.sql("bigquery"), keys=[key.sql("bigquery") for key in keys],
                                            limit=int(limit.expression.this))
            # Apply the candidate predicate alongside the original WHERE.
            marker = "__tlflock_candidate_predicate__"
            template = partial.where(exp.Var(this=marker)).sql("bigquery")
            if template.count(marker) != 1:
                return None
            plan["count_candidates"]["template"] = template
    return plan
