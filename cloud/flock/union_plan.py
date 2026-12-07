"""Transfer a filtered lookup's join key through positional UNION ALL projections."""

from sqlglot import exp, parse_one
from sqlglot.optimizer.scope import traverse_scope


from exchange_plan import resolve
from transfer_plan import filter_graph


def leaves(scope):
    if isinstance(scope.expression, exp.Select):
        return [scope]
    union = scope.expression
    if (not isinstance(union, exp.Union) or union.args.get("distinct") is not False
            or any(v and k not in ("this", "expression") for k, v in union.args.items())):
        return []
    result = []
    for child in scope.union_scopes:
        branches = leaves(child)
        if not branches:
            return []
        result.extend(branches)
    return result


def origin(branch, position, width, schemas):
    stmt = branch.expression
    if (len(stmt.expressions) != width or any(x.is_star for x in stmt.expressions)
            or any(not isinstance(t, exp.Table) or t.name.lower() not in schemas
                   or any(v and k not in ("this", "alias") for k, v in t.args.items()) or t.alias_column_names
                   for _, t in branch.selected_sources.values())):
        return None
    col = stmt.expressions[position].unalias()
    if not isinstance(col, exp.Column) or col.db or col.catalog:
        return None
    match = resolve(col, [t for _, t in branch.selected_sources.values()], schemas)
    if match:
        table, name = match
        kind = schemas[table.name.lower()].get("plain_numbers", {}).get(name)
        if kind:
            return table.alias_or_name, table, name, kind
    return None


def push_union_memberships(plan, schemas):
    exchange = "tlflock_exchange"
    drive = schemas[plan["drive"].lower()]
    schemas = {**schemas, exchange: dict(drive, columns=[field[2] for field in plan["fields"]])}
    reducer = parse_one(plan["reduce"], read="bigquery")
    mapper = parse_one(plan["map"], read="bigquery")
    changed_map = changed_reduce = False
    for owner in traverse_scope(reducer):
        if not isinstance(owner.expression, exp.Select) or not owner.expression.args.get("joins"):
            continue
        for alias, (ref, union) in owner.selected_sources.items():
            # Only inline views: no second consumer can see the pruned union.
            if not isinstance(ref, exp.Union) or union.outer_columns:
                continue
            branches = leaves(union)
            names = [n.lower() for n in ref.named_selects]
            if not branches or len(names) != len(set(names)):
                continue
            graph = filter_graph(owner, owner.expression, schemas)
            if not graph:
                continue
            for left, right in graph.edges:
                if right[0] == alias.lower():
                    left, right = right, left
                lookup = graph.tables[right[0]]
                if (left[0] != alias.lower() or lookup.get("derived") or lookup["name"] == exchange
                        or not graph.local[right[0]]):
                    continue
                origins = [origin(branch, names.index(left[1].lower()), len(names), schemas) for branch in branches]
                if None in origins or len({item[3] for item in origins}) != 1:
                    continue
                dim = exp.to_table(lookup["name"], quoted=True).as_(right[0], quoted=True)
                keys = exp.select(exp.column(right[1], quoted=True)).from_(dim).where(
                    *(parse_one(term, read="bigquery") for term in graph.local[right[0]]))
                for branch, (source_alias, table, name, _) in zip(branches, origins):
                    stmt = branch.expression
                    if (any(v and k not in ("expressions", "from_", "joins", "where") for k, v in stmt.args.items())
                            or stmt.find(exp.Window, exp.AggFunc)):
                        continue
                    if table.name.lower() == exchange and not stmt.args.get("joins"):
                        mapper = mapper.where(exp.column(name, quoted=True).isin(query=keys.copy()))
                        changed_map = True
                    else:
                        predicate = exp.column(name, table=source_alias, quoted=True).isin(query=keys.copy())
                        stmt.where(predicate, copy=False)
                        changed_reduce = True
    if changed_map:
        plan.update(map=mapper.sql("bigquery"), strategy="replica-semijoin")
        plan.pop("nonempty_column", None)
    if changed_reduce:
        plan["reduce"] = reducer.sql("bigquery")
