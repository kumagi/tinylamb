"""Lower a positive WHERE EXISTS to a Gather-side dimension semijoin."""

from sqlglot import exp


def conjuncts(node):
    node = node.unnest()
    if isinstance(node, exp.And):
        yield from conjuncts(node.this)
        yield from conjuncts(node.expression)
    else:
        yield node


def resolve(column, tables, schemas):
    if not isinstance(column, exp.Column) or column.db or column.catalog:
        return None
    matches = [
        (table, field)
        for table in tables
        if not column.table or table.alias_or_name.lower() == column.table.lower()
        for field in schemas[table.name.lower()]["columns"]
        if field.lower() == column.name.lower()
    ]
    return matches[0] if len(matches) == 1 else None


def equality_key(term, drive, dim, inner, outer, schemas):
    if isinstance(term, exp.EQ):
        for left, right in ((term.this, term.expression), (term.expression, term.this)):
            probe = resolve(left, inner, schemas)
            if not probe or probe[0] is not drive:
                continue
            key = resolve(right, inner, schemas)
            if key and key[0] is dim:
                return "dimension", (probe, key, right)
            if isinstance(right, exp.Column) and right.table:
                key = resolve(right, outer, schemas)
                if key:
                    return "outer", (probe, key, right)
    return None


DIMENSION_FILTER = (exp.Column, exp.Identifier, exp.Literal, exp.And, exp.Or,
                    exp.Paren, exp.Between, exp.EQ, exp.NEQ, exp.GT, exp.GTE,
                    exp.LT, exp.LTE, exp.Add, exp.Sub, exp.Neg)


def existence_source(tree, drive, schemas, fields):
    if (not isinstance(tree, exp.Select) or not tree.args.get("where")
            or not tree.args.get("from_") or tree.args.get("with_")
            or any(t.name.lower() == "tlflock_exchange" for t in tree.find_all(exp.Table))):
        return None
    outer = [tree.args["from_"].this, *(j.this for j in tree.args.get("joins", []))]
    for exists in conjuncts(tree.args["where"].this):
        if not isinstance(exists, exp.Exists) or not isinstance(exists.this, exp.Select):
            continue
        sub = exists.this
        if (any(v and k not in ("expressions", "from_", "joins", "where") for k, v in sub.args.items())
                or len(sub.expressions) != 1 or not isinstance(sub.expressions[0], exp.Star)
                or not sub.args.get("from_") or not sub.args.get("where")
                or len(sub.args.get("joins", [])) != 1):
            continue
        join = sub.args["joins"][0]
        if (join.kind not in ("", "CROSS")
                or any(v and k not in ("this", "kind") for k, v in join.args.items())):
            continue
        inner = [sub.args["from_"].this, join.this]
        tables = inner + outer
        if (not any(t is drive for t in inner)
                or any(not isinstance(t, exp.Table) or t.name.lower() not in schemas
                       or any(v and k not in ("this", "alias") for k, v in t.args.items())
                       or t.alias_column_names for t in tables)
                or len({t.alias_or_name.lower() for t in tables}) != len(tables)):
            continue
        dim = next(t for t in inner if t is not drive)
        keys, predicates = {}, []
        for term in conjuncts(sub.args["where"].this):
            key = equality_key(term, drive, dim, inner, outer, schemas)
            if key and key[0] not in keys:
                keys[key[0]] = key[1]
                continue
            if (any(not isinstance(n, DIMENSION_FILTER) for n in term.walk())
                    or any(not (c := resolve(col, inner, schemas)) or c[0] is not dim
                           for col in term.find_all(exp.Column))):
                break
            predicates.append(term)
        else:
            if set(keys) != {"dimension", "outer"}:
                continue
            dimension, outer_key = keys["dimension"], keys["outer"]
            offsets = {col: i for i, (_, col, _) in enumerate(fields)}
            slots = [offsets[entry[0][1]] for entry in (dimension, outer_key)]
            build = exp.select(dimension[2].copy()).from_(dim.copy())
            for term in predicates:
                build = build.where(term.copy())
            # The exchange exposes only non-NULL membership keys. At a positive
            # WHERE conjunct, FALSE and UNKNOWN both discard the outer row.
            members = exp.select("member_key").from_("tlflock_exchange")
            exists.replace(outer_key[2].copy().isin(query=members))
            return dict(build=build.sql("bigquery"), reduce=tree.sql("bigquery"),
                        slots=slots, types=[[t.name, c] for entry in (dimension, outer_key)
                                           for t, c in entry[:2]], width=len(fields))
    return None
