"""Compile an installed SELECT catalog and publish private rank images from a closed DB."""

import argparse
import json
from pathlib import Path
import re
import shutil
import subprocess
import tarfile
import tempfile

from sqlglot import exp, parse
from sqlglot.optimizer.scope import traverse_scope

from exchange_plan import conjuncts
from group_traffic import constant_count_top_k, reduce_traffic
from snapshot import digest
from transfer_plan import filter_graph, membership_filters, replica_filter, required_when_true, row_predicate
from union_plan import push_union_memberships

IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
TEMP = "tlflock_exchange"


def compile_plan(sql, schemas, *, group_shuffle=False, count_threshold=False):
    plan = compile_catalog_select(sql, schemas, group_shuffle or count_threshold)
    if count_threshold and "group_shuffle_limit" in plan:
        plan["count_threshold_limit"] = plan.pop("group_shuffle_limit")
        # An inconclusive prefix may re-execute the mapper on the pinned
        # snapshot. Keep volatile predicates on the single-cursor path.
        mapper = parse(plan["map"], read="bigquery")[0]
        predicate = mapper.args.get("where")
        source = mapper.args["from_"].this
        if (not any(v and k not in ("expressions", "group", "from_", "where") for k, v in mapper.args.items())
                and not any(v and k not in ("this", "alias") for k, v in source.args.items())
                and (not predicate or row_predicate(predicate.this))):
            plan["count_prefix"] = True
    if (plan["strategy"] in ("filtered-scan", "partitioned-scan", "replica-semijoin")
            and not plan.get("exchange_source") and re.search(r"\bunion\b", sql, re.I)):
        push_union_memberships(plan, schemas)
    if count_threshold and plan["strategy"] == "partitioned-scan":
        normalized = constant_count_top_k(parse(sql, read="bigquery")[0])
        if normalized:
            query, constant = normalized
            counted = compile_plan(query, schemas, count_threshold=True)
            if "count_threshold_limit" in counted:
                return dict(counted, sql=sql, leading_constant=constant)
    reduce_traffic(plan, schemas)
    plan.setdefault("exchange_source", {"kind": "scan"})
    return plan


def compile_catalog_select(sql, schemas, group_shuffle=False):
    trees = parse(sql, read="bigquery")
    if len(trees) != 1 or not isinstance(trees[0], exp.Query):
        raise ValueError("catalog entries must be single SELECT queries")
    tree = trees[0]
    candidates = []
    for scope in traverse_scope(tree):
        for alias, (_, src) in scope.selected_sources.items():
            if (
                isinstance(src, exp.Table)
                and src.name.lower() in schemas
                and not src.db
            ):
                candidates.append((scope, alias, src))
    if not candidates:
        raise ValueError("no physical relation to partition")
    scope, alias, src = max(
        candidates, key=lambda c: schemas[c[2].name.lower()]["rows"]
    )
    # When a subquery reads the same fact table as its
    # caller, filter the outer occurrence through its replicated dimension.
    # The subquery still sees its complete original relation.
    self_join = sum(isinstance(t, exp.Table) and t.name.lower() == src.name.lower()
                    for _, t in scope.selected_sources.values()) > 1
    if ((scope.is_cte and self_join) or
            (scope.is_correlated_subquery and isinstance(scope.expression.parent, exp.Subquery))):
        for outer, outer_alias, outer_src in candidates:
            if (outer.expression is tree and outer_src.name.lower() == src.name.lower()
                    and all(isinstance(t, exp.Table) for _, t in outer.selected_sources.values())
                    and replica_filter(tree, schemas, outer_alias.lower())):
                scope, alias, src = outer, outer_alias, outer_src
                break
    table = schemas[src.name.lower()]["name"]
    if not IDENT.fullmatch(alias):
        raise ValueError("unsupported quoted relation alias")
    shard = "tlflock_shard_" + table
    plan = partial_aggregate(tree, scope, src, schemas, shard, group_shuffle)
    if not plan:
        from aggregate_plan import expression_aggregate
        plan = expression_aggregate(tree, src, schemas[table.lower()], shard)
    bounded = plan if plan and "count_candidates" in plan else None
    if plan and not bounded:
        return dict(sql=sql, drive=table, **plan)
    if not plan:
        from nested_aggregate import nested_aggregate
        nested = nested_aggregate(tree, candidates, table, schemas)
        if nested:
            return dict(sql=sql, drive=table, **nested)
    # For a plain Gather, prefer a smaller input that can be pruned by a
    # directly joined, filtered lookup table. Stay in the same binding scope.
    filter_input = projected_input(scope, tree, schemas)
    graph = filter_graph(scope, filter_input, schemas) if scope.expression.args.get("joins") else None
    if not bounded and graph and not membership_filters(graph, alias.lower()):
        alternatives = [(a, t) for a, (_, t) in scope.selected_sources.items()
                        if isinstance(t, exp.Table) and schemas[t.name.lower()]["rows"] < schemas[table.lower()]["rows"]
                        and membership_filters(graph, a.lower(), smaller_direct=True)]
        if alternatives:
            alias, src = min(alternatives, key=lambda entry: schemas[entry[1].name.lower()]["rows"])
            table = schemas[src.name.lower()]["name"]
            shard = "tlflock_shard_" + table

    # Preserve the original dialect, CTE scopes and repeated uses of the
    # same relation. Replace exactly one bound occurrence, including alias.
    meta = src.this.meta
    start, stop = meta["start"], meta["end"] + 1
    if sql[start:stop].strip("`").lower() != src.name.lower():
        raise ValueError("unrecognized physical table span")
    replacement = TEMP + ("" if src.alias else " AS `" + alias + "`")
    cols = schemas[table.lower()]["columns"]
    names = {c.name.lower() for c in tree.find_all(exp.Identifier)}
    def needs_all_columns(star):
        parent = star.parent
        if isinstance(parent, exp.Count):
            return False
        if not isinstance(parent, exp.Select) or any(star.args.values()):
            return True
        # An outer SELECT * over a single derived table expands the derived
        # output. Its inner projection still participates in the global walk.
        source = parent.args.get("from_")
        if source and isinstance(source.this, exp.Subquery) and not parent.args.get("joins"):
            return False
        # A simple EXISTS only observes whether the subquery produces a row.
        return not (isinstance(parent.parent, exp.Exists) and
                    not any(parent.args.get(k) for k in ("distinct", "offset", "group")))

    # Only this occurrence is replaced. A bare star in a sibling query
    # expands that query's own FROM list. Retain qualified correlated stars.
    full = any(needs_all_columns(star) for star in scope.find_all(exp.Star))
    full |= any(isinstance(star.parent, exp.Column) and
                star.parent.table.lower() in (alias.lower(), table.lower())
                for star in tree.find_all(exp.Star))
    full |= any(j.method == "NATURAL" for j in tree.find_all(exp.Join))
    full |= any(not col.table and col.name.lower() in (alias.lower(), table.lower())
                for col in scope.columns)
    used = [c for c in cols if full or c.lower() in names] or cols[:1]
    scan = None
    local_names = {c.lower() for c in cols}
    if scope.expression is tree or all(
        c.name.lower() in local_names and (not c.table or c.table.lower() == alias.lower())
        for c in scope.columns
    ):
        scan = local_scan_plan(scope.expression, src, shard, used, filter_input.args.get("where"))
    if scan:
        strategy, mapper = scan
        filtered = dict(sql=sql, drive=table, strategy=strategy, map=mapper,
                        fields=[[table, c, c] for c in used],
                        reduce=sql[:start] + replacement + sql[stop:])
        where = scope.expression.args.get("where")
        term = where.this if where else None
        if (strategy == "filtered-scan" and filter_input is scope.expression and isinstance(term, exp.NEQ)
                and isinstance(term.this, exp.Column) and isinstance(term.expression, exp.Literal)
                and term.expression.is_string and term.expression.this == ""):
            filtered["nonempty_column"] = next(c for c in used if c.lower() == term.this.name.lower())
        if bounded:
            bounded["candidate_fallback"] = filtered
            return dict(sql=sql, drive=table, **bounded)
        return filtered
    membership = membership_filters(graph, alias.lower()) if graph else []
    local = ["(" + term + ")" for term in graph.local[alias.lower()]] if graph else []
    filters = local + membership
    plan = dict(
        sql=sql,
        drive=table,
        strategy="replica-semijoin" if membership else "filtered-scan" if local else "partitioned-scan",
        map="SELECT " + ",".join(f"`{c}`" for c in used) + f" FROM `{shard}` AS `{alias}`" + (" WHERE " + " AND ".join(filters) if filters else ""),
        fields=[[table, c, c] for c in used],
        reduce=sql[:start] + replacement + sql[stop:],
    )

    if bounded:
        # Large local count ties can make certification unselective. Gathering
        # the narrow input then costs less than sending one wide state per row.
        bounded["candidate_fallback"] = plan
        return dict(sql=sql, drive=table, **bounded)

    from exchange_plan import existence_source
    direct = existence_source(tree, src, schemas, plan["fields"])
    if direct:
        plan["exchange_source"] = direct
    return plan


def projected_input(scope, tree, schemas):
    """Forward predicates on pass-through columns or ordinary group keys."""
    stmt = scope.expression
    group = stmt.args.get("group")
    if (not (scope.is_cte or scope.is_derived_table) or scope.outer_columns or not isinstance(tree, exp.Select)
            or not tree.args.get("where") or not isinstance(stmt, exp.Select)
            or (group and any(k != "expressions" and v for k, v in group.args.items()))
            or (not group and stmt.find(exp.AggFunc))
            or any(v and k not in ("expressions", "from_", "joins", "group", "where", "having")
                   for k, v in stmt.args.items())
            or stmt.find(exp.Window)):
        return stmt
    scopes = list(traverse_scope(tree))
    # traverse_scope creates fresh Scope objects. Match their AST identities.
    uses = [(owner, alias) for owner in scopes for alias, (_, source) in owner.selected_sources.items()
            if getattr(source, "expression", None) is stmt]
    if len(uses) != 1 or uses[0][0].expression is not tree:
        return stmt
    outer, alias = uses[0]
    nullable = any(j.side in ("RIGHT", "FULL") or
                   (j.side == "LEFT" and j.this.alias_or_name.lower() == alias.lower())
                   for j in tree.args.get("joins", []))
    outputs = {}
    for name, (_, source) in outer.selected_sources.items():
        if isinstance(source, exp.Table):
            cols = schemas.get(source.name.lower(), {}).get("columns")
        else:
            cols = source.outer_columns or source.expression.named_selects
        if not cols or "*" in cols or not all(cols):
            return stmt
        outputs[name.lower()] = {c.lower() for c in cols}
    keys = {item.alias_or_name.lower(): item.unalias() for item in stmt.expressions
            if isinstance(item.unalias(), exp.Column) and (not group or item.unalias() in group.expressions)}
    if len({n.lower() for n in stmt.named_selects}) != len(stmt.expressions):
        return stmt
    def bind_output(node):
        return (alias, node.name) if isinstance(node, exp.Column) else None

    predicates = []
    for term in conjuncts(tree.args["where"].this):
        columns = list(term.find_all(exp.Column))
        if not columns or not row_predicate(term):
            continue
        for col in columns:
            key = col.name.lower()
            providers = [a for a, cols in outputs.items()
                         if key in cols and (not col.table or col.table.lower() == a)]
            if col.db or col.catalog or providers != [alias.lower()] or key not in keys:
                break
        else:
            if nullable and not required_when_true(term, bind_output):
                continue
            predicates.append(term.transform(lambda n: keys[n.name.lower()].copy()
                                             if isinstance(n, exp.Column) else n))
    return stmt.where(*predicates) if predicates else stmt


def local_scan_plan(tree, src, shard, columns, predicate):
    """Filter a single base relation before Gather; retain local Top K when legal."""
    if (not isinstance(tree, exp.Select) or not tree.args.get("from_")
            or tree.args["from_"].this is not src or tree.args.get("joins")
            or any(value and key not in ("this", "alias") for key, value in src.args.items())
            or (src.alias and src.args["alias"].args.get("columns"))):
        return None
    available = {c.lower() for c in columns}
    terms = list(conjuncts(predicate.this)) if predicate else []
    pushed = [term for term in terms if row_predicate(term) and all(
        col.name.lower() in available and not col.db and not col.catalog
        and (not col.table or col.table.lower() == src.alias_or_name.lower())
        for col in term.find_all(exp.Column))]
    bound = (local_top_k_bound(tree, available=available, source_alias=src.alias_or_name)
             if len(pushed) == len(terms) and len(list(tree.find_all(exp.Select))) == 1 else None)
    if bound is None and not pushed:
        return None
    source = src.copy()
    if not source.alias:
        source.set("alias", exp.TableAlias(this=source.this.copy()))
    source.set("this", exp.to_identifier(shard))
    mapper = exp.select(*(exp.column(c, quoted=True) for c in columns)).from_(source)
    if pushed:
        mapper = mapper.where(*pushed)
    if bound is not None:
        mapper.set("order", tree.args["order"].copy())
        mapper.set("limit", exp.Limit(expression=exp.Literal.number(bound)))
        return "local-top-k", mapper.sql("bigquery")
    return "filtered-scan", mapper.sql("bigquery")


def local_top_k_bound(tree, *, available=None, source_alias=None):
    allowed = {"expressions", "from_", "where", "order", "limit", "offset"}
    if (not tree.args.get("limit") or not tree.args.get("order")
            or any(value and key not in allowed for key, value in tree.args.items())):
        return None
    # Changing the projection must not rebind an ORDER BY alias or ordinal.
    if any(not isinstance(item, (exp.Column, exp.Star)) or getattr(item, "alias", "")
           for item in tree.expressions):
        return None
    if any(any(star.args.values()) for star in tree.find_all(exp.Star)):
        return None
    for term in tree.args["order"].expressions:
        col = term.this
        if not isinstance(col, exp.Column) or col.db or col.catalog:
            return None
        if available is not None and col.name.lower() not in available:
            return None
        if source_alias is not None and col.table and col.table.lower() != source_alias.lower():
            return None
    local_limit = 0
    for key in ("limit", "offset"):
        clause = tree.args.get(key)
        if clause:
            n = clause.expression
            if (not isinstance(n, exp.Literal) or not n.is_int
                    or not n.this.isdecimal() or len(n.this) > 19
                    or any(v and k != "expression" for k, v in clause.args.items())):
                return None
            local_limit += int(n.this)
    return local_limit if local_limit < 1 << 63 else None


def partial_aggregate(tree, scope, src, schemas, shard, group_shuffle):
    """Merge scalar/grouped states over one disjoint input and replicated inner sides."""
    if (
        scope.expression is not tree
        or not isinstance(tree, exp.Select)
        or len(list(tree.find_all(exp.Select))) != 1
        or any(
            tree.args.get(k)
            for k in ("with_", "distinct", "having", "qualify", "windows")
        )
        or any(
            j.side or j.method or not j.args.get("on")
            for j in tree.args.get("joins", [])
        )
    ):
        return None
    tables = {}
    for alias, (_, t) in scope.selected_sources.items():
        if not isinstance(t, exp.Table) or t.name.lower() not in schemas:
            return None
        tables[alias.lower()] = schemas[t.name.lower()]

    def field(col):
        if not isinstance(col, exp.Column):
            return None
        choices = [
            (t["name"], name)
            for a, t in tables.items()
            for name in t["columns"]
            if (not col.table or col.table.lower() == a)
            and col.name.lower() == name.lower()
        ]
        return choices[0] if len(choices) == 1 else None

    group = tree.args.get("group")
    if group and (
        not all(field(c) for c in group.expressions)
        or any(group.args.get(k) for k in ("cube", "rollup", "grouping_sets", "all"))
    ):
        return None
    # Include the alias in key identity: two occurrences of one physical table
    # can supply different values in a self join.
    keys = {c.sql("bigquery").lower() for c in group.expressions} if group else set()
    labels, fields, final, partials = {}, [], [], []
    merge = {exp.Count: "SUM", exp.Sum: "SUM", exp.Min: "MIN", exp.Max: "MAX"}
    n_aggregates = 0
    for i, item in enumerate(tree.expressions):
        expr = item.unalias()
        label = f"tlc{i}"
        key = expr.sql("bigquery").lower()
        if isinstance(expr, exp.Column) and key in keys:
            origin = field(expr)
            labels[key] = label
            value = label
        elif type(expr) in merge:
            param = expr.this
            if not (
                field(param)
                or isinstance(expr, exp.Count)
                and isinstance(param, exp.Star)
            ):
                return None
            origin = None if isinstance(expr, exp.Count) else field(param)
            value = f"{merge[type(expr)]}({label})"
            n_aggregates += 1
        else:
            return None
        fields.append([*(origin or ("-", "-")), label])
        final.append(value)
        partials.append(exp.alias_(expr.copy(), label))
    if not n_aggregates or labels.keys() != keys:
        return None

    mapper = tree.copy()
    mapped = next(
        t for t in mapper.find_all(exp.Table) if t.alias_or_name == src.alias_or_name
    )
    if not mapped.alias:
        mapped.set("alias", exp.TableAlias(this=exp.to_identifier(src.name)))
    mapped.set("this", exp.to_identifier(shard))
    mapper.set("expressions", partials)
    reduce = f"SELECT {', '.join(final)} FROM {TEMP}"
    if labels:
        reduce += " GROUP BY " + ", ".join(labels.values())
    order = tree.args.get("order")
    if order:
        order = order.copy()
        for term in order.expressions:
            positions = [
                i + 1
                for i, item in enumerate(tree.expressions)
                if term.this == item.unalias()
                or (
                    isinstance(term.this, exp.Column)
                    and not term.this.table
                    and item.alias
                    and term.this.name.lower() == item.alias.lower()
                )
            ]
            if len(positions) != 1:
                return None
            term.set("this", exp.Literal.number(positions[0]))
        reduce += " " + order.sql("bigquery")
    for key in ("limit", "offset"):
        if tree.args.get(key):
            reduce += " " + tree.args[key].sql("bigquery")
    for key in ("order", "limit", "offset"):
        mapper.set(key, None)
    plan = dict(
        strategy="partial-join-aggregate" if len(tables) > 1 else "partial-aggregate",
        map=mapper.sql("bigquery"),
        fields=fields,
        reduce=reduce,
    )
    if group_shuffle and len(tables) == 1 and len(tree.expressions) == 2:
        key, count = [item.unalias() for item in tree.expressions]
        limit = tree.args.get("limit")
        # After merging on the unique owner of each key, a group's global
        # rank cannot be better than its rank within that owner.
        if (isinstance(key, exp.Column) and group and group.expressions == [key]
                and key.name.lower() in {c.lower() for c in schemas[src.name.lower()].get("shuffle_key_columns", [])}
                and isinstance(count, exp.Count) and isinstance(count.this, exp.Star)
                and order and len(order.expressions) == 1 and order.expressions[0].args.get("desc")
                and order.expressions[0].this == exp.Literal.number(2)
                and limit and isinstance(limit.expression, exp.Literal) and limit.expression.is_int
                and not any(v and k != "expression" for k,v in limit.args.items())
                and 1 <= int(limit.expression.this) <= 1024 and not tree.args.get("offset")):
            plan["group_shuffle_limit"] = int(limit.expression.this)
    return plan


def build(prefix, sqls, output, worker, peers, *, group_shuffle=False, count_threshold=False):
    if not 1 <= peers <= 64:
        raise ValueError("expected 1..64 workers")
    if not sqls:
        raise ValueError("empty SQL list")
    if output.exists():
        raise FileExistsError(output)
    # Only inspect and extend private copies. The source prefix is quiescent.
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        root = Path(tmp)
        replica = root / "replica"
        replica.mkdir()
        for path in prefix.parent.glob(prefix.name + ".*"):
            suffix = path.name[len(prefix.name) :]
            if re.fullmatch(
                r"\.(?:db|log|last_checkpoint)(?:\.[A-Za-z0-9_]+)*", suffix
            ):
                shutil.copyfile(path, replica / ("data" + suffix))
        if not (replica / "data.db").is_file():
            raise ValueError("missing checkpoint")
        records = subprocess.check_output(
            [worker, "--inspect", replica / "data"], text=True
        )
        tables = {r["name"].lower(): r for r in map(json.loads, records.splitlines())}
        if any(
            n.startswith("tlflock_")
            or not IDENT.fullmatch(n)
            or any(not IDENT.fullmatch(c) for c in t["columns"])
            for n, t in tables.items()
        ):
            raise ValueError("unsupported or reserved catalog identifier")
        catalog = [compile_plan(sql, tables, group_shuffle=group_shuffle, count_threshold=count_threshold) for sql in sqls]
        drives = sorted({t for p in catalog for t in p.get("drives", [p["drive"]])})
        published = root / "images"
        published.mkdir()
        images = []
        for rank in range(peers):
            folder = root / str(rank)
            shutil.copytree(replica, folder)
            subprocess.run(
                [
                    worker,
                    "--add-shards",
                    folder / "data",
                    replica / "data",
                    str(rank),
                    str(peers),
                    *drives,
                ],
                check=True,
            )
            for table,key in sorted({tuple(shard) for plan in catalog for shard in plan.get("owned_shards", [])}):
                subprocess.run([worker, "--add-key-shard", folder / "data", replica / "data",
                                str(rank), str(peers), table, key], check=True)
            path = published / f"rank-{rank}.tar"
            with tarfile.open(path, "w") as tar:
                for f in sorted(folder.iterdir()):
                    if f.is_file():
                        tar.add(f, arcname=f.name)
            images.append(
                dict(
                    rank=rank,
                    file=path.name,
                    bytes=path.stat().st_size,
                    sha256=digest(path),
                )
            )
            shutil.rmtree(folder)
        manifest = dict(version=1, layout="catalog", catalog=catalog, images=images)
        (published / "manifest.json").write_text(
            json.dumps(manifest, separators=(",", ":"))
        )
        published.rename(output)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("prefix", type=Path)
    ap.add_argument("output", type=Path)
    ap.add_argument("--sql", type=Path, nargs="+", required=True)
    ap.add_argument("--worker", required=True)
    ap.add_argument("--workers", type=int, default=2)
    group = ap.add_mutually_exclusive_group()
    group.add_argument("--count-threshold", action="store_true", help="exchange certified candidates for grouped COUNT Top K")
    group.add_argument("--group-shuffle", action="store_true", help="hash-partition eligible grouped counts before final Top K")
    args = ap.parse_args()
    build(
        args.prefix,
        [f.read_text() for f in args.sql],
        args.output,
        args.worker,
        args.workers,
        group_shuffle=args.group_shuffle,
        count_threshold=args.count_threshold,
    )
