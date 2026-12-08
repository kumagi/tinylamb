"""Run a repeated-key aggregate and anti-join over two native rank images."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
import struct
import shutil
import subprocess
import sys
import tempfile

from catalog_task import candidate_predicate, certified_keys, execute
from exchange import Exchange


def check(root, importer, worker):
    # A tied cutoff outside the bounded sample must disable pruning.
    assert certified_keys([(i, 1) for i in range(1025)], 10, 2) is None
    assert set(certified_keys([(None, 8), (2, 4), (3, 3)], 1, 2)) == {(None,), (2,)}
    assert set(certified_keys([(1, 2, 8), (1, None, 4)], 1, 2)) == {(1, 2), (1, None)}
    assert certified_keys([], 10, 2) == []
    source = root / "input"
    source.mkdir()
    (source / "schema.txt").write_text("facts 5 k I v I\nrefs 1 k I\ntypes 2 label S price F\nvotes 10 label S\ncrowd 2052 label S\n")
    with (source / "schema.txt").open("a") as f:
        f.write("labels 3 k I name S\nsales 6 k I price F\n")
    (source / "labels.tbl").write_text("1|A\n1|A\n2|A\n")
    (source / "sales.tbl").write_text("1|1.25\n1|2.5\n2|3.0\n2|4.5\n3|9.0\n3|12.0\n")
    (source / "facts.tbl").write_text("1|2\n1|3\n2|2\n2|3\n1|4\n")
    (source / "refs.tbl").write_text("2\n")
    (source / "types.tbl").write_text("hello|1.25\nworld|2.5\n")
    # Alternating shard assignment: the local winners (a and b) have 3
    # each; the global winner (x) is second on both shards with 2 + 2.
    (source / "votes.tbl").write_text("a\nb\na\nb\na\nb\nx\nx\nx\nx\n")
    (source / "crowd.tbl").write_text("winner\nwinner\n" + "".join(f"{i % 2}-{i}\n" for i in range(2050)))
    # Alternate records to control the two installed shards independently.
    winner = 'x"雪'
    left = [("tie", "leader")]*4 + [("tie", f"item{i}") for i in range(40) for _ in range(2)]
    right = [("tie", "item39")]*3
    left += [("missing", "leader")]*9 + [("missing", winner)]*8
    right += [("missing", f"item{i}") for i in range(32) for _ in range(3)] + [("missing", winner)]*2
    from itertools import zip_longest
    records = [row for pair in zip_longest(left, right, fillvalue=("pad", "")) for row in pair]
    with (source / "schema.txt").open("a") as f:
        f.write(f"edges {len(records)} scene S label S\n")
    (source / "edges.tbl").write_text("".join(f"{scene}|{label}\n" for scene,label in records))
    base = root / "snapshot"
    subprocess.run([importer, source, base], check=True)
    ranks = [root / "w0", root / "w1"]
    for rank, path in enumerate(ranks):
        shutil.copytree(base, path)
        subprocess.run(
            [
                worker,
                "--add-shards",
                path / "data",
                base / "data",
                str(rank),
                "2",
                "facts", "types", "votes", "crowd", "edges", "sales",
            ],
            check=True,
        )
        subprocess.run([worker, "--add-key-shard", path / "data", base / "data",
                        str(rank), "2", "sales", "k"], check=True)
    # Replay valid native frames across several columnar batch boundaries.
    # A small operator budget forces an already resident prefix onto spill.
    fields = root / "scan-fields"
    fields.write_text("facts k k\n")
    mapper = root / "scan-map"
    mapper.write_text("SELECT k FROM facts")
    frames = subprocess.check_output([worker, "--map", ranks[0] / "data", mapper])
    assert frames[-4:] == bytes(4)
    reduce = root / "scan-reduce"
    reduce.write_text("SELECT COUNT(*),SUM(k) FROM tlflock_exchange")
    cmd = [worker, "--exchange-scan", ranks[0] / "data", fields, reduce]
    stream = frames[:-4] * 2200 + bytes(4)
    for budget, spilled in ((str(1 << 20), False), ("32768", True)):
        response = subprocess.check_output(cmd, input=stream, env=dict(os.environ, TINYLAMB_OP_MEMORY_BYTES=budget))
        ready, batch, end = response.splitlines()
        assert ready == b"1" and json.loads(batch)["rows"] == [[11000, 15400]]
        assert json.loads(end) == dict(end=1, input_rows=11000, input_spilled=spilled)
    for broken in (frames[:-4], frames + b"x"):
        failed = subprocess.run(cmd, input=broken, capture_output=True)
        assert failed.returncode and failed.stdout == b"1\n"
    # A failed sibling may have emitted blocks. No End may certify this map.
    broken = root / "missing-relation.sql"
    broken.write_text("SELECT * FROM missing_relation")
    failed = subprocess.run([worker, "--map-branches", ranks[0] / "data", mapper, broken],
                            capture_output=True)
    assert failed.returncode
    pos = 0
    while pos < len(failed.stdout):
        size, = struct.unpack_from("<I", failed.stdout, pos)
        assert size > 0
        pos += 4 + size
    assert pos == len(failed.stdout)

    plans = [
        (
            dict(
                strategy="partial-aggregate",
                map="SELECT k,SUM(v) FROM tlflock_shard_facts GROUP BY k",
                fields=[["facts", "k", "g"], ["facts", "v", "s"]],
                reduce="SELECT g,SUM(s) FROM tlflock_exchange GROUP BY g ORDER BY g",
            ),
            [[1, 9], [2, 5]],
        ),
        (
            dict(
                strategy="partitioned-scan",
                map="SELECT k,v FROM tlflock_shard_facts",
                fields=[["facts", "k", "k"], ["facts", "v", "v"]],
                reduce="SELECT COUNT(*), SUM(v) FROM tlflock_exchange WHERE k NOT IN (SELECT k FROM refs)",
            ),
            [[3, 9]],
        ),
    ]
    # Each column has its own candidate domain. NULL does not count
    # towards the threshold and must still match when the long side uses IN.
    keys = {(1, i) for i in range(-6, 1)} | {(1, -(1 << 63)), (1, (1 << 63) - 1), (1, None)}
    assert "UNNEST" not in candidate_predicate(["k", "v"], keys)
    keys.add((1, 3))
    predicate = candidate_predicate(["f.k", "f.v"], keys)
    assert predicate.count("UNNEST") == 1
    filtered = ("SELECT k, v FROM (SELECT k, CASE WHEN v=2 THEN NULL ELSE v END AS v "
                "FROM tlflock_shard_facts) AS f WHERE " + predicate)
    plans.append((dict(strategy="filtered-scan", map=filtered,
                       fields=[["facts","k","k"],["facts","v","v"]],
                       reduce="SELECT COUNT(*),COUNT(v),SUM(v) FROM tlflock_exchange"),
                  [[2,1,3]]))
    # Both ranks send duplicate text, floating-point and nullable cells.
    # The native final SQL joins, groups, and orders the exchanged relation.
    mixed = dict(strategy="filtered-scan", exchange_source={"kind": "scan"},
                 fields=[["types", "label", "label"], ["types", "price", "price"],
                         ["facts", "k", "k"]],
                 map="SELECT t.label,t.price,CASE WHEN f.v=2 THEN NULL ELSE f.k END "
                     "FROM tlflock_shard_facts AS f,types AS t",
                 reduce="SELECT label,COUNT(*),COUNT(k),SUM(price) FROM tlflock_exchange "
                        "GROUP BY label ORDER BY label")
    plans.append((mixed, [["hello", 5, 3, 6.25], ["world", 5, 3, 12.5]]))
    plans.append((dict(mixed, map=mixed["map"] + " WHERE 1=0",
                       reduce="SELECT COUNT(*) FROM tlflock_exchange"), [[0]]))
    # The finalizer bulk-loads nullable intermediate rows directly into TLCS.
    plans.append((dict(strategy="partial-aggregate",
                       map="SELECT NULL, v FROM tlflock_shard_facts",
                       fields=[["facts", "k", "k"], ["facts", "v", "v"]],
                       reduce="SELECT COUNT(*), COUNT(k), SUM(v) FROM tlflock_exchange"),
                  [[5, 0, 14]]))
    # Offline planning has an optional dependency; runtime coverage above
    # also runs on worker-only installations.
    try:
        from catalog_snapshot import compile_plan
    except ModuleNotFoundError as error:
        if error.name != "sqlglot":
            raise
    else:
        schemas = {
            "facts": {"name": "facts", "columns": ["k", "v"], "integer_columns": ["k","v"], "rows": 5},
            "types": {"name":"types", "columns":["label","price"], "rows":2},
            "refs": {"name": "refs", "columns": ["k"], "rows": 1},
        }
        schemas.update({row["name"]: row for row in map(json.loads, subprocess.check_output(
            [worker, "--inspect", base / "data"]).splitlines()) if row["name"] in ("labels", "sales", "facts")})
        qualified = ("WITH freq AS (SELECT d.k AS item, COUNT(*) AS n FROM sales s,labels d "
                     "WHERE s.k=d.k GROUP BY d.k HAVING COUNT(*)>3), "
                     "peak AS (SELECT MAX(v) AS top FROM (SELECT d.k,SUM(s.price) AS v "
                     "FROM sales s,labels d WHERE s.k=d.k AND s.price<4 GROUP BY d.k) z), "
                     "best AS (SELECT d.k AS customer, SUM(s.price) AS total FROM sales s,labels d,peak "
                     "WHERE s.k=d.k GROUP BY d.k HAVING SUM(s.price)>0.8*MAX(top)) "
                     "SELECT customer,total FROM best WHERE customer IN (SELECT item FROM freq)")
        for sql,expected in [(qualified,[[1,7.5]]),
                             # Both keys pass frequency. Key 2 would wrongly pass on
                             # its owner's local maximum of 3 instead of the global 7.5.
                             (qualified.replace("0.8*", "1.0*").replace("COUNT(*)>3","COUNT(*)>1"), []),
                             (qualified.replace("s.price<4", "s.price<0"), [])]:
            plan = compile_plan(sql, schemas)
            assert plan["strategy"] == "owned-dependent-aggregate"
            assert plan["owned_shards"] == [["sales","k"]]
            plans.append((plan,expected))
        fallback = compile_plan(qualified, schemas)
        for field in ("dependent_maps", "scalar_max", "scalar_threshold"):
            del fallback[field]
        plans.append((fallback, [[1,7.5]]))
        for sql in (qualified.replace("SELECT item FROM freq", "SELECT n FROM freq"),
                    qualified.replace("GROUP BY d.k HAVING COUNT", "GROUP BY ROLLUP(d.k) HAVING COUNT")):
            assert compile_plan(sql, schemas)["strategy"] != "owned-dependent-aggregate"
        # Two ranks contribute to each group, key 1 joins twice, key 3 never
        # matches, and the outer MAX must run after the per-key sums merge.
        nested = ("WITH totals AS (SELECT d.k, d.name, SUM(s.price*2) AS value, COUNT(*) AS n "
                  "FROM sales s JOIN labels d ON s.k=d.k GROUP BY d.k,d.name) "
                  "SELECT MAX(value), SUM(n) FROM totals")
        summed = compile_plan(nested, schemas)
        assert summed["strategy"] == "nested-partial-aggregate" and "labels" not in summed["map"]
        plans.append((summed, [[15.0, 6]]))
        # The same group occurs in every channel. Two ranks contribute
        # partials and duplicate dimension matches must multiply each channel.
        branches = [
            f"SELECT d.k, COUNT(*) AS n, '{tag}' AS channel FROM {table} s "
            f"JOIN labels d ON s.k=d.k {where} GROUP BY d.k"
            for table,tag,where in (("sales","a",""), ("facts","b",""), ("sales","c","WHERE s.price>10"))
        ]
        def channels(parts):
            return "WITH totals AS (" + " UNION ALL ".join(parts) + ") SELECT * FROM totals ORDER BY channel,k"

        union = compile_plan(channels(branches), schemas)
        assert union["strategy"] == "union-partial-aggregate" and union["drives"] == ["facts","sales"]
        assert len(union["branch_maps"]) == 3
        plans.append((union, [[1,4,"a"],[2,2,"a"],[1,6,"b"],[2,2,"b"]]))
        with_key = channels(branches).replace("SELECT d.k,", "SELECT s.k AS sk,d.k,").replace(
            "GROUP BY d.k", "GROUP BY s.k,d.k").split(" SELECT * FROM totals")[0]
        join_uses = with_key + (" SELECT a.n,b.n FROM totals a,totals b "
                                "WHERE a.channel='a' AND b.channel='b' AND a.sk=1")
        filtered = compile_plan(join_uses + " AND b.sk=1+1", schemas)
        assert all(" IN (1, 2)" in sql for sql in filtered["branch_maps"])
        plans.append((filtered, [[4,2]]))
        unfiltered = compile_plan(join_uses + " ORDER BY b.sk", schemas)
        assert all(" IN (" not in sql for sql in unfiltered["branch_maps"])
        plans.append((unfiltered, [[4,6],[4,2]]))
        for sql in (channels(branches).replace("UNION ALL","UNION DISTINCT",1),
                    channels(branches).replace("'b'", "'a'")):
            assert compile_plan(sql, schemas)["strategy"] != "union-partial-aggregate"
        for unsupported in (nested.replace("JOIN labels", "LEFT JOIN labels"),
                            nested.replace("SUM(s.price*2)", "SUM(DISTINCT s.price)"),
                            nested.replace("GROUP BY d.k,d.name", "GROUP BY ROLLUP(d.k,d.name)")):
            assert compile_plan(unsupported, schemas)["strategy"] != "nested-partial-aggregate"
        schemas["votes"] = {"name":"votes", "columns":["label"], "rows":10,
                            "shuffle_key_columns":["label"]}
        vote_sql = "SELECT label,COUNT(*) AS n FROM votes GROUP BY label ORDER BY n DESC LIMIT 1"
        grouped = compile_plan(vote_sql, schemas, group_shuffle=True)
        assert grouped["group_shuffle_limit"] == 1
        assert "group_shuffle_limit" not in compile_plan(vote_sql + " OFFSET 1", schemas, group_shuffle=True)
        plans.append((grouped, [["x",4]]))
        threshold = compile_plan(vote_sql, schemas, count_threshold=True)
        assert threshold["count_threshold_limit"] == 1
        plans.append((threshold, [["x",4]]))
        null_key = dict(threshold, map=threshold["map"].replace(
            "SELECT label", "SELECT CASE WHEN label='x' THEN NULL ELSE label END", 1))
        plans.append((null_key, [[None,4]]))
        plans.append((compile_plan(vote_sql.replace(" GROUP BY", " WHERE label='z' GROUP BY"),
                                   schemas, count_threshold=True), []))
        # Below-cutoff counts still matter: a contributes 9 on one rank;
        # x contributes 8 + 2 (the latter rank's partial count is below 5).
        tail = dict(threshold, map="SELECT label, SUM(CASE WHEN label='a' THEN 3 "
                    "WHEN label='x' AND (SELECT COUNT(*) FROM tlflock_shard_votes WHERE label='a')>0 "
                    "THEN 4 ELSE 1 END) FROM tlflock_shard_votes GROUP BY label")
        plans.append((tail, [["x",10]]))
        schemas["crowd"] = dict(schemas["votes"], name="crowd", rows=2052)
        wide = compile_plan(vote_sql.replace("votes", "crowd"), schemas, count_threshold=True)
        plans.append((wide, [["winner",2]]))
        # Only one peer exceeds the prefix budget. Both must replay their
        # cursors, including rows already consumed while deriving the cutoff.
        one_wide = compile_plan(vote_sql.replace("votes GROUP", "crowd WHERE label NOT LIKE '1-%' GROUP"),
                                schemas, count_threshold=True)
        plans.append((one_wide, [["winner",2]]))
        schemas["edges"] = dict(schemas["votes"], name="edges", columns=["scene","label"], rows=len(records))
        edge_sql = vote_sql.replace("votes GROUP", "edges WHERE scene='{}' GROUP")
        traffic_cases = [
            ("SELECT scene, COUNT(DISTINCT label) AS n FROM edges GROUP BY scene ORDER BY n DESC LIMIT 1",
             "count_candidates", [["tie", 41]]),
            ("SELECT scene, MIN(label), MAX(label), COUNT(*) AS n, COUNT(DISTINCT label) "
             "FROM edges WHERE scene='missing' GROUP BY scene ORDER BY n DESC LIMIT 1",
             "pair_count_slot", [["missing", "item0", winner, 115, 34]]),
            ("SELECT label, COUNT(*) AS n, COUNT(DISTINCT label) FROM crowd GROUP BY label ORDER BY n DESC LIMIT 1",
             "pair_count_slot", [["winner", 2, 1]]),
            ("SELECT k, AVG(CAST(v AS FLOAT64)) AS mean, COUNT(*) AS n, MIN(v) FROM facts "
             "GROUP BY k HAVING COUNT(*)>2 ORDER BY mean DESC LIMIT 5",
             "count_candidates", [[1, 3.0, 3, 2]]),
            ("SELECT 7, label, COUNT(*) AS n FROM votes GROUP BY 1,label ORDER BY n DESC LIMIT 1",
             "leading_constant", [[7, "x", 4]]),
        ]
        schemas["edges"]["shuffle_key_columns"] = ["scene", "label"]
        for sql, feature, expected in traffic_cases:
            plan = compile_plan(sql, schemas, count_threshold=True)
            assert feature in plan, (sql, plan)
            plans.append((plan, expected))
        owner_sql = ("SELECT k,v,COUNT(*) AS n,SUM(v),AVG(CAST(k AS FLOAT64)) "
                     "FROM facts GROUP BY k,v ORDER BY n DESC LIMIT 5")
        owner = compile_plan(owner_sql, schemas, count_threshold=True)["candidate_fallback"]
        assert owner.get("owner_key") == "k"
        # The five complete groups tie. Apply a total order only in the test.
        plans.append((dict(owner, reduce=owner["reduce"].replace("DESC", "DESC,1,2"),
                           exchange_source={"kind": "scan"}),
                      [[1,2,1,2,1.0],[1,3,1,3,1.0],[1,4,1,4,1.0],[2,2,1,2,2.0],[2,3,1,3,2.0]]))
        boundary = compile_plan(edge_sql.format("tie"), schemas, count_threshold=True)
        missing = compile_plan(edge_sql.format("missing"), schemas, count_threshold=True)
        assert boundary["count_prefix"] and missing["count_prefix"]
        plans.extend([(boundary, [["item39", 5]]), (missing, [[winner, 10]])])
        random_filter = compile_plan(vote_sql.replace(" GROUP BY", " WHERE RAND()>0.5 GROUP BY"),
                                     schemas, count_threshold=True)
        assert "count_prefix" not in random_filter
        empty = compile_plan(vote_sql.replace(" GROUP BY", " WHERE label='z' GROUP BY"), schemas,
                             group_shuffle=True)
        plans.append((empty, []))
        cases = [
            (
                "SELECT f.k, SUM(f.v) AS n FROM facts f JOIN refs r ON f.k=r.k "
                "GROUP BY f.k ORDER BY n DESC LIMIT 1",
                "partial-join-aggregate",
                [[2, 5]],
            ),
            (
                "WITH missing AS (SELECT k FROM refs) SELECT COUNT(*), SUM(v) FROM facts "
                "WHERE k NOT IN (SELECT k FROM missing)",
                "partitioned-scan",
                [[3, 9]],
            ),
        ]
        cases.append(("SELECT SUM(v) FROM facts AS f, refs AS r WHERE f.k=r.k AND r.k=2",
                      "replica-semijoin", [[5]]))
        from transfer_plan import replica_filter
        from sqlglot import parse_one
        graph = {
            "facts": dict(name="facts", columns=["fk"], rows=100000),
            "dates": dict(name="dates", columns=["id","week","year"], rows=100),
            "extras": dict(name="extras", columns=["id"], rows=100),
        }
        sql = ("SELECT * FROM facts f JOIN dates a ON (f.fk=a.id) "
               "JOIN dates b ON a.week=b.week LEFT JOIN extras e ON f.fk=e.id "
               "WHERE b.year=2001 AND e.id IS NULL")
        conditions = replica_filter(parse_one(sql), graph, "f")
        assert len(conditions) == 1 and conditions[0].count("FROM `dates`") == 2
        assert "extras" not in conditions[0]
        assert not replica_filter(parse_one(sql.replace("LEFT JOIN", "FULL JOIN")), graph, "f")
        # Keys 1 and 2 have multiple matches, and key 3 has no match.
        # Moving the equality under OR must preserve its NULL-extended rows.
        outer_sql = ("SELECT COUNT(*) FROM sales s LEFT JOIN facts f ON s.k=f.k, labels d "
                     "WHERE f.k=d.k AND d.name='A'")
        rejected = compile_plan(outer_sql, schemas)
        assert rejected["drive"] == "facts" and rejected["strategy"] == "replica-semijoin"
        plans.append((rejected, [[16]]))
        accepted = compile_plan(outer_sql.replace("f.k=d.k AND", "(f.k=d.k OR f.k IS NULL) AND"), schemas)
        assert accepted["drive"] == "sales" and " WHERE " not in accepted["map"]
        plans.append((accepted, [[22]]))
        # Equality in ON alone also leaves unmatched sales in the result.
        on_only = compile_plan("SELECT COUNT(*) FROM sales s LEFT JOIN facts f ON s.k=f.k "
                               "AND f.k=1", schemas)
        assert on_only["drive"] == "sales" and " WHERE " not in on_only["map"]
        plans.append((on_only, [[10]]))

        mixed = compile_plan("SELECT f.k,f.v FROM facts f WHERE f.k=1 AND ABS(f.v)=4 "
                             "ORDER BY f.v LIMIT 1", schemas)
        assert mixed["strategy"] == "filtered-scan" and "f.k = 1" in mixed["map"]
        assert "ABS" not in mixed["map"] and "LIMIT" not in mixed["map"]
        plans.append((mixed, [[1,4]]))
        disjunction = compile_plan(mixed["sql"].replace("AND ABS", "OR ABS"), schemas)
        assert "WHERE" not in disjunction["map"]
        plans.append((disjunction, [[1,2]]))

        selective = compile_plan("SELECT s.k,f.v FROM sales s LEFT JOIN facts f ON s.k=f.k "
                                 "WHERE s.price<3 AND (f.v=2 OR f.v=4) ORDER BY f.v", schemas)
        assert selective["drive"] == "sales" and "s.price < 3" in selective["map"]
        assert " IN (SELECT " in selective["map"] and " OR " in selective["map"]
        plans.append((selective, [[1,2],[1,2],[1,4],[1,4]]))
        nullable_or = compile_plan(selective["sql"].replace("s.price<3 AND ", "")
                                   .replace("f.v=4", "f.v IS NULL").replace("ORDER BY f.v", "ORDER BY s.k"), schemas)
        assert " IN (SELECT " not in nullable_or["map"]
        plans.append((nullable_or, [[1,2],[1,2],[2,2],[2,2],[3,None],[3,None]]))

        inline = compile_plan("SELECT s.k FROM sales s,labels d,(SELECT DISTINCT v AS keep FROM facts) a "
                              "WHERE s.k=d.k AND d.name='A' AND s.k=a.keep ORDER BY s.k", schemas)
        assert "FROM `labels`" in inline["map"] and "facts" not in inline["map"]
        plans.append((inline, [[2],[2]]))
        # UNION uses positions: slot 1 has different input and output names
        # in each arm. Both the union and the dimension contain duplicates.
        union_lookup = ("SELECT COUNT(*) FROM (SELECT f.v AS payload,f.k AS wanted FROM facts f "
                        "UNION ALL SELECT s.price AS wanted,s.k AS alternate FROM sales s) u "
                        "JOIN labels d ON u.wanted=d.k WHERE d.name='A'")
        positional = compile_plan(union_lookup.replace("f.k AS wanted", "f.v AS wanted"), schemas)
        assert positional["drive"] == "sales" and "`k` IN (SELECT" in positional["map"]
        assert "`f`.`v` IN (SELECT" in positional["reduce"]
        plans.append((positional, [[8]]))
        # One arm emits just a single nonmatching row. Filtering it before
        # LIMIT would instead select an extra matching row.
        limited_union = compile_plan(union_lookup.replace(
            "SELECT f.v AS payload,f.k AS wanted FROM facts f",
            "(SELECT f.v AS payload,f.v AS wanted FROM facts f ORDER BY f.v DESC LIMIT 1)"), schemas)
        assert " IN (SELECT" in limited_union["map"] and " IN (SELECT" not in limited_union["reduce"]
        plans.append((limited_union, [[6]]))
        for unsafe in (union_lookup.replace("UNION ALL", "UNION DISTINCT"),
                       union_lookup.replace("FROM sales s) u", "FROM sales s LIMIT 1) u"),
                       union_lookup.replace("s.k AS alternate", "s.price AS alternate"),
                       union_lookup.replace("JOIN labels", "LEFT JOIN labels").replace(
                           "d.name='A'", "d.name IS NULL OR u.wanted=1")):
            compiled = compile_plan(unsafe, schemas)
            assert " IN (SELECT" not in compiled["map"] and " IN (SELECT" not in compiled["reduce"]

        grouped = compile_plan("WITH totals AS (SELECT k AS id,SUM(v) AS n FROM facts GROUP BY k) "
                               "SELECT id,n FROM totals WHERE id BETWEEN 2 AND 7 AND n>4", schemas)
        assert "k BETWEEN 2 AND 7" in grouped["map"] and "n > 4" not in grouped["map"]
        plans.append((grouped, [[2,5]]))

        unmatched_group = compile_plan("WITH totals AS (SELECT k AS id,SUM(v) AS n FROM facts GROUP BY k) "
                                       "SELECT d.k FROM labels d LEFT JOIN totals t ON d.k=t.id "
                                       "WHERE t.id IS NULL", schemas)
        assert "IS NULL" not in unmatched_group["map"]
        plans.append((unmatched_group, []))

        projected = "SELECT x FROM (SELECT k AS x,v FROM facts{}) t WHERE x=2 ORDER BY x"
        simple = compile_plan(projected.format(""), schemas)
        assert "k = 2" in simple["map"]
        plans.append((simple, [[2],[2]]))
        barrier = compile_plan(projected.format(" ORDER BY k LIMIT 2"), schemas)
        assert "k = 2" not in barrier["map"]
        plans.append((barrier, []))

        cte = ("WITH agg AS (SELECT d.year AS yr, SUM(f.fk) AS total FROM facts f "
               "LEFT JOIN extras e ON f.fk=e.id JOIN dates d ON f.fk=d.id GROUP BY d.year")
        one_use = compile_plan(cte + ") SELECT * FROM agg WHERE yr=2000", graph)
        assert "d.year = 2000" in one_use["map"]
        limited = compile_plan(cte + " LIMIT 1) SELECT * FROM agg WHERE yr=2000", graph)
        assert "2000" not in limited["map"]
        twice = compile_plan(cte + ") SELECT a.total,b.total FROM agg a,agg b WHERE a.yr=2000", graph)
        assert "2000" not in twice["map"]
        filtered = compile_plan("SELECT COUNT(DISTINCT label) FROM types WHERE label <> ''", schemas)
        assert filtered["nonempty_column"] == "label"
        plans.append((filtered, [[2]]))
        cases.extend([
            ("SELECT AVG(CAST(v AS FLOAT64)) FROM facts",
             "partial-expression-aggregate", [[2.8]]),
            ("SELECT AVG(CAST(v AS FLOAT64)) FROM facts WHERE k=99",
             "partial-expression-aggregate", [[None]]),
            ("SELECT k+1 AS g, AVG(CAST(v AS FLOAT64)), COUNT(*) FROM facts "
             "GROUP BY g HAVING COUNT(*)>1 ORDER BY g",
             "partial-expression-aggregate", [[2,3.0,3],[3,2.5,2]]),
            ("SELECT k, AVG(CAST(v AS FLOAT64)), COUNT(*) AS c FROM facts "
             "GROUP BY k ORDER BY c DESC LIMIT 1",
             "partial-expression-aggregate", [[1,3.0,3]]),

            ("SELECT COUNT(DISTINCT k) FROM facts WHERE v IN (3, 4)",
             "filtered-scan", [[2]]),
            ("SELECT f.k FROM facts f WHERE f.k >= 1 ORDER BY f.v DESC, f.k LIMIT 1 OFFSET 1",
             "local-top-k", [[1]]),
            ("SELECT * FROM facts WHERE k=1 ORDER BY v DESC LIMIT 1",
             "local-top-k", [[1, 4]]),
            ("SELECT k FROM facts WHERE k=99 ORDER BY v LIMIT 2",
             "local-top-k", []),
        ])
        for sql in ("SELECT DISTINCT k FROM facts ORDER BY k LIMIT 2",
                    "SELECT v AS k FROM facts ORDER BY k LIMIT 2",
                    "SELECT k AS v, v AS k FROM facts ORDER BY v DESC LIMIT 2",
                    "SELECT * REPLACE(k AS v) FROM facts ORDER BY v DESC LIMIT 2",
                    "SELECT k FROM facts WHERE RAND()>0.1 ORDER BY k LIMIT 2",
                    "SELECT k FROM facts ORDER BY 1 LIMIT 2"):
            assert compile_plan(sql, schemas)["strategy"] != "local-top-k"
        alias_order_plan = compile_plan(
            "SELECT k AS v, v AS k FROM facts ORDER BY v DESC, k DESC LIMIT 2",
            schemas,
        )
        assert alias_order_plan["strategy"] != "local-top-k"
        plans.append((alias_order_plan, [[2, 3], [2, 2]]))
        direct_sql = ("SELECT r.k FROM refs AS r WHERE EXISTS (SELECT * FROM facts AS f, "
                      "refs AS d WHERE r.k=f.v AND f.k=d.k AND d.k=2)")
        direct = compile_plan(direct_sql, schemas)
        assert direct["exchange_source"]["slots"] == [0, 1]
        plans.append((direct, [[2]]))
        # Multiple matching rows on both ranks, plus NULL on each side of the
        # semijoin. Only the existing outer row may survive.
        nullable = dict(direct, strategy="filtered-scan",
                        map="SELECT CASE WHEN v=3 THEN NULL ELSE 2 END, "
                            "CASE WHEN v=4 THEN NULL ELSE 2 END FROM tlflock_shard_facts")
        plans.append((nullable, [[2]]))
        plans.append((dict(direct, strategy="filtered-scan",
                           map="SELECT 99,v FROM tlflock_shard_facts"), []))
        # A block truncated in transit, or an End with trailing bytes, cannot
        # produce a completed native result. Use the same installed files.
        source = direct["exchange_source"]
        layout = root / "layout"
        layout.write_text("2 0 1\n" + "".join(" ".join(pair) + "\n" for pair in source["types"]))
        for key in ("build", "reduce"):
            (root / key).write_text(source[key])
        for payload in (b"", struct.pack("<I", 16) + b"abc", bytes(5)):
            proc = subprocess.run([worker, "--exchange-source", ranks[0] / "data",
                                   layout, root / "build", root / "reduce"],
                                  input=payload, capture_output=True)
            assert proc.returncode and proc.stdout == b"1\n"

        assert compile_plan(direct_sql.replace("WHERE EXISTS", "WHERE NOT EXISTS"), schemas)["exchange_source"] == {"kind": "scan"}
        for sql, strategy, expected in cases:
            plan = compile_plan(sql, schemas)
            assert plan["strategy"] == strategy
            plans.append((plan, expected))
    for legacy_peer in (False, True):
        with ExitStack() as stack, ThreadPoolExecutor(2) as pool:
            peers = [
                stack.enter_context(Exchange(i, 2, "127.0.0.1", p, 15))
                for i, p in enumerate(ranks)
            ]
            # Simulate a rank from before binary Gather was advertised.
            if legacy_peer:
                peers[1].endpoint.pop("block_frames")
                peers[1].endpoint.pop("count_threshold")
            endpoints = [peer.endpoint for peer in peers]
            list(pool.map(lambda peer: peer.connect(endpoints), peers))
            assert all(peer.binary_gather == (not legacy_peer) for peer in peers)
            selected = plans
            if legacy_peer:
                selected = plans[:1] + [case for case in plans if "group_shuffle_limit" in case[0] or "count_threshold_limit" in case[0]]
            for attempt, (plan, expected) in enumerate(selected, 1):

                def run(rank):
                    return execute(peers[rank], attempt, attempt, plan, worker, ranks[rank])

                (rows, local), (other, remote) = pool.map(run, range(2))
                assert rows == expected and not other, (plan, rows, expected)
                if "pair_count_slot" in plan:
                    pruned = plan["drive"] != "crowd"
                    assert local["candidate_pruned"] == remote["candidate_pruned"] == pruned
                if local.get("count_fallback") is False:
                    assert remote["count_fallback"] is False
                    assert local["gather_rows"] == local["map_rows"] + remote["map_rows"]
                    if plan is boundary:
                        assert (local["count_expansion"], remote["count_expansion"]) == ("boundary", None)
                    if plan is missing:
                        assert (local["count_expansion"], remote["count_expansion"]) == (None, "missing-count")
                    if plan is threshold:
                        assert local["count_expansion"] is None and remote["count_expansion"] is None
                    if plan is tail:
                        assert remote["lookup_keys"] > 0
                    continue
                if plan.get("count_threshold_limit") and peers[0].count_threshold:
                    assert plan in (wide, one_wide) and local["count_fallback"] and remote["count_fallback"]
                assert local["gather_seconds"] >= 0 and remote["gather_seconds"] >= 0
                assert local["finish_seconds"] >= 0
                if plan.get("group_shuffle_limit") and peers[0].group_shuffle:
                    assert local["shuffle_rows"] + remote["shuffle_rows"] == local["owned_rows"] + remote["owned_rows"]
                    assert max(local["map_rows"], remote["map_rows"]) <= plan["group_shuffle_limit"]
                else:
                    assert "finish_seconds" not in remote
                assert local["gather_rows"] == local["map_rows"] + remote["map_rows"]
                if "exchange_source" in plan:
                    assert local["exchange_source"] and local["exchange_spool_bytes"] == 0
                if plan["strategy"] == "local-top-k":
                    bound = 2 if "OFFSET" in plan["sql"] else int(plan["sql"].split()[-1])
                    assert max(local["map_rows"], remote["map_rows"]) <= bound
                elif remote["map_rows"]:
                    assert remote["cross"] > 0


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        check(Path(tmp), *sys.argv[1:])
