"""Two disjoint ranks, remote-only keys, duplicate matches and empty SUM."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
import subprocess
import sys
import tempfile
from unittest.mock import patch

from exchange import Exchange
from transfer_task import Domain, execute


def check(root, importer, worker):
    tables = {
        "f": ([[1, 2, 10], [7, 2, 99]], [[1, 2, 5], [3, 4, 11]]),
        "a": ([[3]], [[1], [1]]),
        "b": ([[2], [2]], [[4]]),
    }
    columns = {"f": ["a", "b", "v"], "a": ["k"], "b": ["k"]}
    edges = [[["f", "a"], ["a", "k"]], [["f", "b"], ["b", "k"]]]
    base = dict(
        root="f",
        edges=edges,
        columns=columns,
        scans={
            r: "SELECT " + ",".join(cols) + " FROM " + r for r, cols in columns.items()
        },
        aggregates=[["count", None], ["sum", ["f", "v"]], ["sum0", ["f", "v"]]],
    )
    sql = "SELECT COUNT(*),SUM(f.v),COALESCE(SUM(f.v),0) FROM f JOIN a ON f.a=a.k JOIN b ON f.b=b.k"
    try:
        from transfer_plan import sharded_plan
    except ModuleNotFoundError as e:
        if e.name != "sqlglot":
            raise
    else:
        schema = {
            r: dict(
                name=r, columns=dict.fromkeys(cols, "I"), rows=sum(map(len, tables[r]))
            )
            for r, cols in columns.items()
        }
        base = sharded_plan(sql, schema, "forward")
        for invalid in (
            sql.replace("JOIN a", "LEFT JOIN a"),
            sql + " AND a.k=b.k",
            sql + " LIMIT 1",
            sql.replace("SUM(f.v)", "SUM(DISTINCT f.v)"),
        ):
            try:
                sharded_plan(invalid, schema, "both")
            except ValueError:
                pass
            else:
                raise AssertionError(invalid)
    paths = []
    for rank in range(2):
        src = root / f"src{rank}"
        src.mkdir()
        schema = []
        for name, pair in tables.items():
            rows = pair[rank]
            schema.append(
                f"{name} {len(rows)} " + " ".join(f"{col} I" for col in columns[name])
            )
            (src / (name + ".tbl")).write_text(
                "".join("|".join(map(str, row)) + "\n" for row in rows)
            )
        (src / "schema.txt").write_text("\n".join(schema) + "\n")
        dst = root / f"r{rank}"
        subprocess.run([importer, src, dst], check=True)
        paths.append(dst)
    with ExitStack() as stack, ThreadPoolExecutor(2) as pool, patch(
        "transfer_task.EXACT_LIMIT", 1
    ):
        peers = [
            stack.enter_context(Exchange(i, 2, "127.0.0.1", d, 10))
            for i, d in enumerate(paths)
        ]
        ep = [p.endpoint for p in peers]
        list(pool.map(lambda p: p.connect(ep), peers))
        for attempt, (mode, empty) in enumerate(
            [("off", False), ("forward", False), ("both", False), ("both", True)], 1
        ):
            plan = dict(base, mode=mode)
            if empty:
                plan["scans"] = dict(base["scans"], a="SELECT k FROM a WHERE k=42")

            def run(i):
                return execute(peers[i], attempt, 1, plan, worker, paths[i])

            (result, stats), (other, _) = pool.map(run, range(2))
            assert result == ([[0, None, 0]] if empty else [[9, 71, 71]]) and not other
            filters = [s for s in stats["stages"] if "encoding" in s]
            assert len(filters) == {"off": 0, "forward": 2, "both": 4}[mode]
            if mode != "off" and not empty:
                assert any(s["encoding"] == "bloom" for s in filters)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        check(Path(tmp), *sys.argv[1:])
