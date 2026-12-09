from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import hashlib
import importlib
import io
import json
import re
import socket
import sys
import tarfile
import tempfile
from pathlib import Path
import unittest
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

import block_frames
from exchange import Exchange
from coordinator import collect, run as run_coordinator, tokens
import join
import node
import protocol
from node import native_rows, restore
from protocol import send
from tpch import combine, encode_shuffle_key, finalize, fragments, owner, queries


class FlockTest(unittest.TestCase):
    def test_transient_scan_compression_requires_scratch_space(self):
        from catalog_task import finish_environment

        with patch.dict("os.environ", {}, clear=True), patch(
            "catalog_task.shutil.disk_usage", return_value=SimpleNamespace(free=4000)
        ):
            self.assertIsNone(finish_environment(".", "partial-aggregate", 1000, 20, 5))
            self.assertIsNone(finish_environment(".", "partitioned-scan", 1000, 30, 5))
            env = finish_environment(".", "partitioned-scan", 1000, 20, 5)
            self.assertEqual(env["TINYLAMB_DISABLE_TLCS_COMPRESSION"], "1")
            self.assertEqual(env, finish_environment(".", "filtered-scan", 1000, 20, 5))
            with patch.dict("os.environ", TINYLAMB_FORCE_SCHEME="1"):
                self.assertIsNone(finish_environment(".", "partitioned-scan", 1000, 20, 5))

    def test_binary_exchange_boundaries(self):
        stream = io.BytesIO()
        tag = dict(query=72, attempt=3)
        blocks = [bytes(range(64)), b"12345678"]
        size = block_frames.send_blocks(stream, tag, blocks)
        end = block_frames.send_end(stream, dict(**tag, end=2))
        data = stream.getvalue()
        stream.seek(0)

        batch, consumed = block_frames.receive_blocks(stream)
        self.assertEqual((batch, consumed), (dict(**tag, rows=blocks), size))
        self.assertEqual(block_frames.receive_blocks(stream), (dict(**tag, end=2), end))
        for damaged in (data[:2], data[:size - 1],
                        block_frames.HEADER.pack(block_frames.MAGIC, 72, 3, 1, 4)
                        + block_frames.LENGTH.pack(32)):
            with self.assertRaises(ValueError):
                block_frames.receive_blocks(io.BytesIO(damaged))

    def test_binary_exchange_splits_oversized_multi_block_batch(self):
        stream = io.BytesIO()
        tag = dict(query=7, attempt=1)
        blocks = [b"a" * 32, b"b" * 32, b"c" * 32]
        with patch.object(block_frames, "MAX_FRAME", 40):
            total = block_frames.send_blocks(stream, tag, blocks)
        self.assertGreater(total, 0)
        stream.seek(0)
        received = []
        while stream.tell() < len(stream.getvalue()):
            frame, _ = block_frames.receive_blocks(stream)
            received.extend(frame["rows"])
        self.assertEqual(received, blocks)

    def test_single_worker_exchange_marks_threshold_and_shuffle_inert(self):
        with tempfile.TemporaryDirectory() as tmp:
            with Exchange(0, 1, "127.0.0.1", Path(tmp), 4) as ex:
                ex.connect([None])
                self.assertTrue(ex.binary_gather)
                self.assertFalse(ex.count_threshold)
                self.assertFalse(ex.group_shuffle)

    def test_shuffle_key_encoding_matches_original_bytes_and_rank(self):
        strings = ["", 'a"b', "a\\b", "a,b]", "雪🚀", "é", "e\u0301",
                   "".join(chr(n) for n in range(32))]
        integers = [0, -1, -(2**63), 2**63 - 1, 2**70]
        keys = [[n] for n in integers]
        keys += [[a, b, n] for a in strings for b in strings for n in integers]
        keys += [[], [None], [True], [1.0], [-0.0], ["1"], [2, 3],
                 ["a", "b", None], ["a", "b", False], [1, "b", 2], ["x", None, 4]]

        for key in keys:
            expected = json.dumps(key, separators=(",", ":"), ensure_ascii=False).encode()
            prefix = int.from_bytes(hashlib.sha256(expected).digest()[:8], "big")
            with self.subTest(key=key):
                self.assertEqual(encode_shuffle_key(key), expected)
                for ranks in (1, 2, 3, 7, 64):
                    self.assertEqual(owner(key, ranks), prefix % ranks)

    def test_native_batches_preserve_row_order_lengths_and_end(self):
        def read(frames):
            stdout = io.BytesIO()
            for frame in frames:
                send(stdout, frame)
            stdout.seek(0)
            proc = SimpleNamespace(stdin=io.BytesIO(), stdout=stdout)
            result = list(native_rows(proc, 16))
            self.assertEqual(proc.stdin.getvalue(), b"16\n")
            return result

        rows = [[42], ["a"], [None]]
        sizes = [send(io.BytesIO(), {"row": row}) for row in rows]
        batch = dict(rows=rows[:2], sizes=sizes[:2])
        frames = [batch, dict(row=rows[2]), dict(end=3)]
        self.assertEqual(read(frames), list(zip(rows, sizes)))
        self.assertEqual(read([dict(end=0)]), [])
        for invalid in ([batch], [batch, dict(end=1)], [dict(rows=rows, sizes=[11])],
                        [dict(rows=[], sizes=[])], [dict(rows=rows, sizes=[0]*3)],
                        [dict(rows=[[0]]*129, sizes=[12]*129)]):
            with self.assertRaises(ValueError):
                read(invalid)
        with patch("node.MAX_EXCHANGE", sum(sizes) - 1), self.assertRaises(ValueError):
            read(frames)

    def test_join_selection_uses_projected_bytes_and_build_budget(self):
        tables = {t: dict(rows=1000, columns={"k": "I", "v": "S"},
                          column_bytes={"k": 3000, "v": 200000}) for t in ("a", "b")}
        sql = "SELECT a.v FROM a JOIN b ON a.k=b.k"
        self.assertEqual(join.plan(sql, tables, 4)["strategy"], "broadcast")
        self.assertEqual(join.plan(sql, tables, 4)["build"], "b")
        self.assertEqual(join.plan(sql.replace("a.v", "*"), tables, 4)["strategy"], "shuffle")
        with patch("join.BROADCAST_BUILD_BYTES", 1000):
            self.assertEqual(join.plan(sql, tables, 4)["strategy"], "shuffle")
        for invalid in (sql + " WHERE a.k=0", sql + "; DROP TABLE a", sql.replace("b.k", "b.v"),
                        sql.replace("b.k", "a.k"), sql.replace("a.v", "a.missing")):
            with self.assertRaises(ValueError):
                join.plan(invalid, tables, 2)

    def test_wide_exchange_batches_split_without_losing_rows(self):
        stream = io.BytesIO()
        rows = [["雪" * 8] for _ in range(7)]
        with patch("protocol.MAX_FRAME", 100):
            written = protocol.send_rows(stream, {"attempt": 1}, rows)
            self.assertEqual(written, stream.tell())
            stream.seek(0)
            decoded = []
            while stream.tell() < written:
                decoded.extend(protocol.receive(stream)[0]["rows"])
            self.assertEqual(decoded, rows)
            with self.assertRaises(protocol.FrameTooLarge):
                protocol.send_rows(stream, {}, [["a" * 100]])

    def test_catalog(self):
        catalog = queries(Path(__file__).resolve().parents[2]/"benchmark/tpch_queries.hpp", 1)
        self.assertEqual(len(fragments(catalog)), 22)
        self.assertEqual(tokens("SELECT  'AIR REG';"), tokens("select 'AIR REG'"))
        self.assertNotEqual(tokens("select 'AIR REG'"), tokens("select 'AIR  REG'"))

    def test_incomplete_attempt(self):
        for tail in (None, dict(attempt=0, end=1), dict(attempt=1, end=2)):
            frames = io.BytesIO()
            send(frames, dict(attempt=1, rows=[[12]]))
            if tail:
                send(frames, tail)
            frames.seek(0)
            with self.assertRaises(ValueError):
                collect(frames, 1, 4096)

    def test_global_max_after_shuffle(self):
        data = [[1, "s1", "a", "p", 5], [2, "s2", "b", "p", 9],
                [1, "s1", "a", "p", 4]]
        partitions = [[], []]
        for row in data:
            partitions[owner(row[:4], 2)].append(row)
        gathered = [row for part in partitions for row in combine(15, part)]
        self.assertEqual([r[0] for r in finalize(15, gathered, 1)], [1, 2])

    def mesh(self, stack, size):
        workers = []
        for rank in range(size):
            root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
            workers.append(stack.enter_context(Exchange(rank, size, "127.0.0.1", root, 4)))
        endpoints = [worker.endpoint for worker in workers]
        with ThreadPoolExecutor(size) as pool:
            list(pool.map(lambda w: w.connect(endpoints), workers))
        return workers

    def test_three_way_shuffle_across_attempts(self):
        with ExitStack() as stack, ThreadPoolExecutor(3) as pool:
            workers = self.mesh(stack, 3)
            for attempt, lengths in enumerate(([1200, 950, 400], [13, 0, 1]), 1):
                sources = [[[n % 77, rank, n] for n in range(length)]
                           for rank, length in enumerate(lengths)]

                def exchange(rank):
                    return workers[rank].partition(4, attempt, ((row, 30) for row in sources[rank]))

                results = list(pool.map(exchange, range(3)))

                for rank, (rows, stats) in enumerate(results):
                    expected = [row for source in sources for row in source if owner(row[:1], 3) == rank]
                    self.assertEqual(expected, rows)
                    local = sum(owner(row[:1], 3) == rank for row in sources[rank])
                    self.assertEqual(stats["cross"], lengths[rank] - local)
                self.assertEqual(sum(s["peer_bytes_sent"] for _, s in results),
                                 sum(s["peer_bytes_received"] for _, s in results))

    def test_single_rank_uses_only_local_rows(self):
        with ExitStack() as stack:
            worker, = self.mesh(stack, 1)
            rows, stats = worker.partition(6, 1, [([42], 8)])

        self.assertEqual(rows, [[42]])
        self.assertEqual((stats["cross"], stats["peer_bytes_sent"]), (0, 0))

    def test_filter_barrier_requires_one_domain_per_rank(self):
        with ExitStack() as stack, ThreadPoolExecutor(2) as pool:
            peers = self.mesh(stack, 2)
            def send_domains(rank):
                # The aggregate count is correct while one contributor is absent.
                parts = [([1], 8), ([2], 8)] if rank == 0 else []
                return peers[rank].partition("domain", 1, parts, route="broadcast", one_per_source=True)
            calls = [pool.submit(send_domains, i) for i in range(2)]
            failures = [call.exception() for call in calls]
            self.assertTrue(all(isinstance(e, (OSError, ValueError)) for e in failures))
            self.assertTrue(any("one contribution" in str(e) for e in failures))

    def test_incomplete_remote_stream_aborts(self):
        with ExitStack() as stack:
            first, second = self.mesh(stack, 2)
            send(first.outputs[1], dict(attempt=1, query=6, end=1))

            with self.assertRaisesRegex(ValueError, "incomplete shuffle"):
                second.partition(6, 1, [])

    def test_empty_nullable_sum(self):
        self.assertEqual(finalize(17, combine(17, [[None], [None]]), 1), [[None]])
        self.assertEqual(finalize(17, combine(17, [[None], [21]]), 1), [[3]])

    def test_restore_recovers_after_partial_failure_on_reused_root(self):
        def make_tar(entries):
            buf = io.BytesIO()
            with tarfile.open(fileobj=buf, mode="w:") as tar:
                for name, payload in entries.items():
                    info = tarfile.TarInfo(name)
                    info.size = len(payload)
                    tar.addfile(info, io.BytesIO(payload))
            return buf.getvalue()

        valid_tar = make_tar({"data.db": b"checkpoint-ok", "data.log": b"wal-ok"})
        valid_desc = dict(bytes=len(valid_tar), sha256=hashlib.sha256(valid_tar).hexdigest())
        bad_member_tar = make_tar({"data.db": b"partial", "evil.txt": b"nope"})
        bad_member_desc = dict(bytes=len(bad_member_tar), sha256=hashlib.sha256(bad_member_tar).hexdigest())
        no_ckpt_tar = make_tar({"data.log": b"wal-only"})
        no_ckpt_desc = dict(bytes=len(no_ckpt_tar), sha256=hashlib.sha256(no_ckpt_tar).hexdigest())

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # Pre-existing stale remnants from an abrupt crash should not poison retries.
            (root / "download.tar").write_bytes(b"stale-archive")
            (root / "data.db").write_bytes(b"stale-db")

            with patch.object(node.ssl, "create_default_context", return_value=None):
                with patch.object(node, "urlopen", side_effect=lambda *a, **kw: io.BytesIO(valid_tar)):
                    with self.assertRaisesRegex(ValueError, "oversized image"):
                        restore(root, "https://example.invalid/img.tar", None,
                                dict(bytes=10, sha256="0" * 64))

                with patch.object(node, "urlopen", side_effect=lambda *a, **kw: io.BytesIO(bad_member_tar)):
                    with self.assertRaisesRegex(ValueError, "unexpected database archive member"):
                        restore(root, "https://example.invalid/img.tar", None, bad_member_desc)

                with patch.object(node, "urlopen", side_effect=lambda *a, **kw: io.BytesIO(no_ckpt_tar)):
                    with self.assertRaisesRegex(ValueError, "image has no checkpoint"):
                        restore(root, "https://example.invalid/img.tar", None, no_ckpt_desc)

                with patch.object(node, "urlopen", side_effect=lambda *a, **kw: io.BytesIO(valid_tar)):
                    restore(root, "https://example.invalid/img.tar", None, valid_desc)

            self.assertEqual((root / "data.db").read_bytes(), b"checkpoint-ok")
            self.assertEqual((root / "data.log").read_bytes(), b"wal-ok")
            self.assertFalse((root / "download.tar").exists())
            self.assertEqual(list(root.glob(".restore-*")), [])

    def test_restore_rejects_sparse_tar_bomb(self):
        # Craft a tiny GNU sparse tar header claiming a 100 MiB data.db file.
        header = bytearray(512)
        header[0:7] = b"data.db"
        header[100:108] = b"0000644\0"
        header[108:116] = b"0000000\0"
        header[116:124] = b"0000000\0"
        header[124:136] = b"00000000000\0"  # 0 stored data bytes
        header[136:148] = b"00000000000\0"
        header[148:156] = b"        "
        header[156:157] = tarfile.GNUTYPE_SPARSE
        header[257:263] = b"ustar "
        header[263:265] = b" \0"
        # realsize field at offset 483..495 (octal 100 MiB)
        header[483:495] = f"{100 * 1024 * 1024:011o}\0".encode("ascii")
        chksum = sum(header)
        header[148:156] = f"{chksum:06o}\0 ".encode("ascii")
        sparse_tar = bytes(header) + b"\0" * 1024
        desc = dict(bytes=len(sparse_tar), sha256=hashlib.sha256(sparse_tar).hexdigest())

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with patch.object(node.ssl, "create_default_context", return_value=None):
                with patch.object(node, "urlopen", side_effect=lambda *a, **kw: io.BytesIO(sparse_tar)):
                    with self.assertRaisesRegex(ValueError, "unexpected database archive member|oversized extracted image"):
                        restore(root, "https://example.invalid/sparse.tar", None, desc)
            self.assertFalse((root / "data.db").exists())

    def test_catalog_coordinator_rejects_unknown_and_ambiguous_sql(self):
        def make_cap(entries):
            manifest = json.dumps(dict(
                version=1,
                layout="catalog",
                images=[dict(rank=0, bytes=1, sha256="0" * 64)],
                catalog=[dict(sql=s, strategy="partitioned-scan") for s in entries],
            ))
            return dict(
                manifest=manifest,
                snapshot=hashlib.sha256(manifest.encode()).hexdigest(),
                urls=["https://example.invalid/0.tar"],
            )

        cap_unique = make_cap(["SELECT 1", "SELECT 2"])
        with self.assertRaisesRegex(ValueError, "outside the installed catalog"):
            list(run_coordinator([["true"]], cap_unique, None, ["SELECT 999"], 5))

        cap_dup = make_cap(["SELECT 1", "SELECT 1", "SELECT 2"])
        with self.assertRaisesRegex(ValueError, "ambiguous SQL"):
            list(run_coordinator([["true"]], cap_dup, None, ["SELECT 1"], 5))

    def test_join_input_describe_is_distinct_from_exchange_source(self):
        here = Path(__file__).resolve().parent
        join_hdr = (here / "join_input.hpp").read_text()
        exchange_hdr = (here / "exchange_source.hpp").read_text()
        join_match = re.search(r'Describe\(\) const override\s*\{\s*return "([^"]+)";\s*\}', join_hdr)
        exchange_match = re.search(r'Describe\(\) const override\s*\{\s*return "([^"]+)";\s*\}', exchange_hdr)
        self.assertIsNotNone(join_match)
        self.assertIsNotNone(exchange_match)
        self.assertEqual(join_match.group(1), "JoinInput")
        self.assertEqual(exchange_match.group(1), "ExchangeSource")

    def test_exchange_connect_closes_sockets_on_dial_failure(self):
        with ExitStack() as stack:
            roots = [Path(stack.enter_context(tempfile.TemporaryDirectory())) for _ in range(3)]
            w0 = stack.enter_context(Exchange(0, 3, "127.0.0.1", roots[0], 4))
            w1 = stack.enter_context(Exchange(1, 3, "127.0.0.1", roots[1], 4))
            w2 = stack.enter_context(Exchange(2, 3, "127.0.0.1", roots[2], 4))
            endpoints = [w0.endpoint, w1.endpoint, w2.endpoint]
            # Shut down peer 2's listener so peer 0 dials peer 1 successfully,
            # then fails dialing peer 2.
            w2.listener.close()

            opened_sockets = []
            real_create_connection = socket.create_connection

            def tracking_create_connection(*args, **kwargs):
                sock = real_create_connection(*args, **kwargs)
                opened_sockets.append(sock)
                return sock

            with patch("exchange.socket.create_connection", side_effect=tracking_create_connection):
                with ThreadPoolExecutor(2) as pool:
                    f0 = pool.submit(w0.connect, endpoints)
                    f1 = pool.submit(w1.connect, endpoints)
                    e0 = f0.exception()
                    e1 = f1.exception()

            self.assertIsInstance(e0, (OSError, ValueError))
            self.assertIsInstance(e1, (OSError, ValueError))
            self.assertEqual(w0.inputs, {})
            self.assertEqual(w0.outputs, {})
            self.assertEqual(w0.sockets, [])
            self.assertEqual(w1.inputs, {})
            self.assertEqual(w1.outputs, {})
            self.assertEqual(w1.sockets, [])
            self.assertEqual(w0.listener.fileno(), -1)
            self.assertEqual(w1.listener.fileno(), -1)
            self.assertTrue(all(s.fileno() == -1 for s in opened_sockets))

    def test_catalog_snapshot_build_splits_worker_and_sql_errors(self):
        stubs = {}
        try:
            import sqlglot  # noqa: F401
        except ModuleNotFoundError:
            class _Exp:
                def __getattr__(self, name):
                    return type(name, (), {})

            sqlglot_mod = ModuleType("sqlglot")
            sqlglot_mod.exp = _Exp()
            sqlglot_mod.parse = lambda *a, **kw: []
            sqlglot_mod.parse_one = lambda *a, **kw: None
            opt_mod = ModuleType("sqlglot.optimizer")
            scope_mod = ModuleType("sqlglot.optimizer.scope")
            scope_mod.traverse_scope = lambda *a, **kw: []
            stubs = {
                "sqlglot": sqlglot_mod,
                "sqlglot.optimizer": opt_mod,
                "sqlglot.optimizer.scope": scope_mod,
            }

        with patch.dict(sys.modules, stubs):
            catalog_snapshot = importlib.import_module("catalog_snapshot")
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                with self.assertRaisesRegex(ValueError, "empty SQL list") as ctx:
                    catalog_snapshot.build(root / "db", [], root / "out", Path("worker"), 4)
                self.assertNotIn("1..64 workers", str(ctx.exception))

                for bad_peers in (0, 65):
                    with self.assertRaisesRegex(ValueError, "1..64 workers"):
                        catalog_snapshot.build(root / "db", ["SELECT 1"], root / "out", Path("worker"), bad_peers)

    def test_coordinator_cli_rejects_invalid_inputs_and_timeout(self):
        import subprocess
        coord_py = Path(__file__).resolve().parent / "coordinator.py"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            valid_cluster = root / "cluster.json"
            valid_cluster.write_text(json.dumps([["true"]]))
            bad_json = root / "bad.json"
            bad_json.write_text("{not-json")
            list_json = root / "list.json"
            list_json.write_text("[]")
            valid_manifest = json.dumps(dict(version=1, layout="catalog", images=[dict(rank=0)], catalog=[]))
            valid_snap = root / "snap.json"
            valid_snap.write_text(json.dumps(dict(
                manifest=valid_manifest,
                snapshot=hashlib.sha256(valid_manifest.encode()).hexdigest(),
                urls=["https://example.invalid/0.tar"],
            )))

            cases = [
                (["--cluster", str(root / "missing.json"), "--snapshot", str(valid_snap), "--all"],
                 "coordinator: invalid cluster file"),
                (["--cluster", str(bad_json), "--snapshot", str(valid_snap), "--all"],
                 "coordinator: invalid cluster file"),
                (["--cluster", str(list_json), "--snapshot", str(valid_snap), "--all"],
                 "coordinator: invalid cluster file"),
                (["--cluster", str(valid_cluster), "--snapshot", str(root / "missing_snap.json"), "--all"],
                 "coordinator: invalid snapshot file"),
                (["--cluster", str(valid_cluster), "--snapshot", str(bad_json), "--all"],
                 "coordinator: invalid snapshot file"),
                (["--cluster", str(valid_cluster), "--snapshot", str(list_json), "--all"],
                 "coordinator: invalid snapshot file"),
                (["--cluster", str(valid_cluster), "--snapshot", str(valid_snap), "--all", "--timeout", "0"],
                 "positive integer"),
                (["--cluster", str(valid_cluster), "--snapshot", str(valid_snap), "--all", "--timeout", "-5"],
                 "positive integer"),
            ]
            for argv, expected in cases:
                with self.subTest(argv=argv):
                    proc = subprocess.run(
                        [sys.executable, str(coord_py), *argv],
                        capture_output=True, text=True, check=False,
                    )
                    self.assertEqual(proc.returncode, 2, proc.stderr)
                    self.assertIn(expected, proc.stderr)
                    self.assertNotIn("Traceback", proc.stderr)

        with self.assertRaisesRegex(ValueError, "timeout"):
            list(run_coordinator([["true"]], {}, None, None, 0))
        with self.assertRaisesRegex(ValueError, "timeout"):
            list(run_coordinator([["true"]], {}, None, None, -1))
        with self.assertRaisesRegex(ValueError, "JSON object"):
            list(run_coordinator([["true"]], [], None, None, 5))

    def test_node_shutdown_worker_escalates_to_sigkill(self):
        import signal
        import subprocess
        import node as flock_node

        proc = subprocess.Popen(
            [
                sys.executable,
                "-c",
                "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                "print('ready', flush=True); time.sleep(30)",
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        try:
            assert proc.stdout.readline().strip() == "ready"
            flock_node._shutdown_worker(proc, timeout=0.1)
            self.assertEqual(proc.poll(), -signal.SIGKILL)
        finally:
            if proc.stdout is not None:
                proc.stdout.close()
            if proc.poll() is None:
                proc.kill()
                proc.wait()

    def test_local_top_k_bound_rejects_aliased_projection_and_mismatched_order_col(self):
        class _Column:
            def __init__(self, name, table="", db="", catalog="", alias=""):
                self.name = name
                self.table = table
                self.db = db
                self.catalog = catalog
                self.alias = alias

        class _Alias:
            def __init__(self, this, alias):
                self.this = this
                self.alias = alias

        class _Star:
            def __init__(self, **args):
                self.args = args

        class _Literal:
            def __init__(self, val):
                self.this = str(val)
                self.is_int = True

        class _Node:
            def __init__(self, **args):
                self.args = args
                self.expressions = args.get("expressions", [])
                self.expression = args.get("expression")
                self.this = args.get("this")

            def find_all(self, cls):
                if cls is _Star:
                    return [e for e in self.expressions if isinstance(e, _Star)]
                return []

        class _Exp:
            Column = _Column
            Star = _Star
            Literal = _Literal

            def __getattr__(self, name):
                return type(name, (), {})

        sqlglot_mod = ModuleType("sqlglot")
        sqlglot_mod.exp = _Exp()
        sqlglot_mod.parse = lambda *a, **kw: []
        sqlglot_mod.parse_one = lambda *a, **kw: None
        opt_mod = ModuleType("sqlglot.optimizer")
        scope_mod = ModuleType("sqlglot.optimizer.scope")
        scope_mod.traverse_scope = lambda *a, **kw: []
        stubs = {
            "sqlglot": sqlglot_mod,
            "sqlglot.optimizer": opt_mod,
            "sqlglot.optimizer.scope": scope_mod,
        }
        with patch.dict(sys.modules, stubs):
            sys.modules.pop("catalog_snapshot", None)
            import catalog_snapshot as cs

            limit2 = _Node(expression=_Literal(2))
            order_b = _Node(expressions=[_Node(this=_Column("b"))])
            plain = _Node(
                expressions=[_Column("a"), _Column("b")],
                from_=_Node(),
                order=order_b,
                limit=limit2,
            )
            aliased = _Node(
                expressions=[_Alias(_Column("a"), "b"), _Column("c")],
                from_=_Node(),
                order=order_b,
                limit=limit2,
            )
            col_with_alias = _Node(
                expressions=[_Column("a", alias="b"), _Column("c")],
                from_=_Node(),
                order=order_b,
                limit=limit2,
            )
            bad_qualifier = _Node(
                expressions=[_Column("a"), _Column("b")],
                from_=_Node(),
                order=_Node(expressions=[_Node(this=_Column("b", table="other"))]),
                limit=limit2,
            )
            self.assertEqual(cs.local_top_k_bound(plain, available={"a", "b"}, source_alias="t"), 2)
            self.assertIsNone(cs.local_top_k_bound(aliased, available={"a", "b", "c"}, source_alias="t"))
            self.assertIsNone(cs.local_top_k_bound(col_with_alias, available={"a", "b", "c"}, source_alias="t"))
            self.assertIsNone(cs.local_top_k_bound(bad_qualifier, available={"a", "b"}, source_alias="t"))
            self.assertIsNone(cs.local_top_k_bound(plain, available={"a"}, source_alias="t"))


if __name__ == "__main__":
    unittest.main()
