from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import hashlib
import io
import json
import tempfile
from pathlib import Path
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import block_frames
from exchange import Exchange
from coordinator import collect, tokens
import join
import protocol
from node import native_rows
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


if __name__ == "__main__":
    unittest.main()
