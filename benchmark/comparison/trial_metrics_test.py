import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from trial_metrics import add_htap_comparisons, main, window_metrics


class TrialMetricsTest(unittest.TestCase):
    def htap_windows(self):
        common = dict(trial=3, rows=10000, seconds=60, warmup=10, trial_seed=100,
                      fresh_trials=True, valid=True, p99_ms=99)
        return [dict(common, workload='htap', clients=4, roles={'reader': 2, 'transaction': 20},
                     role_latency={'reader': {'p99_ms': 400}, 'transaction': {'p99_ms': 6}}),
                dict(common, workload='read_write', clients=3, roles={'transaction': 30},
                     role_latency={'transaction': {'p99_ms': 4}}),
                dict(common, workload='htap', clients=1, roles={'reader': 8})]

    def test_mixed_ratios_use_matched_writer_count_and_reader_only(self):
        mixed, writer, reader = self.htap_windows()
        add_htap_comparisons([mixed, reader, writer])
        self.assertEqual(mixed['writer_p99_ratio'], 1.5)
        self.assertEqual(mixed['reader_tps_retention'], .25)
        self.assertNotIn('writer_p99_ratio', reader)

    def test_incomplete_or_incomparable_windows_do_not_produce_ratios(self):
        for change in [dict(clients=4), dict(trial=2), dict(rows=500), dict(seconds=5),
                       dict(warmup=0), dict(trial_seed=99), dict(fresh_trials=False),
                       dict(valid=False), dict(workload='transfer'), dict(role_latency=None),
                       dict(role_latency={'transaction': {'p99_ms': 0}})]:
            with self.subTest(change=change):
                mixed, writer, reader = self.htap_windows()
                add_htap_comparisons([mixed, writer | change, reader])
                self.assertIsNone(mixed['writer_p99_ratio'])
                self.assertIsNone(mixed['reader_tps_retention'])
        mixed, writer, reader = self.htap_windows()
        for controls in ([writer], [writer, reader, reader], [writer, reader | {'roles': {'reader': 0}}]):
            add_htap_comparisons([mixed, *controls])
            self.assertIsNone(mixed['reader_tps_retention'])

    def test_report_joins_role_fields_with_reader_progress(self):
        progress = dict(completed=120, first_ms=100, last_ms=59900, max_gap_ms=800)
        raw = []
        for case in self.htap_windows():
            case.update(kind='oltp', engine='tinylamb', measure_start_monotonic=1,
                        tps=40, errors=0, p50_ms=3, p95_ms=4, role_tps=case.pop('roles'))
            raw.append(case)
        raw[0]['workers'] = [dict(role='transaction'), dict(role='reader', reader_progress=progress)]
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            (root/'results.jsonl').write_text('\n'.join(map(json.dumps, raw)))
            with patch('sys.argv', ['trial_metrics.py', path]), patch('builtins.print'):
                main()
            mixed = json.loads((root/'trial-metrics.json').read_text())[0]
        self.assertEqual(mixed['reader_progress'], progress)
        self.assertEqual(mixed['writer_p99_ratio'], 1.5)
        self.assertEqual(mixed['reader_tps_retention'], .25)

    def test_old_log_keeps_validity_without_inventing_progress(self):
        legacy = dict(kind='oltp', engine='tinylamb', workload='htap', clients=4,
                      seconds=5, trial=0, tps=12, valid=True, errors=0,
                      p50_ms=1, p95_ms=2, p99_ms=3)
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            (root/'results.jsonl').write_text(json.dumps(legacy))
            with patch('sys.argv', ['trial_metrics.py', path]), patch('builtins.print'):
                main()
            entry, = json.loads((root/'trial-metrics.json').read_text())
        self.assertTrue(entry['valid'])
        self.assertIsNone(entry['reader_progress'])
        self.assertIsNone(entry['writer_p99_ratio'])
        self.assertIsNone(entry['metrics'])

    def test_uses_only_interior_counter_deltas(self):
        def sample(t,n):
            return dict(time_ns=int(t*1e9),tasks=n,queue_ns=n*1000000,
                        execution_ns=n*2000000,completion_ns=n*300000,
                        wal_wait_ns=n*4000000,wal_wait_count=n,
                        wal_sync_count=n//2,wal_sync_ns=n*500000,
                        wal_buffered_bytes=n*100, pending_tasks=n%3,
                        version_chains=n,current_commit_ts=n*10,oldest_snapshot_ts=n)
        result = window_metrics([sample(0,0),sample(2,2),sample(4,4),sample(20,20)],1,5)
        self.assertEqual(result['interior_seconds'],2)
        self.assertEqual(result['commands_per_second'],1)
        self.assertEqual(result['queue_ms_per_command'],1)
        self.assertEqual(result['own_wal_wait_ms_per_commit'],4)
        self.assertEqual(result['commits_per_sync'],2)
        self.assertIsNone(window_metrics([sample(0,0)],1,5))

    def test_deferred_durability_is_separate_from_sql_time(self):
        def point(t, n):
            return dict(time_ns=int(t*1e9),tasks=n,queue_ns=0,execution_ns=n*1000,
                wal_wait_ns=0,wal_wait_count=0,wal_sync_count=n//4,wal_sync_ns=n*100,
                durability_commands=n,durability_wait_ns=n*2000000,
                durability_batches=n//2,wal_buffered_bytes=n*100,
                pending_tasks=0,version_chains=0,current_commit_ts=n,oldest_snapshot_ts=0)
        result = window_metrics([point(1,4),point(3,12)],0,4)
        self.assertEqual(result['deferred_wait_ms_per_command'],2)
        self.assertEqual(result['commands_per_durability_batch'],2)
        self.assertEqual(result['commits_per_sync'],0)
        self.assertEqual(result['deferred_replies_per_sync'],4)
        self.assertIsNone(result['own_wal_wait_ms_per_commit'])

    def test_duplicate_timestamps_have_no_rate_window(self):
        def sample(n):
            return dict(time_ns=1_000_000_000,tasks=n,queue_ns=0,execution_ns=0,
                wal_wait_ns=0,wal_wait_count=0,wal_sync_count=0,wal_sync_ns=0,
                wal_buffered_bytes=0,pending_tasks=0,version_chains=0,
                current_commit_ts=0,oldest_snapshot_ts=0)
        self.assertIsNone(window_metrics([sample(0),sample(1)],0,1))


if __name__ == '__main__': unittest.main()
