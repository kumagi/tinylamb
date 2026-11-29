"""Regression tests for oracle_report.py completeness audit and partial-run reporting."""

import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import oracle_report
from workloads import olap_queries, tpch_queries


def _make_run(directory: Path, args_override=None, olap_records=None, oltp_records=None):
    args = {
        'sizes': [10000],
        'tpch_scale': 0.0,
        'repeats': 1,
        'clients': [1],
        'trials': 1,
        'warmup': 1,
        'seconds': 1,
        'oltp_workloads': ['noop'],
        'olap_workloads': None,
        'oltp_cases': None,
        'oltp_engines': list(oracle_report.ENGINES),
        'skip_olap': False,
        'skip_oltp': False,
        'htap_reader_baseline': False,
        'secondary_indexes': False,
        'data_cache_mib': 1088,
    }
    if args_override:
        args.update(args_override)
    env = {
        'finished': '2026-11-29T00:00:00Z',
        'args': args,
        'server_sha256': '0' * 64,
        'oracle_schema_segments_bytes': [['TABLE', 1024 * 1024]],
        'settings': {
            'oracle': {
                'sga': [['Buffer Cache Size', 512 * 1024 * 1024]],
                'version': [['Oracle Database 23ai Free']],
            },
            'mysql': [['innodb_buffer_pool_size', str(1088 * 1024 * 1024)]],
        },
    }
    (directory / 'environment.json').write_text(json.dumps(env))
    records = []
    if olap_records is not None:
        records.extend(olap_records)
    if oltp_records is not None:
        records.extend(oltp_records)
    (directory / 'results.jsonl').write_text(
        '\n'.join(json.dumps(r) for r in records) + ('\n' if records else '')
    )


def _olap(suite, rows, workload, engine, ms=1.0):
    return {
        'kind': 'olap',
        'suite': suite,
        'rows': rows,
        'workload': workload,
        'engine': engine,
        'correct': True,
        'stable': True,
        'samples_ms': [ms],
        'median_ms': ms,
    }


def _oltp(workload, clients, trial, engine, tps=100.0):
    return {
        'kind': 'oltp',
        'workload': workload,
        'clients': clients,
        'trial': trial,
        'engine': engine,
        'valid': True,
        'validation_failures': [],
        'errors': 0,
        'warmup_errors': 0,
        'tps': tps,
    }


class OracleReportTest(unittest.TestCase):
    def _run_main(self, run_dir: Path, out_path: Path):
        with mock.patch.object(sys, 'argv', ['oracle_report.py', str(run_dir), '--output', str(out_path)]):
            oracle_report.main()

    def test_tpch_scale_zero_and_skip_oltp_succeed(self):
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp) / 'run'
            run_dir.mkdir()
            out_path = Path(tmp) / 'report.md'
            olap = [_olap('micro', 10000, q, e)
                    for q in olap_queries(10000)
                    for e in oracle_report.ENGINES]
            _make_run(run_dir, {'tpch_scale': 0.0, 'skip_oltp': True}, olap_records=olap)
            self._run_main(run_dir, out_path)
            self.assertTrue(out_path.is_file())
            self.assertIn('TPC-H 未測定', out_path.read_text())
            self.assertIn('OLTP 未測定', out_path.read_text())

    def test_filtered_olap_workloads_and_oltp_engines_and_cases(self):
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp) / 'run'
            run_dir.mkdir()
            out_path = Path(tmp) / 'report.md'
            olap = [_olap('micro', 10000, q, e)
                    for q in ('count', 'sum')
                    for e in oracle_report.ENGINES]
            oltp = [_oltp('noop', 1, 0, e) for e in ('tinylamb', 'postgresql')]
            _make_run(
                run_dir,
                {
                    'tpch_scale': 0.0,
                    'olap_workloads': ['count', 'sum'],
                    'oltp_workloads': ['noop', 'point_read'],
                    'clients': [1, 16],
                    'oltp_cases': ['noop:1'],
                    'oltp_engines': ['tinylamb', 'postgresql'],
                },
                olap_records=olap,
                oltp_records=oltp,
            )
            self._run_main(run_dir, out_path)
            self.assertTrue(out_path.is_file())

    def test_skip_olap_with_tpch_only_succeeds(self):
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp) / 'run'
            run_dir.mkdir()
            out_path = Path(tmp) / 'report.md'
            olap = [_olap('tpch', 0.01, q, e)
                    for q in tpch_queries(0.01)
                    for e in oracle_report.ENGINES]
            _make_run(run_dir, {'tpch_scale': 0.01, 'skip_olap': True, 'skip_oltp': True}, olap_records=olap)
            self._run_main(run_dir, out_path)
            self.assertTrue(out_path.is_file())
            self.assertIn('micro OLAP 未測定', out_path.read_text())

    def test_missing_expected_record_still_fails_audit(self):
        with tempfile.TemporaryDirectory() as tmp:
            run_dir = Path(tmp) / 'run'
            run_dir.mkdir()
            out_path = Path(tmp) / 'report.md'
            olap = [_olap('micro', 10000, 'count', e) for e in oracle_report.ENGINES]
            _make_run(run_dir, {'tpch_scale': 0.0, 'olap_workloads': ['count', 'sum'], 'skip_oltp': True},
                      olap_records=olap)
            with self.assertRaises(ValueError):
                self._run_main(run_dir, out_path)


if __name__ == '__main__':
    unittest.main()
