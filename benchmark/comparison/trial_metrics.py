#!/usr/bin/env python3
"""Align cumulative server counters to the interior of each timed trial."""
import argparse
import json
import math
from pathlib import Path
import sys


def window_metrics(points, start, duration):
    inside = [p for p in points if start <= p['time_ns'] / 1e9 <= start + duration]
    if len(inside) < 2:
        return None
    first, last = inside[0], inside[-1]
    elapsed = (last['time_ns'] - first['time_ns']) / 1e9
    if elapsed <= 0:
        # Duplicate timestamps give no measurement interval; every rate below
        # would divide by zero (or describe an imaginary interval).
        return None
    def delta(name): return last[name] - first[name]
    def per(name, count):
        return delta(name) / delta(count) / 1e6 if delta(count) else None
    durability_fields = ("durability_commands", "durability_batches")
    batch_count = (
        delta("durability_batches")
        if all(snapshot.get(field) is not None
               for snapshot in (first, last) for field in durability_fields)
        else 0
    )
    return dict(interior_seconds=elapsed,
                commands_per_second=delta('tasks') / elapsed,
                queue_ms_per_command=per('queue_ns', 'tasks'),
                execution_ms_per_command=per('execution_ns', 'tasks'),
                completion_ms_per_command=per('completion_ns', 'tasks') if 'completion_ns' in first else None,
                deferred_wait_ms_per_command=per('durability_wait_ns', 'durability_commands') if 'durability_commands' in first else None,
                commands_per_durability_batch=delta('durability_commands') / batch_count if batch_count else None,
                own_wal_wait_ms_per_commit=per('wal_wait_ns', 'wal_wait_count'),
                sync_ms_per_call=per('wal_sync_ns', 'wal_sync_count'),
                commits_per_sync=delta('wal_wait_count') / delta('wal_sync_count') if delta('wal_sync_count') else None,
                deferred_replies_per_sync=delta('durability_commands') / delta('wal_sync_count') if 'durability_commands' in first and delta('wal_sync_count') else None,
                wal_bytes_per_second=delta('wal_buffered_bytes') / elapsed,
                max_pending_tasks=max(p['pending_tasks'] for p in inside),
                max_version_chains=max(p['version_chains'] for p in inside),
                max_snapshot_lag=max(p['current_commit_ts']-p['oldest_snapshot_ts']
                                     if p['oldest_snapshot_ts'] else 0 for p in inside))


def add_htap_comparisons(records):
    """Match three windows from one run, never across trials or client counts."""
    settings = ('trial', 'rows', 'seconds', 'warmup', 'trial_seed', 'fresh_trials')
    windows = {}
    for record in records:
        if any(record.get(key) is None for key in settings):
            continue
        key = tuple(record[key] for key in settings)
        window = windows.setdefault(key, {})
        case = record['workload'], record['clients']
        # Ambiguous trials are not independent baselines.
        window[case] = None if case in window else record

    def writer_p99(r):
        return ((r.get('role_latency') or {}).get('transaction') or {}).get('p99_ms')

    for mixed in records:
        if mixed['workload'] != 'htap' or mixed['clients'] <= 1:
            continue
        mixed['writer_p99_ratio'] = mixed['reader_tps_retention'] = None
        window = windows.get(tuple(mixed.get(k) for k in settings), {})
        writer = window.get(('read_write', mixed['clients'] - 1))
        reader = window.get(('htap', 1))
        if (window.get(('htap', mixed['clients'])) is not mixed or
                not all(r and r['valid'] for r in (reader, writer, mixed))):
            continue
        latency, baseline = writer_p99(mixed), writer_p99(writer)
        rate, solo = mixed['roles'].get('reader'), reader['roles'].get('reader')
        if all(isinstance(v, (int, float)) and math.isfinite(v) and v > 0
               for v in (latency, baseline, rate, solo)):
            mixed['writer_p99_ratio'] = latency / baseline
            mixed['reader_tps_retention'] = rate / solo


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('directory', type=Path)
    a = p.parse_args()
    points = []
    metrics_path = a.directory / 'tinylamb-server.log'
    if metrics_path.is_file():
        for line in metrics_path.read_text().splitlines():
            if line.startswith('TINYLAMB_METRICS '):
                points.append(json.loads(line.partition(' ')[2]))
    else:
        print(f'No server metrics log at {metrics_path}; metrics will be null.',
              file=sys.stderr)
    results_path = a.directory / 'results.jsonl'
    if not results_path.is_file():
        p.error(f'missing required results file: {results_path}')
    records = []
    for line in results_path.read_text().splitlines():
        r = json.loads(line)
        if r['kind'] != 'oltp' or r['engine'] != 'tinylamb':
            continue
        entry = {k:r[k] for k in ('workload','clients','trial','seconds','tps','p50_ms','p95_ms','p99_ms','valid','errors')}
        for key in ('rows', 'warmup', 'trial_seed', 'fresh_trials'):
            if key in r:
                entry[key] = r[key]
        if r['workload'] == 'htap':
            entry['reader_progress'] = next((w.get('reader_progress') for w in
                                             (r.get('workers') or []) if w.get('role') == 'reader'), None)
        start = r.get('measure_start_monotonic')
        entry['metrics'] = window_metrics(points, start, r['seconds']) if start is not None else None
        # role_tps is HTAP-specific: older/foreign runs may omit it for plain
        # OLTP workloads, and no role means no crossing counters either.
        roles = r.get('role_tps', {})
        entry['roles'] = roles
        entry['role_latency'] = r.get('role_latency')
        # A fatal worker record has no 'role' key (oltp_child emits
        # {"fatal": ..., "worker": ...} on connection/execution failure).
        # Such a worker contributed no role traffic, so skip it instead of
        # raising KeyError while other workers still make `roles` non-empty.
        entry['crossing'] = {
            role: sum(w.get('crossing', 0)
                      for w in (r.get('workers') or [])
                      if w.get('role') == role)
            for role in roles
        }
        records.append(entry)
    add_htap_comparisons(records)
    (a.directory / 'trial-metrics.json').write_text(json.dumps(records, indent=2))
    print(json.dumps(records, indent=2))


if __name__ == '__main__':
    main()
