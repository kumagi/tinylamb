#!/usr/bin/env python3
"""TPC-DS 99-query embedded comparison, using DuckDB's dsdgen data on both engines.

This is a reproducible engineering comparison, not a certified TPC-DS score.
DECIMAL storage/casts are mapped to binary64 on BOTH engines. Original SQL,
ported SQL, source/binary fingerprints, individual samples and answers survive.
"""
import argparse
import datetime
from decimal import Decimal
import hashlib
import json
import math
import os
import platform
from pathlib import Path
import selectors
import shlex
import shutil
import signal
import statistics
import subprocess
import sys
import time

import adbc_support

ROOT = Path(__file__).resolve().parents[2]


def dump(path, obj):
    path.write_text(json.dumps(obj, indent=2, ensure_ascii=False, allow_nan=False) + '\n')


def sha(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        for block in iter(lambda: f.read(1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()


def cpu_model():
    try:
        lines = Path('/proc/cpuinfo').read_text(errors='replace').splitlines()
    except OSError:
        lines = []
    for key in ('model name', 'Hardware', 'Processor'):
        model = next((line.split(':', 1)[1].strip() for line in lines
                      if line.startswith(key + ':')), '')
        if model:
            return model
    return platform.processor() or platform.machine() or 'unknown'


def freeze_build_inputs(binary, cache_text, output):
    """Keep optional profile/allocator inputs needed to reproduce the build."""
    destination = output / 'build-inputs'
    destination.mkdir(parents=True, exist_ok=True)
    inputs = {'profiles': [], 'libraries': []}
    profile_paths = set()
    for line in cache_text.splitlines():
        if line.startswith(('CMAKE_C_FLAGS:', 'CMAKE_CXX_FLAGS:')):
            for flag in shlex.split(line.split('=', 1)[1]):
                if flag.startswith('-fprofile-use='):
                    path = Path(flag.split('=', 1)[1])
                    profile_paths.add(path if path.is_absolute() else binary.parent / path)
    for index, path in enumerate(sorted(profile_paths)):
        frozen = destination / f'profile-{index}.profdata'
        shutil.copy2(path, frozen)
        inputs['profiles'].append({'source': str(path.resolve()),
                                   'file': str(frozen.relative_to(output)), 'sha256': sha(frozen)})
    linked = subprocess.check_output(['ldd', str(binary.resolve())], text=True)
    for line in linked.splitlines():
        if ' => /' not in line:
            continue
        path = Path(line.split(' => ', 1)[1].rsplit(' (', 1)[0].strip())
        entry = {'source': str(path.resolve()), 'sha256': sha(path)}
        if path.name.startswith(('libmimalloc', 'libjemalloc')):
            frozen = destination / path.name
            shutil.copy2(path, frozen)
            entry['file'] = str(frozen.relative_to(output))
        inputs['libraries'].append(entry)
    return inputs


def normalize(value):
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, float) and not math.isfinite(value):
        return {'nonfinite': 'nan' if math.isnan(value) else 'inf' if value > 0 else '-inf'}
    if isinstance(value, (datetime.date, datetime.datetime)):
        return value.isoformat()
    if isinstance(value, (tuple, list)):
        return [normalize(v) for v in value]
    return value


def port_query(sql):
    import sqlglot
    from sqlglot import exp
    from sqlglot.dialects.bigquery import BigQuery

    class TinylambDialect(BigQuery):
        class Generator(BigQuery.Generator):
            # The parser/executor supports explicit null ordering for windows.
            NULL_ORDERING_SUPPORTED = True

    tree = sqlglot.parse_one(sql, read='duckdb')
    for dtype in tree.find_all(exp.DataType):
        if dtype.this == exp.DataType.Type.DECIMAL:
            dtype.replace(exp.DataType.build('DOUBLE'))
    # Explicit NULL placement is emitted by sqlglot where dialect defaults differ.
    return {engine: tree.sql(dialect=dialect, pretty=True)
            for engine, dialect in [('duckdb', 'duckdb'), ('tinylamb', TinylambDialect)]}


def prepare(directory, scale, threads):
    import duckdb
    import sqlglot
    directory.mkdir(parents=True, exist_ok=False)
    c = duckdb.connect(str(directory / 'reference.duckdb'))
    c.execute(f'SET threads={threads}')
    c.execute('INSTALL tpcds; LOAD tpcds')
    c.execute(f'CALL dsdgen(sf={scale})')
    for engine in ('original', 'duckdb', 'tinylamb'):
        (directory / engine).mkdir()
    for nr, query in c.execute('SELECT * FROM tpcds_queries()').fetchall():
        (directory / 'original' / f'q{nr}.sql').write_text(query)
        for engine, sql in port_query(query).items():
            (directory / engine / f'q{nr}.sql').write_text(sql)
    tables = {}
    with (directory / 'manifest.tsv').open('w') as manifest:
        names = [r[0] for r in c.execute('SHOW TABLES').fetchall()]
        for table in names:
            columns = c.execute(f'DESCRIBE {table}').fetchall()
            kinds, tiny_columns, projections = '', [], []
            for name, dtype, *_ in columns:
                if dtype.startswith('DECIMAL'):
                    kind, tiny, target = 'F', 'DOUBLE', 'DOUBLE'
                elif dtype in ('INTEGER', 'BIGINT'):
                    kind, tiny, target = 'I', 'INT64', 'BIGINT'
                elif dtype == 'DATE':
                    kind, tiny, target = 'D', 'DATE', 'DATE'
                elif dtype == 'VARCHAR':
                    kind, tiny, target = 'S', 'STRING', 'VARCHAR'
                else:
                    raise ValueError(dtype)
                kinds += kind
                tiny_columns.append(f'{name} {tiny}')
                projections.append(f'CAST({name} AS {target}) AS {name}')
            c.execute(f'CREATE TABLE converted AS SELECT {", ".join(projections)} FROM {table}')
            c.execute(f'DROP TABLE {table}')
            c.execute(f'ALTER TABLE converted RENAME TO {table}')
            count = 0
            cursor = c.execute(f'SELECT * FROM {table}')
            with (directory / f'{table}.tsv').open('w') as f:
                while batch := cursor.fetchmany(10000):
                    for row in batch:
                        f.write('\t'.join('\\N' if v is None else str(v).encode().hex()
                                          if k == 'S' else str(v)
                                          for k, v in zip(kinds, row, strict=True)) + '\n')
                    count += len(batch)
            ddl = f'CREATE TABLE {table} ({", ".join(tiny_columns)})'
            manifest.write(f'{table}\t{kinds}\t{count}\t{ddl}\n')
            tables[table] = {'rows': count, 'sha256': sha(directory / f'{table}.tsv')}
            print('generated', table, count, flush=True)
    c.execute('ANALYZE')
    c.execute('CHECKPOINT')
    c.close()
    dump(directory / 'dataset.json', {
        'scale_factor': scale, 'duckdb': duckdb.__version__, 'sqlglot': sqlglot.__version__,
        'generator': 'DuckDB tpcds dsdgen', 'numeric': 'binary64 on both engines',
        'tables': tables, 'queries': 99, 'query_parameter_scale': 1,
        'query_sha256': {str(p.relative_to(directory)): sha(p)
                         for d in ('original', 'duckdb', 'tinylamb') for p in (directory / d).glob('*.sql')},
        'manifest_sha256': sha(directory / 'manifest.tsv')})


def arrow_response(client, sql, column_type=None):
    ms, rows, schema = client.sample(sql)
    numeric = {i for i, field in enumerate(schema)
               if (field.metadata or {}).get(b"ADBC:postgresql:typname") == b"numeric"}
    if numeric:
        rows = [tuple(Decimal(value) if i in numeric and isinstance(value, str) else value
                      for i, value in enumerate(row)) for row in rows]
    response = {'ms': ms, 'rows': normalize(rows)}
    if column_type is not None:
        response['meta'] = [{'name': field.name, 'type': column_type(field.type)}
                            for field in schema]
    return response


def duckdb_column_type(kind):
    import pyarrow.types as t
    if t.is_string(kind) or t.is_large_string(kind) or t.is_string_view(kind):
        return 'VARCHAR'
    if t.is_timestamp(kind):
        return 'TIMESTAMPTZ' if kind.tz else 'TIMESTAMP'
    if t.is_date(kind):
        return 'DATE'
    if t.is_floating(kind):
        return 'FLOAT' if kind.bit_width == 32 else 'DOUBLE'
    return str(kind)


def query_worker(database, query_sql, threads, *, driver=None, clickbench=False):
    if driver is not None:
        if not Path(str(database) + '.db').is_file() and not Path(database).is_file():
            raise FileNotFoundError(database)
        arrow = adbc_support.embedded(driver, database, threads)
    else:
        arrow = adbc_support.duckdb(database, threads=threads, read_only=True,
                                   timezone='UTC' if clickbench else None)
    connection = arrow
    if connection is None:
        import duckdb
        connection = duckdb.connect(database, read_only=True, config={'threads': str(threads)})
        if clickbench:
            connection.execute("SET TimeZone='UTC'")
    transport = arrow.transport if arrow is not None else 'native-duckdb'
    try:
        print(json.dumps({'ready': True, 'transport': transport}), flush=True)
        for line in sys.stdin:
            try:
                sql = query_sql(line)
                if arrow is not None:
                    result = arrow_response(arrow, sql, duckdb_column_type if clickbench else None)
                else:
                    start = time.perf_counter_ns()
                    cursor = connection.execute(sql)
                    rows = cursor.fetchall()
                    ms = (time.perf_counter_ns() - start) / 1e6
                    result = {'ms': ms, 'rows': normalize(rows)}
                    if clickbench:
                        result['meta'] = [{'name': c[0], 'type': str(c[1])} for c in cursor.description]
                print(json.dumps(result, allow_nan=False), flush=True)
            except Exception as error:
                print(json.dumps({'error': str(error)}), flush=True)
    finally:
        connection.close()


def duck_worker(database, queries, threads, driver=None):
    query_worker(database, lambda name: (Path(queries) / name.strip()).read_text(),
                 threads, driver=driver)


def embedded_worker(driver, database, queries, threads):
    return [sys.executable, str(Path(__file__).resolve()), '--embedded-worker',
            str(driver), str(database), str(queries), str(threads)]


class Worker:
    def __init__(self, command, stderr, timeout):
        self.command, self.stderr, self.timeout = command, stderr, timeout
        self.process = None
        self.transport = None
        self.selector = selectors.DefaultSelector()
        # Raw-byte accumulator: reading the FD directly under select() avoids
        # the text-layer buffer, which could hold a complete line while the
        # kernel side looked idle and select() waited until timeout.
        self._line_buffer = b''

    def receive(self):
        deadline = time.monotonic() + self.timeout
        while b'\n' not in self._line_buffer:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not self.selector.select(remaining):
                self.close()
                raise TimeoutError(f'query exceeded {self.timeout}s')
            chunk = os.read(self.process.stdout.fileno(), 65536)
            if not chunk:
                code = self.process.poll()
                self.close()
                raise RuntimeError(f'worker exited ({code})')
            self._line_buffer += chunk
        line, self._line_buffer = self._line_buffer.split(b'\n', 1)
        return json.loads(line)

    def query(self, name):
        try:
            if self.process is None:
                self._line_buffer = b''
                self.process = subprocess.Popen(self.command, stdin=subprocess.PIPE,
                                                stdout=subprocess.PIPE, stderr=self.stderr,
                                                text=True, start_new_session=True)
                self.selector.register(self.process.stdout, selectors.EVENT_READ)
                ready = self.receive()
                if ready.get('ready') is not True:
                    raise RuntimeError('worker did not become ready')
                self.transport = ready.get('transport', 'native-tinylamb')
            self.process.stdin.write(name + '\n')
            self.process.stdin.flush()
            return self.receive()
        except Exception as error:
            self.close()
            return {'error': str(error)}

    def close(self):
        process, self.process = self.process, None
        self._line_buffer = b''
        if process is None:
            return
        self.selector.unregister(process.stdout)
        if process.poll() is None:
            try:
                os.killpg(process.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()
        process.stdin.close()
        process.stdout.close()


def cell_equal(a, b):
    if isinstance(a, bool) or isinstance(b, bool):
        return type(a) is type(b) and a == b
    if isinstance(a, int) and isinstance(b, int):
        return a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        if math.isnan(a) and math.isnan(b):
            return True
        return math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-7)
    return a == b


def compare(a, b, *, ordered=False):
    # Bag comparison preserves duplicate multiplicities; ORDER BY ties are legal.
    # Strict LIMIT boundary discrepancies remain failures, never silently dropped.
    # Pass ordered=True to enforce exact output row ordering.
    if len(a) != len(b):
        return f'row count {len(a)} != {len(b)}'
    if ordered:
        for idx, (row_a, row_b) in enumerate(zip(a, b)):
            if len(row_a) != len(row_b) or not all(cell_equal(x, y) for x, y in zip(row_a, row_b)):
                return f'row {idx} order/value mismatch: {row_a!r} != {row_b!r}'
        return None
    # Fast exact-match pass for identical rows (avoids quadratic work on large results).
    def _exact_key(row):
        parts = []
        for x in row:
            if isinstance(x, bool) or (isinstance(x, float) and math.isnan(x)):
                return None
            if not isinstance(x, (int, float, str, bytes, type(None))):
                return None
            parts.append((type(x), x))
        return tuple(parts)

    rem_b = list(b)
    exact_buckets = {}
    for idx, row in enumerate(rem_b):
        key = _exact_key(row)
        if key is not None:
            exact_buckets.setdefault(key, []).append(idx)
    used_b = [False] * len(rem_b)
    rem_a = []
    for row in a:
        key = _exact_key(row)
        bucket = exact_buckets.get(key) if key is not None else None
        if bucket:
            used_b[bucket.pop()] = True
        else:
            rem_a.append(row)
    if not rem_a:
        return None
    rem_b_list = [row for idx, row in enumerate(rem_b) if not used_b[idx]]

    # Augmenting-path bipartite matching on remaining float-tolerant rows so
    # greedy order cannot reject a valid matching.
    # Rows must agree on dimensions whose values are compared exactly. Use
    # those dimensions to avoid a dense candidate graph on large results.
    exact_types = (bool, int, str, bytes, type(None))
    inexact_columns = {i for rows in (rem_a, rem_b_list) for row in rows
                       for i, cell in enumerate(row) if type(cell) not in exact_types}

    def dimensions(row):
        return len(row), tuple((type(cell), cell) for i, cell in enumerate(row)
                               if i not in inexact_columns)

    candidates = {}
    for j, row in enumerate(rem_b_list):
        candidates.setdefault(dimensions(row), []).append(j)

    n = len(rem_a)
    adj = [
        [j for j in candidates.get(dimensions(row), ())
         if all(cell_equal(x, y) for x, y in zip(row, rem_b_list[j]))]
        for row in rem_a
    ]
    match_b = [-1] * n

    def augment(u, seen):
        for v in adj[u]:
            if v in seen:
                continue
            seen.add(v)
            if match_b[v] == -1 or augment(match_b[v], seen):
                match_b[v] = u
                return True
        return False

    for u in range(n):
        if not augment(u, set()):
            return f'unmatched row {rem_a[u]!r}'
    return None


def warm_execution_summary(good, args):
    """Pair elapsed and prepare times within each measured invocation."""
    if not good or not args.get('warmup') or not args.get('profile'):
        return None
    medians = {}
    for record in good:
        tiny = record['tinylamb']
        elapsed = tiny['samples_ms']
        prepare = tiny.get('prepare_ms')
        key = str(record['query'])
        if (not elapsed or not prepare or len(elapsed) != len(prepare) or
                len(elapsed) != args.get('repeats', len(elapsed)) or key in medians):
            return None
        times = []
        for total, planning in zip(elapsed, prepare):
            if planning is None or not (0 <= planning <= total < math.inf):
                return None
            times.append(total - planning)
        medians[key] = statistics.median(times)
    return {'median_ms': medians, 'sum_median_ms': sum(medians.values())}


def report(out):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    records = [json.loads(line) for line in (out / 'results.jsonl').read_text().splitlines()]
    records.sort(key=lambda record: record['query'])
    good = [r for r in records if r['status'] == 'ok']
    meta = json.loads((out / 'environment.json').read_text())
    suite = meta['args'].get('suite', 'tpcds')
    label = 'TPC-H' if suite == 'tpch' else 'TPC-DS'
    panels = (meta['dataset']['queries'] + 32) // 33
    fig, grid = plt.subplots(panels, 1, figsize=(20, 4 * panels),
                            constrained_layout=True, squeeze=False)
    axes = grid[:, 0]
    for ax, start in zip(axes, range(1, panels * 33 + 1, 33)):
        subset = [r for r in records if start <= r['query'] < start + 33]
        for j, r in enumerate(subset):
            if r['status'] != 'ok':
                ax.text(j, .1, r['status'], rotation=90, fontsize=7, color='crimson')
                continue
            for offset, engine, color in [(-.19, 'tinylamb', '#2678b2'), (.19, 'duckdb', '#ec9b24')]:
                samples = r[engine]['samples_ms']
                median = statistics.median(samples)
                ax.bar(j + offset, median, width=.37, color=color, label=engine if j == 0 else '')
                ax.errorbar(j + offset, median, yerr=[[median - min(samples)], [max(samples) - median]],
                            color='black', capsize=1, linewidth=.5)
        ax.set_xticks(range(len(subset)), [f'Q{r["query"]}' for r in subset])
        ax.set_yscale('log'); ax.set_ylabel('Execute + collect (ms, log)')
        ax.grid(axis='y', alpha=.2)
    from matplotlib.patches import Patch
    axes[0].legend(handles=[Patch(color='#2678b2', label='tinylamb'), Patch(color='#ec9b24', label='DuckDB')])
    meta = json.loads((out / 'environment.json').read_text())
    fig.suptitle(f'{label} derived / SF={meta["dataset"]["scale_factor"]} / binary64 / '
                 f'{len(good)}/{len(records)} answers matched\nMedian with min/max; warm embedded APIs; not a certified TPC score')
    fig.savefig(out / 'latency.png', dpi=170)
    fig.savefig(out / 'latency.svg')
    plt.close(fig)
    medians = [(statistics.median(r['tinylamb']['samples_ms']),
                statistics.median(r['duckdb']['samples_ms'])) for r in good]
    # A sub-resolution 0 ms median makes a ratio undefined (0/0) or
    # infinite (x/0): wins compare medians directly, and the log-space
    # stats (geomean, speedup chart) use only strictly-positive pairs.
    ratios = [tiny / duck if tiny > 0 and duck > 0 else None
              for tiny, duck in medians]
    finite_ratios = [ratio for ratio in ratios if ratio is not None]
    zero_median_queries = [r['query'] for r, (tiny, duck)
                           in zip(good, medians) if tiny <= 0 or duck <= 0]
    summary = {'matched': len(good), 'attempted': len(records),
               'tinylamb_wins': sum(tiny < duck for tiny, duck in medians),
               'duckdb_wins': sum(duck < tiny for tiny, duck in medians),
               'tinylamb_nonoverlapping_wins': sum(max(r['tinylamb']['samples_ms']) < min(r['duckdb']['samples_ms']) for r in good),
               'empty_answers': [r['query'] for r in good if not r['tinylamb']['rows']],
               'nonempty_queries': sum(bool(r['tinylamb']['rows']) for r in good),
               'tinylamb_nonempty_wins': sum(bool(r['tinylamb']['rows']) and tiny < duck
                                             for r, (tiny, duck) in zip(good, medians)),
               'comparison': 'multiset (duplicate-sensitive), exact integers/nulls, float rel_tol=1e-9 abs_tol=1e-7; output order not checked',
               'geomean_tinylamb_over_duckdb': (math.exp(statistics.mean(map(math.log, finite_ratios)))
                                                if finite_ratios else None),
               'zero_median_queries': zero_median_queries,
               'sum_median_ms': {e: sum(statistics.median(r[e]['samples_ms']) for r in good) for e in ('tinylamb', 'duckdb')},
               'failures': [{'query': r['query'], 'status': r['status'], 'detail': r.get('detail')} for r in records if r['status'] != 'ok']}
    summary['performance_failures'] = [r['query'] for r in records if not r.get('performance_pass', True)]
    summary['unattempted_queries'] = [q for q in meta['args']['queries'] if q not in {r['query'] for r in records}]
    summary['tinylamb_warm_exec'] = warm_execution_summary(good, meta['args'])
    if good and all(r[e].get('first_ms') is not None
                    for r in good for e in ('tinylamb', 'duckdb')):
        summary['sum_first_ms'] = {e: sum(r[e]['first_ms'] for r in good)
                                   for e in ('tinylamb', 'duckdb')}
    dump(out / 'summary.json', summary)
    fig, ax = plt.subplots(figsize=(19, 5), constrained_layout=True)
    # Bars stay aligned with their query labels: only pairs with a defined
    # (positive/positive) ratio are plotted.
    plotted = [(r, ratio) for r, ratio in zip(good, ratios) if ratio is not None]
    speedups = [1 / ratio for _, ratio in plotted]
    positions = list(range(len(plotted)))
    ax.bar(positions, [x - 1 for x in speedups], bottom=1,
           color=['#2678b2' if x > 1 else '#ec9b24' for x in speedups])
    ax.axhline(1, color='black', linewidth=1)
    ax.set_yscale('log')
    if speedups:
        ax.set_ylim(min(speedups) * .7, max(speedups) * 1.3)
    ax.set_xticks(positions, [str(r['query']) for r, _ in plotted], fontsize=6)
    ax.set_xlabel(f'{label} query')
    ax.set_ylabel('DuckDB / tinylamb median time (log)')
    ax.grid(axis='y', alpha=.2)
    ax.set_title(f'{label} derived / SF={meta["dataset"]["scale_factor"]} / {meta["args"]["threads"]} threads / '
                 f'tinylamb faster on {summary["tinylamb_wins"]}/{len(records)} attempted queries; '
                 f'{len(summary["unattempted_queries"])} not attempted\n'
                 'Above 1: tinylamb faster; below 1: DuckDB faster. Binary64; not a certified TPC score.')
    fig.savefig(out / 'speedup.png', dpi=180)
    fig.savefig(out / 'speedup.svg')
    plt.close(fig)
    print(json.dumps(summary, indent=2))


def query_records(workers, queries, warmup, repeats, max_ratio=None):
    """Run in requested order, stopping before the next query on a gate failure."""
    for q in queries:
        record = {'query': q, 'status': 'ok', 'load_average_before': os.getloadavg()}
        for e in (('tinylamb', 'duckdb') if q % 2 else ('duckdb', 'tinylamb')):
            samples, answers, prepares = [], [], []
            first_ms = None
            for i in range(warmup + repeats):
                response = workers[e].query(f'q{q}.sql')
                if 'error' in response:
                    record['status'] = 'error'; record['detail'] = e + ': ' + response['error']; break
                answers.append(response['rows'])
                if i == 0 and warmup:
                    first_ms = response['ms']
                if i >= warmup:
                    samples.append(response['ms'])
                    prepares.append(response.get('prepare_ms'))
            record[e] = {'samples_ms': samples, 'prepare_ms': prepares, 'first_ms': first_ms,
                         'rows': answers[-1] if answers else None}
            if answers and any(compare(answers[0], rows) for rows in answers[1:]):
                record['status'] = 'unstable'; record['detail'] = e + ': answers changed between runs'
                record[e]['unstable_answers'] = answers
        if record['status'] == 'ok':
            mismatch = compare(record['tinylamb']['rows'], record['duckdb']['rows'])
            if mismatch:
                record['status'] = 'mismatch'; record['detail'] = mismatch
        record['load_average_after'] = os.getloadavg()
        if record['status'] == 'ok' and max_ratio is not None:
            tiny = statistics.median(record['tinylamb']['samples_ms'])
            duck = statistics.median(record['duckdb']['samples_ms'])
            record['time_ratio'] = tiny / duck if duck > 0 else None
            record['performance_pass'] = tiny <= max_ratio * duck
        yield record
        if max_ratio is not None and (record['status'] != 'ok' or
                                      not record.get('performance_pass', False)):
            return


def main(suite="tpcds"):
    p = argparse.ArgumentParser(description=(__doc__ if suite == 'tpcds' else
        'TPC-H 22-query embedded comparison using an existing DBGEN dataset.'))
    p.add_argument('--output', type=Path)
    p.add_argument('--dataset', type=Path, help='reuse a generated dataset')
    p.add_argument('--fixture', type=Path, help='reuse a loaded native DB (no other process may open it)')
    p.add_argument('--binary', type=Path, default=ROOT / 'build/tinylamb_tpcds_compare')
    p.add_argument('--scale', type=float, default=.1)
    p.add_argument('--repeats', type=int, default=3)
    p.add_argument('--warmup', type=int, default=1)
    p.add_argument('--threads', type=int, default=2)
    p.add_argument('--cpus', help='comma-separated logical CPUs (default: first --threads allowed CPUs)')
    p.add_argument('--timeout', type=float, default=60)
    query_count = 22 if suite == 'tpch' else 99
    p.add_argument('--queries', nargs='+', type=int, default=list(range(1, query_count + 1)))
    p.add_argument('--max-ratio', type=float, help='stop at first error, mismatch, or median tinylamb/DuckDB ratio above this limit')
    p.add_argument('--prepare-only', action='store_true')
    p.add_argument('--profile', action='store_true', help='native plan timing and EXPLAIN dump; diagnostic run')
    p.add_argument('--report', type=Path)
    p.add_argument('--duck-worker', nargs=3, metavar=('DB', 'QUERIES', 'THREADS'))
    p.add_argument('--embedded-worker', nargs=4, metavar=('DRIVER', 'DB', 'QUERIES', 'THREADS'),
                   help=argparse.SUPPRESS)
    a = p.parse_args()
    a.suite = suite
    if a.duck_worker:
        duck_worker(a.duck_worker[0], a.duck_worker[1], int(a.duck_worker[2])); return
    if a.embedded_worker:
        driver, database, queries, threads = a.embedded_worker
        duck_worker(database, queries, int(threads), driver)
        return
    if a.report:
        report(a.report); return
    if not a.output or a.scale <= 0 or a.repeats < 1 or a.warmup < 0 or a.threads < 1:
        p.error('output, positive scale/repeats/threads and nonnegative warmup required')
    if suite == 'tpch' and not a.dataset:
        p.error('TPC-H requires an existing --dataset generated with DBGEN')
    if len(set(a.queries)) != len(a.queries) or any(q < 1 or q > query_count for q in a.queries):
        p.error(f'queries must be distinct numbers 1..{query_count}')
    if a.max_ratio is not None and (not math.isfinite(a.max_ratio) or a.max_ratio <= 0):
        p.error('max-ratio must be finite and positive')
    cpus = list(map(int, a.cpus.split(','))) if a.cpus else sorted(os.sched_getaffinity(0))[:a.threads]
    os.sched_setaffinity(0, cpus)
    out = a.output.resolve(); out.mkdir(parents=True, exist_ok=False)
    dataset = a.dataset.resolve() if a.dataset else out / 'dataset'
    if not a.dataset:
        prepare(dataset, a.scale, a.threads)
    metadata = json.loads((dataset / 'dataset.json').read_text())
    if metadata['queries'] != query_count:
        p.error(f'{suite} requires {query_count} queries in dataset metadata')
    if sha(dataset / 'manifest.tsv') != metadata['manifest_sha256']:
        raise ValueError('dataset manifest changed')
    for table, info in metadata['tables'].items():
        if sha(dataset / f'{table}.tsv') != info['sha256']:
            raise ValueError('dataset changed: ' + table)
    for file, digest in metadata['query_sha256'].items():
        if sha(dataset / file) != digest:
            raise ValueError('query changed: ' + file)
    binary = out / 'tinylamb_tpcds_compare'
    shutil.copy2(a.binary, binary)
    (out / 'source.patch').write_bytes(subprocess.check_output(['git', 'diff', 'HEAD'], cwd=ROOT))
    sources = out / 'benchmark-source'
    sources.mkdir()
    for relative in ('benchmark/tpcds_compare.cpp', 'benchmark/comparison/tpcds.py',
                     'benchmark/comparison/adbc_support.py', 'benchmark/comparison/requirements-adbc.txt',
                     'benchmark/comparison/tpcds_test.py', 'benchmark/comparison/requirements-tpcds.txt',
                     'benchmark/comparison/README-tpcds.md'):
        shutil.copy2(ROOT / relative, sources / Path(relative).name)
    if suite == 'tpch':
        shutil.copy2(ROOT / 'benchmark/comparison/tpch.py', sources / 'tpch.py')
        shutil.copy2(ROOT / 'benchmark/comparison/README-tpch.md', sources / 'README-tpch.md')
    cache_text = (a.binary.parent / 'CMakeCache.txt').read_text()
    (out / 'CMakeCache.txt').write_text(cache_text)
    build_inputs = freeze_build_inputs(a.binary, cache_text, out)
    additional_sources = out / 'additional-source'
    untracked = subprocess.check_output(
        ['git', 'ls-files', '--others', '--exclude-standard', '-z'], cwd=ROOT).decode().split('\0')
    for relative in untracked:
        path = Path(relative)
        if path.suffix not in ('.cpp', '.hpp') or path.parts[0] not in {
                'benchmark', 'common', 'database', 'executor', 'expression', 'index',
                'page', 'plan', 'query', 'recovery', 'server', 'table', 'transaction', 'type'}:
            continue
        frozen = additional_sources / path
        frozen.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(ROOT / path, frozen)
    compiler = next(line.split('=', 1)[1] for line in cache_text.splitlines()
                    if line.startswith('CMAKE_CXX_COMPILER:'))
    import duckdb
    environment = {'args': vars(a) | {'output': str(out), 'dataset': str(dataset), 'binary': str(a.binary),
                                                       'fixture': str(a.fixture) if a.fixture else None},
                                   'dataset': metadata, 'duckdb': duckdb.__version__, 'cpus': cpus,
                                   'build_inputs': build_inputs,
                                   'runtime_environment': {key: value for key, value in sorted(os.environ.items())
                                                           if key.startswith(('TINYLAMB_', 'MIMALLOC_'))},
                                   'python': sys.version, 'platform': platform.platform(),
                                   'compiler': subprocess.check_output([compiler, '--version'], text=True).strip(),
                                   'load_average': os.getloadavg(),
                                   'cpu_model': cpu_model(),
                                   'git_head': subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip(),
                                   'binary_sha256': sha(binary), 'started_utc': datetime.datetime.now(datetime.timezone.utc).isoformat(),
                                   'timing': 'execute through result EOF; Arrow-to-row validation and JSON excluded for ADBC'}
    dump(out / 'environment.json', environment)
    fixture = a.fixture.resolve() if a.fixture else out / 'tinylamb'
    fixture_metadata = Path(str(fixture) + '.dataset.json')
    data_identity = {key: metadata[key] for key in ('scale_factor', 'numeric', 'manifest_sha256', 'tables')}
    if a.fixture:
        if not fixture_metadata.exists() or json.loads(fixture_metadata.read_text()) != data_identity:
            raise ValueError('native fixture has no matching dataset provenance; load a fresh fixture without --fixture')
    if not a.fixture:
        with (out / 'load.log').open('w') as log:
            subprocess.run([str(binary), str(fixture), '--load-compact', str(dataset)], stdout=log, stderr=log, check=True)
        dump(fixture_metadata, data_identity)
    if a.prepare_only:
        print('prepared', dataset, fixture); return
    driver = None if a.profile else adbc_support.embedded_library(a.binary)
    if driver is not None:
        environment['tinylamb_adbc_sha256'] = sha(driver)
    workers, logs = {}, []
    try:
        for e in ('tinylamb', 'duckdb'):
            log = (out / f'{e}-worker.log').open('w'); logs.append(log)
            command = ([str(binary), str(fixture), '--serve', str(dataset / e), str(a.threads)] + (['--profile'] if a.profile else []) if e == 'tinylamb' else
                       [sys.executable, str(Path(__file__).resolve()), '--duck-worker', str(dataset / 'reference.duckdb'), str(dataset / e), str(a.threads)])
            if e == 'tinylamb' and driver is not None:
                command = embedded_worker(driver, fixture, dataset / e, a.threads)
            workers[e] = Worker(command, log, a.timeout)
        with (out / 'results.jsonl').open('w') as results:
            for record in query_records(workers, a.queries, a.warmup, a.repeats,
                                        a.max_ratio):
                results.write(json.dumps(record, allow_nan=False) + '\n'); results.flush()
                print(record['query'], record['status'], record.get('detail', ''),
                      f"ratio={record['time_ratio']:.3f}" if record.get('time_ratio') is not None else '',
                      flush=True)
    finally:
        for worker in workers.values(): worker.close()
        for log in logs: log.close()
        environment['transport'] = {engine: worker.transport for engine, worker in workers.items()}
        dump(out / 'environment.json', environment)
    report(out)
    if any(r['status'] != 'ok' or not r.get('performance_pass', True)
           for r in map(json.loads, (out / 'results.jsonl').read_text().splitlines())):
        raise SystemExit(1)


if __name__ == '__main__':
    main()
