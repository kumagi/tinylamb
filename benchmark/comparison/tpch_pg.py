#!/usr/bin/env python3
"""Matched TCP TPC-H snapshot using a private Tiny fixture and private PG."""
import argparse
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import time
from types import SimpleNamespace

import run
from workloads import ROOT, adapt_sql, secondary_indexes, tpch_queries, tpch_schema


class PipeRows:
    """DBGEN trailing delimiter removed; keep all field text unchanged."""
    def __init__(self, stream):
        self.stream, self.pending = stream, ''

    def read(self, size):
        while len(self.pending) < size:
            line = self.stream.readline()
            if not line:
                break
            if not line.endswith('|\n'):
                raise ValueError('unexpected DBGEN record ending')
            self.pending += line[:-2] + '\n'
        result, self.pending = self.pending[:size], self.pending[size:]
        return result


def validate_fixture_counts(client, engine, counts):
    for table, expected in counts.items():
        actual = client.execute(f'SELECT COUNT(*) FROM {table}')[0][0]
        if actual != expected:
            raise ValueError(f'{engine} {table}: expected {expected} rows, got {actual}')
        client.execute(('VACUUM (ANALYZE) ' if engine == 'postgresql' else 'ANALYZE ') + table)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output', type=Path, required=True)
    p.add_argument('--fixture', type=Path, required=True)
    p.add_argument('--data-dir', type=Path, required=True)
    p.add_argument('--server', type=Path, default=ROOT / 'build/tinylamb_server')
    p.add_argument('--scale', type=float, default=1)
    p.add_argument('--repeats', type=int, default=9)
    p.add_argument('--queries', nargs='+')
    p.add_argument('--secondary-indexes', action='store_true')
    p.add_argument('--fixture-indexed', action='store_true', help='Tiny fixture already has the common secondary indexes')
    p.add_argument('--bounded-duplicate-indexes', action='store_true', help='append identity columns to the two high-duplicate SF1 keys on BOTH engines')
    p.add_argument('--measure-gate', type=Path, help='wait for this file after preparation; keep builds/tests out of timings')
    p.add_argument('--measure-gate-timeout', type=float, default=600,
                   help='maximum seconds to wait for --measure-gate (default: 600)')
    p.add_argument('--server-cpus', default='0-15')
    p.add_argument('--timeout', type=int, default=60)
    p.add_argument('--seed', type=int, default=20261030)
    p.add_argument('--postgres-image', default='postgres@sha256:979bccfde35445db618c65107d27d08c6c21339d8dc3ad4c830c6633947be0e4')
    a = p.parse_args()
    if a.bounded_duplicate_indexes and not a.secondary_indexes:
        p.error('--bounded-duplicate-indexes requires --secondary-indexes')
    out = a.output.resolve(); out.mkdir(parents=True, exist_ok=False)
    work = ROOT / 'build/benchmarks' / out.name
    work.mkdir(parents=True, exist_ok=False)
    sockets = [socket.socket() for _ in range(2)]
    for s in sockets:
        s.bind(('127.0.0.1', 0))
    ports = dict(zip(('tinylamb', 'postgresql'), (s.getsockname()[1] for s in sockets)))
    name = f'tinylamb-pg-{os.getpid()}'
    tiny = None
    commands = []
    indexes = secondary_indexes('tpch')
    if a.bounded_duplicate_indexes:
        indexes = [s.replace('ON lineitem (l_shipdate)', 'ON lineitem (l_shipdate, l_orderkey, l_linenumber)')
                    .replace('ON customer (c_mktsegment)', 'ON customer (c_mktsegment, c_custkey)') for s in indexes]
    (out / 'indexes.json').write_text(json.dumps(indexes if a.secondary_indexes else [], indent=2))

    def call(argv):
        commands.append(dict(argv=argv))
        (out / 'commands.json').write_text(json.dumps(commands, indent=2))
        return subprocess.check_output(argv, text=True).strip()

    try:
        for f in a.fixture.parent.glob(a.fixture.name + '.*'):
            if f.is_file():
                shutil.copy2(f, work / ('database' + f.name[len(a.fixture.name):]))
        image = a.postgres_image
        sockets[1].close()  # release immediately before PostgreSQL binds it
        call(['docker', 'run', '-d', '--name', name, '--network', 'host',
              '--cpuset-cpus', a.server_cpus, '-e', 'POSTGRES_HOST_AUTH_METHOD=trust',
              '-e', 'POSTGRES_USER=bench', '-e', 'POSTGRES_DB=bench', image,
              '-p', str(ports['postgresql']), '-c', 'listen_addresses=127.0.0.1',
              '-c', 'shared_buffers=4GB', '-c', 'work_mem=64MB',
              '-c', 'max_parallel_workers_per_gather=4', '-c', 'jit=on',
              '-c', 'fsync=on', '-c', 'synchronous_commit=on'])
        env = {k: v for k, v in os.environ.items() if not k.startswith('TINYLAMB_')}
        env.update(TINYLAMB_BUFFER_POOL_BYTES=str(4 << 30), TINYLAMB_QUERY_MEMORY_BYTES=str(2 << 30))
        argv = ['taskset', '-c', a.server_cpus, str(a.server.resolve()), str(work / 'database'),
                '--port', str(ports['tinylamb']), '--read-workers', '8']
        commands.append(dict(argv=argv, env={k: v for k, v in env.items() if k.startswith('TINYLAMB_')}))
        (out / 'commands.json').write_text(json.dumps(commands, indent=2))
        with (out / 'tinylamb-server.log').open('w') as log:
            sockets[0].close()  # release immediately before TinyLamb binds it
            tiny = subprocess.Popen(argv, env=env, stdout=log, stderr=subprocess.STDOUT, cwd=ROOT)
            for engine in ports:
                deadline = time.monotonic() + 120
                while True:
                    # Popen has no check= argument: fail fast if the long-lived
                    # server dies during startup instead of polling until the
                    # 120-second deadline expires.
                    if tiny.poll() is not None:
                        raise RuntimeError(f'tinylamb server exited during startup: {tiny.returncode}')
                    try:
                        c = run.Client(engine, ports, a.timeout); c.close(); break
                    except Exception:
                        if time.monotonic() > deadline:
                            raise
                        time.sleep(.2)
            pg = run.Client('postgresql', ports, a.timeout)
            counts = {}
            for table, ddl, _ in tpch_schema():
                pg.execute(adapt_sql(ddl, 'postgresql'))
                with (a.data_dir / f'{table}.tbl').open() as stream:
                    pg.cursor.copy_expert(f"COPY {table} FROM STDIN WITH (FORMAT csv, DELIMITER '|', QUOTE E'\\x01')", PipeRows(stream))
                counts[table] = pg.execute(f'SELECT COUNT(*) FROM {table}')[0][0]
                print('loaded PG', table, counts[table], flush=True)
            for engine in ports:
                c = run.Client(engine, ports, a.timeout)
                if a.secondary_indexes and not (engine == 'tinylamb' and a.fixture_indexed):
                    for sql in indexes:
                        print('index', engine, sql, flush=True)
                        c.execute(sql)
                validate_fixture_counts(c, engine, counts)
                c.close()
            settings = pg.execute("SELECT name, setting FROM pg_settings WHERE name IN ('server_version','shared_buffers','work_mem','max_parallel_workers_per_gather','jit','fsync','synchronous_commit','full_page_writes','wal_sync_method') ORDER BY name")
            try:
                git_head = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
            except Exception:
                git_head = None
            harness_files = (Path(__file__).resolve(), Path(run.__file__).resolve())
            meta = dict(args={k: str(v) if isinstance(v, Path) else v for k, v in vars(a).items()},
                        seed=a.seed, git_head=git_head,
                        harness_sha256={str(f.relative_to(ROOT)): run.file_sha256(f) for f in harness_files},
                        ports=ports, counts=counts, pg_settings=settings, load_start=os.getloadavg(),
                        image=call(['docker', 'image', 'inspect', image]),
                        source_sha256={str(f.relative_to(ROOT)): run.file_sha256(f) for f in ROOT.rglob('*.cpp') if not any(x.startswith('build') or x=='.git' for x in f.relative_to(ROOT).parts)},
                        server_sha256=run.file_sha256(a.server))
            (out / 'environment.json').write_text(json.dumps(meta, indent=2))
            pg.close()
            (out / 'prepared.json').write_text(json.dumps(dict(prepared=True, timestamp=time.time())))
            if a.measure_gate:
                print('prepared; waiting for measure gate', a.measure_gate, flush=True)
                # The gate file is created by an external orchestrator, so
                # there is no in-process condition variable to wait on; every
                # preparation command above already checked its exit status.
                deadline = time.monotonic() + a.measure_gate_timeout
                while not a.measure_gate.exists():
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"measure gate timeout: {a.measure_gate}")
                    time.sleep(.2)
            run.ENGINES = ('tinylamb', 'postgresql')
            queries = tpch_queries(a.scale)
            if a.queries:
                queries = {q: sql for q, sql in queries.items() if q in a.queries}
                unknown = set(a.queries) - queries.keys()
                if unknown:
                    raise ValueError(f'unknown TPC-H queries: {sorted(unknown)}')
            args = SimpleNamespace(timeout=a.timeout, repeats=a.repeats, seed=a.seed, explain_analyze=True)
            run.run_olap(SimpleNamespace(ports=ports), args, out, a.scale, queries, 'tpch')
            records = [json.loads(s) for s in (out / 'results.jsonl').read_text().splitlines()]
            if not records or any(not r['correct'] for r in records):
                raise ValueError('missing, incorrect or failed results; inspect results.jsonl')
            (out / 'finished.json').write_text(json.dumps(dict(correct=len(records), load_end=os.getloadavg()), indent=2))
    finally:
        if tiny is not None:
            tiny.terminate()
            try:
                tiny.wait(timeout=30)
            except subprocess.TimeoutExpired:
                tiny.kill(); tiny.wait()
        with (out / 'postgres.log').open('w') as log:
            logs = subprocess.run(['docker', 'logs', name], stdout=log, stderr=subprocess.STDOUT)
            if logs.returncode:
                print(f'WARN: docker logs {name} exited with {logs.returncode}', flush=True)
        cleanup = subprocess.run(['docker', 'rm', '-fv', name], stdout=subprocess.DEVNULL)
        if cleanup.returncode:
            print(f'WARN: docker rm {name} exited with {cleanup.returncode}', flush=True)


if __name__ == '__main__':
    main()
