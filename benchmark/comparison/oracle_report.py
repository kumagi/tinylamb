#!/usr/bin/env python3
"""Audit and describe the completed four-engine Oracle Free addition."""

import argparse
from collections import Counter
import hashlib
import json
import math
import os
from pathlib import Path
import statistics

from analyze import markdown
from workloads import olap_queries, tpch_queries


ENGINES = ('tinylamb', 'postgresql', 'mysql', 'oracle')
LABELS = ('Tinylamb', 'PostgreSQL', 'MySQL', 'Oracle Free')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('directory', type=Path)
    p.add_argument('--output', type=Path, required=True)
    a = p.parse_args()
    directory = a.directory.resolve()
    env = json.loads((directory / 'environment.json').read_text())
    if not env.get('finished'):
        raise ValueError('incomplete measurement: no finished timestamp')
    args = env['args']
    records = [json.loads(s) for s in (directory / 'results.jsonl').read_text().splitlines()]
    olap = [r for r in records if r['kind'] == 'olap']
    oltp = [r for r in records if r['kind'] == 'oltp']
    queries = list(olap_queries(10000))
    if args.get('olap_workloads'):
        queries = [q for q in queries if q in args['olap_workloads']]
    if args.get('htap_reader_baseline'):
        queries.append('htap_reader')
    expected_olap = set()
    if not args.get('skip_olap'):
        expected_olap.update(('micro', scale, q, e)
                             for scale in args['sizes']
                             for q in queries
                             for e in ENGINES)
    if args.get('tpch_scale'):
        expected_olap.update(('tpch', args['tpch_scale'], q, e)
                             for q in tpch_queries(args['tpch_scale'])
                             for e in ENGINES)
    expected_oltp = set()
    if not args.get('skip_oltp'):
        oltp_engines = args.get('oltp_engines') or ENGINES
        oltp_cases = args.get('oltp_cases') or []
        expected_oltp.update((q, c, t, e)
                             for q in args['oltp_workloads']
                             for c in args['clients']
                             if not oltp_cases or f'{q}:{c}' in oltp_cases
                             for t in range(args['trials'])
                             for e in oltp_engines)
    allowed_kinds = {'olap', 'oltp', 'load'}
    if args.get('tpch_scale'):
        allowed_kinds.add('tpch_load')
    if args.get('secondary_indexes'):
        allowed_kinds.add('index_build')
    unknown_kinds = {r.get('kind') for r in records} - allowed_kinds
    if unknown_kinds:
        raise ValueError(f'unexpected record kind(s): {sorted(map(str, unknown_kinds))}')
    actual_olap = [(r['suite'], r['rows'], r['workload'], r['engine']) for r in olap]
    actual_oltp = [(r['workload'], r['clients'], r['trial'], r['engine']) for r in oltp]
    if set(actual_olap) != expected_olap or len(actual_olap) != len(expected_olap):
        raise ValueError('OLAP records contain missing, duplicate or unexpected measurements')
    if set(actual_oltp) != expected_oltp or len(actual_oltp) != len(expected_oltp):
        raise ValueError('OLTP records contain missing, duplicate or unexpected measurements')
    for r in olap:
        samples = r.get('samples_ms')
        median = r.get('median_ms')
        if (not r['correct'] or not r['stable'] or r.get('status', 'ok') != 'ok'
                or not samples or len(samples) != args['repeats']
                or not all(type(s) in (int, float) and math.isfinite(s) and s > 0 for s in samples)
                or type(median) not in (int, float) or not math.isfinite(median)
                or not math.isclose(statistics.median(samples), median, rel_tol=1e-12)):
            raise ValueError(f"invalid OLAP samples for {r['engine']} {r['workload']}")
    for r in oltp:
        if not r['valid'] or r['validation_failures']:
            raise ValueError(f"invalid OLTP trial for {r['engine']} {r['workload']}")
    errors = {e: dict(measured=sum(r['errors'] for r in oltp if r['engine'] == e),
                      warmup=sum(r['warmup_errors'] for r in oltp if r['engine'] == e)) for e in ENGINES}
    audit = dict(complete=True, correct_olap=len(olap), valid_oltp=len(oltp), errors=errors,
                 records=dict(Counter(r['kind'] for r in records)),
                 report_generator_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    (directory / 'audit.json').write_text(json.dumps(audit, indent=2))

    largest = max(args['sizes']) if args.get('sizes') else 0
    def latency(q, e):
        vals = [r['median_ms'] for r in olap if r['suite'] == 'micro' and r['rows'] == largest
                and r['workload'] == q and r['engine'] == e]
        return f'{vals[0]:.3f}' if vals else '—'
    selected = ['count', 'sum', 'group_100', 'group_10000', 'distinct', 'top_100', 'join_group', 'exists', 'union_all']
    available_micro = {r['workload'] for r in olap if r['suite'] == 'micro' and r['rows'] == largest}
    micro_names = [q for q in selected if q in available_micro] or sorted(available_micro)
    if micro_names:
        micro_table = markdown(['処理', *[e + ' ms' for e in LABELS]],
                               [[q, *[latency(q, e) for e in ENGINES]] for q in micro_names])
    else:
        micro_table = '（micro OLAP 未測定）'
    if args.get('tpch_scale'):
        tpch_table = markdown(['製品', '22問の中央値合計 ms'],
                              [[label, f"{sum(r['median_ms'] for r in olap if r['suite']=='tpch' and r['engine']==e):.3f}"]
                               for e, label in zip(ENGINES, LABELS)])
    else:
        tpch_table = '（TPC-H 未測定）'
    def format_tps(name, clients, e):
        vals = [r['tps'] for r in oltp if r['workload'] == name and r['clients'] == clients and r['engine'] == e]
        return f'{statistics.median(vals):,.1f}' if vals else '—'
    available_oltp_pairs = {(r['workload'], r['clients']) for r in oltp}
    default_oltp_pairs = [(name, clients)
                          for name in ['noop', 'point_read', 'range_read', 'update', 'hot_update', 'transfer', 'rollback']
                          for clients in [1, 16]
                          if (name, clients) in available_oltp_pairs]
    oltp_pairs = default_oltp_pairs or sorted(available_oltp_pairs)
    tps_rows = [[name, clients, *[format_tps(name, clients, e) for e in ENGINES]]
                for name, clients in oltp_pairs]
    tps_table = markdown(['処理', '接続', *[e + ' 成功TPS' for e in LABELS]], tps_rows) if tps_rows else '（OLTP 未測定）'
    relative = os.path.relpath(directory, start=a.output.parent.resolve())
    oracle = env['settings']['oracle']
    cache_start = dict(oracle['sga'])['Buffer Cache Size'] / 2**20
    cache_end = (f"{dict(env['oracle_sga_end'])['Buffer Cache Size'] / 2**20:,.0f}"
                 if 'oracle_sga_end' in env else '未取得')
    allocated = sum(row[1] for row in env['oracle_schema_segments_bytes']) / 2**20
    mysql_cache = int(dict(env['settings']['mysql'])['innodb_buffer_pool_size']) / 2**20
    # data_cache_mib is already in MiB (run.py records the CLI value); the
    # report below prints it as MiB too, so no byte-to-MiB conversion here.
    data_cache = float(dict(env['args'])['data_cache_mib']) if 'data_cache_mib' in dict(env.get('args', {})) else 1088.0
    version = oracle['version'][0][0].replace('\n', ' / ')
    run_args = dict(env.get('args', {}))
    sizes = list(run_args.get('sizes', []))
    largest = max(sizes) if sizes else 0
    micro_png = 'micro_1m.png' if largest == 1000000 else f'micro_{largest}.png'
    sizes_text = '／'.join(f'{size:,}' for size in sizes) if sizes else '取得なし'
    account_size = f'{min(max(sizes), 10000):,}' if sizes else '取得なし'
    secondary_indexes = bool(run_args.get('secondary_indexes', False))
    tpch_scale = float(run_args.get('tpch_scale', 0))
    tpch_text = f'SF={tpch_scale:g}・共通DBGEN入力・binary64' if tpch_scale else 'TPC-H測定なし'
    report = f'''# Oracle Freeを追加した4製品比較（2026-10-31）

Oracle Freeを既存の比較器に追加し、共通2コア枠でOLAP {len(olap)}測定、OLTP／HTAP {len(oltp)}試行を完了した。
OLAPは全行・値・順序がPGと一致し、全OLTP試行で残高・行数等の事後検査を通過した。
通常の8／16コア測定、TPC-CのPG Simple Query専用クライアントとは別枠である。

## 製品と測定条件

- Oracle: {version}。公式Fullイメージをdigestで固定。Free Use Terms配布。
- [Freeの上限](https://docs.oracle.com/en/database/oracle/oracle-database/26/xeinl/licensing-restrictions.html)は2コア・DB RAM 2GB・ユーザーデータ12GB。この結果はEnterprise Editionの性能を表さない。
- 全4製品を物理コア0／1に対応する論理CPU 0,1へ固定。負荷は製品ごとに順次実行。
- Tiny／PGはデータバッファ{data_cache:,.0f} MiB。MySQLは同じ{data_cache:,.0f} MiB指定に対し、実測値は{mysql_cache:,.0f} MiB。
  Oracleの実Buffer Cacheは開始{cache_start:,.0f}／終了{cache_end} MiB。
  SGA内配分・共有プール・PGA・プロセス全体のメモリは同一ではない。全SGA項目を生データへ保存。
- sales の行数設定: {sizes_text}。accounts は最大 {account_size} 行。
  二次索引: {'あり' if secondary_indexes else 'なし'}。TPC-H: {tpch_text}。更新関数や監査を含まない非認証試験.
- OLAPは最初の実行と、その後{args['repeats']}反復の中央値を区別する。cold I/O測定ではない。
- OLTPは{'／'.join(map(str, args['clients']))}接続、{args['warmup']}秒warmup＋{args['seconds']}秒計測、{args['trials']}試行。表は試行中央値。短窓の初期比較であり、僅差やtailの達成判定には使わない。
  全11種目・min/max・p95/p99・失敗率は別表へ保存。HTAPの1接続はreaderのみ、4／16接続は最後の1接続がreader。
- OracleはREAD COMMITTED・WAIT／IMMEDIATEの同期commit・FORCE LOGGING YES・NOARCHIVELOG。
  PGはfsync／synchronous_commit有効、MySQLはinnodb_flush_log_at_trx_commit=1・binlog無効、Tinyは同期commit。
  アーカイブ・レプリケーション性能の比較ではない。
- 全結果取得までのクライアント時間。Oracleは公式Python Thin、statement cache無効。
  SQL方言・型変換も含む。PG／TinyはSimple Query、MySQLはCOM_QUERYであり、prepared／bindの最高性能を測っていない。
  OracleだけDockerのlocalhostポート公開、他製品はhost networkなのでネットワーク経路も完全同一ではない。
  SELECT 1の差をエンジン内部の実行速度と解釈しない。
- Oracleは投入時だけarray DML。他製品の複数行SQL投入と異なるため、ロード時間を純粋なエンジン性能として順位付けしない。
- 今回のOracleスキーマの割当セグメント計{allocated:,.1f} MiB。12GB上限内で動作したが、SF=1／より大きな規模は今回未測定。

## OLAPの結果

{max(sizes) if sizes else 0:,} 行から代表種目を抜粋。全 OLAP 規模は[全OLAP表]({relative}/analysis/)に保存。

{micro_table}
![{largest:,}行OLAP、4製品の中央値]({relative}/analysis/{micro_png})

Oracleにも得意・不得意があり、件数集計と上位件数取得で挙動が異なる。索引・計画・通信固定費を含むこの条件の比較であり、製品の一般的な序列とは扱わない。
TinyのHTAP readerは不変データの前計算・キャッシュ再利用を含む。更新と組み合わせた結果も別表で確認する。

## TPC-H由来22問

{args['repeats']}反復の問別中央値を足した参考値。連続して22問を実行した時間や公式TPC-Hスコアではない。
全問の値と計画は[問別表]({relative}/analysis/tpch.md)・[全結果]({relative}/query-details/)へ保存。

{tpch_table}
![TPC-H由来22問、4製品の中央値]({relative}/analysis/tpch.png)

## OLTPの結果

成功TPSの3試行中央値。成功時の遅延と競合中断を併読する。

{tps_table}
測定窓／warmup中のSQL失敗数は、順にTinylamb {errors['tinylamb']['measured']}／{errors['tinylamb']['warmup']}、
PG {errors['postgresql']['measured']}／{errors['postgresql']['warmup']}、MySQL {errors['mysql']['measured']}／{errors['mysql']['warmup']}、
Oracle {errors['oracle']['measured']}／{errors['oracle']['warmup']}。
SQL失敗と値の不一致は別であり、値不一致・事後検査失敗は全製品0件だった。

![成功TPSの接続数別推移]({relative}/analysis/oltp_scaling.png)

[全TPS・min/max・失敗率]({relative}/analysis/oltp_tps.md)、
[成功時p95／p99]({relative}/analysis/oltp_latency.md)、[HTAP役割別]({relative}/analysis/htap.md)。

## 再現性と残作業

起動コマンド・SQL・入力hash・Docker digest・全計時・全結果・実行計画・不変条件は[測定ディレクトリ]({relative}/)に保存。
`runtime-harness/`は実行中の3ソースのhash一致を確認したコピー。解析コードのhashは`audit.json`に別記する。
TinylambバイナリSHA256: `{env['server_sha256']}`。

OracleのARCHIVELOGが残った最初の探索試行は不採用。キャッシュを厳密512／1,088 MiBへ固定しようとした準備失敗も本結果に含めない。
採用対象はこのfinalディレクトリだけで、設定の異なる値を継ぎ足していない。

- OracleのTPC-Cは未対応。PG専用クライアントをOracleの測定済みとして扱わない。
- 追加索引なし、SF=1、bind／prepared、長時間の同期writeとtail、実運用サイズの評価は追加課題。
- 進行中のPG比1.5倍改善は既存の設計ノートに保持。この2コア枠を8／16コアの達成判定へ混ぜない。

公式資料: [配布イメージ](https://container-registry.oracle.com/ords/ocr/ba/database/free)、
[リソース制限](https://docs.oracle.com/en/database/oracle/oracle-database/26/xeinl/licensing-restrictions.html)、
[Free Use Terms](https://www.oracle.com/downloads/licenses/oracle-free-license.html)。
'''
    a.output.write_text(report)
    print(json.dumps(audit, ensure_ascii=False))


if __name__ == '__main__':
    main()
