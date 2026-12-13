# TinyLamb ローカルベンチマークで計測できなかったクエリ

2026年12月12日〜13日（JST）に Thunder で実行した12スイート・68組の結果。65組は全項目が成功し、1,543項目中1,531項目の計測値を取得した。計測値を取得できなかった12件はすべて SF=300。

## 失敗一覧

| スイート | SQL | 最終試行の結果 | 失敗まで |
|---|---|---|---:|
| TPC-H | [Q3](/mnt/sandbox/tinylamb-bench-20261212/fixtures/fixtures/tpch/queries/tinylamb/q3.sql) | サーバーとの接続が切れた | 226.3秒 |
| TPC-H | [Q9](/mnt/sandbox/tinylamb-bench-20261212/fixtures/fixtures/tpch/queries/tinylamb/q9.sql) | サーバーとの接続が切れた | 43.6秒 |
| TPC-H | [Q10](/mnt/sandbox/tinylamb-bench-20261212/fixtures/fixtures/tpch/queries/tinylamb/q10.sql) | サーバーとの接続が切れた | 136.1秒 |
| TPC-H | [Q17](/mnt/sandbox/tinylamb-bench-20261212/fixtures/fixtures/tpch/queries/tinylamb/q17.sql) | サーバーとの接続が切れた | 200.8秒 |
| TPC-H | [Q21](/mnt/sandbox/tinylamb-bench-20261212/fixtures/fixtures/tpch/queries/tinylamb/q21.sql) | サーバーとの接続が切れた | 16.0秒 |
| TPC-DS | [Q23](/mnt/sandbox/tinylamb-bench-20261212/fixtures/fixtures/tpcds/queries-tinylamb/tinylamb/q23.sql) | サーバーとの接続が切れた | 57.5秒 |
| TPC-DS | [Q57](/mnt/sandbox/tinylamb-bench-20261212/fixtures/fixtures/tpcds/queries-tinylamb/tinylamb/q57.sql) | サーバーとの接続が切れた | 25.3秒 |
| TPC-DS | [Q64](/mnt/sandbox/tinylamb-bench-20261212/fixtures/fixtures/tpcds/queries-tinylamb/tinylamb/q64.sql) | SQLSTATE `XX000`、メッセージ本文は空 | 6.8秒 |
| TPC-DS | [Q67](/mnt/sandbox/tinylamb-bench-20261212/fixtures/fixtures/tpcds/queries-tinylamb/tinylamb/q67.sql) | サーバーとの接続が切れた | 23.4秒 |
| TPC-DS | [Q75](/mnt/sandbox/tinylamb-bench-20261212/fixtures/fixtures/tpcds/queries-tinylamb/tinylamb/q75.sql) | サーバーとの接続が切れた | 214.2秒 |
| TPC-DS | [Q78](/mnt/sandbox/tinylamb-bench-20261212/fixtures/fixtures/tpcds/queries-tinylamb/tinylamb/q78.sql) | サーバーとの接続が切れた | 23.8秒 |
| ClickBench | [Q29](/mnt/sandbox/tinylamb-bench-20261212/fixtures/fixtures/clickbench/queries-tinylamb/tinylamb/q29.sql) | サーバーとの接続が切れた | 182.8秒 |

時間は最終試行の `wall_ms` を秒に換算した値。12件ともウォームアップの完了前に失敗した。正確なSQL、設定、直前に記録したエラーは [TPC-HのJSON](/mnt/sandbox/tinylamb-local-benchmark-68-20261212-QNcwHh/results/tpch-sf300.json)、[TPC-DSのJSON](/mnt/sandbox/tinylamb-local-benchmark-68-20261212-QNcwHh/results/tpcds-sf300.json)、[ClickBenchのJSON](/mnt/sandbox/tinylamb-local-benchmark-68-20261212-QNcwHh/results/clickbench-sf300.json) に保存してある。

初回の TPC-H Q3、TPC-DS Q23、ClickBench Q29 では `earlyoom` がサーバーを終了させた。再試行では TPC-H Q10 と TPC-DS Q64 が `lazy columnar block materialization failed`、TPC-DS Q75 が `lazy columnar block materialization exceeded memory budget`（SQLSTATE `53200`）を返した。最終試行の接続切断だけでは各クエリの終了原因やメモリ割り当て箇所を特定できていない。該当期間のカーネルログに SATA リンクのリセットや `/dev/sda` の I/O エラーは記録されていない。 [初回ログ](/mnt/sandbox/tinylamb-local-benchmark-68-20261212-QNcwHh/run.log) · [再試行ログ](/mnt/sandbox/tinylamb-local-benchmark-68-20261212-QNcwHh/retry.log) · [最終試行ログ](/mnt/sandbox/tinylamb-local-benchmark-68-20261212-QNcwHh/forced-spill.log)

## 計測条件

- TinyLamb サーバーは `/mnt/sandbox/tinylamb-bench-20261212/bin/tinylamb_server`。SHA-256 は `bc4a8b90d6196c6d5f1922a69ea4c8f06a34af672999172771b227030e5e5fba`。読み取りワーカーは16。
- データベースを `/mnt/sandbox`（`/dev/sda1`、XFS）上で reflink 複製し、TinyLamb からローカルファイルとして開いた。接続はループバック上の PostgreSQL Extended Query のバイナリ形式。TLCS は `TINYLAMB_TLCS_MMAP_LIMIT_BYTES=0`、ステートメントのタイムアウトは900秒。
- ウォームアップ1回、本計測3回。成功時は本計測の中央値を採用する。

| プロファイル | 処理全体のメモリ予算 | 列キャッシュ設定 | クエリ予算の上限 | 演算子の作業メモリ指定 | 一時ファイル | 仮想アドレス空間上限 |
|---|---:|---:|---:|---:|---|---:|
| `standard` | 24 GiB | 24 GiB | 既定 | 自動 | `/mnt/sandbox` | 個別指定なし |
| `lower-memory` | 12 GiB | 6 GiB | 4 GiB | 256 MiB | `/mnt/sandbox` | 個別指定なし |
| `nvme-spill` | 24 GiB | 24 GiB | 既定 | 自動 | `/var/tmp`（NVMe） | 52 GiB |
| `forced-spill`（最終試行） | 12 GiB | 6 GiB | 4 GiB | 256 MiB | `/var/tmp`（NVMe） | 52 GiB |

`forced-spill` は `TINYLAMB_ALWAYS_SPILL=1` と `TINYLAMB_GROUPED_ROUTE=cascades` を追加する。上表の予算と列キャッシュは設定値。仮想アドレス空間上限は `prlimit --as=55834574848` で設定した。 [計測ランナー](/mnt/sandbox/tinylamb-local-benchmark-68-20261212-QNcwHh/campaign.py) · [スイート別集計](/mnt/sandbox/tinylamb-local-benchmark-68-20261212-QNcwHh/suite-summary.tsv) · [クエリ別明細](/mnt/sandbox/tinylamb-local-benchmark-68-20261212-QNcwHh/query-results.tsv)

## クエリ単位の再現

Thunder の Bash で以下を読み込む。既存ランナーから SF=300 のデータベースとSQLを選び、専用の reflink 複製とサーバーで1クエリを実行する。既定は最終試行の `forced-spill`。再現ログは出力先に表示したディレクトリに残り、元のベンチマーク出力は更新しない。クエリ単位の実行では、スイート通しの実行順やキャッシュ状態が異なる。

```bash
sf300_repro() (
    set -eu
    run_dir=/mnt/sandbox/tinylamb-local-benchmark-68-20261212-QNcwHh
    bench_dir=/mnt/sandbox/tinylamb-bench-20261212
    PYTHONDONTWRITEBYTECODE=1 "$bench_dir/venv/bin/python" - "$run_dir" "$@" <<'PY'
import argparse
import json
import shlex
import subprocess
import sys
import tempfile
from contextlib import ExitStack
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("run_dir", type=Path)
parser.add_argument("suite", choices=("tpch", "tpcds", "clickbench"))
parser.add_argument("query")
parser.add_argument("--profile", choices=("forced-spill", "nvme-spill", "lower-memory", "standard"),
                    default="forced-spill")
parser.add_argument("--explain", action="store_true")
parser.add_argument("--unlimited", type=Path, metavar="SERVER",
                    help="run once with this server and no query or receive timeout")
args = parser.parse_args()
sys.path.insert(0, str(args.run_dir))
import campaign

case = next((q for q in campaign.workload(args.suite, "sf300")
             if q["query"] == args.query), None)
if case is None:
    parser.error(f"unknown query {args.suite}/{args.query}")
source, name, files = campaign.checked_source(args.suite, "sf300")
out = Path(tempfile.mkdtemp(prefix=f"tinylamb-{args.suite}-{args.query}-", dir="/mnt/sandbox"))
print(f"source={source}\nprofile={args.profile}\noutput={out}", flush=True)
(out / "query.sql").write_text(case["sql"])

profiles = {
    "standard": campaign.SETTINGS,
    "lower-memory": campaign.LOW_MEMORY_SETTINGS,
    "nvme-spill": campaign.SETTINGS,
    "forced-spill": campaign.FORCED_SPILL_SETTINGS,
}
with ExitStack() as stack:
    work = Path(stack.enter_context(tempfile.TemporaryDirectory(dir=out, prefix="db-")))
    subprocess.run(["cp", "--reflink=always", "--preserve=mode,timestamps", "--",
                    *(str(file) for file in files), str(work)], check=True)
    executable = None
    if args.profile in {"nvme-spill", "forced-spill"}:
        temp_env = campaign.nvme_scratch(stack)
        executable = args.run_dir / "tinylamb-memory-guard"
    else:
        scratch = stack.enter_context(tempfile.TemporaryDirectory(dir=out, prefix="spill-"))
        temp_env = {"TINYLAMB_TEMP": scratch, "TMPDIR": scratch}
    settings = profiles[args.profile] | temp_env
    if args.unlimited:
        settings["TINYLAMB_STATEMENT_TIMEOUT_MS"] = "0"
        server = args.unlimited.resolve(strict=True)
        prefix = ["prlimit", "--as=55834574848", "--"] if executable else []
        executable = work / "unlimited-server"
        executable.write_text("#!/bin/sh\nexec " + shlex.join(prefix + [str(server)]) +
                              ' "$@" --idle-timeout 0\n')
        executable.chmod(0o700)
    endpoint, conn, _ = stack.enter_context(
        campaign.measure.serve(work / name, out / "server.log", settings, executable))
    if args.explain:
        plan = "\n".join("\t".join(map(str, row))
                         for row in campaign.measure.simple(conn, "EXPLAIN " + case["sql"]))
        (out / "explain.txt").write_text(plan + "\n")
        print(plan)
    elif args.unlimited:
        client = campaign.measure.PgExtendedBinaryClient(**endpoint, timeout=None)
        stack.callback(client.sock.close)
        rows = client.query(case["sql"])
        with (out / "rows.json").open("w") as output:
            json.dump(rows, output, ensure_ascii=False, default=str)
        print(f"{len(rows)} rows written to {out / 'rows.json'}")
    else:
        result, client = campaign.measure_query(case, endpoint, conn, None)
        if client is not None:
            stack.callback(client.sock.close)
        data = json.dumps(result | {"profile": args.profile}, indent=2, ensure_ascii=False)
        (out / "result.json").write_text(data + "\n")
        print(result.get("error") or f"median_ms={result['median_ms']:.3f}")
        sys.exit(0 if result["status"] == "ok" else 1)
PY
)
```

時間制限なしで結果を取得する場合は、リポジトリのルートで `--unlimited` にビルド済みサーバーのパスを指定する。元のメモリ設定を保ち、SQL 実行期限、専用サーバーのアイドル切断、クライアントの受信待ち期限を無効にする。各クエリを1回実行し、結果を出力先の `rows.json` に保存する。

```bash
sf300_repro tpch q3 --unlimited ./build-warning-clean/tinylamb_server
sf300_repro tpch q10 --unlimited ./build-warning-clean/tinylamb_server
```

元の計測を再現する場合は `--unlimited` を省略する。計測ランナーが SQL の実行期限を900秒、クライアントの受信待ち期限を920秒に設定する。たとえば、TPC-H Q3 の実行計画を保存してから、最終試行と同じプロファイルで実行する。

```bash
sf300_repro tpch q3 --explain
sf300_repro tpch q3
```

TPC-DS Q64 のカラム実体化エラーを確認する場合は、NVMe 退避と通常メモリ設定の組み合わせを選ぶ。ClickBench Q29 の最終試行は既定のプロファイルで再現できる。

```bash
sf300_repro tpcds q64 --profile nvme-spill
sf300_repro clickbench q29
```

初回のメモリ不足の記録は、実行時刻を指定して確認できる。

```bash
journalctl -u earlyoom --since '2026-12-12 22:34:00 +0900' \
    --until '2026-12-13 01:00:30 +0900' --no-pager -o short-iso \
    -g 'tinylamb_server.*tinylamb-local-benchmark-68-20261212-QNcwHh'
```
