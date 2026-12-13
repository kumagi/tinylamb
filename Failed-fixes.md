# SF300 で計測できなかった12件の再計測

[当初の失敗記録](Failed.md) と [原因調査](Failed-investigation.md) に対応する Thunder での結果。2026年12月13日（JST）、失敗していた12件が同一バイナリで初回1回と本計測3回の計48回すべてを完走し、12件すべてで DuckDB の結果と一致した。成功済みの1,531件は再実行せず、元の計測ファイルも保持した。

## 計測結果

時間の単位は秒。最初の1回をウォームアップとして除外し、続く3回の中央値を採用した。最大 RSS は専用サーバーで4回を通して観測した値。各回の結果を初回と照合した。異なるクエリの実行、ビルド、検証が一部重なっており、この表からコア数による速度差は推定できない。

| クエリ | 初回 | 本計測 1 | 2 | 3 | 中央値 | 行数 | 最大 RSS (GiB) |
|---|---:|---:|---:|---:|---:|---:|---:|
| TPC-H Q3 | 86.65 | 21.88 | 3.48 | 1.82 | 3.48 | 10 | 1.77 |
| TPC-H Q9 | 146.26 | 17.27 | 17.24 | 17.14 | 17.24 | 175 | 7.16 |
| TPC-H Q10 | 183.42 | 155.63 | 92.53 | 93.87 | 93.87 | 20 | 8.34 |
| TPC-H Q17 | 108.35 | 0.59 | 0.57 | 0.55 | 0.57 | 1 | 2.72 |
| TPC-H Q21 | 87.21 | 3.48 | 3.28 | 3.36 | 3.36 | 100 | 2.61 |
| TPC-DS Q23 | 69.56 | 23.04 | 23.91 | 23.51 | 23.51 | 100 | 9.72 |
| TPC-DS Q57 | 4.15 | 0.43 | 0.41 | 0.42 | 0.42 | 100 | 1.00 |
| TPC-DS Q64 | 56.82 | 1.72 | 1.69 | 1.68 | 1.69 | 1560 | 0.91 |
| TPC-DS Q67 | 39.73 | 1.49 | 1.54 | 1.52 | 1.52 | 100 | 2.29 |
| TPC-DS Q75 | 486.11 | 297.94 | 336.89 | 335.20 | 335.20 | 30 | 6.82 |
| TPC-DS Q78 | 98.13 | 51.13 | 51.18 | 51.27 | 51.18 | 100 | 6.59 |
| ClickBench Q29 | 26.73 | 2.08 | 2.02 | 2.04 | 2.04 | 25 | 1.63 |

## CPU とディスクの使用状況

各クエリの4回分の合計。平均使用コア数はサーバーの CPU 秒を経過秒で割った値。物理読込と論理書込はそれぞれ `/proc/PID/io` の `read_bytes` と `wchar` の増分で、後者にはログなどの出力も含む。キャッシュ状態、ストレージの競合、直列処理の影響を含む。

| クエリ | 平均使用コア数 | 物理読込 (GiB) | 論理書込 (GiB) |
|---|---:|---:|---:|
| TPC-H Q3 | 0.93 | 19.18 | 3.17 |
| TPC-H Q9 | 3.92 | 25.89 | 0.00 |
| TPC-H Q10 | 1.17 | 30.07 | 36.01 |
| TPC-H Q17 | 0.34 | 17.13 | 0.00 |
| TPC-H Q21 | 1.42 | 13.28 | 0.00 |
| TPC-DS Q23 | 2.94 | 14.90 | 5.52 |
| TPC-DS Q57 | 1.34 | 0.74 | 0.00 |
| TPC-DS Q64 | 1.40 | 15.39 | 0.00 |
| TPC-DS Q67 | 1.99 | 11.37 | 0.00 |
| TPC-DS Q75 | 1.01 | 52.46 | 149.75 |
| TPC-DS Q78 | 2.70 | 20.99 | 77.63 |
| ClickBench Q29 | 4.08 | 5.84 | 0.00 |

Q3 は4回合計で論理書込が約3.17 GiB、物理読込が約19.18 GiBだった。最後の約1.78秒間（開始112.04秒後から終了まで）では、物理読込がほぼゼロで平均約13コアを使用した。Q9 でも、初回終了直前から本計測終了までの約52秒間で平均約12.5コアを使用した。

Q75 は4回で約149.75 GiBを書き込み、16コアを割り当てても平均使用コア数は約1.01にとどまった。完走できるようになった一方、並列性には改善の余地がある。

## 実行条件と確認範囲

- 元の SQL と SF300 データベースを使用。クエリごとに XFS の reflink 複製を開き、PostgreSQL Extended Query のバイナリ形式で実行。読み取りワーカー16、CPU 0–15。
- [元の forced-spill 設定](Failed.md) を使用。プロセス予算12 GiB、列キャッシュ6 GiB、クエリ予算4 GiB、演算子予算256 MiB、仮想アドレス空間上限52 GiB。TLCS の mmap 無効、退避先は NVMe。これらの予算は OS が計測する RSS の上限とは異なる。
- [ベンチマークランナー](/mnt/sandbox/tinylamb-local-benchmark-68-20261212-QNcwHh/campaign.py) が指定する1文900秒（`TINYLAMB_STATEMENT_TIMEOUT_MS=900000`）とクライアントの受信待ち920秒を維持。通常のサーバーの文タイムアウトは[既定値の0（無効）](docs/environment_variables.md#L37) を維持。計測用のメモリ監視もサーバー外で実行した。
- SF300 と SF1 の全12件に同一バイナリを使用。SF1 は以前の結果と全件照合した。Q78 の旧結果で整数として解釈されていた金額2列は同じビット列を倍精度値として読み直した。
- [実行時の SQL・結果・時間・メモリ推移](/var/tmp/tl-lowmem.ELIq/complete) はローカルの一時ファイル。ファイル名は `<suite>-q<番号>-sf300-16-<識別子>` で始まる。識別子は Q75 が `pivot`、残りは `unified`。サーバーは同じ実行ファイルの複製で、計測時は追加で結合、TLCS、ROLLUP の診断ログを有効にした。

## 結果の検証

- SF300 の全12件を、同じデータの DuckDB 結果と[ベンチマークの比較関数を使って照合](/var/tmp/tl-lowmem.ELIq/complete/compare.py)。TinyLamb には元の SQL を渡した。DuckDB 側は構文と NULL 順を合わせ、下記のクエリでは計算量を抑えるために同じ結果を求める別の SQL を使用した。
- TPC-H Q17 は該当部品を先に絞ってから数量の平均を求めた。ClickBench Q29 は正規表現、バイト長、型名を DuckDB の構文に合わせた。TPC-H Q21 は対象の注文・供給者の組を列挙し、他の供給者の有無と遅延の有無を別々に数えた。
- TPC-DS Q23 は商品キーと日付で頻度を求め、存在確認に必要な商品キーだけを残した。Q67 は総計と先頭の NULL カテゴリ内の順位を求めた。返却された100行はすべてこのカテゴリ内。Q75 は2001年と2002年に絞った。Q78 は2000年の商品キーが5,000以下の行を対象とし、並び順の先頭100行がこの範囲内で揃うことを確認した。
- DuckDB の Q23 と Q67 は7 GiB でメモリ不足になり、比較側のみ18 GiB で上記の方法により再実行した。
- 関連する CTest は延べ983件（重複を除き976件）がすべて成功。`scripts/check_layering.py` と `scripts/check_ooc_invariants.py` も成功した。

## 主な変更

- TPC-DS Q75 は、退避した [UNION DISTINCT](executor/set_operation.cpp) の入力をまとめて分割し、重複除去と出力を並列化。[条件付き SUM と COUNT を含む集計](executor/relational_projection.cpp#L2039)はグループが予算に収まれば退避ファイルを一度だけ走査し、収まらなければ通常の分割集計に戻る。
- TPC-DS Q78 は、[並び順を保証できるキーの範囲](query/tpch_select_rewrites.cpp#L6686)で先に共通集合を計算。必要な行数に届かない場合は範囲を制限せず再実行。CTE の未解決列を含む金額式のバイナリ応答型も修正。
- TPC-H Q21 は、[注文キーの順序](executor/relational_witness_counts.cpp)に依存せず、遅延した供給者と別の供給者の有無を注文単位でまとめる。
- TPC-DS Q23 は、出現回数を数える配列と HAVING 通過後の小さなグループ表を利用。顧客別の積和は圧縮列から直接集計。Q57 と Q67 でも小さい結合先を先に絞り、集計状態の確保量に合わせて並列度を制限する。
- TPC-DS Q64 は、商品表のフィルターを先に適用できる行数の上限を既存の一意性検証の上限に合わせた。
- TPC-H Q9 は、[供給原価を複合キーで](executor/relational_market_share.cpp#L71)、注文年を注文キーで参照し、明細を走査しながら国別・年別に利益を合算する。結合キーの重複などで前提を満たさない場合は元の実行経路に戻る。
- TPC-H Q17 は、キーが未整列でも、変更のない列ストア上で一意性を確認できた場合に相関平均の書き換えを適用する。
- 先に対応した TPC-H Q3、Q10 と、単独では完走していた ClickBench Q29 も同じ手順で再確認。

## 使用したサーバーの SHA-256

`566978d8e8fd7d7852bd08b0947e8a2602eb17d6853af8d7408117b2f5938702`

## 対象外のストレージ検査で見つかった事象

最新版の `sql_ooc_fuzz` で167セッション、65,647チェックを実行した。対象の12件に該当する失敗はなかった。以下の3種類は今回の修正範囲外で、未解決。

- 行外データのあるテーブルの TLCS 変換が `NotImplemented` になった。シード7404、7459、7492、7507。
- 一時ディスク容量を3,272,704バイトに制限した状態でクラッシュ復旧を試みると、保留中の行外データに対して `NoSpace` になった。シード7437。
- シード7482で `check full t2` 実行中に一度だけ SIGSEGV を検出。修正前後の各ビルドで記録済みトレースを10回ずつ再生し、同一シードからの生成も各2回試したが再現しなかった。原因と今回の変更との関連は不明。

前2件は修正前の `build-rel/sql_ooc_fuzz` と今回の `build-warning-clean/sql_ooc_fuzz` の両方で再現した。[検出時のトレース](/var/tmp/tl-lowmem.ELIq/complete/ooc-unified/findings) と [再生結果](/var/tmp/tl-lowmem.ELIq/complete/replay-earlier) を保存。次の各ブロックを個別のファイルに保存し、空の作業ディレクトリから `sql_ooc_fuzz replay <ファイル>` を実行すると、短縮した手順を試せる。

```text
-- sql_ooc_fuzzer regression
-- seed: 7492
-- profile: pool=0 columnar=0 opmem=0 spill=0 temp=0 route=0
create t1 39 33019 1904
ins_bulk t1 1 64 661
compact t1
```

```text
-- sql_ooc_fuzzer regression
-- seed: 7437
-- profile: pool=0 columnar=0 opmem=0 spill=1 temp=0 route=0
create t1 27 31250 5077
ins_bulk t1 1 156 322
commit
knob temp 3272704
crash
```

## Thunder での再計測

リポジトリルートで実行する。下記は元のランナーの `measure_query` を使って12件を順に計測する例。現在のビルドを直接指定し、元のサーバーと結果は上書きしない。1回だけ時間制限なしで実行する場合は、[元の手順](Failed.md) の `sf300_repro tpcds q75 --unlimited build-warning-clean/tinylamb_server` を使える。

```bash
cmake --build build-warning-clean -j8 --target tinylamb_server
PYTHONDONTWRITEBYTECODE=1 \
PYTHONPATH=/mnt/sandbox/tinylamb-local-benchmark-68-20261212-QNcwHh \
/mnt/sandbox/tinylamb-bench-20261212/venv/bin/python - <<'PY'
from contextlib import ExitStack
from pathlib import Path
import campaign, shlex, subprocess, tempfile

server = Path("build-warning-clean/tinylamb_server").resolve(strict=True)
out = Path(tempfile.mkdtemp(dir="/var/tmp", prefix="sf300-recheck-"))
print(out, flush=True)
for suite, queries in {"tpch": [3, 9, 10, 17, 21],
                       "tpcds": [23, 57, 64, 67, 75, 78],
                       "clickbench": [29]}.items():
    _, name, files = campaign.checked_source(suite, "sf300")
    cases = {c["query"]: c for c in campaign.workload(suite, "sf300")}
    for n in queries:
        case = cases[f"q{n}"]
        with ExitStack() as stack:
            work = Path(stack.enter_context(
                tempfile.TemporaryDirectory(dir="/mnt/sandbox")))
            subprocess.run(["cp", "--reflink=always", "--preserve=mode,timestamps",
                            "--", *files, work], check=True)
            wrapper = work / "server"
            args = ["taskset", "-c", "0-15", "prlimit", "--as=55834574848",
                    "--", str(server)]
            wrapper.write_text("#!/bin/sh\nexec " + shlex.join(args) + ' "$@"\n')
            wrapper.chmod(0o700)
            env = campaign.FORCED_SPILL_SETTINGS | campaign.nvme_scratch(stack)
            ep, conn, _ = stack.enter_context(campaign.measure.serve(
                work / name, out / f"{suite}-q{n}.log", env, wrapper))
            result, client = campaign.measure_query(case, ep, conn, None)
            if client is not None:
                stack.callback(client.sock.close)
            print(suite, n, result["status"], result.get("rows"),
                  result.get("first_ms"), result.get("samples_ms"),
                  result.get("median_ms"), result.get("error"), flush=True)
PY
```
