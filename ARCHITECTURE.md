# tinylamb アーキテクチャ (レイヤー所有権マップ)

> 現在の改善・リファクタリング計画は [TODO.md](TODO.md) および [ooca-v2.md](ooca-v2.md) を参照。
> 設計判断の記録 (ADR・レビュー) は [docs/design.md](docs/design.md) と [docs/review/](docs/review/)、
> 採用済み ADR は [docs/adr/](docs/adr/)（[固定長 WAL と論理終端](docs/adr/0001-fixed-wal-logical-end.md)、
> Out-of-Core 関連は 0003〜0012）を参照。

この文書は「今どこを触っているのか」「新しい変更はどの層に属するのか」の共通言語を
提供する。依存方向の強制は `scripts/check_layering.py` (include-lint) が行う
(`CMakeLists.txt` の `tinylamb_add_layer` 宣言と対応)。

## 1. レイヤー図 (宣言 DAG)

下に行くほど上位。**上位の層だけが下位を include してよい** (同一ランク内は自由)。

```
common                common/
  ↓
type                  type/            (Value / Row / Schema / Type)
  ↓
storage               page/ + recovery/(WAL) + transaction/
                      ※ CMake Layer 3 で単一バンド宣言 ("tightly coupled
                        storage foundation")。page→recovery→transaction への
                        分離は将来課題 (V5)
  ↓
index                 index/           (LSM-Tree; BPlusTree は互換エイリアス)
  ↓
table                 table/           (Table, FullScanIterator, 統計,
                                        pax_chunk/, lstable_bridge, tlcs_file)
  ↓
database              database/        (カタログ, Database, TransactionContext)
  ↓
expression            expression/      (式 AST, LambIR Tier C0, JIT, statement IR,
                                        DataChunk, ZoneMap, SelectionVector)
  ↓
relational            executor/detail/ (物理中間表現, scan filter, subquery,
                                        planning heuristics, explain,
                                        query_memory, spill_file, hash_join_mode)
                      ※ pseudo-layer: relational_detail 名前空間。
                        executor/relational.hpp と
                        database/transaction_context.hpp に定義し、plan と
                        executor の双方から使う独立部品置き場 (昇格案)
  ↓
plan                  plan/            (Cascades memo, Plan ノード, rules, QueryData)
  ↓
executor              executor/        (物理演算子)
  ↓
sql                   query/           (GoogleSQL frontend, SqlEngine)
  ↓
server                server/          (postgres wire protocol)
  ↓
cloud                 cloud/           (distributed Flock gRPC / S3 / import)
  ↓
tools                 tools/           (distcomp / regression utilities)

[任意上位] main.cpp / benchmark/ / *_test* / *_fuzzer* / *_benchmark*
```

ビルドターゲットとの対応: `tinylamb_common` → `tinylamb_type` → `tinylamb_page`
(page+recovery+transaction) → `tinylamb_index` → `tinylamb_table` →
`tinylamb_database` → `tinylamb_expression` → `tinylamb_executor`
(plan + executor/detail + executor) → `tinylamb_sql` →
`tinylamb_postgres_server`（およびテスト/ファザー専用の `tinylamb_fuzz_lib`
(`tinylamb::fuzz_lib`, `EXCLUDE_FROM_ALL`): SQL ファザー 11 本を本番
`tinylamb_sql` / `tinylamb` / `tinylamb_server` / ベンチマークから分離）。

## 2. 各層の代表ディレクトリ

| 層 | ディレクトリ | 代表ファイル | 主な責務 |
|---|---|---|---|
| common | `common/` | `status_or.hpp`, `value_type.hpp`, `log_message.hpp`, `memory_budget.hpp`, `query_grant.hpp`, `spill/spill_store.hpp` | エラー型, 共通値型, ログ, 符号化, メモリ予算・スピル基盤, 共通ユーティリティ |
| type | `type/` | `value.hpp`, `row.hpp`, `schema.hpp`, `date.hpp`, `row_block_codec.hpp` | 値・行・スキーマの表現, 行ブロック符号化 |
| storage | `page/` `recovery/` `transaction/` | `page_manager.hpp`, `page_lsm_store.hpp`, `logger.hpp`(WAL), `transaction_manager.hpp` | RowPageブロックと退避/LSM管理, 先書きログ, MVCC分離レベルと大規模Txスピル |
| index | `index/` | `lsm_index.hpp`, `hnsw_index.hpp`, `index.hpp`, `index_schema.hpp`, `index_scan_iterator.hpp` | LSM-Tree インデックス (`BPlusTree` は `LsmIndex` の互換エイリアス), HNSW ベクトル索引 |
| table | `table/` | `table.hpp`, `full_scan_iterator.hpp`, `table_statistics.hpp`, `lstable_bridge.hpp`, `tlcs_file.hpp`, `pax_chunk/pax_chunk.hpp` | 行データアクセス, PAX ブロック符号化 (`pax_chunk/`)・永続 TLCS, 統計 |
| database | `database/` | `database.hpp`, `catalog_reader.hpp`, `transaction_context.hpp` | カタログ, DDL, トランザクション文脈 |
| expression | `expression/` | `expression.hpp`, `statement.hpp`, `data_chunk.hpp`, `scalar_utils.hpp`, `tier_c0.hpp`, `jit.hpp` | 式評価 (AST 正本・LambIR `StageProgram` Tier C0・JIT), Statement IR, DataChunk/ZoneMap |
| relational | `executor/detail/` | `relation.hpp`, `scan_filter.hpp`, `subquery_runtime.hpp`, `query_memory.hpp`, `ooc/`, `pipeline/` | 物理中間表現, OOC プリミティブ, パイプライン IR と OOC シンク, 作業メモリ/スピル |
| plan | `plan/` | `optimizer.hpp`, `cascades.hpp`, `plan.hpp`, `query_data.hpp` | 論理→物理計画, rule sets, QueryData |
| executor | `executor/` | `pipeline_lowering.hpp`, `full_scan.hpp`, `lookup_join.hpp`, `insert.hpp` | パイプライン低下・ストリーミング走査/結合/DML・物理演算子 |
| sql | `query/` | `sql_engine.hpp`, `googlesql_frontend.hpp`, `grouped_pipeline_lowering.hpp` | SQL frontend と実行ルート制御 |
| server | `server/` | `postgres_server.hpp`, `postgres_protocol.hpp` | wire protocol |
| cloud | `cloud/` | `flock/flock_coordinator.hpp`, `flock/flock_node.hpp`, `import.cpp`, `checkpoint.cpp` | 分散 Flock gRPC・クラウド取り込み・チェックポイント補助 |
| tools | `tools/` | `distcomp/distcomp_coord.cpp`, `distcomp/distcomp_worker.cpp`, `sql_session_regression_refresh.cpp` | 分散コンパイル・開発/回帰ツール |

## 3. 「この変更はどの層か?」判定表

| やりたい変更 | 所属層 | 触れてよい下位ヘッダ | 注意 |
|---|---|---|---|
| 新しい物理演算子 (join/agg 変種) | executor (+relational 部品) | expression, type, table, … | 対応する Plan ノードと implementation rule も必要 |
| join 順序・pushdown 等の計画判断 | plan | relational, expression, … | executor ヘッダ直参照は禁止（旧 V4 は Wave 10 で解消済み、`plan -> executor` 許容エッジ 0。共有型は `executor/detail/` 以下へ置く） |
| 式の意味論・演算子追加 | expression | type, … | **AST 直評価を先に**更新し LambIR `StageProgram` / `Tier C0` 経路も揃える (differential test) |
| JIT 生成コードの変更 | expression (`jit.cpp`) | 同上 | AST を正本・`StageProgram` / `Tier C0` を IR として両方に揃えること |
| ページフォーマット変更 | storage(`page`) | type, common | docs/page_format.md 更新, magic+version 要検討 |
| WAL レコード/リカバリ手続き | storage(`recovery`) | page, type, common | docs/wal_format.md, docs/recovery_invariants.md |
| ロック/分離レベル | storage(`transaction`) | page, type, common | docs/lock_order.md のロック順序を守る |
| インデックス構造 (B+木/LSM) | index | storage, type, common | table⇄index 循環に注意 (V2) |
| スキャン API・統計 | table | index, storage, … | batch-first 原則 (述語評価は `table_statistics` → `expression` の既知許容エッジ; `check_layering.py` の `table/* -> expression/*` 参照) |
| カタログ/DDL | database | table 以下全部 | TransactionContext キャッシュ失効 |
| SQL 構文・statement 形状 | sql / expression (`expression/statement.hpp`) | type, common | Wave 10 で `statement.hpp` を `expression/` へ移設し V3' を解消済み |
| wire protocol / サーバ挙動 | server | sql 以下全部 | postgres streaming 応答の契約を維持 |
| ベンチ・テスト | [任意上位] | 何でも | 本表の制約を受けない |

迷ったら: **下位に置けるものは下位に置く**。新規ヘッダが既存上位層から
include される瞬間に `check_layering.py` が赤くなる。

## 4. include-lint: scripts/check_layering.py

全ソースの `#include "..."` を抽出し、上記 DAG に対する上向き依存を列挙する。

```console
$ python3 scripts/check_layering.py        # 違反・無条件禁止・陳腐化 allowlist があれば exit 1
0 ... ; allowlisted=N                     # 違反・禁止・STALE ALLOWLIST が無ければ exit 0
$ python3 scripts/check_layering.py --allowlist my_edges.txt
```

- `--root DIR`: リポジトリルート指定 (既定: スクリプト位置から自動判定)
- `--allowlist FILE`: 追加許容エッジ (`src -> include` 行, `#` コメント, fnmatch)
- 判定ルール: 上位→下位のみ OK。同一バンド (page/recovery/transaction) 内は自由。ただし `FORBIDDEN_PATTERNS`（現行は `expression/* -> database/*`）は層の順位にかかわらず無条件禁止であり、`DEFAULT_ALLOWLIST` や `--allowlist` でも抑止できない。また、実コードに一致しなくなった陳腐化 allowlist エントリが残っているだけでも `STALE ALLOWLIST` として exit 1 で失敗する
- 対象外: `build*`（`build`, `build-*`, `build_*`, `build.*`, `cmake-build-*`）, `benchmark/` ツリー全体（ファイル名によらず）, `scripts/`, `docs/`, `lean/`, `tlaplus/`, `.git/`, テスト/ファズ/ベンチ（ファイル名に `_test.`, `_test_`, `_fuzzer`, `_benchmark.` を含むもの — ただし `tinylamb_fuzz_lib` に組み込まれる 9 本の `query/*_fuzzer.cpp` は `scripts/check_layering.py` の `PRODUCTION_FUZZERS` に登録されており例外として通常ソース同様に検査される）, `main.cpp`
- **運用**: 既知の負債エッジはスクリプト内 `DEFAULT_ALLOWLIST` にコメント付きで
  許容している。修正が完了したらその行を削る (潰すごとにリストが減る)。
  新規に赤くなったら、allowlist 追加ではなく層の配置を見直すのが原則。
  各エッジは完全形 (`src -> include`) で列挙する。ワイルドカード `*` は
  fnmatch で `/` をも跨いで一致するため、使うと新規エッジまで黙って許容され
  この運用が最大の負債領域で機能しなくなる (2026-11-18: 全 7 パターンを
  実エッジへ展開済み)。

## 5. 現在許容している境界違反 (`scripts/check_layering.py` 出力, 計 13 辺)

`python3 scripts/check_layering.py` のサマリ (Wave 10 配置整理後):

```
13 upward edge(s): index->table=3, relational->executor=3, table->expression=7; allowlisted=13
```

- **主要区分:**
  - `index->table=3` (`index/index_scan_iterator.{hpp,cpp}` — V2 循環回避シーム)
  - `table->expression=7` (`table/table_statistics.{hpp,cpp}` → `expression/`)
  - `relational->executor=3` (`executor/detail/` → `executor/`)
  - （`common->type`, `type->storage`, `expression->executor`, `plan->executor`, `plan->sql`, `relational->sql`, `executor->sql` の V3'/V4/enum 境界は Wave 10 移設によりすべて解消済み）
- **不変条件 lint:** out-of-core 契約は `python3 scripts/check_ooc_invariants.py` で併せて検査する（強制予約 `forced_reserve`・全行一括回収 `collect`・一括読込 `read_all_rows`・無条件課金 `charge_add` (`QueryMemoryCharge::Add(`) の許可リスト監視に加え、`executor/detail/ooc/` および `executor/detail/pipeline/` 配下で厳密な大文字小文字区別の予算語彙を持たずに `std::vector<Row>` / `std::vector<DataChunk>` / `DataChunk` 等をメンバ蓄積するファイルを検出する `grant_blind_rows` を検査。詳細は `scripts/check_ooc_invariants.py` 参照）。

## 6. Governance & Merge Gates（再発防止 8 ゲート）

大規模化・性能退行・仕様乖離を防ぐため、以下の 8 ゲートを CI / `AGENTS.md` で運用する。

| # | ゲート | 機械的強制 / 運用手段 |
| ---: | --- | --- |
| 1 | **新高速パス・論文実装の E2E A/B ベンチゲート** | 合成マイクロベンチの壁時計 `EXPECT_LT` に依存せず、`scripts/roadmap_bench.py`（`sql_session`, `ooc_spill`, `tpcds`, `tpcc` 等）および `scripts/bench_gate.py` で幾何平均・中央値・勝率・ピーク RSS・`RSS - tracked`・スピル量の改善と退行なしを確認する。 |
| 2 | **ADR-0006 凍結レガシーのコード予算ルール** | `python3 scripts/check_code_budget.py`（CI `run-ctest.yml` & `verify_all.sh`）で `executor/detail/fused_*.cpp`, `executor/detail/typed_stream_aggregate*.cpp`, `executor/relational_*.cpp`, `query/*_rewrites.cpp` のファイル単位行数を Wave 9c 後の上限（残存 `executor/relational_*.cpp` 4 ファイル・計 5,309 行、他 3 パターンは 0 ファイル）以下に凍結する（削減のみ許容、`--strict-stale` / `--print-baseline` で引き締め）。 |
| 3 | **混載コミット禁止（1 コミット 1 意図）** | `git bisect` 可能な小粒度コミットを維持し、無関係な大規模一括変更を混載しない。 |
| 4 | **ホットパス禁止パターン lint** | `python3 scripts/check_perf_antipatterns.py`（自己参照 `X.reserve(X.size() + ...)`、生 `std::getenv(`、生 `std::thread`/`std::jthread`/`hardware_concurrency()`、本番内テストリテラル）および `python3 scripts/check_ooc_invariants.py`（`QueryMemoryCharge::Add(` 等）を CI で強制する。 |
| 5 | **環境変数フラグのライフサイクル管理** | `TINYLAMB_*` 実行時環境変数は `docs/environment_variables.md` との同時更新を `check_perf_antipatterns.py` で必須化し、`=0`/`=false` を正しく解釈する共通ヘルパのみを使用する。不要な A/B フラグは整理・退役させる。 |
| 6 | **アーキテクチャ対称性とフル機能 CI** | `.github/workflows/run-ctest.yml` の `full-features` ジョブで `LLVM JIT + Zstd + RE2 + jemalloc` をビルド・検証し、`tsan.yml` で並列スイート + `TINYLAMB_TSAN_DETECT_DEADLOCKS=ON` を実行する。新規 SIMD コードはポータブルまたは NEON/AVX2 対称実装を原則とする。 |
| 7 | **ベンチマーク評価指標の是正** | 算術和だけでなく幾何平均・中央値・p90・勝率・最良 1 問除外（`benchmark/comparison/suite_metrics.py`, `scripts/roadmap_bench.py`）・1T→32T 並列効率・実スピル量（`ooc_spill` レーン）を標準指標とする。 |
| 8 | **形式検証・ドキュメントの実コード接続監査** | `scripts/check_docs_links.py`（相対リンク・`build/` 参照・ループバック URL・`docs/` 未注記欠落パス検査）、`scripts/check_tlaplus.py` + `.github/workflows/tlaplus.yml`（全 `.tla`/`.cfg` 整合・SANY・TLC）、および `lean/` 対応ヘッダの未参照残存排除（本番 `.cpp` から未参照のブリッジヘッダを置かない）を必須化する。 |

- **本番バイナリ分離**: SQL ファザー 11 本は `tinylamb_fuzz_lib`（`tinylamb::fuzz_lib`, `EXCLUDE_FROM_ALL`）へ分離済みであり、本番の `tinylamb_sql` / `tinylamb` / `tinylamb_server` / ベンチマークにはリンクされない。
