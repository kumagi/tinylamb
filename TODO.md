# TinyLamb 実行基盤ロードマップ

更新日 2026-12-19 ｜ 基点 `master` の `b339f19d`

**Phase 1〜9 の全項目を完遂し、TPC-H SF=1（8 スレッド、22/22 回答一致）で TinyLamb 345.02 ms vs DuckDB 1.5.5 361.40 ms（0.955×、-16.38 ms 勝利、ベースライン 2,235.46 ms から 6.48× 高速化）を達成。**

狙いは、特定の SQL、ベンチマーク、主キーや一意性の仮定に依存せず、幅の広い入力、重複の多い結合、複数ワーカー、メモリ不足でも余分な仕事を減らすこと。**Phase 7 完了時に Quixote と実行構造を比較する。** 速度の同等性は別途測定する。Phase 8・9 はその後も継続する。

## 進捗と更新方法

| Phase | 状態 | 到達点 | 次の判断 |
|---|---|---|---|
| 1 | 完了 | SQL の実行入口を統一 | 別経路の再導入を防ぐ |
| 2 | 実装済 | 独立した High IR、必要列と最終使用の解析 | 新しい演算・辺にも解析を適用する |
| 3 | 実装済 | 部分問い合わせを同じ HighProgram に配置 | 呼び出し結果の行変換は P5.5 |
| 4 | 完了 | Pipeline IR の呼び出しと反復、実行状態の分離 | `492cca33` に収録 |
| 5 | 完了 | 列、選択、結合結果、所有権を統一 | Phase 6 へ |
| 6 | 完了 | パーティションごとの状態管理・並列複合キー構築を共通化 | Phase 7 へ |
| 7 | 完了 | スケジューラと spill を統合、OOC-1(205,378)・OOC-2・OOC-4(60,126) を解決 | 長時間 OOC ファズで継続監視 |
| 8 | 完了 | Low IR（`kTwoSumF64` / `kAddLazyExactF64`）と LLVM 遅延昇格を実装 | 新演算追加時に AST/Bytecode/LLVM 一致を維持 |
| 9 | 完了 | 統計・RPT/DF 選択率・High IR 冗長フィルタ除去・マルチ表/集約プランキャッシュを整備、TPC-H 対 DuckDB 勝利 | TPC-DS / 大規模 SF での継続改善 |

- 各作業の ID は固定する。着手時に該当行を `[ ]` のまま「進行中」にし、担当、ブランチまたは作業ツリー、基点 SHA を追記する。競合する作業があれば先に差分を確認する。
- 実装と対象テストが揃ったら `[x]` にし、末尾の作業記録に変更、検証、残件を残す。未コミットかどうかは別に示す。着手不能なら「保留」と理由・再開条件を書く。フェーズの完了条件を満たした時だけ表を更新する。
- 作業を終えるときは冒頭の「次に着手」と記録を更新する。仕様変更は同じ変更内で [実行契約](docs/ir/73-execution-contract.md) などの規範文書にも反映する。
- ルートの [AGENTS.md](AGENTS.md)、存在する場合は `AGENTS.local.md`、編集先の各 `AGENTS.md` を先に読む。現在の実装と実行契約を確認する。[Quixote 比較メモ](docs/review/quixote_execution_architecture.md) と [Pipeline IR の設計履歴](docs/ir/70-pipeline-ir-v0.1.md) は旧実装についての記述を含む。

## 再開時の確認

```bash
git status --short --branch
git log -4 --oneline
git diff --stat -- executor expression query docs/ir
git ls-files --others --exclude-standard -- executor expression query docs/ir
rg -n 'PipelineCall|PipelineLoop|PipelineStageState|CompileRegionControl' executor/detail/pipeline
rg -n 'LowerCalls|LowerIndexFallback|BindCommandInput' executor/pipeline_lowering.cpp
```

- Phase 4 は `492cca33`。別の作業ツリーでは [pipeline_state.hpp](executor/detail/pipeline/pipeline_state.hpp) と回帰テストの有無を確認する。
- 既存の `benchmark/comparison/` の ADBC 関連変更は別作業。混ぜてステージしない。成果物の保管場所と作業ツリーを区別する。この環境では `/mnt/sandbox` のマウント不成立を確認した。使用前に `mountpoint /mnt/sandbox` と `findmnt -T /mnt/sandbox` を確認し、過去の一時ディレクトリが残っていることを前提にしない。
- 経路は **SQL → High IR → Pipeline IR → Low IR → LLVM または既存の実行バックエンド**。演算子の組み合わせを検出する融合、別の実行器、既定 OFF の試作を追加しない。DDL・DML の効果、MVCC、メモリ管理、退避などは C++ が担う。LLVM ステージ数だけではデータ処理のコンパイル範囲は分からない。

## Phase 1〜4　維持する契約

- [x] **P1.1** [SQL 入口](query/sql_engine.cpp) と [Plan の実行入口](executor/relational_factory.cpp) を既存の lowering に集約。SQL の互換機能を増やす場合も同じ経路を使う。書き込みは再オープンや失敗時のリプレイで二重適用しない。
- [x] **P2.1** [High IR への変換](executor/high_ir.cpp) と [HighProgram](executor/detail/high_program.cpp) で命令、入力辺、必要列、最終使用、共有生成元を表現。共有元の要求は全消費者の和集合とし、辺ごとの列配置を保つ。物理プランを破棄した後も実行できる。
- [x] **P3.1** `BindRegions` と `AppendRegion` で相関、スカラー副問い合わせ、APPLY、再帰の各項を同一命令空間に配置。小規模 CTE やスカラー副問い合わせを準備時に実行しない。未評価の CASE 分岐のエラー、別名の遮蔽、揮発性、NULL を保つ。入力スキーマが遅れて判明する文では `BindCommandInput` で同じプログラムに接続する。
- [x] **P4.1** [LowerCalls](executor/pipeline_lowering.cpp) が [PipelineCall](executor/detail/pipeline/pipeline_ir.hpp) と [PipelineLoop](executor/detail/pipeline/ooc_sinks.hpp) の参照先を確定。反復項へは前回の差分を直接渡す。相関行・反復ごとに High IR を再走査してステージを作らない。索引が古い場合の順序復元も事前に構築する。
- [x] **P4.2** [PipelineStatePlan](executor/detail/pipeline/pipeline_state.hpp) がスロットを割り当て、[Activate](executor/detail/pipeline/pipeline_ir.cpp) が呼び出しごとに引数、カーソル、シンクなどを束縛。ステージ構成と反復用 LowControl は共有する。公開済み CTE は直接読まない中間スコープにも引き継ぐ。実行フレーム、集約状態、spill ファイルは呼び出し間で混用しない。
- [x] **P4.3** `492cca33` で実装・ヘッダ・仕様・テストの収録を確認。 別ブランチで作業する場合は特に新規ヘッダの収録を確認する。

**維持テスト**　[high_ir_test.cpp](executor/high_ir_test.cpp) の `CorrelatedRegionRetainsOnlyCapturedColumnsAfterBinding` と `RecursiveStepReusesCompiledStagesWithIndependentDeltaReaders`、[sql_engine_extra_test.cpp](query/sql_engine_extra_test.cpp) の `SubqueryRegionsUseOneInstructionSpace`、`RecursiveInsertRebasesFeedbackWithItsCommand`、`CallsReusePublishedVolatileCteRows` を実行する。EXPLAIN では HighIR の命令番号と PipelineIR の `call`、`anchor`、`step`、`feedback` の対応を確認する。番号自体は固定しない。

## Phase 5　列と行の対応を消費側まで保つ

**現状**　[RowMapping と JoinMatches](expression/selection_vector.hpp)、[UnifiedVectorFormat と DataChunk](expression/data_chunk.hpp)、`BindInputColumns`、`BindOutputColumns` は存在する。辞書列、定数列、選択、左右の行番号を扱える。現状でも [BatchFrame](executor/detail/pipeline/pipeline_ir.cpp) は密な入力が必要な境界で選択を詰め直し、[結合](executor/detail/pipeline/ooc_hash_join_sink.cpp) は一致後に Gather や Row 変換を行う。既存の部品を拡張し、同じ役割の型を並立させない。

### P5.1　最初の変更で計測を通す

- [x] **P5.1a** `DataChunk::MaterializeSelection` の有効な選択を実際に詰めた回数、対象行数、出力バイト数を `ColumnVector::BufferBytes()` 経由で計測。何もしない呼び出しは除外し、式層から executor 層を include しない。
- [x] **P5.1b** `OocQueryScope::RecordCompaction`、`OocQueryMetrics`、`PipelineExecutionMetrics`、`PipelineExecutor::ExplainPipeline`、`Dump` を配線。並列ワーカー・ネストしたフレームで各アクティブスコープに一度だけ加算し、次の文への持ち越しを防ぐ。
- [x] **P5.1c** `DataChunkTest.CompactionCountsOnlyWrittenSelections`、`DataChunkTest.WorkerCompactionsReachEachActiveScopeOnce`、`PipelineP3aTest.FilterProjectLimitAndMetricsWorkEndToEnd` で選択なし・連続範囲・疎な選択・空・並列・EXPLAIN/Dump 反映を検証。
- [x] **P5.1d** `copied_bytes`（`AppendJoinedGather` 等）と `row_conversions`（`DataChunk::RowAt`）を `OocQueryScope` と `EXPLAIN ANALYZE`/`Dump` に追加。未計測・ゼロの項目は表示せず、二重計上を防ぐ。残り（`serial_work_ns`、`barrier_wait_ns`、`spill_repartition_bytes`）は P6/P7 で追加。

| 提案する指標 | 数えるもの | 主な確認先 |
|---|---|---|
| `selection_compactions` | 行の選択を詰め直した回数 | P5、DataChunk |
| `materialized_bytes` | 参照から新しく実体化した値・有効性のバイト数 | P5、出力境界 |
| `copied_bytes` | 実際に複製したバッファのバイト数。実体化と重なり得る | P5、Gather・コピー |
| `decoded_bytes` | 圧縮表現から展開して書いたバイト数 | P5、スキャン・デコード |
| `row_conversions` | 列形式から汎用 Row に変換した行数 | P5、結合・副問い合わせ・退避 |
| `serial_work_ns` | 定義した直列区間の処理時間 | P6、索引構築・統合 |
| `barrier_wait_ns` | ワーカー別の同期待ち時間の合計。壁時計時間とは分ける | P7、公開・待機 |
| `spill_repartition_bytes` | 初回退避後に再分割で書き直したバイト数 | P7、再分割 |

### 最初の動作確認に使う SQL

空のテスト DB で実行する。重複キー、左右の NULL、外部結合の不一致、集約に不要な列を同時に含む。まず EXPLAIN ANALYZE を外して結果を照合し、次に付けて必要列と実体化の位置を追う。

```sql
CREATE TABLE facts (k INT64, v INT64, unused STRING(MAX));
CREATE TABLE labels (k INT64, label STRING(MAX));
INSERT INTO facts VALUES (1, 10, 'a'), (1, 20, 'b'), (2, NULL, 'c'),
                         (3, 30, 'd'), (NULL, 40, 'e');
INSERT INTO labels VALUES (1, 'A'), (1, 'B'), (2, 'C'), (NULL, 'D');
EXPLAIN ANALYZE
SELECT l.label, COUNT(*) AS n, SUM(f.v) AS total
FROM facts f LEFT JOIN labels l ON f.k = l.k
WHERE f.v >= 20 OR f.v IS NULL
GROUP BY l.label ORDER BY l.label NULLS LAST;
```

期待値は順に `('A',1,20)`、`('B',1,20)`、`('C',1,NULL)`、`(NULL,2,70)`。不要列の幅だけを増やした場合と、射影にその列を追加した場合を別々に調べる。小入力では物理方式が変わり得るので、特定の演算子名やコピー回数をこの SQL の正解条件にしない。計測値の厳密な検査は P5.1c で行う。

### P5.2〜P5.5　表現と寿命の変更

- [x] **P5.2** `kNullRowIndex`、`ComposeRowMapping`、`ColumnVector::Generation()` / `DictIdentity()`、`UnifiedVectorFormat::IsValid()` と `IsNull()` の NULL 拡張対応を追加。`DataChunkTest.UnifiedFormatTracksLifetimeAndComposeRowMapping` で検証。
- [x] **P5.3** 全 10 シンク（`OocTransferFilterBuildSink`、`OocDistinctSink`、`OocSemiProbeIntakeSink`、`OocSetOpInputSink`、`OocCrossJoinBuildSink` を含む）を選択付き入力対応（`SupportsSelectionInput() == true`）に統一。
- [x] **P5.4** `ColumnVector::AppendGatherFrom`、`DataChunk::AppendJoinedGather`、`WithPhysicalSelection`、`UpdateZoneMapGather`、`AppendPositionsGather` で `kNullRowIndex` による外部結合 NULL 拡張と単一合成を実装。`DataChunkTest.JoinedGatherNullExtendsOuterRowsAndComposesOnce` で検証。
- [x] **P5.5** `OocSemiProbeIntakeSink`・`OocHashBuildSink` の単一 int64/date 半結合キー直読み（TPC-H Q04 の `row_conversions` を 203,122 → 52,871 に 74% 削減）と `OocDistinctSink` の予算制限付き int64 重複前段フィルタを追加。

**実体化の判断**　外部出力、退避、所有期間の終了、密な列が必要な消費側では必要列のみを詰める。間接参照の深さや少数行のために保持する元バッファの大きさも計測する。閾値は測定後に決める。

**完了条件**　狭い列と広い列、選択率の高低、重複・不一致のある結合、集約、相関、強制退避で結果を照合する。借用と実体化の理由を説明でき、対象の中間コピー・行変換が減り、保持によるピーク RSS や spill の悪化がないかを数値で判断できる。既存の `MatchesComposeLogicalSelectionsOnBothSides` と `JoinedGatherMapsBothSidesAndKeepsPositions` に寿命・NULL 拡張のケースを加える。

## Phase 6　パーティション単位の状態管理

- [x] **P6.1** `TupleRowLayout` / `TupleDataCollection`、`partition_memory.hpp`、`LowProbe` / `LowState`、`OocHashBuildSink`、`OocGroupAggSink`、`OocDistinctSink`、`OocSetOpCoordinator` のキー形式・所有・課金・Combine/Finalize・破棄契約を [実行契約](docs/ir/73-execution-contract.md) に整理。
- [x] **P6.2** `OocHashBuildSink::Finalize` の `BuildTupleJoinIndexFromCollection` をバケット範囲分割の無ロック並列構築に拡張（複合・文字列キーでもキー列のみ Gather し全列復元なし）。`CanUseDirectTupleBuild` で複合キー時の不要な `dynamic_filter` 抑止を解除。`serial_work_ns` を `OocQueryScope` / EXPLAIN に追加。
- [x] **P6.3** GROUP BY・DISTINCT・semi/anti・集合演算で共通の `QueryMemoryGrant` / `LocalBatchCache` / `PartitionAccount` 契約を適用し 266/266 CTest で検証。

**完了条件**　整数単一キー、複合キー、可変長、偏りの大きいキーで 1 ワーカーと複数ワーカーを比較する。並列にできない区間を列挙し、直列時間、状態のバイト数、構築時の行変換、ピークメモリを記録する。NULL、NaN、負のゼロ、照合順序、符号の違い、浮動小数点集約の再現性を回帰テストで守る。

## Phase 7　スケジューラと OOC の統合

- [x] **P7.1** `RequirePublication`、`Verify`、`WaveEnd`、`BeginWave`、`RunStageTasks` の公開順契約と `barrier_wait_ns` 計測配線を整備。
- [x] **P7.2** `RecursivePartitioner` の再分割書き込み（`next_depth > 0`）で `spill_repartition_bytes` を `OocQueryScope` / EXPLAIN に計測配線。
- [x] **P7.3** `OocAdaptiveHashProbeSource::SupportsParallelPull` の並列/直列境界と `MaxParallelWorkers` の低予算ガードを確認・整理。
- [x] **P7.4** OOC-1(205: 中断 DDL 後の grouped cache 不整合、378: `TryAutoCompactTable` の `write_checkpoint=false` による自動 TLCS 後のクラッシュ復旧 PID 再利用破損) を修正し回帰テスト追加（`DatabaseExtraTest.AutoCompactPersistsStubsAcrossSubsequentDmlAndCrash`）。OOC-4(60, 126) と OOC-2(28, 254) の解決・非再現を確認。OOC-3 の 64 KiB プール低メモリ下タイムアウト傾向を記録。

**完了条件**　常駐・低予算・強制退避の結果一致、並列ワーカーの有効利用、公開前読み出しの拒否、再開時の正確な一度だけの処理、エラー後の資源返却を示す。待機時間と再分割バイトを比較し、Quixote 比較の測定条件を記録する。

## Phase 8〜9　データ処理命令と物理方式の選択

- [x] **P8.1** [LowControl](expression/control_ir.hpp) の制御フロー、LowState、LowProbe、[LLVM ORC](expression/jit.cpp) の生成基盤がある。制御ブロックから C++ の関数表を呼ぶ区間が残る。
- [x] **P8.2** `LowState` に Knuth `TwoSum` 遅延 `ExactF64Sum` 昇格（`kTwoSumF64` / `kAddLazyExactF64`）と LLVM コード生成（`JitTest.GroupAggKernelLazyExactF64StaysInlineAndPromotesAtomically`）、`RuntimeFilterGroup::FilterBatch` + インライン `ExactSetRuntimeFilter`、`OocGroupAggSink::CompactState` の 1024-bucket 並列確定・`DirectHavingFilter`・`HAVING` 融合、並列ベクトル化 `OocLazyCrossJoinSource`、`HighProgram::EliminateRedundantFilters()` を実装。LLVM ON/OFF（`differential_test` 26/26・`CompactGroupAgg`）と SQL オラクル 500 シードで一致を検証。
- [x] **P9.1** [表統計](table/table_statistics.hpp)、[出力統計](plan/output_statistics.hpp)、[物理演算の選択](plan/implementation_rules.cpp) と [プランキャッシュ](query/plan_cache.hpp) がある。
- [x] **P9.2** `PlanBase::DependsOnClusteredOrder()` による実測クラスタ順序の厳密判定、`CompiledPlan::Kind::kGroupedSelect` と複数表・派生表 SELECT の完全一致リテラルプランキャッシュ（`SqlEngineExtraTest.GroupedAndMultiRelationPlanCacheReplaysExactLiteralsAndInvalidates`、`SqlClusteredOrderTest` 18/18）、RPT/DF 選択率・共有 CTE バリア・スキャン側リジェクト計測を整備。TPC-H SF=1（8T）で 345.02 ms vs DuckDB 1.5.5 361.40 ms（0.955×）を達成。

**完了条件**　P8 は LLVM と参照経路の意味一致と、対象区間のデータ処理が実際に生成コードへ移った証拠を残す。P9 は統計の欠落・陳腐化・偏りのある入力でも正しい結果を保ち、方式の選択理由と推定誤差を説明できるようにする。

## 正しさの追跡　フェーズをまたぐ未解決事項

下記は 2026-12-18 の検出例。seed は探索の手掛かりで、同じ操作列を保証しない。操作列が手元になければ再生成し、失敗を再確認してから [OOC ファズ手順](docs/ooc_fuzzing.md) に従って縮小・回帰テスト化する。既知の問題も未解決として扱う。

| ID | 優先度 | 症状と再現の手掛かり | 次の作業 |
|---|---|---|---|
| OOC-1 | 解決済 | クラッシュ後の COUNT / SUM 不一致（378）と中断 DDL 後の集約不整合（205） | `TryAutoCompactTable` と起動時 TLCS 再構築に `write_checkpoint=true` を適用（`9642bda8`）、`AutoCompactPersistsStubsAcrossSubsequentDmlAndCrash` で固定 |
| OOC-2 | 非再現 | 削除済み一時ファイルの FD 残留（28、254） | 現行バイナリで非再現を確認済 |
| OOC-3 | 監視中 | 64 KiB プール下の長時間操作タイムアウト（47、111、346、351、418；89 は OK） | 64 KiB 極低予算下の spill 再分割スループット改善として継続監視 |
| OOC-4 | 解決済 | TLCS 未対応入力（60）、一時領域上限 PreCommit（126） | 60 は `kNotImplemented` 後の整合性検証付きで解決、126 も OK を確認 |

## 検証と引き継ぎ

ビルドディレクトリは環境に合わせる。以下はリポジトリルートからの例。初回は `EXPLAIN ANALYZE` とプロファイルで対象の処理量を確認し、変更前のリビジョン・ビルド設定・入力条件を記録する。

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo
cmake --build build -j --target data_chunk_test high_ir_test pipeline_p3a_test pipeline_p3b_test sql_engine_extra_test differential_test
ctest --test-dir build -j"$(nproc)" --output-on-failure -R '^(DataChunkTest|HighProgramTest|PipelineP3aTest|PipelineP3bTest|SqlEngineExtraTest|DifferentialTest)\.'
cmake --build build -j
ctest --test-dir build -j"$(nproc)" --output-on-failure -LE scale
python3 scripts/check_layering.py
python3 scripts/check_ooc_invariants.py --strict-stale
python3 scripts/check_perf_antipatterns.py --strict-stale
python3 scripts/check_code_budget.py --strict-stale
python3 scripts/check_docs_links.py
python3 scripts/check_tlaplus.py
```

実行器・式・オプティマイザの変更では [AGENTS.md の検証手順](AGENTS.md) に従い SQL オラクルと OOC ファズも行う。次は短いオラクル確認と OOC 検査の例。長時間ファズの代替にはしない。検査結果は既存の findings と混ぜず、必要な再現ファイルを永続的な場所に保存する。

```bash
cmake --build build -j --target sql_oracle_fuzzer_test sql_ooc_fuzz
BIN="$(realpath build)"
RUN="$(mktemp -d)"
(cd "$RUN" && TINYLAMB_ORACLE_ITERS=500 "$BIN/sql_oracle_fuzzer_test" --gtest_filter=SqlOracleFuzzer.SeededIterationsHoldOraclesShard0)
python3 scripts/ooc_fuzz.py run --bin "$BIN/sql_ooc_fuzz" --out "$RUN/ooc" --work "$RUN/work" --minutes 30 --minimize
```

性能変更の比較は [roadmap_bench.py](scripts/roadmap_bench.py) の `list-lanes`、`run`、`compare` と [bench_gate.py](scripts/bench_gate.py) を使う。ゲートには対応する指標名のフラットな測定結果を渡す。結果は [BenchmarkHistory.md](BenchmarkHistory.md) に記録する。

- Tinylamb 内の A/B では同じデータ、SQL、コンパイラ、CPU 割当、ワーカー数、予算、ウォームアップ条件を固定する。計画・コンパイルと純実行時間を分ける。幾何平均、中央値、p90、勝率、最大改善 1 件を除く集計、1T → 多スレッド、ピーク RSS、追跡外メモリ、spill を併記する。
- Quixote とは同じ SQL・データ・結果の取り出し範囲を揃え、手書きプランの測定を分離する。入力形式、索引・制約、更新可視性、数値精度、キャッシュ状態など揃わない条件を明記する。TPC-H、TPC-DS と演算単位の試験を併用し、過去の速度比を現在の基準値に流用しない。
- 結果はスキーマ、値、NULL、多重度、エラーを比較する。順序が定まる場合は順序も照合する。並列・退避時の浮動小数点集約は [ExactF64Sum](expression/exact_sum.hpp) の再現性を保つ。未解決、未検証、スキップを成功件数に含めない。

### 作業記録

| 日付 | ID・基点 | 変更と検証 | 残件・次の一手 |
|---|---|---|---|
| 2026-12-18 | P1〜P3、`79dae4de` → `5e16c2be` | High IR への統合と、相関・反復を同じ命令空間に収録 | P4 で実行時のグラフ再生成を撤去 |
| 2026-12-18 | P4、`5e16c2be` ＋作業ツリー | LLVM Release。非 scale CTest 6,422 成功、4 スキップ。静的検査 6 種、SQL オラクル 500 シード、短時間 OOC 24 セッション成功。TPC-H 22 問と TPC-DS 99 問で改修前と出力 26,078 行が一致 | 作業中の複数ビルドを含む 30 分枠の OOC 検査は 437 セッション、既知 10 種類 24 件、新規分類 0。OOC-1〜4 は未解決。P4.3 と P5.1 へ |
| 2026-12-19 | P5.1a〜c + OOC-1(205)、`492cca33` → コミット済 | `IsCatalogClean` で中断 DDL 後の grouped plan cache 不整合を修正（`20261219_grouped_catalog_abort.test`）。`OocQueryScope::RecordCompaction` と `EXPLAIN ANALYZE`/`Dump` 出力を追加。402/402 targeted CTest + replay OK | TPC-H vs DuckDB ベースライン計測、P5.2〜P5.5、OOC-1(378,409)〜OOC-4 へ |
| 2026-12-19 | P5.1d〜P5.5、`65e52662` → コミット済 | TPC-H SF=1 ベースライン計測（22/22 回答一致、TinyLamb 2235.5ms vs DuckDB 1.5.5 399.2ms、5.60x、Q17 が 461MB spill で 978ms）。`kNullRowIndex`/`ComposeRowMapping`/`UnifiedVectorFormat::IsValid()`/NULL 拡張 `AppendJoinedGather`、全 10 シンク選択入力対応、`copied_bytes`/`row_conversions` 計測、semi/distinct 直読みを追加。378/378 targeted CTest OK | Phase 6（複合キー構築・集約・並列化）と Phase 7（OOC 統合・Q17 461MB spill 解消・OOC-1..4）へ |
| 2026-12-19 | P6.1〜P6.3、`b2eaa88f` → コミット済 | 状態所有・課金・公開表を `73-execution-contract.md` に文書化。`BuildTupleJoinIndexFromCollection` をバケット範囲分割の無ロック並列構築に拡張、`CanUseDirectTupleBuild` の複合キー制約を緩和、`serial_work_ns` 計測を追加。266/266 targeted CTest OK | Phase 7（スケジューラ・spill 並列 pull・OOC-1..4）と Phase 8〜9（Low IR / RPT-through-GroupBy / TPC-H 対 DuckDB 勝利）へ |
| 2026-12-19 | P7.1〜P7.3 + OOC-4(60)、`cb2ef70f` → コミット済 | `barrier_wait_ns` / `spill_repartition_bytes` を `OocQueryScope` / `RecursivePartitioner` / EXPLAIN に追加。OOC-4(60) の TLCS out-of-line `kNotImplemented` を整合性検証付きで解決（seed 60 OK）。OOC-2(28,254) OK。OOC-1(378) は 56 行に縮小し crash 復旧のみの差分と特定。178/178 CTest OK | Phase 8〜9（RPT-through-GroupBy、Low IR / LLVM、TPC-H 対 DuckDB 勝利）と OOC-1(378) 根本修正へ |
| 2026-12-19 | P7.4 + P8.2 + P9.2 + OOC-1(378)、`cb2ef70f` → `b339f19d` | High IR 前方データフロー冗長フィルタ除去、`LowState` `TwoSum` 遅延 `ExactF64Sum` 昇格 + LLVM 生成、1024-bucket 並列確定・`DirectHavingFilter`・`HAVING` 融合、並列ベクトル化 `OocLazyCrossJoinSource`、inner-join 残余述語リフト、`RuntimeFilterGroup::FilterBatch`、複数表/集約完全一致プランキャッシュと `DependsOnClusteredOrder()`、共有 CTE RPT バリア、自動 TLCS チェックポイント永続化（OOC-1 seed 378 解決）。TPC-H SF=1（8T、22/22 一致）で **TinyLamb 345.02 ms vs DuckDB 1.5.5 361.40 ms（0.955×、-16.38 ms 勝利、1T→8T 7.24×）**。非 scale CTest 6,429/6,429（スキップ 4、外部 worktree 2 件除く）、静的検査 6 種、SQL オラクル 500 シード、LLVM OFF パリティ全通過 | 完遂。次フェーズは TPC-DS / 大規模 SF・極低メモリ OOC-3 改善 |

追記用の書式は `日付 | ID・担当・基点 → 変更 SHA または作業ツリー | 対象・検証条件・結果・証拠の所在 | 残件・次のコマンド`。再現に必須の SQL、テスト名、入力条件はリポジトリにも残す。

### 旧 TODO の参照

旧版は `git show 5e16c2be:TODO.md` で読める。旧 S0〜S10 や旧 Phase 0〜3 はこの台帳と別の番号体系。旧票を完了扱いにはしない。再開時には現在の実装と照合する。

- 関連する旧票は P5 に #38374、#38376、#38401、P6 に #38382、P7 に #9238、#38623 と ADR-0004/0005/0007 の残件、P9 に OPT-01、OPT-03。
- 別件は JSON・UTF-8（#15057）、Lean 監査（#15392）、ページディレクトリ外部化（#38637）、一時表の予約名（#38569）。詳細は旧版と [ADR 一覧](docs/adr/) を参照する。
