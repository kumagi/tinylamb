# tinylamb オプティマイザ統合改善計画（`6851e0f1` 確定版・Phase 0〜7）

- **基準リビジョン**: `6851e0f1bbd62c6e9b3185dd002170d570b4e5a4`（`master`、2026-12-21、`434b43404` から LambIR ステージ・RLE・`DISTINCT ON` ストリーミング・バッチハッシュ構築等 +33 コミット進行済み）
- **作業運用**: 本計画書を `/home/kumagi/develop/tinylamb/docs/cascade.md` に置き、実装は隔離リポジトリ（最新 `master` `6851e0f1` 基準の作業ブランチ）にて Phase 0 から段階的に実施・検証・プッシュする。
- **統合元**: 3 本の監査レポート（R1/R2/R3）＋ `434b43404` 再監査 ＋ `6851e0f1` での実コード直接ファクトチェック（未追跡残骸 `expression/state_ir.cpp` / `plan/index_skip_scan_plan.hpp` は既に削除済みであることを確認）。

---

## 0. 合意済みアーキテクチャ方針（Fixed Decisions）

以下 7 項目を確定事項とし、Phase 0〜7 全体を一貫して運用する。

1. **破損・未発火の新規ルール（Phase 0B）**: `apply_magic_sets`・`apply_pushdown_*`（5 本）・`group_join_over_unique_key`・未稼働 `ConflictRules` は **Phase 0B で一旦撤去**し、Phase 5 で型付き IR（`ColumnId`・不変 Memo）上に本実装する。
2. **探索アーキテクチャ（Phase 3D / 5A）**: **「決定的正規化 PassManager ＋ DPhyp/CD-C/LinDP ＋ タスクスタック Cascades（真の Enforcer・Neumann–Moerkotte 順序 FSM 付き）」** を採用する。
3. **統計フォーマット（Phase 2A）**: ADR-0011 に従い、`TLSTMETA`・`TLSTATS v6`・`TLNORMS2` の 3 形式を **単一 `TLSTATS v7` へ統一**し、旧形式は fail-closed（再 `ANALYZE` 要求）とする。
4. **ベンチマーク基準（Phase 1B）**: TPC-H Q19/Q20/Q21 を **標準・未改変 SQL** へ戻し（旧改変版は移行比較用の `tpch_legacy` として併記）、**実 JOB（113 問）・実 STATS-CEB（146 問）・DSB** を正規ゲートに追加する。
5. **装飾的 `EXPLAIN` 撤去（Phase 1A）**: `AdaptiveJoin` 装飾ラベル・未公開時の偽 `RuntimeFilter` 計上・文字列推測 `JoinElimination` を撤去し、`EXPLAIN (FORMAT JSON)`＋実ノード構造検証へ移行する。
6. **Runtime Build-Side Swap と `74-lambir.md` 境界（Phase 7B）**: まず [74-lambir.md](ir/74-lambir.md) 通り **「結合向き非反転・L0/L1a・`LayoutGeneration` 付き独立フィードバック表」** を徹底し、Build-Side Swap / L1b / L2 は Phase 6 後の実測で回収不能な損失が確認された場合のみ契約改定する。
7. **LOC 方針（「30 万行上限」の撤廃とアルゴリズム的保守性）**: 一時的な 250K–300K グローバル LOC 上限を撤廃し、単一責務・1 パス 1 ファイルの保守可能なアルゴリズム追加を許容する。一方、**単一正規経路**・ADR-0006 レガシー凍結（`scripts/check_code_budget.py`）・死蔵/重複/default-OFF コード禁止の規律は厳格に維持する。

> **全フェーズ共通の完了定義（Definition of Done）**
> 1. **本番 SQL E2E 到達**: 単体テスト専用ではなく本番 SQL 経路から発火し、構造化 `EXPLAIN` で確認できること。
> 2. **旧経路・重複コードの同時撤去**: 移行完了した旧経路・重複実装を同一 PR／フェーズで削除すること。
> 3. **反例・境界テスト**: 3VL / `NULL` / `NaN` / `-0.0` / `und:ci` / 混在照合 / `UINT64` / オーバーフロー / 空入力 / 同率 / 自己結合 / エイリアス / OOC スピルの回帰テストを追加すること。
> 4. **共有契約の単一型化**: `JoinKind`・`PhysicalFacts`・`AggregateCapabilities`・`CostModel`・`OptimizationTrace` を生整数や文字列推測でなく型で共有すること。
> 5. **全検証ゲート通過**: 6 lint（`--strict-stale` 込み）・全非 scale CTest・ASan/UBSan・スキーマ付きオラクルファザー通過。

---

## 1. ターゲットアーキテクチャと推奨モジュール構成

```mermaid
flowchart TD
  SQL["SQL (GoogleSQL Parse + Template)"] --> BIND["Stage 0: Semantic Binder (query/) — 完全結合木 / 早期 USING / ColumnId・TableOccId / 完全型付け"]
  BIND --> NORM["Stage 1: 決定的正規化 PassManager (plan/normalize/) — 式・Sargability / 空伝播 / 外結合簡約 / NK非相関化 / EC / 押下げ / 結合除去 / FD / 列削減"]
  NORM --> VER["VerifyLogicalPlan (各パス境界で不変条件検証)"]
  VER --> MEMO["Stage 3: 不変 Memo & ハイブリッド探索 (plan/memo, join_order, search)"]
  MEMO --- JO["DPhyp + CD-C (全結合種別) + GOO/IKKBZ + LinDP (大規模)"]
  MEMO --- EXP["精選探索ルール (~15-20本): Eager/Lazy Agg, GroupJoin, BagForm, CTE/MQO, MagicSets, Window"]
  MEMO --- ENF["真の Enforcer (Sort / IncSort / Exchange) + Neumann-Moerkotte 順序 FSM"]
  SHARED["Stage 2: 共有契約 (executor/detail/ & table/) — PhysicalFacts / AggregateCapabilities / 統一 CostModel / TLSTATS v7 / OptimizationTrace"] -.-> NORM
  SHARED -.-> MEMO
  SHARED -.-> LAMB
  MEMO -->|"ImportLamb (Plan をここで破棄)"| LAMB["Stage 5: LambIR (HighProgram) — RuntimeFilterPlan (RPT+) / Lookup & Expand / 表現・融合・並列・JIT / L1a"]
  LAMB --> EXEC["Stage 4: PipelineGraph / PipelineExecutor — 1:1 対応の OOC 物理演算子 + L0 適応 + 分散 Exchange (75-distributed)"]
```

### 推奨モジュール分割（既存 CMake レイヤ内）
- `plan/ir/`: `column_id.hpp`, `logical_plan.{hpp,cpp}`, `logical_verify.{hpp,cpp}`, `rel_bitset.hpp`
- `plan/normalize/`: `pass_manager.{hpp,cpp}` + 1 パス 1 ファイル（`empty_propagation`, `outer_join_simplify`, `unnest_apply`, `equivalence_class`, `predicate_pushdown`, `join_elimination`, `fd_simplify`, `column_pruning`, `equi_expr_lift`, `grouping_sets`）
- `plan/memo/`: `memo.{hpp,cpp}`, `logical_properties.{hpp,cpp}`, `group_stats.{hpp,cpp}`
- `plan/join_order/`: `hypergraph.{hpp,cpp}`, `conflict_rules.{hpp,cpp}`, `dphyp.{hpp,cpp}`, `ikkbz_lindp.{hpp,cpp}`
- `plan/search/`: `task_scheduler.{hpp,cpp}`, `order_fsm.{hpp,cpp}`, `enforcer.{hpp,cpp}`, `cte_dag.{hpp,cpp}`
- `plan/impl/`: `scan_rules.cpp`, `join_rules.cpp`, `agg_rules.cpp`, `window_sort_rules.cpp`, `setop_rules.cpp`, `dist_rules.cpp`
- `table/stats/`: `stats_codec.{hpp,cpp}`（単一 v7）, `histogram.{hpp,cpp}`, `selectivity.{hpp,cpp}`, `join_ce.{hpp,cpp}`, `sample_store.{hpp,cpp}`, `extended_stats.{hpp,cpp}`, `lp_bound.{hpp,cpp}`, `auto_analyze.{hpp,cpp}`

---

## 2. 段階的実行ロードマップ（全項目チェックリスト）

```mermaid
flowchart LR
  P0["Phase 0: 緊急止血・死蔵撤去"] --> P1["Phase 1: EXPLAIN・評価基盤・即効配線"]
  P1 --> P2["Phase 2: 統計 v7・CE・Auto-ANALYZE・Cost"]
  P1 --> P3["Phase 3: ColumnId・正規化PM・不変Memo"]
  P2 --> P4["Phase 4: 実行器パリティ・単一Memo"]
  P3 --> P4
  P4 --> P5["Phase 5: DPhyp+CD-C・NK・GroupJoin・CTE"]
  P5 --> P6["Phase 6: 高度CE・RPT+・DiamondJoin"]
  P5 --> P7["Phase 7: PQO・L1a・分散統合 (75)"]
```

---

### Phase 0: 緊急止血 — UB・誤答・退行・死蔵コード解消

#### 0A. UB・デッドロック・可用性障害（最優先）
- [ ] **`RenameTable` の UB・永久待機解消**（`database/database.cpp:2324-2329`）: `stats_freshness_.extract(it)` でノード抽出しリハッシュ UB を根絶。`in_flight` 中は `table_id` または `shared_ptr<InFlightState>` で完了通知を追跡し、`RefreshStatistics` の永久待機を防止する。
- [ ] **`durability_worker_` 上の同期 Auto-ANALYZE 分離**（`server/postgres_server.cpp:8090-8093`）: `PublishReadCompletion`（特に `PublishFromDurabilityWorker` / `HandleReadWorkerFailure`）から同期フルスキャンを撤去し、独立した低優先度バックグラウンド起動へ分離＆例外時の二重 `CleanupOrphanedCompletion` を防止する。
- [ ] **`DmlFreshnessTrackerExecutor` の行数誤計測・無限ループ修正**（`query/sql_engine.cpp:3370-3403`）: 2 列 `Row({"<Op> Rows", count})` と `RETURNING` の混同、未正規化 `last_dml_table_`（大小文字違い）、`PrepareParameterized` 未追跡を修正し、`Insert`/`Update`/`Delete`/`MERGE` の実影響行数カウンタを正規化済みテーブル名で直接 `RecordTableDmlOnCommit` する。
- [ ] **Auto-ANALYZE 状態管理バグ・`TryAutoCompactTable` 止血**（`database/database.cpp:3121-3395`）: `DropTable`/不在 `erase` 時の `pending_auto_analyze_hint_` 減算漏れ、`age_stale` の hint 未加算・誤減算、`next_retry_ms` 無視による HOL ブロッキング＆偽 `ran++`、`during_scan`〜`PreCommit` 間の競合窓、`system_clock` vs `steady_clock` 混在、`RunPendingAutoAnalyze` が `AutoTlcsEnabled()` 内にある問題、入れ子 `RunParallelTasks`、再オープン時の `AnalyzedAtMs() == 0` 全表 stale 化、および `TryAutoCompactTable` の統計反映・`rewritten_in_place_` 周辺の暫定止血（本格整理は Phase 2C）を修正する。

#### 0B. `opt/cascade-*` 新規混入の誤答・退行解消
- [ ] **`push_ec` の moved-from 破壊修正**（`plan/cascades_search.cpp:498-523`）: 重複判定後に `merged_any` 時のみ `kept` へ移動（または `props.equivalence_classes = std::move(kept)` を常時実行）し、`MatchPropCol` を使用する。
- [ ] **`EagerAggOverJoin` の `RIGHT`/`FULL` → `INNER` 誤変換修正**（`plan/cascades_aggregate_rules.cpp:380-486`）: `kOuterJoin && join_type != 0` と `kJoin && join_type != 0` を即拒否。`L450` の `inherit` を `true` 化、タグ分離（`eager_agg_ljoin:` 等）、`right_keys` 型/照合一致検査。`SUM` は未最終化部分状態が揃う Phase 5C まで一旦無効化する。
- [ ] **破損・未発火の新規 `kApply` / `GroupJoin` ルールの一旦撤去**（`plan/cascades_aggregate_rules.cpp:493-609, 1009-1471`）: `apply_magic_sets`・`apply_pushdown_{selection,projection,join,aggregation,union}`・`group_join_over_unique_key` を撤去（Phase 5B/5C で本実装）。稼働中の `apply_decorrelate_to_join` は `common/join_kind.hpp` の `JoinKind` に符号化統一、`GroupRefsOuter` 全深さ・全フィールド検査化、予算切れ時の `kNotImplemented` 防止を行う。
- [ ] **`kMark`/`kSingle`/`kNullAwareAnti` の意味論保護**: `batch_nested_loop_anti` の `kNullAwareAnti` → `kAnti` 降格防止、`mark_single_join` の `cross=true` → `ProductPlan` `kInner` 固定バグ修正、`ProductPlan` `kMark` 出力スキーマ整合、`Fingerprint()` の `kJoin.join_type` / `kAntiJoin.join_type` 追加、全 `kJoin` 論理ルール・`DeriveLogicalProperties` による `kMark`/`kSingle` の `INNER` 誤認禁止。
- [ ] **結合列挙の退行修正**（`plan/cascades.cpp:1832-1964, 4344-4491`）: `EnumerateHypergraphPairs` に補集合連結性枝刈り・ステップ/タイムアウト上限・`k > 20` 打ち切り時の `MarkJoinEnumerationDegraded()` を復活、`conjunct_root_only_` 除外、`IsBaseInnerJoinGroup` で基底 `kDerivedPlan`/`kValues`/`kRecursiveCte` を許可、未稼働 `ConflictRules` 投入と自己拒否 `satisfies_conflicts` を一旦撤去、`RegisterAuxRelation`（`$sub_i`）による連結性汚染解消（非連結分岐 `em == 2048` でも `MarkJoinEnumerationDegraded()`）、`apply_depth` メモ化（`O(2^N)` 解消）、`dyn=65536` の `50000` 丸め＆`optimize_step_limit_` 半減バグの整合、`TruncationReason()` ビットマスク化、`Memo::Degraded()` / `JoinEnumerationDegraded()` / 子 `SearchIncomplete()` の全伝播。
- [ ] **SQL/Optimizer 新バグ修正**: `SELECT * FROM a JOIN (b JOIN c USING (x)) ON ...` の列消失（`sql_engine.cpp:9049-9056, 9174-9185`）、`OptimizeGrouping` の `aggs.empty()` 分岐での `LIMIT 0`/`DISTINCT` 欠落＆`ORDER BY <alias>` シャドウイング逆転、`OptimizeMinMaxIndex` の `!q.having_` ガード、`kAggregation` `all_keys_projected` のスキーマ/別名考慮、`IsProvenOneToOneJoinSide` のエイリアス→物理表名解決、`LookupJoin` stale フォールバックの自己結合衝突＆`second_range_col` エラー伝播、`needs_rename` の大小文字・兄弟衝突、`OptimizeUnionAllOrdering` 返却時の `CheckStatementTimeout()`。
- [ ] **CE・コストの新規退行 7 件修正**:
  1. `EstimateJoinMatches`（`table_statistics.cpp:2074-2080`）: MCV 照合をヒストグラム非交差判定より前へ移動。
  2. `EstimateLessThan`（L2208-2210）: `1.05` 廃止、明示的 `mcv_separated_` 不変条件＋`SublimeSketch` 補正後の残差質量正規化（`mcv_mass >= nn` 崩壊修正）。
  3. 単列 `OR` 区間マージ（L1616-1824）: `Unmeasured()` ガード、`NULL`/`NaN` 除外、`CoerceValue` 適用。
  4. `Position()`（L835, L820-822）: `CollationOf(collation) == kCaseInsensitive` 判定と `NaN -> 0` 修正。
  5. `EstimateAndPredicate`（L1386-1430）: 結合後スキーマで片側 PK 等値が他表全列フィルタを消すバグを修正（単一ベース表・計測済キー限定）。
  6. `ScaleCardinality`・`ColumnStats::operator==`・`AddVarChar`（`und:ci`）・`DecodeTail`/`DecodeTlcsColumnStats` の `coll` 値域検証。
  7. `EffectiveEstimatedRowBytes`（`VECTOR`/`ARRAY`/`STRUCT`/`MaxLength` 退行）・`CalibratedHeapFetchCost` エイリアス解決・`IndexOnlyScan` 全走査 `4.0 * NDV`（`implementation_rules.cpp:927-931`）の再修正。

#### 0C. 旧監査から残存する P0 正確性・健全性バグ
- [ ] **`expression/rewrite.cpp` 全件修正**: `SafeToReduceEvaluationCount` の `ActS()==nullptr` fail-open＆`kLambdaExp`/`kWindowFunctionExp`、`ResolveSBType` の `kArrayExp`/`kColumnValue` 照合、`NonBool` の `default: false`、`KeepNumId` の `!MayUnsigned`、`R_RegexPrefix` 照合、`TimestampShapedConstant` 空白/小文字 `'t'`、`R_SimpCase`/`R_PushCase` `DATE`、`R_PowId`、`R_JsonPath`、`Same`（`IsUnsigned`/`IsInterval`/`IsJson`）、`ExtractWindowCallsIn` の `"IN("` 部分文字列誤判定（`"MIN("`）＆`RAND()` 重複排除、`ConstUnnestToVals`/`EvalConstSB` の巨大 `GENERATE_SERIES` 上限。
- [ ] **`ZoneMap::MayMatch`**（`expression/zone_map.cpp:276-286`）: `constant.IsNull()` 早期返却（`IS [NOT] DISTINCT FROM NULL`）、`IsInterval()`、`AddDoubleRange(NaN, NaN)`。
- [ ] **`grouped_pipeline_lowering.cpp` の `ORDER BY` なし `DISTINCT ON`**、`ExecuteUnnestSelect` の `LIMIT`/`OFFSET` 脱落、**`AggregationPlan::GenerateSchema()` / `OrderCollationAt`** の列属性保持。
- [ ] **順序・`PlanChildren()`・データレース修正**: `IndexKeyOrderIsSound` / `SkipScanDistinctPlan::IsOrderedBy` の `LayoutGeneration()` 検証、`OrderCollationAt` 未実装 10 クラス実装、`MinMaxIndexPlan`/`DistributedPlan`＋残り 10 クラスの `PlanChildren()` 統一、`SetOperationPlan::DependsOnClusteredOrder()`、`LimitPlan::EnforcesDistinct()`、`LimitPlan`/`TopNPlan` の `mutable stats_` 遅延初期化廃止。
- [ ] **Memo 健全性修正**: `split_selection_over_join` 再帰 `kOuterJoin` 検査、`AddJoinAssociativity` の `tag.empty()`/`branch_local`/`join_type` ガード、`cascades_predicate_rules.cpp` `Derive` 既定 `inherit` ＆直接 `EnsureDerivedGroup` 漏れ、`RuleWindowHaloTopN` 同率安全性、`OFFSET` のみ押下げ禁止、`topn_push_through_union_all` タグ＆リマップ後比較、`ColumnsProvenDifferentType`/`SamePhysicalJoinColType` fail-closed＋全型属性、`CanonicalizeConjuncts` 例外安全順、`RAND()` 検査、1 子 `Join` 禁止、`AddEmptyForGroup`、`Fingerprint()` の `kWindow` ソートフラグ＆残 `Column` 属性、`FilterRange::Update`（矛盾/`IN∩IN`/`kNumeric`）。
- [ ] **プランキャッシュ env var 整合**（`query/plan_cache.hpp`）: `TINYLAMB_QUERY_MEMORY_BYTES`, `DISABLE_PARALLEL_SCAN`, `DISABLE_RPT*`, `DISABLE_SPLIT_VECTOR_SCAN`, `DISABLE_WORKER_SCAN_FILTER` をキー追加し、`EnvFlagEnabled` 等を `platform::EnvTruthy` へ統一。

#### 0D. 即時撤去できる死蔵コード
- [ ] `executor/detail/planning_heuristics.{hpp,cpp}`（2,194 LOC、本番参照 0、`subquery_runtime.cpp:20` の dead `#include` と `CMakeLists.txt`・専用テスト整理）
- [ ] `executor/detail/join_driver_filter.hpp`（103 LOC、削除済み）、`subquery_runtime.{hpp,cpp}` の未定義 5 宣言・未使用関数、`optimizer.cpp` 常時 `false` `hid_semi`、`"relational_ir"`、`TINYLAMB_SCALAR_FN_CASCADES`、`parallel_thresholds.hpp` 未使用 4 定数、`AnyResolvedTableHasClusteredOrder`、`IndexSkipScanPlan` 残存コメント

**Phase 0 完了ゲート**: 全バグに最小再現単体テスト追加、ASan/UBSan/LSan 通過、`expr_oracle_fuzzer`（`set_schema` 有効化）・`rule_fuzzer`・`sql_oracle_fuzzer`・`sql_ooc_fuzzer` 通過、6 lint exit 0。

---

### Phase 1: 可観測性・評価基盤・即効「配線し直し」・ガバナンス

#### 1A. 正直で構造化された `EXPLAIN`
- [ ] `SELECT`（`PlannedExplainExecutor::Explain`・grouped `explain_producer`）へ `Cost:`・`Search:`・打ち切りビットマスクを接続し、`PlanBase::Explain` の非ルート早期 return と `Dump()` を修正して **全ノード** の `local_cost` / `cumulative_cost` / `est_rows` / `act_rows` / `q_error` / `observation` / 勝者ルール / 統計欠落警告を表示する。
- [ ] **`EXPLAIN (FORMAT JSON)`** を追加（`74-lambir.md` の `OptimizationTrace` と共通スキーマ）し、`ExplainPipeline` の未実行 13 ゼロカウンタを省略する。
- [ ] **装飾的出力の完全撤去**: `ooc_hash_join_sink.cpp:2785-2789` の `AdaptiveJoin`（`HashJoin` 行の `spill=true/false` に統合）、`small_build_runtime_filter` の未公開時偽 `RuntimeFilter` 計上、`sql_engine_statements.cpp:4128-4153` の部分文字列推測 `JoinElimination`（`OptimizationTrace` 記録へ置換）。
- [ ] **`EXPLAIN` と実実行のプラン一致**: `EXPLAIN` も通常実行と同じ `ParameterSlot` / `plan_cache_candidate` 条件で計画し（`EXPLAIN (GENERIC_PLAN)` / `CUSTOM` の区別も可）、`ExplainDmlPlanOnly` の `DELETE` `wait` フラグ・`CanDecorrelateWhereClause`・`BindAliasQual` を実実行と一致させる。

#### 1B. 評価・検証基盤とガバナンス
- [ ] 単独ホスト（バックグラウンド fuzzer 停止）で 12-suite SF1 および TPC-H/TPC-DS SF10 のベースラインを再計測。
- [ ] **標準未改変 TPC-H**（Q19/Q20/Q21、PK あり/なし両系、旧改変版は `tpch_legacy` 併記）および **実 JOB（113 問、索引あり/なし）・実 STATS-CEB（146 問）・DSB** を `benchmark/comparison/` へ追加。
- [ ] **Oracle-CE（True-Cardinality 注入）**（`OptimizerOptions::cardinality_oracle`）と、q-error（median/p90/p99/max）・**P-Error**・**Memo 到達率**・**Worst-Case Regression Gate**（10× 以上悪化ゼロ）の自動集計を導入。
- [ ] `[plan_node]` / `[plan_no_node]` を `EXPLAIN (FORMAT JSON)` 木構造照合へ改修して `optimizer_*_high_expectations.test` を移行、`expr_oracle_fuzzer.cpp` に `set_schema(&schema)` を常時接続、Lean 4 仮定対応表（`docs/review/ir_lean_preconditions.md`）を拡張。
- [ ] §3 に挙げた陳腐化ドキュメント（`AGENTS.md`, `plan/AGENTS.md`, `table/AGENTS.md`, `query/AGENTS.md`, `docs/cascades_optimizer.md`, `docs/page_format.md`, `docs/environment_variables.md`, `BenchmarkHistory.md` 等）を一括同期。

#### 1C. 即効・高 ROI の「配線し直し」とコスト逆転修正
- [ ] `IndexScanPlan::DoubleKeyOrderIsSound()`（`plan/index_scan_plan.cpp:558-584`）を `provided_order_` 全列ループ検査へ修正し複合索引の順序保証を復活。
- [ ] `need_root_sel`（`plan/optimizer.cpp:2803-2804`）の単表述語二重計上を解消（未押下げ/`blocked`/`opaque` 残余のみルート包装）。
- [ ] 未配線ストレージ/実行機能の接続: `FullScanIterator::SetVarcharPeekCompares` 配線、`Selection::BatchMayMatch` 拡張（`kLike`/`IS [NOT] NULL`/`IN`/`UINT64`）、`disjunctive_join_branches` 配線、`FullScan` 無順序時の並列化＆`stats_rows < 8192` 制限解除、`LambOp::HasProbeFilter()` の安全方向（`kSemi` 右→左、`kLeftOuter` 左ビルド→右、`kRightOuter` 右ビルド→左）解禁、`ImplSetOp` の n-ary 可変長化＋`OptimizeUnionAllOrdering` への `rctx`/`sort_collations` 渡し、`FuseSiblingDerivedAggregates` の `OR` 条件修正、小規模 CTE インライナの自己シャドウイング修正（**`ref == 1` 限定**）、廃止済み `NeedsRelationalEvaluation` ゲート＆`TINYLAMB_GROUPED_ROUTE=relational` 残骸撤去、`distribution.cpp` `OptimizeStage` の `RuleSet` 絞り込み。
- [ ] 即効コスト逆転修正: `BitmapScan`/`MultiIndexCoveringScan` 個別走査合計＋ソート＋ヒープ費、点/`IN` `IndexScan` の `CalibratedHeapFetchCost`＋`Rows()==0` 非ゼロ化、`IndexOnlyScan` 上 `SelectionPlan` の索引射影統計、`LateMaterializationJoin` 逆転ガード＆係数修正、`child_cost_override` 設定＆B&B 登録、`try_df` 反転時スピル再計算、`TopN WITH TIES` `MakeSortMem`＋`EmitRowCount()`、`ApplyLimitHint` `fsel>=0.01` 撤去＋`req.ordering` 参照＋ヒープ費反映、`SortAggregatePlan` 実体課金（`HashAgg(N) + Sort(G)`）、`ImplSetOp` `MakeSortMem`＋スピル/ハッシュ費加算。

**Phase 1 完了ゲート**: `SELECT` の `EXPLAIN (ANALYZE, FORMAT JSON)` で全ノードの cost/est/act/q-error/打ち切りが出力されること。標準 TPC-H・実 JOB・実 STATS-CEB・Oracle-CE ベースライン記録完了、1C の A/B で `bench_gate.py` 通過・0 行数差分。

---

### Phase 2: 統計基盤 v7・CE 正常化・非ブロッキング Auto-ANALYZE・統一コストモデル

#### 2A. 単一バージョン統計フォーマット `TLSTATS v7`（ADR-0011 準拠）
- [ ] `TLSTMETA`・`TLSTATS v6`・`.tlcs` 埋込 `TLNORMS2` を `table/stats/stats_codec.{hpp,cpp}` の **単一 `TLSTATS v7`** へ統一。列レコードにもバージョン/マジックを持たせ、旧形式・暗黙 `!decoder.AtEnd()` フォールバックを全廃して fail-closed とし、`TlcsFile` の `VARCHAR` min/max 永続化も併せて設計・反映し、`docs/page_format.md` を更新する。
- [ ] `TableStatistics`（`has_stats`, `double row_count`, `page_count`, `dead_tuple_count`, `total_bytes`, `compressed_bytes`, `sample_rate`, `analyzed_at_epoch_ms`, `modification_count`, `layout_generation`）と `ColumnStats`（全型 `avg_width_bytes`, `avg_array_len`, `collation`, `is_unsigned`, `is_bool`, `text_domain`, `civil_kind`, `has_nan`, `any_truncated`, `is_sampled`, `mcv_separated`, `norms_exact_upper`）を拡充する。
- [ ] 2 つの `thread_local` 統計 LRU にバイト上限＋`ProcessMemoryBudget` 計上を追加（または世代付き共有キャッシュ 1 本へ統合）。

#### 2B. 基数推定（CE）と統計伝播の完全正常化
- [ ] **ヒストグラム・MCV**: 単一値バケット `distinct=1`、`any_truncated_` スケール、クランプ余剰再配分、オーバーフロー安全化、MCV 有意性検定（誕生日パラドックス偽 MCV 排除）、標本ギャップ隣接補間・範囲外 TLCS ライブ ZoneMap スムージング、空ヒストグラム `EstimateRange` 修正。
- [ ] **型・文字列・照合・述語**: `CoerceValue` 全型対応（`DATE`↔`VARCHAR`・`int`↔`double`・`NUMERIC`・`kNull`）、`UINT64`/`NaN`、`Position()` LCP 除去後 8B 補間＆32B 切詰分離、`und:ci` 全経路統一、`LIKE 'prefix%'` 範囲評価＆`'foo' LIKE col` 修正、`EvalCompareOp` 拡張、`col1=col2` 未計測修正、`IN` 重複除去、`NOT` 3VL 完全化、派生ガード述語の `is_derived_for_ce` 二重乗算防止、`EstimateDistinctRows` 定数/PK/空キー修正。
- [ ] **NDV・伝播・結合 CE**: `ScaleToRows`/`operator*=` を **Yao/Cardenas 式** へ置換、`Filter()` のヒストグラム/MCV クリップ、`ScaleCardinality`/`JoinStats` での上位 MCV・縮小ヒストグラム保持、`EstimateJoinMatches` の **2 ポインタバケット整列結合**＋MCV＋FK/`candidate_keys` 包含性、`FindCompositeUniqueBaseRows` 修正、`kSemi`/`kAnti`/`kNullAwareAnti` の一致確率・NULL 消滅モデル、cross-side 残余畳み込み、全 Plan ノードの統計伝播修正（`DerivedInputPlan` の `kFilter`/`kDistinct` 素通し修正・`ProductPlan::BuildRows` の `has_stats` 判定含む）、`Correlation()` の Pearson/Spearman＋クラスタリング係数刷新、`LpBound` 健全化（`norms_exact_upper` 分離）、`VectorColumnStatistics` の球冠交差＋`ScalarFunctionId` 判定。

#### 2C. ストレージ統計・`ANALYZE` 刷新・非ブロッキング Auto-ANALYZE
- [ ] **ゼロ `ANALYZE` 統計**: `Database::GetStatistics` が `LayoutGeneration` 一致時に `TlcsFile::SerializedColumnStats()` を書込ゼロで直接読込。未計測時は `BackingColumnarRowCount()`・`ColumnSynopsis`・`dictionary.code_counts` へフォールバック。
- [ ] `TryAutoCompactTable`・`CompactTableImpl` 完了時の `rewritten_in_place_` クリア、`CompactTableToTlcs` 引数整合、`ANALYZE t1, t2` のクリーン内部トランザクション化＆重複 `WriteCheckpoint` 除去。
- [ ] **`ANALYZE` 高速化・予算化**: `sample_.reserve(16384)` 廃止＋`ProcessMemoryBudget` 実予約、`DecodeNextTypedBatch` バッチ走査、大規模表向け 2 段ブロックサンプリング（Vitter＋Haas–Stokes/GEE/Chao-Lee、厳密全走査オプション保持）、ベクトル列 1 パス化、`ANALYZE t(c1, c2)` 列指定・可変 `statistics_target`（既定 128〜256 バケット / 32〜64 MCV）。
- [ ] **正確な DML 鮮度追跡 & 非同期 Auto-ANALYZE**: `DmlFreshnessTrackerExecutor` を廃止し `Transaction`/`TableIncarnation` コミット時に実変更行数を計上。専用バックグラウンドタスク（PGWire/ADBC/CLI 共通、`RunParallelTasks` 入れ子なし）で実行し、HTAP 連続負荷でも MVCC スナップショット上の統計を `during_scan` 差分付きで公開。`LsmIndex` 統計（高さ/レベル/トゥームストーン率/接頭辞 NDV）と `LsmEstimateRangeCount` index dive を接続。

#### 2D. 永続化行サンプル & 軽量 Dynamic Sampling
- [ ] `ANALYZE` 時に各表 **2,048〜4,096 行の永続化行サンプル**（`TLSTATS v7` 内または独立ブロック、`ProcessMemoryBudget` 管理）を保持し、任意式・`LIKE '%foo%'`・`REGEXP`・`CASE`・`EXTRACT`・異列 `AND`/`OR` 相関・複数列 `GROUP BY` NDV を直接評価（低ヒット時はヒストグラムへ滑らかにフォールバック）。
- [ ] 未 `ANALYZE`／ドリフト表向けに TLCS 64 ブロック ZoneMap プローブを `VARCHAR`/辞書へ拡張＋軽量オンザフライ標本評価（標本依存フラグ記録）。

#### 2E. `executor/detail/` 共有の統一 `CostModel`
- [ ] `Cost{startup, total}`（`cpu`/`seq_io`/`rand_io`/`mem_bw`/`spill_io`/`net_io`、時間等価単位で `75-distributed.md` の `T(D)` と接続）を導入。
- [ ] 実測 `avg_width_bytes`・join fan-out・キー型別ハッシュ/比較費・`HashAgg` 保持メモリ・`ProductPlan::BuildLeft` 実測バイト数・ストレージ階層（RAM/TLCS/cold/stub）・Hellerstein–Stonebraker 述語ランク・DOP モデル（`dfac >= 0.75` 撤廃）・同時稼働ブロッキング演算子数によるメモリ予算分割を実装し、基本演算の実測校正スクリプトを追加。

**Phase 2 完了ゲート**: `TLSTATS v7` 単一形式化（旧形式 fail-closed）、TPC-H/TPC-DS/実 JOB/実 STATS-CEB の q-error・P-Error 大幅改善、Oracle-CE 下のコスト逆転ゼロ、HTAP 負荷下での Auto-ANALYZE 完遂＆`durability_worker_` 非ブロック確認。

---

### Phase 3: 型付き IR・正規化 PassManager・式/物理ルール整理・不変 Memo 基盤

#### 3A. 整数 `ColumnId` / `TableOccId` と型付き `LogicalPlan`
- [ ] `plan/ir/` に `ColumnId`（`uint32_t`）・`TableOccId`（`uint32_t`）・型付き `LogicalPlan` を導入し、文字列 `ColumnName` 比較・エイリアス/自己結合衝突を根絶。
- [ ] 早期 `USING` 展開と左右両辺の入れ子結合木保持（`from_nested_join` 遮断廃止）、`LogicalOperator` と `JoinKind` の厳格分離（`kCrossJoin` 統合、`kMark`/`kSingle` の `kJoin` 便乗禁止）、パス境界不変条件検証器 `VerifyLogicalPlan` を実装。

#### 3B. 式層の刷新（`expression/rewrite.cpp`）
- [ ] 5 重並立の安全性判定＋`IsNullStrictWhere` を `function_registry.hpp` 駆動・fail-closed の **単一 `ExprSafetyOracle`** へ統合。
- [ ] `ExpressionRule` に `predicate_only` 属性を追加し `MakeValueRules` / `DefaultValueContextRules` を一本化、`ScopedActiveRewriteSchema` を明示引数化。
- [ ] `TypeTag`/`BinaryOperation`/`ScalarFunctionId` 索引化＋シャドー 5 本・幽霊関数削除＋重複ルール統合（69 → ~40–45 本）。
- [ ] `ParameterSlot` の部分畳み込み解禁と不足 Sargability・簡約（`STARTS_WITH`/`SUBSTR`/`LEFT`/エスケープ `LIKE`/`DATE_TRUNC`/`EXTRACT`/`DATE_ADD`/安全算術移項/異型 `CAST` 境界/`IN`/`OR` 共通項/`IS [NOT] DISTINCT FROM`/`COALESCE`/`IF`/`CASE`/恒等 `CAST`/真の CSE）を追加。

#### 3C. 決定的論理正規化 `PassManager`（`plan/normalize/`）
- [ ] 現行 103 本の論理ルールから正規化（~63 本）・スカラー（6 本）・物理注釈 `ProbeTag`（3 本削除）・死蔵/反最適化ルールを分離し、Memo 内探索ルールを **真のコストベース約 15〜20 本** へ圧縮。
- [ ] 1 パス 1 ファイルで実装: `EmptyPropagation`, `OuterJoinSimplify`, `EquivalenceClass`（定数伝播で等値辺を消さない・不等式推移閉包）, `PredicatePushdown`（全結合種別・保存側→NULL 側・`Agg`/`Window`/`SetOp`/`UNNEST`/`RecursiveCte`）, `JoinElimination`（複合 PK/FK・`UNIQUE NOT NULL`・自己結合・3+ 表外部結合、`ProvenBySnapshot` 計画時実走査廃止）, `FdSimplify`, `ColumnPruning`, `EquiExprLift`。

#### 3D. 不変 Memo・完全 `LogicalProperties`・タスクスタック探索
- [ ] `MergeScanFilter` 破壊的更新・`branch_local`・`ProbeTag` を全廃した **不変 Memo** へ移行。
- [ ] 64-bit 構造ハッシュコンシング、Union-Find による `MergeGroup`（`child.relations == target.relations` 撤廃）、動的 `RelBitSet`（64 表超無制限）、完全 `LogicalProperties`＋グループ単位の単一 `GroupStats`（変更伝播による自動再計算）を実装。
- [ ] `(expr, rule)` 既適用ビットマスク、式インデックス `BindingIterator`（`ForEachOp` コピー走査廃止）、`O_GROUP`/`O_EXPR`/`E_GROUP`/`APPLY_RULE`/`O_INPUTS` **タスクスタック＋`Promise` 優先度**、`Memo` メモリ予算の `ProcessMemoryBudget` 実計上、`RunGuarded` の `Status` 化、`kEmpty` 短絡を実装。

#### 3E. 真の Enforcer ＋ Neumann–Moerkotte (2004) 順序最適化
- [ ] `ordering_required` 二元論と擬似ソートペナルティを廃止し、`Sort`/`IncrementalSort`/`Exchange` を正規 Enforcer 化、**`score == cost`** を不変条件化。
- [ ] **Neumann–Moerkotte 順序 FSM**（EC・定数・FD・列別照合・`NULLS FIRST/LAST`・式キー・全体 vs 区画内）と **Interesting Orders 全面展開**（Join/Window/Distinct/Agg/Sort 接頭辞/TopN 無順序候補含む/UnionAll `MergeAppend`）、`wait_for_write_intent`/`access_method` 伝播修正、デッドな `props.distinct` 削除。

#### 3F. 物理ルールの再編（47 本 → 1:1 化）
- [ ] 複数 `LogicalOperator` 登録を導入し幻影分割を廃止（`HashJoinMode` 二重生成、`sort`/`sort_external_merge`、NLJ 7→1、HashJoin 4→1、MergeJoin 3→1、SetOp 6→2）。`index_scan`（4 種）と `aggregation`（戦略別）は個別ルールへ分割、`zigzag_join` 撤去、`OptimizeMinMaxIndex` の Memo 統合、完全性ホール（`HasQuery(residual)` / `IS NOT DISTINCT FROM` 等）解消。

**Phase 3 完了ゲート**: TPC-DS 99 問・TPC-H 22 問すべてで `step_budget_exhausted` **0 件**、TPC-DS `prepare_ms` 大幅短縮、全ルールで `VerifyLogicalPlan`＋`score == cost` 通過、ランダム物理ルール部分集合テスト・ファザー通過。

---

### Phase 4: 実行器パリティ＆真の単一フルクエリ Memo（Phase 10.1 完遂）

#### 4A. 実行器側の前提演算子・アクセスパス整備（1:1 契約）
- [ ] **`OocHashJoin` 拡張**: `JoinKind::kMark`（3VL・`lwidth+1`）・`JoinKind::kSingle`（`>1` 行エラー・0 行 NULL）のハッシュ＋OOC スピル実装、**`RightSemi` / `RightAnti`（`build_left=true`）**、`kNullAwareAnti` の残余・非等値・OOC 完全対応。
- [ ] **集約・ソート・Window**: 真の `SortAggregate`（または `StreamAggregate + Sort Enforcer` / `HashAggregate + Sort(G)` の明確な 2 戦略化）、`HighRankingLimit` の `DENSE_RANK`・複合連言・複数 Window・`partition_stream_mode_` 接続。
- [ ] **索引・スキャン・非等値結合**: `OocBitmapScanSource` の真のビットマップ化＋クロス索引 `Bitmap OR`＋`ParameterSlot` 再バインド、真の先頭列 `IndexSkipScan`、`IN`/`OR` ポイントユニオンの `IndexOnlyScan`/`DESC`、`LEFT`/`SEMI`/`ANTI` 向け `LookupJoin`、`LateMaterializationJoin` バッチ Gather 化、複合/外/半/反対応 `BandJoin`、並列索引/Lookup/Merge/Bitmap スキャン、`VectorIndexScan`（HNSW）と `SearchIndex`（bigram）のコストベース物理ルール化。

#### 4B. 全 SQL ブロックの単一 Memo 統合
- [ ] `IsSimpleGroupedMemoShape` の全制限撤廃（グローバル集約・全集約関数・集約なし `GROUP BY`・定数/同名列キー・`HAVING`・`WINDOW`/`QUALIFY`・`DISTINCT ON`・`WITH TIES`・`ORDER BY <alias>`・`LIMIT 0`・外部結合上 `GROUP BY`）。
- [ ] 全 6 集合演算・導出表（内側論理木直接接続）・CTE（`CteProducer`/`CteConsumer`）・`UNNEST`/`LATERAL`/再帰 CTE・`VECTOR_SEARCH` の単一 Memo 統合。
- [ ] DML 統合: `UPDATE`/`DELETE` の `FullScanPlan` 固定廃止、`MERGE` の Cascades 結合＋OOC 化、`INSERT ... SELECT`/`MERGE` の `Prepare` 内 eager 実行解消。

#### 4C. `GROUPING SETS` / `ROLLUP` / `CUBE` の束（Lattice）段階集約
- [ ] AST `UNION ALL` 展開（`ExpandGroupingSets`、`CUBE` 7 列制限）を廃止し、論理 `kGroupingSets`＋`AggregateCapabilities` 部分状態併合による最細粒度からの段階集約を実装（TPC-DS Q67 直接改善）。

#### 4D. レガシー重複層の退役
- [ ] `BindGroupedTail`（`query/grouped_pipeline_lowering.cpp`）、2 重 `Agg+Window` 分割器、3 重遅延 CTE プランナ、`ExecuteSetOperation` 個別計画、`ExecuteUnnestSelect`、`PostRewriteNeedsRelational`、`sql_normalizer.cpp`（3,967 LOC）/`join_reduction.cpp`（2,571 LOC）の重複 AST 書き換え、ベンチ名残滓（`__tpch_corr_sum_`, `__tpcds_pivcte_`, `TpcdsExprHasParam`）、`sql_engine.cpp` の `if (true)`・2 重呼出を段階削除。

**Phase 4 完了ゲート**: 標準 TPC-H 22 問・TPC-DS 99 問・実 JOB 113 問で **Memo 到達率 100%**（非再帰ブロックの不透明 `kDerivedPlan` 0 件）、`BindGroupedTail`/`ExecuteUnnestSelect` 退役完了、TPC-DS Q67/Q75/Q14 有意改善。

---

### Phase 5: 本物の結合列挙・一般非相関化・集約/CTE/Window 最適化（Phase 10.2 完遂）

- [ ] **5A. 本物の `DPhyp` + `CD-C` + `IKKBZ/LinDP`**（`plan/join_order/`）: CD-C（SIGMOD 2013）による全結合種別の `ConflictRule` 構築、有向ハイパーエッジ対応の本物のボトムアップ DPhyp（SIGMOD 2008、ペア予算・デッドライン・Interesting Order 別候補）、予算超過時の `GOO`/`IKKBZ` + `LinDP`（SIGMOD 2018、63 表上限＆アルファベット順 `ChooseSplit` 廃止）。
- [ ] **5B. 本物の Neumann–Kemper 一般非相関化 ＋ コストベース Magic Sets**: `kApply`（`DependentJoin`）の全演算子押し下げ（`OR`/`CASE`/`SELECT`/`HAVING`/`QUALIFY`/`ORDER BY`/多段/非等値/ANSI `JOIN`/外部結合/`LIMIT`/相関 `NOT IN`/`ANY`/`ALL`/`LATERAL`）、Count Bug・`kMark` 3VL・`kSingle` 単一行検証の厳密保存、`DelimJoin`/`DelimScan` Magic Sets vs 全体集約 vs `ImplApply` のコスト比較、`TryDecorrelate`・`DecorrelateSumOne`・非相関 `IN` 無条件書き換え退役。
- [ ] **5C. 一般 Eager/Lazy Aggregation・真の物理 `GroupJoin`・`BagForm`**: 未最終化部分状態（`Int128`/`ExactF64Sum`/`(sum, count)`）による `INNER`/`LEFT` 両方の `SUM`/`AVG` 先行集約、他辺キー・両辺分割・`LEFT JOIN` 非保存側先行集約（TPC-H Q13）・相手側一意キー時の最終集約省略・Lazy Aggregation（TPC-H Q10）・高価式手前集約。真の OOC 物理 `GroupJoin`（結合＋集約ハッシュ表融合）。ローカル Cascades への `BagForm::{kRows, kGrouped, kCarried}` 展開。
- [ ] **5D. コストベース CTE 最適化（DAG / MQO）**: 参照回数・押下げ選択率・実体化バイト数・再計算費による inline vs `OocSharedCteSink` コスト比較、多表共有 CTE への制約・必要列・結合ドメイン押下げ（TPC-DS Q39/Q1/Q30/Q81/Q14/Q75）、共通部分木・同一表スキャン共有。
- [ ] **5E. Window スケジューリング・残余探索ルール**: 複数 `OVER` 句のソート最小化スケジューラ、フレーム簡約（`RANGE → ROWS`）、パーティション別 Top-N（`QUALIFY`）、`or_to_union`（`kIsTrue` ラップ除去・コスト比較一本化）、`in_list_to_semi_join`、`SemiJoin ↔ InnerJoin(Distinct)`、一般 `Distinct` 押下げ、`DISTINCT ON → Top-1`、集合演算冪等/対称則、2 段階＆複数 `COUNT(DISTINCT)` コストベース化、`COUNT(CASE ...) → COUNTIF`・共通 `FILTER` 押下げ。

**Phase 5 完了ゲート**: 標準未改変 TPC-H（Q2/Q13/Q15/Q17/Q18/Q19/Q20/Q21）および ANSI `JOIN` 書換版がすべて集合指向プランへ非相関化されること。TPC-DS Q14/Q39/Q75・実 JOB 113 問・100 表合成結合（`LinDP`）で目標達成、0 行数差分。

---

### Phase 6: 高度 CE・ロバスト結合・RPT+・Diamond-Hardened Joins

- [ ] **6A. 多列拡張統計 & 整合結合サンプリング（`CS2`）**: `CREATE STATISTICS`（共同 `ndistinct`・FD 強度・多列 MCV・式統計）＋複合索引/FK 自動収集、**CS2**（VLDB 2015）整合結合標本、高コスト索引結合向け **IBJS**（予算付き評価）。
- [ ] **6B. 永続化スケッチ & 下界推定（`xBound`）**: 永続化 HLL++・コンパクト Theta/KMV スケッチ＋**xBound**（PVLDB 2025）下界推定、`SublimeSketch` 再設計（全型＋適切な並列併合、または Space-Saving + Fast-AGMS）。
- [ ] **6C. 本格 `LpBound` & `FactorJoin`（リスク考慮型 CE）**: `p ∈ {1,2,4,8,∞}` 厳密 ℓp ノルム＋条件付き次数列＋小型 LP ソルバによる **LpBound**（SIGMOD 2025、UES の思想と統合）、期待値・xBound・LpBound のリスク考慮型コスト、決定論的因子木 **FactorJoin**（SIGMOD 2023、実 JOB/STATS-CEB P-Error ゲート付き採用）。
- [ ] **6D. `RuntimeFilterPlan` 一元化 & `RPT+`**: 単ホップ DF・Semi-Reduction・RPT・TopN 閾値・スピル再分割 Bloom を LambIR `RuntimeFilterPlan` へ一本化。RPT の `262,144` 上限撤廃（前向き削減後サイズで後方起動）・未 `ANALYZE` 修正・全型対応・`LEFT`/`ANTI` 安全転送・閉路/並列/非連結対応・`MergeJoin`/`LookupJoin`/`BitmapScan` 境界の解消・単独辺再走査回避・**RPT+**（PVLDB 2026）非対称転送＆カスケードフィルタ＆コスト還元。
- [ ] **6E. `Diamond-Hardened Joins` & 非等値結合拡張**: **Lookup & Expand 分離**（PVLDB 2024、`HighRepeat` の全結合/集約拡張）、`IEJoin`/`ASOF` 結合（`Free Join` は需要ゲート評価）。

**Phase 6 完了ゲート**: 実 JOB 113 問・実 STATS-CEB 146 問・DSB・TPC-DS SF10+ で p90/p99/max の P-Error と尾部遅延改善、各サブモジュール単独 A/B でプラス効果実証。

---

### Phase 7: パラメータ感度（PQO）・軽量適応・分散統合（`74`/`75` 完遂）

- [ ] **7A. `PlanCache` と PQO 刷新**: `TimedSelectReuse`（50ms/8×）廃止、**PG 型 generic-vs-custom ＋ 選択率バケット別 PSP**（最大 3〜4 プラン保持）、多表・`GROUP BY`・CTE・導出表テンプレートキャッシュ対応、DML 変更量・統計世代による自動失効。
- [ ] **7B. `L0`/`L1a` 連携 & 独立スコープの実行時フィードバック**: `74-lambir.md` の `RuntimeFacts`（`ObservationKind::kComplete` のみ）による wave 完了境界での L1a 再設定（メモリ/DOP/区画数/フィルタ配置）。`LayoutGeneration`＋述語/結合シグネチャでスコープされた**独立・予算管理付き LRU フィードバック表**（共有統計・キャッシュ済み `LambProgram` 非書換）による次回再計画・grant 初期値改善（TPC-DS Q97/Q51 型）。
- [ ] **7C. 分散プランナ統合（[75-distributed.md](ir/75-distributed.md)）**: `plan/distribution.cpp` 使い捨て Memo と `flock_planner.cpp` 固定選択率 `0.25`・SQL 再計画を廃止し、単一 Memo の `PhysicalProperties` に `Distribution`（`adaptive_exchange` 含む）と `BagForm` を統合、時間単位 `T(D)`＋スキュー項＋実測帯域/遅延で一体最適化。
- [ ] **7D. 継続的拡張（需要ベース）**: 部分索引・式索引・列別 `DESC` 索引、マテリアライズドビューの `REFRESH`・自動マッチング書き換え、**SQLStorm**（18,000+ 問）継続検証。

**Phase 7 完了ゲート**: パラメータ化クエリの大小入力スラッシング・初回ロックイン解消（PSP）、L1a＋独立フィードバックによる TPC-DS Q97/Q51 スピル・grant 改善（`LayoutGeneration` 固定＋`EXPLAIN` 可視化）、分散単一 Memo による Flock 統合テスト通過、6 lint・全非 scale CTest 通過。

---

## 3. 同時更新が必要な陳腐化ドキュメント一覧

- [ ] `AGENTS.md`（250K–300K 記述撤廃・レガシー凍結維持・DoD 追記・`relational_*.cpp` 17 行反映）
- [ ] `plan/AGENTS.md`・`table/AGENTS.md`・`query/AGENTS.md`
- [ ] `docs/cascades_optimizer.md`・`docs/optimizer_rule_audit.md`・`docs/optimizer_improvements.md`
- [ ] `docs/page_format.md`・`docs/adr/0011-no-on-disk-compatibility.md`（`TLSTATS v7`）
- [ ] `docs/environment_variables.md`
- [ ] `BenchmarkHistory.md`（L309 の `SqlEngine::Execute -> MaybeTriggerAutoAnalyzeIfIdle` 記述修正）
- [ ] `docs/executor/{00-index,30-scan-source,40-unary-control}.md`・`docs/ir/74-lambir.md`・`docs/opt/`・`docs/review/analytical_optimizer_statistics.md`・`expression/rewrite.cpp` の古い `lean/` パスコメント

---

## 4. リファレンス表（再実装防止・禁止案復活防止・リスク管理）

### 4.1 定量的スナップショット（基準値） & 3 レポート裁定サマリー
- **基準値（`434b43404` 計測）**: 本番 C++ 311,651 LOC（491 ファイル）、論理ルール 103 本、物理ルール 47 本、式ルール 69 本、`LogicalOperator` 28 / `PlanKind` 34、`sql_normalizer.cpp` 3,967 + `join_reduction.cpp` 2,571 = 6,538 LOC、`planning_heuristics` 2,194 LOC（参照 0）、Lean 4 226 ファイル（`Optimizer/` 31）、6 lint 全通過。
- **3 レポート裁定**: (1) 小規模 CTE インライナは Phase 1 で `ref == 1` 限定修正→Phase 5D でコストベース化、(2) `TlcsFile` `VARCHAR` min/max は Phase 1C で `SetVarcharPeekCompares` 配線→Phase 2A で永続化、(3) `HighRankingLimit` は Phase 4A で `DENSE_RANK`＋複合連言拡張、(4) `kMark`/`kSingle` は Phase 4A で `OocHashJoin` 実装後に Phase 5B 解禁、(5) `LpBound` は `norms_exact_upper` で厳密上界と標本推定を分離、(6) `TryAutoCompactTable` は Phase 0A 止血→Phase 2C 整理、(7) `FactorJoin`（決定論的因子木）・`LpBound`・`GroupJoin` は採用（ML 系・B.4 禁止案は見送り）、(8) Build-Side Swap は Phase 7B でまず `74-lambir.md` 準拠の L0/L1a＋独立キャッシュを徹底。

### 4.2 既解決済み除外リスト（再実装禁止・回帰テストのみ維持）
- `SUM(INT64)` の `Int128` 累積＋最終範囲検査（`eefe37142`）
- `ImplWindow` の `1e18` バグ（`pol.memory_budget_bytes > 0` ガード済み）
- `IndexSkipScanPlan` no-op ラッパ撤去（`6d973854e`, `bcf28e190`）
- `MergeCompatibleUnionBranches` の戻り値・`plan_cache_exact_only_`・型/`und:ci` ガード（`fb3d58d35`）
- `Memo::TryBuild` 統一（64 表超例外解消）、`Memo::NeighborBits` `(m & ~within) == 0`（`617fc8522`）
- `Fingerprint()` の `kUnnest.join_type`、`LogicalProperties` の `kScan` エイリアス修飾（`1c3fb8201`）
- `TryDecorrelate` の post-Memo 後付け撤去と内側ガード群（`e5ff0654a`, `3004eb7e5`）
- `explain_format.cpp` 43 LOC 化（`6b5534511`）、`boolean_filter_pullup` / `TryNarrowCteBody` / `use_stream_agg` 撤去
- `INSERT ... SELECT` / `CTAS` の grant 管理 spillable ステージング（`caac585cf`）
- `LambOp::HasProbeFilter()` による lowering・RPT 共有（`6eb0d9263`）

### 4.3 ベンチマークボトルネック → 担当 Phase 対応表

| 実測ボトルネック | 既存実測値 | 主因（オプティマイザ側） | 担当 Phase |
| --- | --- | --- | --- |
| TPC-DS Q39（SF1） | `276.53` vs `19.25 ms`（**14.37×**） | 2 参照多表 CTE（`d_moy` 押下げ不可）＋ `GroupAgg` | 5D, 4B |
| TPC-DS Q75（SF1） | `352.73` vs `30.70 ms`（**11.49×**） | `UNION DISTINCT` Memo 外・共有 CTE/集合演算実体化 | 4B, 5D, 5E |
| TPC-DS Q14（SF1） | `581.22` vs `57.29 ms`（**10.15×**） | 共有 CTE 実体化＋`GroupAgg`＋`INTERSECT` | 4B, 5D, 5C |
| TPC-DS Q51（SF1） | `331.06` vs `83.30 ms`（**3.97×**） | `join into Window`、外部結合後推定・grant 変動 | 2B, 2E, 5E, 7B |
| TPC-DS Q67（SF1） | `365.87` vs `107.22 ms`（**3.41×**） | `ROLLUP` AST `UNION ALL` 展開 | 4C, 5E |
| TPC-DS Q97（SF1） | 39.4 MB grant で ~30 MB スピル | 推定過小による grant 不足 | 2B, 2E, 7B |
| TPC-DS Q4/28/88, Q17/25/29/72/85, TPC-H Q9 | 50,000 step cap 到達 | 正規化未分離・`ProbeTag`・dirty 親再試行 | 3C, 3D, 5A |
| `h2o` / `stats_ceb` | **3.80×** / **3.03×**（0/5 勝） | 複数キー NDV 過小・多対多相関 CE | 2B, 2D, 6A–6C |
| TPC-H SF10 Q13 / Q18 / Q20 | `758` / `713` / `860 ms`（8T） | `LEFT JOIN` 先行集約・`GroupJoin`・Magic Sets・`Distinct` | 5B, 5C |
| 標準 TPC-H Q19 / Q20 / Q21 | 現行は手書き改変 SQL | `OR` 共通項・入れ子 `IN`/相関 `EXISTS`・`RightSemi`/`Anti` | 1B, 3B, 4A, 5B |

### 4.4 研究手法の採否・B.4 禁止リスト
- **積極採用**: 正規化 PassManager + タスクスタック Cascades + Enforcer (3)、Neumann–Moerkotte 順序 FSM (3E)、DPhyp + CD-C + IKKBZ/LinDP (5A)、Neumann–Kemper 一般非相関化 + Magic Sets (5B)、Eager/Lazy Agg + 物理 GroupJoin + `BagForm` (5C)、コストベース CTE DAG/MQO (5D)、永続化行サンプル + CS2 + 拡張統計 (2D/6A)、永続化 HLL++/Theta + xBound + 本格 LpBound + UES (2B/6B/6C)、RPT+ (6D)、Diamond-Hardened Joins / Lookup & Expand (6E)、PG 型 generic/custom + 選択率バケット PSP + L0/L1a + 独立 Feedback (7A/7B)、実 JOB/STATS-CEB/DSB/Oracle-CE/SQLStorm (1B/7D)。
- **ゲート付き採用**: 決定論的因子木 `FactorJoin` (6C: P-Error ゲート)、`IBJS`、`SafeBound`、`IEJoin`/`ASOF`、`Free Join` (需要ゲート)。
- **見送り（不採用）**: `Bao` / `Lero` / `NeuroCard` / `FLAT` / `Kepler` ML 予測器（非決定性・学習基盤コスト）、全面 e-graph/`egglog` 置換。
- **再導入禁止（[74-lambir.md](ir/74-lambir.md) 付録 B.4）**: `POLAR`、`Parachute`、`SplitJoin`、`NullAwareHyperjoin`、`AdaptiveMemo`、`SkylineAntiJoin`。

### 4.5 Phase 0〜7 LOC イメージ & リスク管理

| Phase | 主な削減（悪い LOC） | 主な追加（良い LOC） | 正味イメージ | 最大リスクと対策 |
| --- | --- | --- | --- | --- |
| 0 | `planning_heuristics` (-2.2K), 破損 `apply_*`/`group_join` (-0.6K), 残骸 (-0.3K) | バグ修正・再現テスト | 純減 (-2.5K 前後) | 既存テストの誤期待値（`IndexOnlyScan` 差戻し原因特定） |
| 1 | 装飾 `EXPLAIN`, `TINYLAMB_GROUPED_ROUTE` | JSON `EXPLAIN`, Oracle-CE, 配線 | +1〜2K | 標準 TPC-H 化で見かけスコア一時悪化（`tpch_legacy` 併記） |
| 2 | 旧 `TLSTMETA`/`TLNORMS2`, `DmlFreshnessTracker` | `table/stats/` v7, サンプル, 統一 `CostModel`, 非同期 Auto-ANALYZE | +4〜6K | 統計非互換（テスト DB 再生成）、Auto-ANALYZE MVCC 可視性 |
| 3 | 重複式/論理/物理ルール, `ProbeTag`, `ForEachOp`, `zigzag_join` | `ColumnId`, `plan/normalize/`, 不変 Memo, 順序 FSM, タスクスタック | +4〜7K | `ColumnId` 横断移行 → `VerifyLogicalPlan`＋段階アダプタ |
| 4 | `grouped_pipeline_lowering`, `sql_normalizer`/`join_reduction` 重複 (-5〜7K) | Hash `Mark`/`Single`, `RightSemi`/`Anti`, 真 `Bitmap`/`SkipScan`, 束集約, `MERGE` OOC | -1〜+3K | 二重経路長期化 → 構文切替と同時に旧経路削除 |
| 5 | `TryDecorrelate`, `DecorrelateSumOne`, 旧 `EnumerateHypergraphPairs` (-1.5K) | `DPhyp+CD-C+LinDP`, NK 非相関化, 物理 `GroupJoin`, CTE DAG, Window | +5〜8K | 非相関化 3VL/Count Bug → `sql_oracle_fuzzer`＋Lean 仮定テスト |
| 6 | 旧 `SublimeSketch` | 拡張統計, CS2, Theta/xBound, `LpBound` LP, `FactorJoin`, `RPT+`, `Lookup&Expand` | +6〜10K | 計画時間増大 → 予算上限・`prepare_ms` ゲート・単独 A/B |
| 7 | `TimedSelectReuse`, `distribution.cpp` 独自 Memo | PSP キャッシュ, L1a/Feedback, 分散単一 Memo | +2〜4K | フィードバック非決定性 → `LayoutGeneration` 固定＋`EXPLAIN` 可視化 |
