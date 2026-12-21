# `aggregation`

- 状態: draft   /   執筆基準リビジョン: `9ce7837` (2026-09-25)
- 定義位置: `plan/implementation_rules.cpp` の `DefaultImplementationRules()` 内の
  登録 `"aggregation"`（パターン: `cascades::dsl::Aggregation()`）

## 概要

論理式 `kAggregation`（集約演算）を、2 種類の物理実行プラン候補 — `HashAggregatePlan`、`StreamAggregatePlan` — の代替候補（`PlanAlternative`）へと変換する Rule です（旧 `SortAggregatePlan` / `AggregationStrategy::kSort` は撤去済みで、未整列入力への順序要求は Cascades の `Sort` enforcer が担います）。

2 つの候補は**同じ GROUP BY ペイロード**（`AggregatePayload`: グループキー、集約ターゲットリスト、HAVING、推定グループ数、メモリ契約）を受け取ります。違うのはアルゴリズムと、それが**約束できる出力順序**だけです:

- `HashAggregatePlan` — グループキー上のハッシュ表 1 個。任意の入力順序で動き、順序は**一切約束しない**。
- `StreamAggregatePlan` — group を 1 個だけ保持し、ハッシュ表もソートも使わない。**入力が既にグループキー順であること**が正しさの前提なので、その順序を供給する子（またはキーなしのスカラー集約）にだけ提示する。

## 変換前後の関係

```mermaid
graph TD
  subgraph before["変換前: 論理式 kAggregation"]
    A["kAggregation<br/>grouping_sets = [dept_id, rep]<br/>target_list = COUNT(*), SUM(amount), ...<br/>predicate = HAVING（任意）"] --> C["子 Group"]
  end
  subgraph after["変換後: 最大 2 つの物理代替（コスト比較で選択）"]
    H["HashAggregatePlan<br/>local_cost = rows + spill<br/>順序の約束: なし"] --> C1["子 Group"]
    T["StreamAggregatePlan<br/>local_cost = rows*0.8<br/>順序の約束: 入力順序の契約"] --> C3["子 Group"]
  end
```

生成される 2 つの物理ノードはいずれも `plan/aggregation_plan.hpp` の `AggregationPlan` を基底とし、実行アルゴリズムを `AggregationStrategy`（`kHash`, `kStream`）と plan 型で名分け、`PipelineLowering` 経由で `OocGroupAggSink`（および順序が必要な場合の `Sort`）へ低下します。

## 適用条件

パターンは `Aggregation()`（単一の子ノード）であり、ラムダ式内部で以下の 3 つの guard 条件を検査します。

1. **行位置要求の不在**:
   ```cpp
   // Aggregated output carries no row positions.
   if (children.size() != 1 || required.require_row_position) {
     return std::vector<PlanAlternative>{};
   }
   ```
   集約演算は複数行を単一の集約値へと不可逆的に集約するため、親ノードから行位置要求が伝播している場合は物理プランを生成しません。

2. **集約または grouping-only DISTINCT**:
   集約なしの場合、全 grouping key と射影列が一致し、HAVING がなければ
   Projection + DISTINCT として実装します。それ以外は辞退します。
   ```cpp
   const bool has_aggregate =
       std::ranges::any_of(logical.target_list, [](const auto& item) {
         return ContainsAggregateExpression(item.expression);
       });
   ```

3. **StreamAgg 用の入力順序契約**（下の「StreamAgg の順序契約」節）:
   ```cpp
   if (grouping_keys.empty() || ChildDeliversGroupKeyOrder(children[0], grouping_keys)) {
     agg_alternatives.push_back(...StreamAggregatePlan...);
   }
   ```

## 意味論的根拠と物理実行の契約

### group キーの取り込み

グループキーは論理式の `grouping_sets`（空なら `partition_by`）から取り込まれ、`AggregatePayload::group_keys` に入ります。キー名にはキー式のカラム名をそのまま使うので、キーを参照する上の射影が「指定した名前」で解決されます。出力行の形は **[group key..., aggregate...]** で、2 つの候補すべてが同じ形を報告します（`AggregationPlan::GenerateSchema`）。

`LogicalProperties` は `kAggregation` の `grouping_sets` を候補キーとして扱い、キーが空のときだけ `max_1_row` を立てます。物理層もそれに従い、`EnforcesDistinct()` は常に true です（1 group につき 1 行で、グループキーは構築上ユニーク）。

### HAVING

ノード自身の `predicate` は group 出力に対する `AggregatePayload::having` として直接評価できます。ただし現行 SQL の HAVING は grouped finish 経路を使い、この Memo payload は生成しません。存在しない生成経路を前提とした変換登録は撤去済みです。

## StreamAgg の順序契約

`StreamAggregate` は「現在開いている group に，属する行が連続して届く」ことを前提にします。この前提が崩れると、正しく畳めるのは最後の group だけで、それ以前の group は複数回出力される（あるいは group 間の順序が崩れる）。したがって **入力が group キーを昇順・NULLS FIRST で到着済みであることが正しさの条件**であり、Rule はそれを 2 段で守ります。

1. **提示条件**: `ChildDeliversGroupKeyOrder(children[0], grouping_keys)` が true（キーが昇順・NULLS FIRST で供給される）のときだけ第二代替を追加する。順序を満たさない子に stream 候補を出さない。
2. **実行時の自己検証**: `StreamAggregateExecutor::Options::require_ordered_input`（factory が設定）が、直前の行のキーとの辞書順比較で順序を検証する。key 位置のいずれかが後退したら `kInvalidArgument`（`"StreamAggregate input is not ordered by the group keys (key N)"`）を返す。null は `SortKeyOrder`（NULLS FIRST）によって「どの値より前」として扱われるので、NULL が後ろに回ってきた場合もここで捕まえる。

キーが 0 個（スカラー集約）のときは group が 1 個で、任意の入力順序が group-key 順そのものなので、stream 候補は常に提示される。`StreamAggregatePlan::RequiresOrderedInput()` がこの区別を報告します。

## 実装の詳細

候補のコストは「そのアルゴリズムが何をするか」を表します:

```cpp
// HashAgg: 1 パス。ただし推定グループ数が group capacity を超えるなら
// key hash で partition へ spill して partition 単位で再集計するので、
// コストにその spill が加わる。
const double hash_cost =
    rows + cascades::EstimateMemorySpillCost(
               cascades::OperatorCostKind::kHashJoin, output_rows,
               AggregateMemoryBudget());

// StreamAgg: 1 パス（順序は契約で供給済みなので、ソートもテーブルも不要）。
.local_cost = rows * 0.8
```

`AggregateMemoryBudget()` は optimizer の `MemoryBudget` を plan の `AggregateMemoryPolicy`（`memory_budget_bytes` と `kAggregateEstimatedRowBytes`）の単位に翻訳したものです。

`PlanAlternative::estimated_rows` は常に**推定グループ数**です。キーが空なら 1.0、空でなければ `EstimateDistinctRows(children[0].plan, grouping_keys)`（テーブル統計の distinct 数を使います）。親ノード（結合や LIMIT）はこの group 数に対してコストを見積もることができます。

## 最適化効果

- 未整列入力の GROUP BY では `HashAggregatePlan` が提示され、推定 group 数が `AggregateGroupCapacity()` を超えると `EstimateMemorySpillCost` による spill コストが加算されます。
- グループキー順の ORDER BY がある問い合わせでは、既整列入力上の `StreamAggregatePlan` は `IsOrderedBy` が group キー順を報告するため追加ソートを受けません。`HashAggregatePlan` は順序を約束しないので、探索の `Sort` enforcer が上にソートを足します。
- 出力行数は group 数として伝播するので、集計結果を使う上流の cardinality 推定が input 行数ではなく group 数で評価される。

## 関連 Rule との相互作用

- `distinct_and_group_by_interchange`: 集約関数を持たないグループ化集約を生成しますが、前述の guard によって本 Rule による誤実装が防がれ、`distinct` / `sort_distinct` / `skip_scan_distinct` に委ねられます。
- `push_selection_through_aggregation` / `filter_aggregate_pushdown`: 集約の下位へと述語を押し込み、集約の入力行数を削減します。

- 実行器側の並列化: `HashAggregateExecutor` は `kParallelAggregationMinRows`（32768）を超える入力でワーカー数を引き上げます。ただし位置的に（position 参照だけで）読めないペイロード（式引数、FILTER、HAVING 修飾子、ORDER BY、末尾引数）では `worker_count` を 1 に戻します（推論はせず、逐次 build を保ちます）。ワーカー build は private な group table を union するので group capacity では上限にならず、逐次 build の partition spill とは別の「テーブルが収まらない」回答です（`Spilled()` と `PeakResidentGroups()` で区別できます）。
- 2 つの形のメモリ契約の差: `HashAggregatePlan` は `AggregateMemoryPolicy` の `RowCapacity()` と `SpillPartitionCount()` を持ち、`StreamAggregatePlan` は `RowCapacity() == 1`（現在開いている 1 group のみ）です。`executor/high_ir.cpp` は `AggregationStrategy::kStream` のときだけ `spec->ordered = true` を設定します。

## 検証テスト

- `plan/aggregate_shape_test.cpp`: `EveryShapeCarriesTheSamePayloadAndOutputShape`（2 候補が同じ payload と出力行の形を持つ）、`TheLegacyScalarPayloadKeepsItsHistoricalShape`（キーなし render/schema/1 行の互換）、`OnlyTheOrderedShapesPromiseAnOrder`（hash は順序を約束しない／stream は group-key 順）、`TheStreamShapesOrderIsACollatedOne`（`COLLATE` 付きキーの順序は case-insensitive）、`ThePolicyDefinesTheGroupCapacityOfEachShape`（予算→group capacity、既定値との一致）、`ExplainNamesTheShapeItsKeysAndItsMemoryContract`、`ExplainInfoCarriesTheRuleAndTheDeliveredOrdering`、`TheRuleOffersHashForUnorderedGroupedInput`、`TheStreamShapeNeedsAnOrderedInput`、`AGroupedNodeWithAHavingCarriesTheFilter`、`TheGroupedEstimateIsTheDistinctKeyCount`、`EveryAlternativeIsExactlyOneStrategy`（各候補はちょうど 1 つの final plan 型で、動的型・`Strategy()`・EXPLAIN 名が一致する）、`TheStrategyChoiceFollowsTheGroupTableMemoryContract`（group 数が capacity 内なら spill なし／超えると hash spill コストを加算）、`EachShapeEmitsItsOwnOperator`、`EachShapeEmitsItsOwnStrategySettings`、`AKeylessShapeKeepsTheHistoricalScalarOperators`、`OrderedGroupBySqlUsesSortEnforcerAndPreservesOrder`（未整列 `GROUP BY ... ORDER BY` の `NULL`・重複・`ASC`/`ASC NULLS LAST`/`DESC` 順序保存）。
- 旧 `executor/grouped_aggregate_test.cpp`（Wave 9a で廃止；現行パイプライン集約テストは `executor/detail/pipeline/pipeline_p3b_test_part2.cpp`）: 3 形の等価性、NULL/空/重複/複合キー、FILTER・DISTINCT・AVG、HAVING、子エラー、spill と file error、並列、SQL との差分（`GroupedAggregateSqlTest`）。2 つの group 形の分離そのものは `TheHashShapeKeepsAGroupTableTheSortShapeKeepsOneGroup`（状態）、`TheHashShapeDoesNotReorderItsInputTheSortShapeDoes`（順序）、`InterleavedKeysFoldIntoTheSameGroupsAsAdjacentOnes`（隣接しない同キー行を畳む）、`EachGroupedShapeSpillsOnItsOwnContractOnly` / `APartitionedHashBuildHoldsOnePartitionsGroups`（spill）、`OnlyTheHashShapeFoldsItsInputInParallel`（並列）、`TheEmptyInputReachesNeitherGroupedSpillPath`（空）、`TheSpillPathsKeepTheNullAndDuplicateContract` / `TheSortShapeFoldsNanAndSignedZeroKeysAcrossItsRuns`（NULL・重複・ties が spill を越えても同じ group になる）、`AFailingChildIsTheSameErrorOnBothGroupedAlgorithms`（子エラー）に固定。
- `plan/optimizer_test_part1.cpp` の `OptimizerTest.AggregateSelectBuildsAggregationPlan` 、`plan/plan_test.cpp` の `PlanTest.AggregatePhysicalStrategiesHaveDistinctPlanContracts`。

2026-10-02: 単一表の単純 GROUP BY も走査と同じ Memo に入り、通常要求と
キー順要求の両方の子を比較します。stream の局所コストは rows * 0.8、
HashAggregate の spill 推定には共通の EstimateDistinctRows を使います。
`CascadesRulesCoverageTest.GroupedSqlSelectsHashAndStreamAlternatives` は
SQL からの最終選択と実結果を検証します。
