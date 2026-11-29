# aggregate_union_transpose

- 状態: draft / 執筆基準リビジョン: `3880673` (2026-09-12)
- 定義位置: `plan/cascades_predicate_rules.cpp` の `RegisterPredicateAndJoinRules()`（`plan/cascades.cpp` の `RuleSet::Default()` から登録）（登録名: `"aggregate_union_transpose"`）

## 概要

`aggregate_union_transpose` は、`Aggregation(UnionAll(B1, B2, ...))` を 2 段階の集約へ変換する論理探索 Rule です。各入力枝で部分集約を行い、その結果を `UnionAll` で連結してから最終集約を行います。変換後の形は `Aggregation(UnionAll(Aggregation(B1), Aggregation(B2), ...))` です。

代数学的に分配可能（distributive）な集約関数（`SUM`, `COUNT`, `MIN`, `MAX`）を対象とし、`COUNT` の再集約を `SUM` へと適切に読み替えることで、各枝におけるデータ圧縮とパイプラインの局所化を図ります。

## 変換前後の関係

```mermaid
graph TD
  subgraph before["変換前: 単一の集約が UnionAll を包む"]
    A1["Aggregation<br/>target = {SUM(val), COUNT(cnt)}"] --> U1["UnionAll"]
    U1 --> B1["枝 1 (t1)"]
    U1 --> B2["枝 2 (t2)"]
  end
  subgraph after["変換後: 枝ごとの部分集約 + 最終再集約"]
    A2["Aggregation（最終集約）<br/>SUM(SUM), SUM(COUNT)"] --> U2["UnionAll"]
    U2 --> A3["Aggregation（枝 1 部分集約）<br/>元の target のまま"]
    U2 --> A4["Aggregation（枝 2 部分集約）<br/>元の target のまま"]
    A3 --> B3["枝 1"]
    A4 --> B4["枝 2"]
  end
```

## 適用条件

パターンは `Aggregation(Any("input"))`、ターゲットヒントは `LogicalOperator::kAggregation` です。以下の条件をすべて満たす場合にのみ発火します。

1. 集約ノードが子を 1 つ持ち、入力 Group が自分自身でなく、さらに入力 Group のタグが `union_all_pushed_aggs:` で始まらないこと。最後の条件が fixpoint 防止で、既に分配済みの Group に再適用して無限に派生 Group を増やすのを止めます。

   ```cpp
   if (memo.Get(input_id).tag.starts_with("union_all_pushed_aggs:")) {
     return;
   }
   ```

2. 入力 Group 内の対象式が空でない子リストを持つ `kUnionAll` であること。
3. `grouping_sets` の各要素が null でなく `kColumnValue` であること。部分集約のグループキーとしてそのまま使うためです。
4. **ターゲット項目の検証**（現行のガードは集約種別だけではありません）:

   ```cpp
   if (target.name.empty() ||
       !seen_agg_names.insert(target.name).second ||
       agg.Distinct() || agg.NeedsGroupContext() ||
       agg.HasWhereFilter() || !agg.InnerGroupBy().empty()) {
     distributable = false;
     break;
   }
   if (agg.GetType() != AggregationType::kSum &&
       agg.GetType() != AggregationType::kCount &&
       agg.GetType() != AggregationType::kMin &&
       agg.GetType() != AggregationType::kMax) {
     distributable = false;
     break;
   }
   ```

   - expression が null の項目は拒否します。
   - 集約ターゲットは、名前が非空かつ `seen_agg_names` で重複していないこと（同名ターゲットの衝突拒否）、`Distinct()` / `NeedsGroupContext()` / `HasWhereFilter()` が偽で `InnerGroupBy()` が空であること、さらに種別が `SUM`, `COUNT`, `MIN`, `MAX` のいずれかであること。
   - 非集約ターゲットは `ContainsAggregate(target.expression)` が偽（複合集約 `SUM(x) + 1` は UNION ALL 上で分配律が成り立たないため拒否）で、参照列が grouping_sets のキーだけであること。
   - 集約ターゲットが 1 つ以上あること（`has_agg`）。

5. **全枝への適用完全性**:
   各枝に対する部分集約 Group の生成を試み、すべての枝に対して部分集約 Group が正常に作成できた場合（`pushed_aggs.size() == union_expr.children.size()`）に限り処理を続行します。
6. 生成される派生 Group が既存の Group と衝突しないこと（循環抑止）。

## 意味論的根拠と多重度・代数的再集約

集約を結合前に分配できるのは、部分結果の再集約（re-aggregation）によって全体の集約値が恒等的に復元できる代数的性質を満たす関数に限定されます。

- **`SUM`, `MIN`, `MAX`**: $\sum (A \cup B) = \sum A + \sum B$, $\min (A \cup B) = \min(\min A, \min B)$ が厳密に成立します。
- **`COUNT`**: 部分集合に対する `COUNT` の結果を再集約する際、最終段では件数を加算する必要があるため、関数種別を `COUNT` から `SUM` へと置換（読み替え）しなければなりません。
- **`DISTINCT` の排除**: `COUNT(DISTINCT x)` は分配できません。同じ値が複数の枝にある場合、枝ごとに重複を除いてから件数を合計すると、全体で数える場合より大きな値になります。
- **全枝適用の必須性**: 一部の枝のみに部分集約を配置すると、未集約の行と集約済みのサマリ行が `UnionAll` に混在し、最終集約のセマンティクスが成立しなくなります。

## 実装の詳細

枝ごとの部分集約ノードは、元のターゲットリスト、出力スキーマ、`partition_by`、`grouping_sets` をそのまま保持して構築されます。

```cpp
memo.AddExpression(
    branch_agg, LogicalExpression{
                    .operation = LogicalOperator::kAggregation,
                    .children = {branch_id},
                    .target_list = expression.target_list,
                    .output_schema = expression.output_schema,
                    .partition_by = expression.partition_by,
                    .grouping_sets = expression.grouping_sets});
```

最終集約ノードでは、`COUNT` 集約を部分結果列に対する `SUM` 集約へと変換します。

```cpp
if (agg.GetType() == AggregationType::kCount) {
  final_targets.emplace_back(
      target.name,
      AggregateExpressionExp(
          AggregationType::kSum,
          ColumnValueExp(ColumnName(target.name))));
```

その他の分配可能関数（`SUM`, `MIN`, `MAX`）は同一の集約種別のまま、引数を部分集約の出力属性名へと差し替えます。

## 最適化効果

`UnionAll` に流入する前に各枝のタプル数がグループ数まで圧縮されるため、`UnionAll` の転送行数および最終集約のバッファリング負荷が大幅に軽減されます。

特に各枝が異なるストレージパーティションやテーブルを走査する場合、スキャン直後の並列部分集約が可能となり、クエリ全体の実行レイテンシが短縮できます。

## 関連 Rule との相互作用

- `union_all_merge`: 入力に隣接する `UnionAll` を平坦化し、各枝へ部分集約を配置できる形を整えます。
- `or_to_union`: OR 条件の選択から `UnionAll` を含む論理代替が生じた場合、その上位に集約があれば本 Rule の適用候補になります。分配後は各枝の集約がそれぞれの入力をまとめます。
- `eager_aggregation_over_join`: Join を含む入力に対する集約押し下げの候補です。本 Rule は入力が `UnionAll` のときに枝ごとへ分配し、Join 入力を扱う相手 Rule とは対象形が異なります。

## 検証テスト

- `plan/cascades_test_part2.cpp` の `CascadesTest.AggregateUnionTranspose`: `SUM` および `COUNT` を含む集約式が `UnionAll` の各枝へと正しく分配され、最終集約の `COUNT` が `SUM` に変換された等価式が生成されることの検証。
