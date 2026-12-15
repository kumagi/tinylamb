# setop_to_existence_join

- 状態: draft / 執筆基準: `phase3-complete` 以降 (2026-12-14)
- 定義位置: `plan/cascades.cpp` の `RuleSet::Default()`（登録名 `"setop_to_existence_join"`、変換は `BuildEqualityOnAllColumns` / `UnionRelations` に委譲）

> 注: 従来の [intersect_to_semijoin](intersect_to_semijoin.md) と [except_to_antijoin](except_to_antijoin.md) は本 Rule に統合されました。

## 概要

`setop_to_existence_join` は、集合積 `Intersect(L, R)` および集合差 `Except(L, R)` を、全出力列の NULL 同値等式（`BinaryOperation::kIsNotDistinctFrom`）を用いた存在結合 `Distinct(SemiJoin(L, R, eq))` または否定存在結合 `Distinct(AntiJoin(L, R, eq))` へ変換する論理変換 Rule です。

集合演算のままでは入力の結合順序やハッシュ半結合・ハッシュアンチ結合などの物理演算子を選択できません。存在結合と `Distinct` の組へ分解することで、通常の結合実装 Rule（`semi_hash_join`・`anti_hash_join` 等）や下流の結合・集約プッシュダウンの対象に取り込みます。

## 変換前後の関係

左入力の重複度を `Distinct` で除去するため、半結合・アンチ結合は派生グループ `join_group` に生成し、親グループへ `kDistinct` を重ねます。

```mermaid
graph TD
  subgraph before_int["変換前: Intersect(L, R)"]
    I1["kIntersect"] --> IL["Group L"]
    I1 --> IR["Group R"]
  end
  subgraph after_int["変換後: Distinct(SemiJoin)"]
    DI["kDistinct"] --> SJ["kSemiJoin (全列 IS NOT DISTINCT FROM)"]
    SJ --> IL2["Group L"]
    SJ --> IR2["Group R"]
  end
  subgraph before_exc["変換前: Except(L, R)"]
    E1["kExcept"] --> EL["Group L"]
    E1 --> ER["Group R"]
  end
  subgraph after_exc["変換後: Distinct(AntiJoin)"]
    DE["kDistinct"] --> AJ["kAntiJoin (全列 IS NOT DISTINCT FROM)"]
    AJ --> EL2["Group L"]
    AJ --> ER2["Group R"]
  end
```

## 適用条件

対象演算子ヒント `{LogicalOperator::kIntersect, LogicalOperator::kExcept}` により、`kIntersectAll` / `kExceptAll` は対象外です。

```cpp
          const bool intersect =
              expression.operation == LogicalOperator::kIntersect;
          if ((!intersect &&
               expression.operation != LogicalOperator::kExcept) ||
              expression.children.size() != 2) {
            return;
          }
          std::vector<std::string> intersection;
          std::ranges::set_intersection(left_group.relations,
                                        right_group.relations,
                                        std::back_inserter(intersection));
          if (!intersection.empty() ||
              UnionRelations(left_group.relations, right_group.relations) !=
                  memo.Get(group).relations) {
            return;
          }
          const Expression equality_predicate =
              BuildEqualityOnAllColumns(memo, expression, left, right);
```

1. **DISTINCT 集合演算の 2 項形式**: `kIntersect` または `kExcept` で子グループが 2 つであること（多重集合の `ALL` 変種には適用しません）。
2. **左右のリレーション集合が互いに素かつ網羅的**: 左右の `relations` の積集合が空で、和集合が親グループの `relations` と一致すること（自己表名の衝突で曖昧な列参照を作らないため）。
3. **全列等値述語の構築成功**: `BuildEqualityOnAllColumns` が左右全出力列に対して `kIsNotDistinctFrom` 連言を構築できること（対象外となる NaN 含有可能性がある `DOUBLE` 列等を含む場合は `nullptr` を返し、通常の集合演算実装へ委ねます）。
4. **循環グループ生成の抑止**: `EnsureDerivedGroup` のタグは演算種別・子 ID 群・`TargetListFingerprint`・述語から一意化し、`join_group == group || join_group == left || join_group == right` を拒絶します。

## 意味論的根拠と三値論理・重複度保存

1. **NULL の同値性（`IS NOT DISTINCT FROM`）**: SQL の `INTERSECT` / `EXCEPT` は `NULL` 同士を「同一キー」とみなします。通常の `=` は `NULL = NULL` が `UNKNOWN` になるため、`EXCEPT` で右側に `NULL` があっても左側の `NULL` 行が残ってしまうバグや、`INTERSECT` で `NULL` 行が消えるバグが生じます（`lean/TinylambOpt/SetJoinAndScalarRewrites.lean` の `repaired_intersect_to_semijoin_sound` / `repaired_except_to_antijoin_sound` / `cpp_intersect_except_nan_isNotDistinctFrom_bug`）。`BuildEqualityOnAllColumns` が `BinaryOperation::kIsNotDistinctFrom` を生成することでこの意味論を保存します。
2. **左入力の重複排除（D6 規律）**: `SemiJoin` と `AntiJoin` はいずれも左入力の重複度をそのまま通しますが、`INTERSECT` / `EXCEPT` は出力を重複排除します。そのため親グループへ `LogicalOperator::kDistinct` を明示的に被せます。

## 実装の詳細

`plan/cascades.cpp` の `RuleSet::Default()` 内に登録されています。

```cpp
          const std::string tag =
              (intersect ? "intersect-semi:" : "except-anti:") +
              ChildGroupIdsFingerprint(expression.children) +
              TargetListFingerprint(expression.target_list) + ":" +
              (expression.predicate && *expression.predicate
                   ? (*expression.predicate)->ToString()
                   : std::string("null"));
          const GroupId join_group =
              memo.EnsureDerivedGroup(memo.Get(group).relations, tag);
          if (join_group == group || join_group == left ||
              join_group == right) {
            return;
          }
          memo.AddExpression(
              join_group,
              LogicalExpression{.operation = intersect
                                                 ? LogicalOperator::kSemiJoin
                                                 : LogicalOperator::kAntiJoin,
                                .children = {left, right},
                                .predicate = equality_predicate,
                                .target_list = expression.target_list,
                                .output_schema = expression.output_schema});
          memo.AddExpression(
              group, LogicalExpression{.operation = LogicalOperator::kDistinct,
                                       .children = {join_group}});
```

派生グループのタグに子 ID・出力列・述語を含めることで、同一リレーション集合上で異なる投影や述語を持つ別の集合演算が Memo グループを誤共有することを防いでいます。

## 最適化効果

- 大きな右テーブルに対する全列ハッシュ構築やソートベースの集合演算に代えて、コストベースで `SemiHashJoin` / `AntiHashJoin` や `SemiMergeJoin` / `AntiMergeJoin` を選択できます。
- 下流の `semi_join_commutativity` や `semi_reduction_pushdown_*` 等の論理変換とも連鎖可能になります。

## 関連 Rule との相互作用

- `intersect` / `except` 物理実装 Rule: `BuildEqualityOnAllColumns` が `nullptr` を返した場合（`DOUBLE` 列など）はこちらの物理演算子が選ばれ、フォールバックとして機能します。
- `distinct_and_group_by_interchange`: 親グループに生成された `Distinct(SemiJoin/AntiJoin)` を `Aggregation` 表現へさらに変換できます。
- [intersect_to_semijoin](intersect_to_semijoin.md) / [except_to_antijoin](except_to_antijoin.md): 統合前の個別 Rule 解説です。

## 検証テスト

- `plan/cascades_test_part4.cpp`:
  - `CascadesTest.SetOperationRuleOnlyTargetsDistinctVariants`: `setop_to_existence_join` が `kIntersect` / `kExcept` にのみ適用可能で、`kIntersectAll` / `kExceptAll` を対象外とすることを検証。
