# outer_to_anti_join_through_inner_join

- 状態: draft / 執筆基準: `phase3-complete` 以降 (2026-12-14)
- 定義位置: `plan/cascades_aggregate_rules.cpp` の `RegisterAggregateAndWindowRules()`（`plan/cascades.cpp` の `RuleSet::Default()` から登録、登録名 `"outer_to_anti_join_through_inner_join"`）

## 概要

`outer_to_anti_join_through_inner_join` は、`Selection(Join(LeftOuterJoin(A, B, pB), C, pC), b_col IS NULL AND resAC)` のように「左外部結合の直後に内部結合が挟まり、その上で右表 `B` の非 NULL 列に対する `IS NULL` 判定（非マッチ行の抽出）を行う」パターンを、`Selection(AntiJoin(Join(A, C, pC), B, pB), resAC)` へ書き換える論理変換 Rule です。

左外部結合 `A ⟕ B` を実体化してから `b_col IS NULL` でフィルタして `C` と結合するのではなく、先に `A ⋈ C` を行って `B` に対するアンチ結合へ落とすことで、中間サイズと結合コストを大きく削減します（TPC-DS Q78 の `sales LEFT JOIN returns JOIN date_dim WHERE r_key IS NULL` 等）。

## 変換前後の関係

```mermaid
graph TD
  subgraph before["変換前: LOJ の上に InnerJoin と b_col IS NULL"]
    S0["Selection: b.id IS NULL AND resAC"] --> JC0["Join (C, pC)"]
    JC0 --> LOJ0["LeftOuterJoin (pB)"]
    JC0 --> C0["Group C"]
    LOJ0 --> A0["Group A"]
    LOJ0 --> B0["Group B"]
  end
  subgraph after["変換後: 先に InnerJoin(A, C) し B と AntiJoin"]
    S1["Selection: resAC (空なら不要)"] --> AJ1["AntiJoin (pB)"]
    AJ1 --> JAC1["Join (A, C, pC)"]
    AJ1 --> B1["Group B"]
    JAC1 --> A1["Group A"]
    JAC1 --> C1["Group C"]
  end
```

## 適用条件

パターンは `Selection(Any("input"))`、`target` は `LogicalOperator::kSelection` です。主なガード条件は次のとおりです（`plan/cascades_aggregate_rules.cpp`）。

1. **射影契約の保護**: ルートの `output_schema` が位置依存の左外部結合右列を保持したままであることを防ぐため、`expression.output_schema.ColumnCount() > 0 && expression.target_list.empty()` のときは発火しません。
2. **ループ防止**: 入力グループの `tag` が `"outer_to_anti_base:"` / `"outer_to_anti_base_thru:"` で始まらないこと。
3. **入れ子形状**: 入力が 2 子の `kJoin` であり、いずれか片側 `ojoin_id` に左外部結合 `kOuterJoin`（`join_type == 0`、`children.size() == 2`）が含まれること（左右両方向を試行）。
4. **中間内部結合述語 `pC` の局所性**: `join_c.predicate` が存在する場合、`ContainsAggregate`・`TreeContainsWindowCall` が偽かつ `SafeToReduceEvaluationCount` が真であり、参照列がすべて `A ∪ C` に属し `B` を参照しないこと。
5. **`b_col IS NULL` かつマッチ時非 NULL の証明**: `sel_predicate` の各連言が「`B` の列に対する `IS NULL` で、マッチ時には必ず非 NULL であることが証明されたもの（`null_checks >= 1`）」または「`A ∪ C` のみを読む安全な残留述語 `ac_residuals`」に分割できること。マッチ時の非 NULL 性は以下のいずれかで証明します。
   - `b_group.logical_properties.IsNotNull(col.ToString())`
   - `b_group.relations.size() == 1 && ColumnIsDeclaredNonNull(memo, col.schema, col)`
   - `ojoin.predicate` 上で `ExpressionRejectsNullsWhere` が成り立つ（結合条件自体が `B` の該当列の `NULL` を拒絶している）

```cpp
                      const bool not_null_in_match =
                          b_group.logical_properties.IsNotNull(
                              col.ToString()) ||
                          (b_group.relations.size() == 1 &&
                           ColumnIsDeclaredNonNull(memo, col.schema, col)) ||
                          (ojoin.predicate && *ojoin.predicate &&
                           ExpressionRejectsNullsWhere(
                               *ojoin.predicate,
                               [&](const ColumnName& c) {
                                 return c.schema == col.schema &&
                                        c.name == col.name;
                               },
                               /*bare_column_rejects_null=*/false));
```

## 意味論的根拠と NULL 排除条件

Lean 証明 `lean/TinylambOpt/UnionAndJoinRewrites.lean` の `outer_join_intervening_inner_to_antijoin_sound` に基づきます。

- **中間 `Join(pC)` との可換性**: `pC` と残留述語 `resAC` がともに `B` の列を参照しないため、`(A ⟕_{pB} B) ⋈_{pC} C` の各行のうち `b_col IS NULL` を満たすのは、`pC` を満たす `(a, c)` ペアであって、かつ `A` の行 `a` に一致する `B` の行が 1 件も存在しない場合に限られます（マッチ時非 NULL 証明により、一致する `B` の行から `b_col = NULL` が出て `b_col IS NULL` を通る可能性を排除できます）。
- もし `pC` や残留述語に例外送出可能な式（`!SafeToReduceEvaluationCount`）や `B` への参照が含まれていると、結合順序の入替によって評価順や結果集合が変わるため安全に拒否します。

## 実装の詳細

派生グループ `ac_join_group`（タグ `"anti_thru_inner_ac:"`）へ `LogicalExpression{kJoin, {a_id, c_id}, join_c.predicate}` を登録します。

- `ac_residuals` が空の場合は、親グループ `group` に直接 `kAntiJoin({ac_join_group, b_id}, ojoin.predicate)` を追加します。
- `ac_residuals` が残る場合は、派生グループ（タグ `"outer_to_anti_base_thru:"`）へ `kAntiJoin` を追加し、親グループへ `kSelection(anti_group, CombineConjuncts(ac_residuals))` を追加します。

## 最適化効果

- 左外部結合の右テーブル全体を大きく結合し直す前に `A` と選択的な次元テーブル `C` を先に内部結合して絞り込み、さらにハッシュ型の `AntiHashJoin` やセミ/アンチ結合向け探索（`anti_merge_join` 等）を適用できるようになります。

## 関連 Rule との相互作用

- `outer_to_anti_join`: 中間に内部結合が挟まらない `Selection(LeftOuterJoin(A, B), b_col IS NULL)` の基本ケースを担当します。
- `anti_hash_join` / `join_enumeration`: 生成された `AntiJoin` や内側の `Join(A, C)` に対して半結合リダクション（`SemiReductionIsProfitable`）や結合順序探索が連鎖します。

## 検証テスト

- `plan/cascades_test_part4.cpp`:
  - `CascadesTest.TpcdsOuterToAntiThroughInnerAndSelfJoinWindowAndEagerDistinct`: `Selection(Join(LeftOuterJoin(A, B), C), b.id IS NULL)` から `b` を右側とする `kAntiJoin` が導出されることを検証。
