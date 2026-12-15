# disjoint_union_group_by_bypass

- 状態: draft / 執筆基準: `phase3-complete` 以降 (2026-12-14)
- 定義位置: `plan/cascades_aggregate_rules.cpp` の `RegisterAggregateAndWindowRules()`（`plan/cascades.cpp` の `RuleSet::Default()` から登録、登録名 `"disjoint_union_group_by_bypass"`）

## 概要

`disjoint_union_group_by_bypass` は、`GROUP BY` 付き集約の入力が `UNION ALL` であり、いずれかの `GROUP BY` 列（列参照）がすべての分岐で互いに排他（pairwise distinct）かつ非 `NULL` の定数タグを出力しているとき、外側の再集約を行わずに集約・`HAVING` 全体を各 `UNION ALL` 分岐の直下へ直接押し込む論理変換 Rule です。

`aggregate_union_transpose` が各分岐で部分集約した後に親で再集約を要するのに対し、本 Rule はタグの排他性により分岐間のグループ衝突が起きないことを証明できるため、`AVG` や `COUNT(DISTINCT ...)` や `HAVING` を含む任意の集約でも外側の再集約段を完全に省略できます。

## 変換前後の関係

```mermaid
graph TD
  subgraph before["変換前: UnionAll 全体を後から集約"]
    A0["Aggregation (GROUP BY ch, k; HAVING avg_v > 10)"] --> U0["UnionAll"]
    U0 --> B1["Branch 0 ('store', k, v)"]
    U0 --> B2["Branch 1 ('web', k, v)"]
  end
  subgraph after["変換後: 各分岐へ集約ごと押し込み (再集約なし)"]
    U1["UnionAll"] --> A1["Aggregation Branch 0"]
    U1 --> A2["Aggregation Branch 1"]
    A1 --> B1b["Branch 0"]
    A2 --> B2b["Branch 1"]
  end
```

## 適用条件

パターンは `Aggregation(Any("input"))`、`target` は `LogicalOperator::kAggregation` です。主なガード条件は次のとおりです（`plan/cascades_aggregate_rules.cpp`）。

1. **グループ化キーの存在**: `expression.grouping_sets` が空でなく、`kColumnValue` の `GROUP BY` キーを 1 つ以上持つこと（スカラ集約は対象外）。
2. **無限循環の抑止**: 入力グループの `tag` が `"union_all_pushed_aggs:"` または `"disjoint_union_agg_branch_"` で始まらないこと。
3. **`UNION ALL`（2 分岐以上）と列写像の確定**: 入力グループに `kUnionAll`（子 2 個以上）が存在し、全分岐から出力列式リストを取得できて `group_key_cols` の各列名が `UnionAll` の出力スキーマ内で一意に対応付くこと。
4. **排他かつ非 `NULL` な定数タグの存在**: いずれかの `GROUP BY` 列位置 `*pos` において、すべての分岐の出力式が `ParameterSlot` を含まない定数リテラルであり、値が非 `NULL`、バイナリ照合順序（`val.Collation() == 0`）、同じ型（`kVarChar` / `kInt64` / `kDate` のいずれか）、かつ全分岐間で互いに異なること（`tags[a] == tags[b]` でないこと）。
5. **式の安全リマップ**: 親側の `grouping_sets`、`target_list`、`predicate`（`HAVING`）内の列参照を各分岐の式 `bt[*pos].expression` へリマップした際、すべて `SafeToReduceEvaluationCount` を満たすこと（集約エイリアス参照は許容）。

```cpp
              const Value& val = item.expression->AsConstantValue().GetValue();
              if (val.IsNull() || val.Collation() != 0 ||
                  (val.type != ValueType::kVarChar &&
                   val.type != ValueType::kInt64 &&
                   val.type != ValueType::kDate) ||
                  (!tags.empty() && val.type != tags.front().type)) {
                all_const = false;
                break;
              }
```

## 意味論的根拠と反例（`NULL` タグ衝突）

Lean 証明 `lean/TinylambOpt/UnionAndJoinRewrites.lean` の `disjoint_union_group_by_bypass_sound` および `agg_union_null_tag_collision_bug` に基づきます。

- **なぜ `NULL` 定数タグを禁止するか**: `GROUP BY` において `NULL` 同士は同じグループにまとめられます。2 つの分岐がともに定数 `NULL`（または一方が `NULL` を出しうる式）でタグ付けされると、本来は両分岐の行が同じ `NULL` グループへ合算されるべきところ、分岐ごとに独立に集約されて重複グループが出力されてしまいます。
- **なぜ非バイナリ collation や異型混在を禁止するか**: 照合順序 `und:ci` の `'A'` と `'a'` や異なる数値型同士では、値の同値性判定とグループ統合条件が分岐側の定数比較と食い違う恐れがあるため除外します。

## 実装の詳細

`has_disjoint_tag` が真になった後、親の `LogicalExpression` を複製し、分岐 `i` ごとに `grouping_sets`・`target_list`・`predicate` を `remap_expr` で分岐ローカル式へ書き換えます。

```cpp
            const GroupId branch_agg = memo.EnsureDerivedGroup(
                branch_rels, "disjoint_union_agg_branch_" + std::to_string(i) +
                                 ":" + std::to_string(branch_id) + ":" + fp);
            if (branch_agg == branch_id || branch_agg == group) {
              break;
            }
            InheritBranchLocal(memo, branch_agg, group);
            branch_expr.children = {branch_id};
            memo.AddExpression(branch_agg, std::move(branch_expr));
            pushed_aggs.push_back(branch_agg);
```

全分岐について有効な派生グループが作れたら、親グループへ `LogicalOperator::kUnionAll`（子に `pushed_aggs` を持ち、親の `target_list` / `output_schema` を維持）を追加します。

## 最適化効果

- 中間の大規模 `UNION ALL` マテリアライズや全分岐横断のハッシュ集約・ソート集約を不要にし、分岐単位の小さなハッシュ表やスキャン融合・インデックス順集約を有効化します。
- 分岐間で `AVG` / `COUNT(DISTINCT)` のような非代数的な集約であっても、再集約なしに並列・パイプライン実行できます。

## 関連 Rule との相互作用

- `aggregate_union_transpose`: 非排他な一般の `UNION ALL` に対する部分集約・再集約ルールです。タグが排他でない場合はこちらが使われます。
- `push_selection_through_aggregation` / `push_extended_selection_through_aggregation`: 各分岐に押し込まれた `Aggregation` の下に分岐別のフィルタが存在する場合、さらに走査へ押し込めます。

## 検証テスト

- `plan/cascades_test_part4.cpp`:
  - `CascadesTest.TpcdsDisjointUnionGroupByBypassAndNullTagGuard`: `'store'` / `'web'` の排他タグを持つ `Aggregation(UnionAll)` で外側の再集約が消え `kUnionAll` が生成されること、および `NULL` タグ（`agg_union_null_tag_collision_bug`）ではバイパスが抑止されることを検証。
