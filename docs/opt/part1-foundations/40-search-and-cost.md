# 第40章 SearchEngine — 探索・コスト・枝刈り・縮退

- 状態: draft / 執筆基準リビジョン: `3880673` (2026-09-12)

`SearchEngine` は、`Explore` で論理 Rule を適用し、`OptimizeGroup` で
最小コストの物理計画を選びます。この章では `plan/cascades.cpp` の実装に
沿って、二つの処理と探索の打ち切り条件を説明します。

## 40-1. 探索エンジンの 2 段階処理

`SearchEngine::Optimize` は、以下の 2 段階で構成されます。

```mermaid
flowchart TB
  subgraph phase1["Explore — 論理的同値式の飽和（40-2 節）"]
    w["ワークリストを用いて論理規則を適用し、<br>Memo に等価な論理式を追加する"]
  end
  subgraph phase2["OptimizeGroup — 物理化とコスト選択（40-3 節）"]
    o["根グループから物理要求を伝播させ、<br>(Group, 要求) ごとに最小コストの実行計画を再帰決定する"]
  end
  phase1 --> phase2
```

第 1 段階の `Explore` が探索空間（等価式の候補群）を生成し、第 2 段階の `OptimizeGroup` がその中から具体的な物理実行計画を導出します。

## 40-2. 子の変化を親に伝える探索

2026-10-02 更新（`9ce7837` 上の作業ツリー）。対応シンボルは
`plan/cascades.cpp` の `SearchEngine::Explore` / `ExploreGroup` です。

次は簡略化した疑似コードです。実装引用ではありません。

```text
reachable children を先に、parent を後に queue へ入れる
while queue が空でなく予算が残る:
    group の未処理 expression に rule を適用する
    touched group を queue へ戻す
    touched group に依存する既処理 parent の cursor を 0 に戻して enqueue
```

自分に新しい式が追加された Group は続きから処理します。一方、子が変わった親は
既存の式も再照合します。Selection(Projection(X)) のようなパターンは、親の式自体が
増えなくても、子に Projection が追加された時点で新しく成立するからです。
以前の「既知の式は読み直さない」方式ではこの機会を落としていました。
scan filter の変更も touched 通知を発行します。式数、探索ステップ、worklist 回数の
上限を維持し、循環する同値変換が無制限に探索を延ばすことを防ぎます。

## 40-3. コストと順序の要求

`OptimizeGroup`（および内部再帰 `OptimizeGroupImpl`、`plan/cascades_search.cpp`）は `(GroupId, PhysicalProperties::Key())` をキャッシュキーとします。
処理中のキー集合も持ち、自分の未確定 winner を要求する循環候補は辞退します。

候補の実コストは原則として子の実コスト合計 `child_cost` と `local_cost` の和ですが、`PlanAlternative::child_cost_override` が設定されている場合は `child_cost` を上書きします（`IndexJoin` / `LateMaterializationJoin` が右子グループの走査コストを省き、`Limit(Sort -> TopN)` が `Sort` 子の `BestPlan::children_cost` を流用して `Sort` 自身のコスト二重計上を防ぐ用途で使います）。順序が不足する候補（または `SatisfiesOrderingCollation` が偽の照合順序不整合）には
選択用スコア `score` としてソートコストとスピル見積（`EstimateMemorySpillCost(OperatorCostKind::kSort, rows, sort_budget)`）を加えますが、その罰則を `BestPlan::cost` に入れません。
親が実際に sort を追加するとき、まだ存在しない sort を二重計上しないためです。
枝刈りは `branch_and_bound_active_` の下で子コストまたは `score` が `upper_bound`（あるいは親側の暫定 `best_score`）を超えるときに行います。

Aggregation と Sort は、通常の子の要求に加え、キー順を指定した子も比較します。
これにより若干高い ordered scan と stream aggregate の組み合わせも候補になります。
Empty は子のスキーマだけを利用するので子の実行コストは 0 として扱います。

統計の入口は `ColumnStats::EstimateJoinMatches` と
`TableStatistics::EstimateDistinctRows` です。前者は MCV / NULL / NDV と範囲、
後者は NULL を含む NDV の指数バックオフを使用します。統計による推定は意味論的な
空集合・一意性の証明に使いません。詳細は [監査](../../optimizer_rule_audit.md) を参照してください。

## 40-4. 物理演算子の局所コスト算出例

実装 Rule が算出する局所コスト（`local_cost`）の例として、結合方式の算出式を示します（`plan/implementation_rules.cpp` の `JoinAlternatives`）。

**ハッシュ結合のコストモデル**:
```cpp
      const auto* prod = dynamic_cast<const ProductPlan*>(join.get());
      const bool build_left = prod != nullptr && prod->BuildLeft();
      const double build_rows = build_left ? l_rows : r_rows;
      const double probe_rows = build_left ? r_rows : l_rows;
      const Schema& build_schema =
          build_left ? left_child->GetSchema() : right_child->GetSchema();
      const double build_weight = build_rows > probe_rows * 4.0 ? 2.0 : 1.0;
      double local_cost = probe_rows + (build_rows * build_weight);
      if (kind == JoinAlternativeKind::kInner && build_rows > probe_rows) {
        local_cost += (build_rows - probe_rows) * 0.5;
      }
      cascades::MemoryBudget join_budget;
      const bool prefer_hybrid = ShouldUseHybridHashJoinForPlan(
          build_rows, build_schema, context, &join_budget);
```
構築側と探索側の向きは `ProductPlan::BuildLeft()` を単一の根拠として取得し、`probe_rows + build_rows * build_weight` を基礎コストとします（inner join で構築側の方が大きい場合は非対称ペナルティを加算します）。さらに `ShouldUseHybridHashJoinForPlan` が `RuleContext::operator_memory_budget_bytes`（未指定時は `QueryMemoryBudget::Global().Limit()` / 4 で頭打ちした 64 MiB 規定予算）と `build_bytes` を比較してハイブリッドスピル要否を決定し、`kInMemory` かつ予算超過の場合はペナルティを、`kHybrid` の場合は `EstimateMemorySpillCost` と probe スピル分圧を加算します。

## 40-5. 探索の打ち切りと縮退動作

大規模クエリにおける探索コストの肥大化を抑止するため、tinylamb は以下の縮退（degradation）機構を備えています。

1. **グループ内の式数上限（`expression_cap_`）**: グループ内の論理式が 4096 件（既定値）に達した時点で新規式の追加を停止し、`degraded_` フラグを立てる（第 20 章 20-7 節）。
2. **規則適用ステップ予算（`search_step_budget`）**: 論理規則の適用回数が指定値に達した時点で探索を打ち切り、その時点までに発見された最良プランを返します。
3. **探索ループ上限（`kMaxExploreSteps`）**: ワークリストのループ回数を最大 20,000 回に制限します。

これらの縮退機構は探索範囲を狭めるため、最良の計画を見逃す可能性はありますが、
クエリ結果は変えません。

いずれの上限に達しても、既に登録された式の意味は変わりません。探索範囲を
狭めて計画の最適性を譲るだけで、クエリ結果の正しさは保たれます。第 50 章では、
`OptimizeGroup` が受け渡す `PhysicalProperties` と、親から子への要求変換を
説明します。
