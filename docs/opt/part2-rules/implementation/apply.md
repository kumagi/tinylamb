# apply

- 状態: draft   /   執筆基準リビジョン: `43dd7d4` (2026-10-16)
- 定義位置: `plan/implementation_rules.cpp` の `DefaultImplementationRules()` 内の
  登録 `"apply"`（パターン: `Pattern::Op(kApply, {})`）

## 概要

論理式 `kApply`（相関サブクエリにおいて外側の 1 行ごとに入力パラメータを束縛して内側を実行する入れ子ループ演算）を、物理プラン `ApplyPlan` へと変換する Rule です。

デコリレーションによって通常の結合へ解消されなかった残余の相関式（旧 `apply_to_join` / `decorrelate_aggregate_apply` は 2026-10-02 に撤去、履歴はルール監査を参照）に対し、実行系として正しく動作する標準的な物理フォールバックを提供します。

## 変換前後の関係

```mermaid
graph TD
  subgraph before["変換前: 論理式 kApply"]
    A1["kApply<br/>（内側 = SelectStatement / 子）"] --> O1["外側 Group"]
  end
  subgraph after1["変換後（1 子形: 内側は未計画文のまま）"]
    A2["ApplyPlan (内側 = relational_statement)"] --> O2["外側の最良プラン"]
  end
  subgraph after2["変換後（2 子形: 内側も計画済み）"]
    A3["ApplyPlan (内側 = 内側子の最良プラン)"] --> O3["外側の最良プラン"]
    A3 --> I3["内側子の最良プラン"]
  end
```

## 適用条件

パターンは `Pattern::Op(LogicalOperator::kApply, {})` であり、子の個数を限定しない任意項数マッチとして定義されています。ラムダ式内部で項数に応じた分岐を行います。

```cpp
if (children.empty()) {
  return std::vector<PlanAlternative>{};
}
auto kind = static_cast<JoinKind>(logical.join_type);
Expression predicate =
    logical.predicate ? *logical.predicate : nullptr;
Plan plan;
if (children.size() == 1) {
  plan = std::make_shared<ApplyPlan>(
      children[0].plan, logical.relational_statement, logical.table,
      std::move(predicate), kind, logical.output_schema);
} else if (children.size() == 2) {
  plan = std::make_shared<ApplyPlan>(
      children[0].plan, children[1].plan,
      logical.relational_statement, logical.table,
      std::move(predicate), kind, logical.output_schema);
} else {
  return std::vector<PlanAlternative>{};
}
```

- 子が 0 個または 3 個以上の場合は変換を拒否します。
- **1 子形**: 内側のサブクエリがオプティマイザのメモ上で計画されておらず、未計画の `SelectStatement` として保持されている場合。実行時に内側のパイプラインを動的に構築します。
- **2 子形**: 内側のサブクエリもメモ上で計画されており、内側の子 Group の最良物理プランを直接保持して反復実行します。

## 意味論的根拠と相関実行の正当性

相関サブクエリでは、外側のタプル値に応じて内側の結果が変わります。外側の列参照を残したまま通常の結合（ハッシュ結合など）へ変換すると、その列を正しく束縛できず、クエリ結果が変わります。

デコリレーションルール群は相関を完全に独立した結合述語に落とし込める場合にのみ発火するため、解消不能な複雑な相関関係が残った場合には、本 Rule による入れ子ループ実行が唯一の意味論的に正当な実行形態となります。

また、物理プロパティの伝播に関して、Cascades エンジンは 1 子形の `kApply` に対して親からの要求プロパティを透過させ、2 子形に対しては子の順序要求を消去する規律を持っています。

## 実装の詳細

> 注記: Phase 2 `p2/plan-ce-derived` で `ApplyPlan::RowsPerOuterRowEstimate` は廃止され、`ApplyPlan::EstimateOutputRows(outer_rows, kind, inner_rows, inner_measured, ...)` へ置き換えられました。

コストおよび推定行数の算出は以下のとおりです（現行 `plan/implementation_rules.cpp` 準拠）。

```cpp
const double out_rows = ToD(ApplyPlan::EstimateOutputRows(
    RowEstimate(r), k, inner_rows, inner_measured,
    /*inner_known_empty=*/...));
```

- **推定出力行数**: `ApplyPlan::EstimateOutputRows` が `outer_rows`・結合種別 `kind`・内側推定行数 `inner_rows`・実測有無 `inner_measured` から算出します（`SEMI`/`ANTI` は `[1, outer_rows]` に収まる 0.5 係数、空の内側が既知なら `SEMI` は 0 / `ANTI` は `outer_rows`）。

1 子形の `ApplyPlan` は、実行時において `ApplyPlan::EmitExecutor` により `SelectStatement` からサブパイプラインを起動します。この際、外側の同一パラメータに対するサブクエリ評価結果をキャッシュする相関キャッシュ機構が働き、冗長な再計算を防止します。

## 最適化効果

デコリレーション不能な難解な相関サブクエリに対しても、クエリコンパイルを破綻させることなく安定して物理実行可能なプランを提供します。

さらに、相関キャッシュの存在により、外側行に重複キーが多い場合には実行時の計算量が大幅に低減されます。

## 関連 Rule との相互作用

- **非相関化・派生表の平坦化**: 相関のない `FROM` サブクエリや平坦化可能な構造は計画前処理で通常の結合や `FlattenDerivedSources` へ降り、この実装 Rule には到達しません。残余の相関式のみが本 Rule で `ApplyPlan` として物理化されます。

## 検証テスト

- `plan/cascades_test_part3.cpp` / `plan/cascades_rules_coverage_test.cpp`: `kApply` を含む計画の生成とルール到達性の検証。
- `executor/executor_test_part2.cpp` の `ExecutorTest.RelationalCorrelatedDerivedSubqueryUsesApplyCache`: 相関サブクエリ実行時における Apply キャッシュの動作検証。
