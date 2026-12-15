# inferred_inequality_pushdown

> 注: 2026-12-12 以降は [infer_join_predicates](infer_join_predicates.md)（`InferJoinPredicates`）に統合されています。以下のコードと登録名は統合前の解説記録です。


- 状態: draft / 執筆基準リビジョン: `3880673` (2026-09-12)
- 定義位置: `plan/cascades_predicate_rules.cpp` の `RegisterPredicateAndJoinRules()`（`plan/cascades.cpp` の `RuleSet::Default()` から登録）（登録式。変換はヘルパー `InferJoinInequalities` に委譲）

## 概要

`inferred_inequality_pushdown` は、等値結合の一方にある不等号条件を他方へ伝える述語推論 Rule です。たとえば、結合条件 `t1.x = t2.y` と表 `t1` の scan filter `t1.x > 10` から `t2.y > 10` を導き、表 `t2` の scan filter へ追加します。

等式推論 Rule（`infer_join_predicates`）の不等号拡張であり、結合の対向側に対して範囲走査（RangeScan）の適用機会を創出します。

## 変換前後の関係

論理プランのノードトポロジは変更せず、対向側の単一表スキャングループが保持する `scan filter`（`Group.filter`）に推論された不等号述語を合流させます。

```mermaid
graph TD
  subgraph before["変換前: t1.x > 10 は t1 側にのみ存在"]
    J1["Join(t1, t2): t1.x = t2.y"] --> A1["Scan t1 (filter: t1.x > 10)"]
    J1 --> B1["Scan t2"]
  end
  subgraph after["変換後: t2.y > 10 が推論され t2 の scan filter に追加"]
    J2["Join(t1, t2): t1.x = t2.y"] --> A2["Scan t1 (filter: t1.x > 10)"]
    J2 --> B2["Scan t2 (filter: t2.y > 10)"]
  end
```

元の結合述語 `t1.x = t2.y` はそのまま保持されます。追加された不等号述語はスキャンのインデックス範囲条件として消費されるか、安全な残差フィルタとして評価されます。

## 適用条件

パターン照合は `Join()` であり、対象演算子は `LogicalOperator::kJoin` に限定されます。

```cpp
        [](const Bindings&, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (SelectionMayStrengthenSharedScans(memo, group) &&
              expression.predicate) {
            InferJoinInequalities(memo, *expression.predicate);
          }
        },
        LogicalOperator::kJoin));
```

登録ラムダでは、まず `SelectionMayStrengthenSharedScans(memo, group)` を確認し、共有スキャンを強化する Selection が無い場合は推論しません。その上で、ヘルパー関数 `InferJoinInequalities` 内において以下のガード条件が評価されます。

1. **共有スキャン強化の確認**: `SelectionMayStrengthenSharedScans(memo, group)` が偽の場合は何もしません。
2. **等式連言の検出**: 結合述語の連言のうち、両辺が `kColumnValue` である等号式（`kEquals`）を推論の伝播路として抽出します。
3. **不等号連言の抽出**: `from` 側の単一表グループの scan filter を走査し、「列 OP 定数」または「定数 OP 列」の連言のうち、`OP` が `kNotEquals` / `kLessThan` / `kLessThanEquals` / `kGreaterThan` / `kGreaterThanEquals` のいずれかであるものだけを対象とします。等号式（`kEquals`）を含むホワイトリスト外の演算子はスキップされます。
4. **修飾名の存在と関係集合の包含**: `from.schema.empty() || to.schema.empty()` を拒絶し、さらに `memo.ContainsRelation({from.schema, to.schema})` が真であることを要求します。

## 意味論的根拠と三値論理・代数的一致

本変換の健全性は、等式制約下での不等式の順序代入律に基づきます。

内側結合の出力行は結合述語 `t1.x = t2.y` を必ず満たします。三値論理において、どちらかが NULL の場合、比較結果は UNKNOWN となり内側結合の出力から除外されます。また、`t1` 側スキャンを通過する行は `t1.x > 10` を満たす必要があります（NULL の場合は除外済み）。したがって、結合出力行において `t2.y = t1.x > 10` が成立するため、`t2.y > 10` を `t2` 側のスキャンフィルタに追加しても、元々出力されるはずだった行が不当に除外されることはなく、代数的一致性が保たれます。

本 Rule が対象とするのは上記 5 演算子のホワイトリストだけです。等号式（`kEquals`）がこれに含まれないのは、等式からの定数推論は `infer_join_predicates` が専任で担っており、最適化 Rule 間の責務分担を明確にするためです。ホワイトリスト外の他の演算子も同様に除外されます。

外部結合に対する適用禁止（`kJoin` 限定）の理由は、外部結合における NULL 補完行の存在に起因します。`t1 LEFT JOIN t2 ON t1.x = t2.y` において、`t2` 側にマッチする行が存在しない場合、`t2.y` は NULL として保持される必要があります。推論された不等号を `t2` のスキャンへ適用すると、本来 NULL 補完行として残るべき結合候補が消失し、結果が壊れます。

また、`ContainsRelation` による検査は、相関サブクエリ等において結合グラフ外の表を参照する述語が混入した際、不正な関係集合を持つグループへのアクセスによる表明違反を未然に防止します。

## 実装の詳細

不等号述語の導出と合流は、`plan/cascades.cpp` の `InferJoinInequalities` で行われます。等式の対称性に基づき、左右双方向へ処理が適用されます。

```cpp
      for (const Expression& filter_conjunct : SplitConjuncts(from_filter)) {
        if (!filter_conjunct ||
            filter_conjunct->Type() != TypeTag::kBinaryExp) {
          continue;
        }
        const auto& f_bin = filter_conjunct->AsBinaryExpression();
        const BinaryOperation op = f_bin.Op();
        if (op != BinaryOperation::kNotEquals &&
            op != BinaryOperation::kLessThan &&
            op != BinaryOperation::kLessThanEquals &&
            op != BinaryOperation::kGreaterThan &&
            op != BinaryOperation::kGreaterThanEquals) {
          continue;
        }
        if (f_bin.Left()->Type() == TypeTag::kColumnValue &&
            f_bin.Right()->Type() == TypeTag::kConstantValue) {
          if (f_bin.Left()->AsColumnValue().GetColumnName() == from) {
            memo.MergeScanFilter(
                memo.EnsureGroup({to.schema}),
                BinaryExpressionExp(ColumnValueExp(to), f_bin.Op(),
                                    f_bin.Right()));
          }
        } else if (f_bin.Right()->Type() == TypeTag::kColumnValue &&
                   f_bin.Left()->Type() == TypeTag::kConstantValue) {
          if (f_bin.Right()->AsColumnValue().GetColumnName() == from) {
            memo.MergeScanFilter(
                memo.EnsureGroup({to.schema}),
                BinaryExpressionExp(f_bin.Left(), f_bin.Op(),
                                    ColumnValueExp(to)));
          }
        }
      }
```

- **演算子とオペランド順序の保存**: `f_bin.Op()` をそのまま維持し、`from` 列のみを `to` 列に置換します。「列 OP 定数」および「定数 OP 列」の双方向の形式に対応し、不等号の向きの整合性を崩さずに述語を再構築します。
- **フィルタの合流と正規化**: 再構築された述語は `memo.MergeScanFilter` を経由して `to` 側グループの `filter` に追加され、`CanonicalizeConjuncts` によるソート・重複排除が行われます。

## 最適化効果

対向側のスキャンフィルタに不等号述語が追加されることで、以下の効果が得られます。

- **範囲スキャン（RangeScan）の適用**: `t2.y` に対する LSM インデックスが存在する場合、テーブルフルスキャンからインデックス範囲走査への切り替えが可能になります。
- **結合プローブ行数の削減**: 結合前に入力データが絞り込まれるため、ハッシュ表のプローブ回数および中間メモリ消費量が低減します。

## 関連 Rule との相互作用

- `infer_join_predicates`: 等式条件を対象とする推論 Rule です。同一のアーキテクチャを共有します。
- `join_predicate_transitivity`: 結合述語の等式鎖を拡張する Rule です。等式ペアが増加することで、本 Rule の推論路が拡張されます。
- `extract_year_sargable` / `cast_pushdown_on_comparison`: スキャンフィルタに登録された不等号述語を SARG 可能な形式へ変形する後続の Cascades 論理 Rule です。

## 検証テスト

- `plan/cascades_test_part2.cpp`:
  - `CascadesTest.InferredInequalityPushdown`: `t1.x > 10` と `t1.x = t2.y` から、`t2` グループの filter に `t2.y > 10` が推論・登録されることを検証。
