# except_to_antijoin

> 注: 2026-12-12 以降は [setop_to_existence_join](setop_to_existence_join.md)（`setop_to_existence_join`）に統合されています。以下のコードと登録名は統合前の解説記録です。


- 状態: draft / 執筆基準リビジョン: `3880673` (2026-09-12)
- 定義位置: `plan/cascades.cpp` の `RuleSet::Default()` (登録名 `"except_to_antijoin"`)

## 概要

`except_to_antijoin` は、集合差演算 `Except(L, R)` を、全出力列の等値比較を結合述語とする `Distinct(AntiJoin(L, R, L.c1 = R.c1 AND ...))` へと変換する論理 Rule です。EXCEPT 自体が DISTINCT であるため、アンチ結合を派生 Group に置き、その上に `kDistinct` を重ねます。

「左辺のタプルのうち、右辺に同一タプルが存在しないもののみを通過させる」という EXCEPT 演算の意味論を、アンチ結合（Anti-Join）演算子へと還元することで、ハッシュ結合等の効率的な物理結合アルゴリズムの適用を可能にします。

## 変換前後の関係

```mermaid
graph TD
  subgraph before["変換前: Except(L, R)"]
    E1["Except"] --> L1["Group L (t1)"]
    E1 --> R1["Group R (t2)"]
  end
  subgraph after["変換後: Distinct(AntiJoin(L, R, 全列等値))"]
    D1["Distinct"] --> A1["AntiJoin<br>predicate: t1.a = t2.a AND t1.b = t2.b"]
    A1 --> L2["Group L"]
    A1 --> R2["Group R"]
  end
```

## 適用条件

本 Rule の pattern は `Pattern::Op(LogicalOperator::kExcept, {})`、target ヒントは `LogicalOperator::kExcept` です。

発火のためのガード条件は以下の通りです。

1. 式の演算子が `kExcept` であり、子がちょうど 2 個であること。
2. 左右の子 Group のリレーション集合が排他的（積集合が空）であること。
3. 左右の子 Group のリレーション和集合が、現在の親 Group のリレーション集合と完全に一致すること。

   ```cpp
          if (!intersection.empty() ||
              UnionRelations(left_group.relations, right_group.relations) !=
                  memo.Get(group).relations) {
            return;
          }
   ```

4. 共通ヘルパー `BuildEqualityOnAllColumns` が全列に対する有効な等値述語を構築できること。

`kExceptAll`（重複度を考慮する多重集合差）に対しては本 Rule は発火しません。

## 意味論的根拠と多重度保存・三値論理

集合差 $L \setminus R$ は、関係代数において非相関または相関の否定存在検査（$\mathrm{NOT\ EXISTS}$）と同値であり、アンチ結合 $L \ \bar{\ltimes}_{L = R} \ R$ の意味論と合致します。

意味論の厳密な保持における留意点は以下の通りです。

- **リレーションの排他性と修飾**: 等値述語は `left_rel.col = right_rel.col` の形式で生成されます。左右のリレーション集合が重複している場合、同一列名の参照解決が曖昧になるため、積集合が空であることを必須条件とします。
- **三値論理と NULL 同値性**: SQL 規格の `EXCEPT` において、NULL 同士の比較は「同値（Distinct でない）」として扱われます。通常の結合等式（`=`）は NULL 同士の比較で UNKNOWN を返すため、素の `=` では右辺に NULL が存在する場合にアンチ結合の判定が乖離します。tinylamb の現行実装は `BuildEqualityOnAllColumns` の `kRowEquality`（`BinaryOperation::kIsNotDistinctFrom`）でこの差を解消しています（NaN を含む DOUBLE 列はこの経路の対象外で、集合演算実装側に委ねられます）。
- **左入力の重複度（D6 規律）**: 標準 SQL の `EXCEPT DISTINCT` は左入力に重複タプルが存在する場合に 1 件へ重複排除して出力しますが、通常の `AntiJoin` は右辺にマッチしない左辺タプルを重複度を保持したまま通過させます。本 Rule はアンチ結合を派生 Group に置き、その上に `kDistinct` を重ねることでこの差を解消しています。

## 実装の詳細

発火処理では、まず左右の子ノードおよび生成された全列等値述語を引き継いだ `kAntiJoin` 式を**派生 Group** へ追加し、その派生 Group を子に持つ `kDistinct` 式を親 Group へ追加します。

```cpp
          const std::string tag =
              "except-anti:" + ChildGroupIdsFingerprint(expression.children) +
              TargetListFingerprint(expression.target_list) + ":" +
              (expression.predicate && *expression.predicate
                   ? (*expression.predicate)->ToString()
                   : std::string("null"));
          const GroupId join_group =
              memo.EnsureDerivedGroup(memo.Get(group).relations, tag);
          memo.AddExpression(
              join_group,
              LogicalExpression{.operation = LogicalOperator::kAntiJoin,
                                .children = {left, right},
                                .predicate = equality_predicate,
                                .target_list = expression.target_list,
                                .output_schema = expression.output_schema});
          memo.AddExpression(
              group, LogicalExpression{.operation = LogicalOperator::kDistinct,
                                       .children = {join_group}});
```

派生グループの `tag` は `"except-anti:"` に子 Group ID の指紋
(`ChildGroupIdsFingerprint`) と target list の指紋、そして述語文字列を連結した
ものです。子 ID が入ることで、同じリレーション集合・同じ target list を持つ
異なる EXCEPT が 1 つの派生グループに衝突するのを防ぎます(D1)。これは
`intersect_to_semijoin.md` の `intersect-semi:` タグと同じ契約です。

等値条件の構築は `BuildEqualityOnAllColumns` が行います。集合演算は NULL 同士を
等価とみなすため、素の `=` ではなく `kRowEquality`（`BinaryOperation::kIsNotDistinctFrom`）を
使い、`output_schema` の各列に対応する左右の列参照を連言（AND）で結合します。

```cpp
  constexpr BinaryOperation kRowEquality = BinaryOperation::kIsNotDistinctFrom;
  ...
      conjuncts.push_back(BinaryExpressionExp(
          ColumnValueExp(*left_col), kRowEquality, ColumnValueExp(*right_col)));
```

## 最適化効果

`Except` 専用のソートベース集合演算アルゴリズムに縛られることなく、右辺（ビルド側）のインメモリハッシュテーブルを用いた `anti_hash_join` などの結合実行系が選択可能になります。

右辺リレーションのサイズが小さく左辺が大きい場合、両入力のソートを必要とする集合演算に比べ、実行時間を大幅に短縮できます。

## 関連 Rule との相互作用

- `intersect_to_semijoin`: 集合積（INTERSECT）をセミ結合（Semi-Join）へ変換する対称 Rule です。
- `outer_to_anti_join`: 外部結合と IS NULL 述語の組み合わせからアンチ結合を導出する Rule です。

## 検証テスト

- `plan/cascades_test_part2.cpp`: `CascadesTest.ExceptToAntiJoinRewrite`
  - `kExcept` 式に対して本 Rule が適用され、同一の子ノードを持つ `kAntiJoin` 式が Memo 内に登録されることを検証。
