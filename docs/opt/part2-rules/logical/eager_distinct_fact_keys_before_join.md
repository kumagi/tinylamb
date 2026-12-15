# eager_distinct_fact_keys_before_join

- 状態: draft / 執筆基準: `phase3-complete` 以降 (2026-12-14)
- 定義位置: `plan/cascades_aggregate_rules.cpp` の `RegisterAggregateAndWindowRules()`（`plan/cascades.cpp` の `RuleSet::Default()` から登録、登録名 `"eager_distinct_fact_keys_before_join"`）

## 概要

`eager_distinct_fact_keys_before_join` は、`Distinct(Projection(Join(Join(fact, d1, p1), d2, p2)))` の構造において、外側の `Projection` が巨大な単一表 `fact` の列を一切出力せず、かつ結合述語 `p1`・`p2` が参照する `fact` の結合キーが少数（1〜4 列）であるとき、2 回の次元結合を行う前に `fact` をその結合キーのみで `Projection` ＋ `Distinct`（重複除去）する代替案を生成する論理変換 Rule です。

数千万〜数億行のファクト表をそのまま 2 つの次元表と結合して最後に `DISTINCT` を取る代わりに、事前にファクト側の結合キー組の重複を落とすことで、結合コストとハッシュ表サイズを桁違いに縮小します（TPC-DS Q38 / Q87 相当の複数次元結合 `DISTINCT` クエリ）。

## 変換前後の関係

```mermaid
graph TD
  subgraph before["変換前: 全 fact 行を d1, d2 と結合後に Distinct"]
    D0["Distinct"] --> P0["Projection (d1.*, d2.*)"]
    P0 --> J20["Join (p2)"]
    J20 --> J10["Join (p1)"]
    J20 --> D20["Dimension d2"]
    J10 --> F0["Fact fact"]
    J10 --> D10["Dimension d1"]
  end
  subgraph after["変換後: 先に fact を結合キーへ Distinct"]
    D1["Distinct"] --> P1["Projection (d1.*, d2.*)"]
    P1 --> J21["Join (p2)"]
    J21 --> J11["Join (p1)"]
    J21 --> D21["Dimension d2"]
    J11 --> FD["Distinct (fact keys)"]
    FD --> FP["Projection (<= 4 fact keys)"]
    FP --> F1["Fact fact"]
    J11 --> D11["Dimension d1"]
  end
```

## 適用条件

パターンは `Distinct(Any("input"))`、`target` は `LogicalOperator::kDistinct` です。主なガード条件は次のとおりです（`plan/cascades_aggregate_rules.cpp`）。

1. **射影と出力列の制約**: 子グループ `proj_id` に `kProjection` があり、すべての射影式が非空・集約なし・ウィンドウなし・`SafeToReduceEvaluationCount` で、参照列がすべて修飾済み（`!c.schema.empty() && c.name != "*"`）かつ `fact_rel` の列を一切含まないこと（`!proj_rels.contains(fact_rel)`）。
2. **2 段の内部結合形状**: 射影の子 `j2` が `kJoin`（左右両順を試行）でその片側 `j1` も `kJoin`（左右両順を試行）であり、`j1` の片側 `fact_id` が 1 リレーションのグループであること。また `j2` / `fact_id` の `tag` が既変換済みの `"eager_distinct_post_j2:"` / `"eager_distinct_fact:"` でないこと。
3. **結合述語の安全性とキー上限**: `p1` と `p2` がいずれも集約・ウィンドウを含まず、`SafeToReduceEvaluationCount` が真で、参照する全列が修飾済みであること。さらに `fact_rel` の参照列 `fact_keys` が **1 個以上 4 個以下**であること。
4. **非バイナリ照合順序の禁止**: `fact_keys` に含まれるいずれかの列について `ColumnHasNonBinaryCollation(memo, fk)` が真の場合は発火しません。

```cpp
                  // Distinct folds case-insensitive (CI) variants into one
                  // representative row, which can flip case-sensitive join
                  // predicates (e.g. STARTS_WITH) on that column.
                  if (std::ranges::any_of(fact_keys, [&](const ColumnName& fk) {
                        return ColumnHasNonBinaryCollation(memo, fk);
                      })) {
                    continue;
                  }
```

## 意味論的根拠と collation 保護

Lean 証明 `lean/TinylambOpt/UnionAndJoinRewrites.lean` の `eager_distinct_surrogate_keys_before_dim_joins_sound` に基づきます。

- **集合意味論（Set Semantics）の保存**: 外側の最上位演算子が `Distinct` であり、最終出力に `fact` の非キー列が一切出ないため、`fact` 内で結合キー `(k1, ..., km)` が同一の行は、`p1`・`p2` の真偽および `d1`・`d2` との組合せで生じる出力タプル集合にまったく同じ寄与しかしません。したがって `fact` 上で事前に重複除去を行っても集合としての結合結果は厳密に等価です。
- **非バイナリ collation を除外する理由**: 大文字小文字を区別しない照合順序（`und:ci`）の列に対して `Distinct` を先に取ると、`'Abc'` と `'abc'` の一方が代表値として残ります。もし後続の結合述語に大文字小文字を区別する述語（`STARTS_WITH` や `LIKE` 等）が含まれていると、消された代表表記によって結合一致結果が変わる恐れがあるため安全に拒否します。

## 実装の詳細

`fact_keys` を列名順にソートして決定的なタグ `fk_tag` を生成し、次の 4 段階の派生グループを構築して親 `group` に代替の `kDistinct` を追加します。

1. `eager_distinct_fact_proj:`（`kProjection(fact_id)` で `fact_keys` のみ射影）
2. `eager_distinct_fact:`（`kDistinct`）
3. `eager_distinct_post_j1:`（`d1` との結合 `kJoin`）
4. `eager_distinct_post_j2:`（`d2` との結合 `kJoin`）および `eager_distinct_post_proj:`（元の出力射影）

各段階のグループは `InheritBranchLocal` で親の分岐局所フラグを引き継ぎます。

## 最適化効果

- 代理キー（customer_sk / date_sk 等）の組み合わせ数がファクト全行数よりはるかに少ない場合に、2 段の次元結合と上位の重複排除を極めて小さなカーディナリティ上で実行できます。
- 逆にファクトキーがほぼ一意である場合はコスト比較で元の結合順序・プランが選ばれるため、探索による退行を防げます。

## 関連 Rule との相互作用

- `distinct_eager_over_join`: 2 表結合上で片側のキー射影を先行 `Distinct` に落とす単段の兄弟 Rule です。本 Rule は 3 表鎖（`fact ⋈ d1 ⋈ d2`）で `Projection` が `fact` 列を完全に落とすパターンへ拡張します。
- `distinct_and_group_by_interchange`: 生成された `eager_distinct_fact:` 上の `Distinct` をハッシュ/ストリーム `Aggregation` 候補へ展開できます。

## 検証テスト

- `plan/cascades_test_part4.cpp`:
  - `CascadesTest.TpcdsOuterToAntiThroughInnerAndSelfJoinWindowAndEagerDistinct`: `Distinct(Projection_{d1, d2}(Join(Join(f, d1), d2)))` で `eager_distinct_fact:` グループが生成されることを検証。
