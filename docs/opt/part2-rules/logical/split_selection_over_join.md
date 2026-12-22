# split_selection_over_join

- 状態: draft / 確認時点: `6e58f454` + 作業ツリーの変更 (2026-12-12)
- 定義位置: `plan/cascades.cpp` の `RuleSet::Default()`（登録式。ヘルパー `PushSingleRelationConjuncts` を使用）

## 概要

`split_selection_over_join` は、`Selection(Join(L, R), A AND B)` において、結合の上に置かれた連言述語を分解し、単一のリレーションに閉じた連言を左右両方のスキャングループの scan filter へプッシュダウンする Rule です。

片側だけに条件がある場合も同じ Rule が処理します。元の `Selection` は述語全体を保持します。

## 変換前後の関係

```mermaid
graph TD
  subgraph before["変換前: Selection(Join(a, b))"]
    S1["Selection: a.x = 1 AND b.z = 2"] --> J1["Join(a, b)"]
    J1 --> A1["Scan a"] & B1["Scan b"]
  end
  subgraph after["変換後: 両側の scan filter に連言が分配される"]
    S2["Selection: a.x = 1 AND b.z = 2"] --> J2["Join(a, b)"]
    J2 --> A2["Scan a（filter: a.x = 1）"] & B2["Scan b（filter: b.z = 2）"]
  end
```

## 適用条件

パターンは `Selection(Join(Any(), Any(), "input"))` であり、対象演算子は `LogicalOperator::kSelection` です。DSL の `Join` パターンは内部結合（`kJoin`）のみにマッチし、実装はさらに共有スキャンの安全性と同じ Group に外部結合 alternative があるかをガードします。

```cpp
    built.Add(Rule(
        "split_selection_over_join", Selection(Join(Any(), Any(), "input")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (!expression.predicate || !*expression.predicate ||
              !SelectionMayStrengthenSharedScans(memo, group) ||
              HasOuterJoinAlternative(memo, bindings.at("input"))) {
            return;
          }
          PushSingleRelationConjuncts(memo, bindings.at("input"),
                                      *expression.predicate);
        },
        LogicalOperator::kSelection));
```

ヘルパー関数 `PushSingleRelationConjuncts` における条件判定は以下の通りです。

1. 連言述語が参照するスキーマ修飾付きリレーション名集合のサイズが厳密に 1 であること（`touched.size() == 1`）。未修飾の列名は入力のスキーマから所有者を一意に決定できる場合だけ修飾します。修飾した式には拡張述語の安全性検査を適用します。
2. 複数リレーションにまたがる `OR` 述語については、補助ヘルパー `PushOrLocalConditions` により各リレーションの局所条件として安全に抽出できる場合のみ部分抽出を行います。
3. `SelectionMayStrengthenSharedScans` が真であり、対象 Group に外部結合 alternative がないこと。両ガードで他の alternative や NULL 補完の意味を変えるプッシュダウンを避けます。

## 意味論的根拠と三値論理・例外保護

結合演算をまたぐ述語プッシュダウンの健全性は、三値論理と外部結合の NULL 補完意味論によって制約されます。

- **単一リレーション局所述語の可換性**: 内部結合において、述語 $A(L)$ は結合の前に評価しても結合の後に評価しても全く同じタプルをフィルタリングします。内部結合は交差積の部分集合であり、各入力タプルの通過条件は他の入力と独立であるためです。
- **結合述語（相関述語）の保持**: $L.x = R.y$ のような複数関係にまたがる述語を片側のスキャンに押し込むことは、相手側の属性が未定義となるため不可能です。押し込めない述語は結合ノードまたは上位 Selection に残留します。
- **外部結合プッシュダウンの禁止（ガードレール）**: LEFT OUTER JOIN の右入力に対して述語を押し込むと、本来 NULL 補完されて残るべき左側行が除外され、結果が変質することがあります。本 Rule は内部結合に限定されています。専用の NULL 排除性解析は実装済みで、上位 Selection による外部結合の限定的な内部結合化は `outer_to_inner_join_on_null_rejecting_filter` が扱いますが、一般的な外部結合の scan filter への押し込みを許可するものではありません。
- **OR 述語の局所条件抽出**: `OR(AND(t1.a=1, t2.b=2), AND(t1.a=3, t2.b=4))` のような式において、すべての OR 枝に `t1` の局所条件が含まれる場合に限り `OR(t1.a=1, t1.a=3)` を `t1` の scan filter へ先行フィルタとして押し込む。抽出後も元の OR 述語全体は残留述語として結合後に評価されるため、意味論的一致が厳密に保たれる。

## 実装の詳細

> 注記: 本章のコード引用は `6e58f454` 時点の `PushSingleRelationConjuncts` に基づきます。現在、単一表述語の押し込みは Stage 1b RBO（`plan/normalize/`）へ移管されており、旧 `SafeExtendedScanConjunct` は Phase 1 `1-S`（`3344c7a4`）で廃止され `SafePlannerExpression`（`expression/op_traits.hpp` / `SummarizeEffects` ベース）へ統合されています。

`plan/cascades.cpp`（当時）の変換処理は、`PushSingleRelationConjuncts` を介して行われていました（安全性判定は現行では `SafePlannerExpression` に一本化）。

```cpp
    if (touched.size() == 1 && memo.ContainsRelation({*touched.begin()}) &&
        !has_unqualified && SafePlannerExpression(memo, candidate)) {
      memo.MergeScanFilter(memo.EnsureGroup({*touched.begin()}), candidate);
      continue;
    }
```

1. 連言が単一のリレーションに閉じている場合、`memo.EnsureGroup({*touched.begin()})` で対応する単一リレーショングループを取得し、`MergeScanFilter` で既存の filter 式と AND 結合します。
2. `MergeScanFilter` はサンプリング境界や複数のリレーションを含むグループに対しては、フィルタを変更せずに `false` を返します。
3. 押し込み先はスキャングループのグループ属性（`Group::filter`）であり、新たなプラン木を生成することなく物理スキャン時の述語として直接機能します。

## 最適化効果

結合演算に入る前の左右両方の入力タプル数が早期に削減されます。

ハッシュ結合におけるビルド側ハッシュテーブルサイズおよびプローブ側走査行数の双方が削減され、ネステッドループ結合における反復回数も大幅に抑制されます。

## 関連 Rule との相互作用

- `push_selection_into_scan`: 単一表に対する Selection を scan filter に統合します。
- `infer_join_predicates` / `join_predicate_transitivity`: 等価結合条件から導出された新たな定数等式を scan filter へ注入します。

## 検証テスト

- `plan/cascades_test_part4.cpp` の `CascadesTest.SplitSelectionOverJoinPushesConjunctsOfBothSides`: `a.x = 1 AND b.z = 2` の Selection から、テーブル `a` と `b` のそれぞれの単一リレーショングループの filter に対応する連言述語が正常に到達することを検証します。
- `plan/cascades_test_part1.cpp` の `CascadesTest.PushSelectionThroughJoinMovesSingleRelationConjuncts` は、片側だけの条件と両側にまたがる条件が混在する場合を検証します。
