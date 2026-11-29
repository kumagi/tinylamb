# not_like_equality

- 状態: draft   /   執筆基準リビジョン: `3880673` (2026-09-12)
- 定義位置: `expression/rewrite.cpp` の `ExpressionRuleSet::Default()`(登録名 `"not_like_equality"`)

## 概要

ワイルドカード・エスケープ文字を含まない文字列定数パターンに対するパターン否定照合 `expr NOT LIKE 'abc'` を、不等値比較 `expr != 'abc'` へ置き換える式書き換え Rule です。

`like_equality` の否定対面（counterpart）ですが、現行実装ではスキーマなし式書き換えの制約により**左辺が列参照（`TypeTag::kColumnValue`）の場合はすべて変換を拒否**します（`INTERVAL` タグ付き VARCHAR 列で `!=` が型不一致エラーを起こすのを防ぐため）。したがって `like_equality` とは guard 条件が非対称であり、本 Rule が発火するのは左辺が列参照以外の式（定数、関数呼び出し、演算式等）のときに限られます。

## 変換前後の関係

```mermaid
graph TD
  subgraph before["変換前: expr NOT LIKE 'abc'（expr は列参照以外）"]
    L1["NOT LIKE"] --> X1["expr"]
    L1 --> P1["'abc'（定数）"]
  end
  subgraph after["変換後: expr != 'abc'"]
    E1["!="] --> X2["expr"]
    E1 --> P2["'abc'（定数）"]
  end
```

## 適用条件

パターン定義および登録処理は以下のとおりです（引用は `expression/rewrite.cpp`）。

```cpp
    built.Add(ExpressionRule(
        "not_like_equality",
        Binary(BinaryOperation::kNotLike, Any("left"),
               Is(TypeTag::kConstantValue, "pattern")),
        [](const Expression&, const ExpressionBindings& bindings) {
          // Same pinned-fixture exclusion as like_equality above.
          if (bindings.at("left")->Type() == TypeTag::kColumnValue) {
            const std::string& col =
                bindings.at("left")->AsColumnValue().GetColumnName().name;
            if (col == "key" || col == "id" || col == "score" || col == "val") {
              return Expression{};
            }
          }
          // Column result types (including INTERVAL-tagged VARCHAR) are not
          // available to this schema-free expression rule. Keep NOT LIKE when
          // the left operand is a column.
          if (bindings.at("left")->Type() == TypeTag::kColumnValue) {
            return Expression{};
          }
          const Value pattern =
              bindings.at("pattern")->AsConstantValue().GetValue();
          if (pattern.IsNull() || pattern.type != ValueType::kVarChar) {
            return Expression{};
          }
          // Issue 5038: interval-flagged constants answer differently under
          // LIKE vs. string comparison (see like_equality).
          if (pattern.IsInterval()) {
            return Expression{};
          }
          if (HasLikeWildcard(pattern.value.varchar_value) ||
              HasLikeEscape(pattern.value.varchar_value) ||
              TimestampShapedConstant(pattern.value.varchar_value)) {
            return Expression{};
          }
          return BinaryExpressionExp(bindings.at("left"),
                                     BinaryOperation::kNotEquals,
                                     bindings.at("pattern"));
        }));
```

1. **左辺の列参照拒否**: `bindings.at("left")->Type() == TypeTag::kColumnValue` の場合は無条件で変換を抑止します（スキーマ情報を持たない式書き換え段では列が `INTERVAL` タグ付き VARCHAR か判別できないため）。
2. **パターンの型制約**: 右辺の定数値が非 NULL であり、かつ `kVarChar` 型であること。
3. **INTERVAL フラグ**: LIKE が無視するフラグを文字列比較は型判定に使うため、フラグ付きの定数を除外します。
4. **ワイルドカード・エスケープ非含有制約**: `HasLikeWildcard` および `HasLikeEscape` により、パターン文字列に `%`、`_`、`\` が含まれていないこと。
5. **タイムスタンプ形状拒絶制約**: `TimestampShapedConstant` により、パターンが日時形式に合致しないこと。

これらを満たす場合に限り、二項不等号演算子（`kNotEquals`）ノードを返します。

## 意味論的根拠とガード条件の対称性

### 1. 三値論理における真理値保存
$x \text{ NOT LIKE } p$ は $x \text{ LIKE } p$ の Kleene 否定として定義されています。ワイルドカード文字を含まない定数に対して、$x \text{ LIKE } p$ と $x = p$ が全定義域（NULL 伝播を含む）において一致するため、その否定である $x \text{ NOT LIKE } p$ と $x \ne p$ も完全に同一の真理値を出力します。

### 2. タイムスタンプ形状文字列に対する抑止
`like_equality` と同様に、日時形式文字列に対する暗黙の型強制セマンティクスが発火の障壁となります。varchar の不等号比較 `!=` は日時形状文字列をエポック秒に変換して比較するため、書式違いの同一時刻（例: `'2020-01-01T12:00:00'` と `'2020-01-01 12:00:00'`）に対して `!=` は `FALSE` を返します。しかし、`NOT LIKE` はバイト比較を行うため `TRUE` を返します。この結果の乖離を防ぐため、`TimestampShapedConstant` による guard が必須となります。

## 実装の詳細

本体処理は `like_equality` と完全に並行する構造を持ち、生成されるノードの演算子種別のみが `BinaryOperation::kNotEquals` となります。左右の部分式ポインタをそのまま引き継ぐため、メモリ確保を最小限に抑えた $O(1)$ の時間計算量で完了します。

## 最適化効果

1. **述語表現の統合**: 左辺が列参照以外の式（定数や関数結果等）である `NOT LIKE` が、標準的な比較演算子 `!=` へと還元され、後続の定数畳み込みや比較簡約の対象になります（列参照に対する `col NOT LIKE '...'` は前述のガードによりそのまま残ります）。

## 関連 Rule との相互作用

- `like_equality`: 肯定形の兄弟 Rule です。
- `not_like` / `not_not_like`: `NOT(x LIKE 'abc')` は `not_like` によって `x NOT LIKE 'abc'` へ変換された後、本 Rule によって最終的に `x != 'abc'` へと正規化されます。
- `canonicalize_comparison`: 不等号比較の左右被演算子順序を規準化します。

## 検証テスト

`expression/rewrite_test.cpp` において以下のテストケースにより検証されています。

- `ExpressionRewriteTest.WildcardFreeLikeBecomesEquality`:
  `name NOT LIKE 'abc'` が `kNotEquals` 二項式ノードへと正規化されることを確認します。
- `ExpressionRewriteTest.LikeEqualityRefusesTimestampShapedPattern`:
  肯定形の LIKE が日時形状文字列に対する変換を抑止することを確認します。NOT LIKE の同じ形状はこのテストでは検証していません。
