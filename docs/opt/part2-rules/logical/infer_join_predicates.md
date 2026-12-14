# infer_join_predicates

> 本 Rule は旧 `infer_join_predicates` と旧 `inferred_inequality_pushdown` を統合した論理ルールです。現行実装では `InferJoinPredicates` が等値比較・不等号・`IN`・`IS NOT NULL`・定数 `LIKE` パターンを一括で下流スキャン／グループへ推論・伝播します。

## 基本情報

- 状態: verified / 実装準拠
- 定義位置: `plan/cascades.cpp` の `RuleSet::Default()`（実際の推論・伝播ロジックは `InferJoinPredicates`、型／照合順序ガードは `ColumnsProvenDifferentType`・`ColumnHasNonBinaryCollation`、分岐安全性判定は `SelectionMayStrengthenSharedScans` に委譲）
- 対象論理演算子: `LogicalOperator::kJoin`（パターン `Join()`）
- 関連 Lean 検証: `lean/TinylambOpt/ScalarOverflowAndCoreAlgebra.lean`（定理 `same_domain_infer_join_constants_and_inequalities_sound` および反例補題 `cpp_cross_type_int64_double_nontransitive_bug`）

## 概要

`infer_join_predicates` は、`JOIN` の結合述語および参加グループのフィルタから、他方の入力側だけで評価できる定数比較述語や非 NULL 制約を推論し、下位の `Memo` グループ（スキャンやサブツリー側の `Group::filter`）へ複製・追加します。

以前は等式のみを扱う `infer_join_predicates` と不等号を扱う `inferred_inequality_pushdown` に分かれていましたが、現在は単一のルール `"infer_join_predicates"` と `InferJoinPredicates(Memo&, const Expression&)` に統合されています。ただし、共有スキャンを誤って強化しないための構造ガードと、型・照合順序が異なる列間の非推移的推論を防ぐセマンティックガードを備えています。

## 適用ガードと変換ロジック

### 1. ルール登録と事前ガード

`RuleSet::Default()` では `LogicalOperator::kJoin` に対して以下のように登録されています。

```cpp
AddRule(Rule(
    "infer_join_predicates", Join(),
    [](const Bindings&, Memo& memo, GroupId group,
       const LogicalExpression& expression) {
      if (SelectionMayStrengthenSharedScans(memo, group) &&
          expression.predicate) {
        InferJoinPredicates(memo, *expression.predicate);
      }
    },
    LogicalOperator::kJoin));
```

- `expression.predicate` が存在すること（クロス結合でないこと）。
- `SelectionMayStrengthenSharedScans(memo, group)` が `true` を返すこと（`SEMI` / `ANTI` / `OUTER` 結合や共有サブツリー境界などで、下位グループのフィルタ強化が別ブランチへ漏洩しない構造であること）。

### 2. 推論対象となる述語パターン (`InferJoinPredicates`)

`InferJoinPredicates` は結合述語および等価クラスから列間の同値関係（`a.x = b.y`）と片側列の制約を収集し、以下の述語形式を反対側の列へ推論します。

- 二項比較演算子 (`BinaryExpression`):
  - `BinaryOperation::kEquals` (`=`)
  - `BinaryOperation::kNotEquals` (`!=` / `<>`)
  - `BinaryOperation::kLessThan` (`<`)
  - `BinaryOperation::kLessThanEquals` (`<=`)
  - `BinaryOperation::kGreaterThan` (`>`)
  - `BinaryOperation::kGreaterThanEquals` (`>=`)
- `IN` 定数リスト (`InExpression`)
- `IS NOT NULL` 制約（`IsNotNull` 相当の単項判定および比較から含意される非 NULL 性）
- `LIKE` 定数パターン（定数文字列パターンに対するプレフィックス・文字照合制約）

### 3. 型・照合順序の安全性ガード

列 `left` と列 `right` の等値条件を通じて述語を伝播する際、カタログスキーマ情報が `Memo::GetTableSchemas()` に存在する場合は以下を検証します。

- `ColumnsProvenDifferentType(memo, left, right)`:
  - 両列の `Column::Type()` が異なる場合（例: `INT64` と `DOUBLE` における `2^53 + 1` vs `2^53` のように推移律が成り立たない異型数値比較）、または `Column::GetCollation()` が異なる場合（例: バイナリ照合 `VARCHAR` と `und:ci` 照合 `VARCHAR`）には、誤った推移推論を抑止します。
  - スキーマ情報を持たない合成 `Memo` 単体テストなど（`left.schema` または `right.schema` が空）では従来の型未検査パスを許容します。
- `ColumnHasNonBinaryCollation`: 非バイナリ照合順序を持つ列に対して、バイト順や定数パターンの意味論が変化しないよう整合性を確認します。

```mermaid
graph TD
  Join["LogicalOperator::kJoin (predicate あり)"] --> Guard1{"SelectionMayStrengthenSharedScans(memo, group)?"}
  Guard1 -- "false" --> Skip["推論を抑止"]
  Guard1 -- "true" --> Extract["InferJoinPredicates: 等価列・制約収集 (=, !=, <, <=, >, >=, IN, IS NOT NULL, LIKE)"]
  Extract --> Guard2{"ColumnsProvenDifferentType(memo, left, right)?"}
  Guard2 -- "true" --> NoPropagate["異型・異照合列間の推論をスキップ"]
  Guard2 -- "false" --> Push["相手側 Group の filter へ推論述語を追加"]
```

## 関連 Rule との相互作用

- [`inferred_inequality_pushdown`](inferred_inequality_pushdown.md): 旧不等号推論ルールのドキュメントです。現在は本ルール `"infer_join_predicates"` へ統合されており、互換リンク先として残されています。
- [`join_predicate_transitivity`](join_predicate_transitivity.md): 結合条件内の `列 = 列` ペアの推移閉包から新しい等式ペアを導出し、本ルールが伝播できる経路を広げます。
- [`push_selection_into_scan`](push_selection_into_scan.md) / [`split_selection_over_join`](split_selection_over_join.md): 上位の選択演算から定数述語や `IN` / `LIKE` / `IS NOT NULL` 述語をスキャンや結合グループへ運び、本ルールと協調して結合前フィルタリングを強化します。
- [`redundant_join_predicate_elimination`](redundant_join_predicate_elimination.md): 推論・伝播後に結合条件側で冗長となった述語を整理します。

## 検証テスト

- `plan/cascades_test_part1.cpp`:
  - `CascadesTest.InferJoinPredicatesCopiesConstantsAcrossEquals`: `a.x = 1` および `a.x = b.y` から、`b` グループの `filter` に `b.y = 1` が導出・登録されることを検証します。
  - `CascadesTest.DefaultRulesIncludePredicateAndProjectionTransforms`: `RuleSet::Default()` に `"infer_join_predicates"` が登録されていることを検証します。
- `plan/cascades_test_part4.cpp`:
  - `AuditJoinInferenceDoesNotStrengthenBranchLocalScans`: ブランチローカルまたは共有境界のある結合において、誤ったフィルタ強化が発生しないことを検証します。
