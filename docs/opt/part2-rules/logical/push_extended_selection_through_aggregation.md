# push_extended_selection_through_aggregation

- 状態: draft / 執筆基準: `phase3-complete` 以降 (2026-12-14)
- 定義位置: `plan/cascades_predicate_rules.cpp` の `RegisterPredicateAndJoinRules()`（`plan/cascades.cpp` の `RuleSet::Default()` から登録、登録名 `"push_extended_selection_through_aggregation"`）

## 概要

`push_extended_selection_through_aggregation` は、[push_selection_through_aggregation](push_selection_through_aggregation.md) を拡張し、`LIKE` / `NOT LIKE`、浮動小数点（`DOUBLE`）の算術・比較、全領域で例外を出さない安全なスカラ関数、およびグループキーへ一意解決できる非修飾列名を含む述語を `Aggregation`（`GROUP BY`）の下へ安全に押し込む論理変換 Rule です。

標準の `push_selection_through_aggregation` が `SafePlannerExpression`（主に比較と厳格な算術のみ）に制限しているのに対し、本 Rule は `SafeExtendedPlannerExpression` と照合順序・例外安全チェックを追加することで、より多くのグループキー条件をスキャン・集約前段のフィルタへ降ろせるようにします。

## 変換前後の関係

```mermaid
graph TD
  subgraph before["変換前: 拡張述語が集約の後ろにある"]
    S0["Selection: url LIKE '%.jp' AND COUNT(*) > 1"] --> A0["Aggregation (GROUP BY url)"]
    A0 --> X0["Scan t"]
  end
  subgraph after["変換後: 安全な拡張述語を集約の下へ押し込み"]
    S1["Selection: COUNT(*) > 1"] --> A1["Aggregation (GROUP BY url)"]
    A1 --> S2["Selection: url LIKE '%.jp'"]
    S2 --> X1["Scan t"]
  end
```

## 適用条件

パターンは `Selection(Aggregation(Any(), "agg"))`、`target` は `LogicalOperator::kSelection` です。`plan/cascades_predicate_rules.cpp` では以下の条件がすべて検査されます。

1. **グループ化集約の限定（スカラ集約は除外）**: `aggregation.grouping_sets` が空でなく、`kColumnValue` のグループキーが少なくとも 1 つ存在すること（グループなしのスカラ集約は空入力で 1 行返すため押し下げ不可）。
2. **ループ防止**: 子グループ `input` の `tag` が `"sel-below-agg:"` で始まらないこと。
3. **写像表 `grouping` の構築**:
   - `aggregation.target_list` のうち集約関数を含まず、かつ `TouchedColumns()` が非空で全列が `group_key_cols` に一致する式を `grouping` に登録。
   - さらに `aggregation.grouping_sets` の各 `kColumnValue` 列自体も未登録なら補完。
4. **列解決関数 `map_col`**: まず `col` が完全名または `ColumnValue` として `grouping` に一致するものを探し、非修飾名（`col.schema.empty()`）の場合は一意に一致し、かつ複数候補が存在してもすべて同一式（`ToString()` 一致）である場合だけ解決を許可します。
5. **拡張述語ゲート**: 各連言に対して次を検証します。
   - `SafeToReduceEvaluationCount(conjunct)` が真である（揮発性関数や例外送出の可能性がある式は不可）。
   - `RewriteColumnsWithMap(conjunct, map_col)` が成功し、`!ContainsAggregate(*rewritten)` である。
   - `CollationOfExpression(*rewritten) == Collation::kNone` である（非バイナリ照合順序による同値類不一致を防ぐ）。
   - `SafeExtendedPlannerExpression(memo, *rewritten)` が真である。
6. **責任分離（二重適用回避）**: `!pushed.empty()` に加え、少なくとも 1 つの連言が標準の `!SafePlannerExpression(memo, *rewritten)` を満たす（`any_extended == true`）こと。

```cpp
            if (rewritten && !ContainsAggregate(*rewritten) &&
                CollationOfExpression(*rewritten) == Collation::kNone &&
                SafeExtendedPlannerExpression(memo, *rewritten)) {
              if (!SafePlannerExpression(memo, *rewritten)) {
                any_extended = true;
              }
              pushed.push_back(*rewritten);
            } else {
              residual.push_back(conjunct);
            }
```

## 意味論的根拠（三値論理・Collation・例外安全性）

- **なぜ `Collation::kNone` と `SafeToReduceEvaluationCount` を課すか**: `GROUP BY k` で `k` が `und:ci` 照合順序を持つ場合、代表行の文字列の大文字小文字は元の行ごとに異なり得ます。そのためバイナリ（文字通りの文字種）を区別する `LIKE` 等を集約の下に押し込むと、本来同じグループに入る行の片方だけが落ちる誤りが生じ得ます。`CollationOfExpression == kNone` を要求することでこれを防ぎます。また `SafeToReduceEvaluationCount` と `SafeExtendedPlannerExpression` により、0 除算や型キャスト失敗などが集約前倒しで誤発火・消滅することを防ぎます。
- **なぜ `any_extended` をチェックするか**: すべての連言が標準の `SafePlannerExpression` に収まるケースは既にある `push_selection_through_aggregation` が処理するため、同じ変換を重複登録しないよう役割を棲み分けています。

## 実装の詳細

押し込み可能連言 `CombineConjuncts(pushed)` を包む派生グループ `filtered`（タグ `"sel-below-agg:" + GroupIdsTag({input}) + ...`）を作成します。

- `residual`（集約後に残すべき `HAVING` 連言など）が空なら、親 `group` に `kAggregation`（子は `filtered`）を直接追加します。
- `residual` が非空なら、派生グループ `new_agg`（タグ `"agg-after-sel-push:" + ...`）に `kAggregation` を追加し、親 `group` に `kSelection({new_agg}, CombineConjuncts(residual))` を追加します。

## 最適化効果

- 文字列 `LIKE` や `DOUBLE` 範囲比較・スカラ関数を含む `HAVING` 述語を集約前のスキャン段階まで押し下げることができ、後続の `push_selection_into_scan` によってゾーンマップやプリフィックス検索（SARG）・SIMD スキャンフィルタに乗せることが可能になります。

## 関連 Rule との相互作用

- [push_selection_through_aggregation](push_selection_through_aggregation.md): 標準 `SafePlannerExpression` 範囲を受け持つ基本 Rule です。
- [push_selection_into_scan](push_selection_into_scan.md): 押し下げられた `sel-below-agg:` グループ配下の `Selection` をスキャングループの `filter` に吸収します。

## 検証テスト

- `plan/cascades_test_part4.cpp`:
  - `CascadesTest.OuterJoinRightSelfEqualityDoesNotCertifyLeftCandidateKey`: 関連する `sel-below-agg:` 派生タグ生成を含む集約下述語プッシュダウン・ゲートを検証。
- `plan/cascades.cpp` / `plan/cascades_predicate_rules.cpp`: `RuleSet::Default()` に登録されており、`cascades_rules_coverage_test.cpp` を含む規則カバレッジ試験の対象です。
