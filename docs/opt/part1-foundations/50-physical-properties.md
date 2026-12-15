# 第50章 PhysicalProperties — 要求の伝播と enforcement

- 状態: draft / 執筆基準リビジョン: `3880673` (2026-09-12)

`PhysicalProperties` は、必要なソート順や行位置などを親ノードから子ノードへ
伝えるデータ構造です。この章では、`plan/cascades.hpp` の構造体、
`SearchEngine::RequiredChildProperties` による要求変換、要求を満たさない
計画に加えるコストを説明します。

## 50-1. `PhysicalProperties` — 実行結果に対する物理要求

`PhysicalProperties` は、プランの出力行に対する物理的な制約やヒントを表します（`plan/cascades.hpp`）。

```cpp
struct PhysicalProperties {
  bool require_row_position{false};
  bool wait_for_write_intent{true};
  std::vector<ColumnName> ordering;
  std::vector<bool> sort_ascending{};
  std::vector<std::optional<bool>> sort_nulls_first{};
  std::string collation{};
  // Upper bound on interesting output rows (OFFSET + LIMIT) when the required
  // ordering is delivered; enables Top-K costing on ordered scans.
  size_t limit_hint{std::numeric_limits<size_t>::max()};
  AccessMethod access_method{AccessMethod::kAny};
  bool distinct{false};

  [[nodiscard]] std::string Key() const;
  bool operator==(const PhysicalProperties&) const = default;
};
```

各フィールドの定義と役割は以下のとおりです。

- **`require_row_position`**: ページ内における物理行位置（RID）を保持して出力することを要求する真偽値。`UPDATE` や `DELETE` 文の対象走査で、更新・削除する行を特定するために使います。ハッシュ結合など、行位置を保持できない演算子はこの要求を満たせません。
- **`wait_for_write_intent`**: MVCC における書き込み意図（write-intent）の解消を待機するかどうかを指定します。スキャン時の同時実行制御動作を決定します。
- **`ordering`、`sort_ascending`、`sort_nulls_first`、`collation`**: 出力行に求められるソート順序を指定します。列名の配列、昇順/降順のフラグ列、NULL の配置規則、および文字列照合順序（collation、空文字列はエンジン既定のバイナリ順）で構成されます。
- **`limit_hint`**: 必要な最大行数の上限値（OFFSET ＋ LIMIT）。要求されたソート順序を提供する走査において、Top-K 探索によるコスト削減を見積もるために用いられます。上限がない場合は `size_t` の最大値が設定されます。
- **`access_method`**: 利用可能なアクセスパスに対する選好ヒント（全表走査かインデックス走査の優先か）を示します。
- **`distinct`**: 出力行が一意（重複なし）であることを要求する属性です（`Distinct` 実装や一意性伝播で使用されます）。

`Key()` メソッドは、これら 9 フィールドのみをエスケープ付きで連結した文字列を生成します（`plan/cascades_search.cpp` の `PhysicalProperties::Key()`）。未使用の予約フィールドは撤去されており、`(Group, 物理要求)` のキャッシュキーとして一意に識別されます。

## 50-2. 初期要求の生成 — クエリ根ノードの物理特性

物理要求の起点は、クエリ全体の構文解析結果に基づいて `plan/optimizer.cpp` の `Optimizer::Optimize` で構築されます。

```cpp
  cascades::PhysicalProperties properties;
  properties.require_row_position = query.require_row_position_;
  properties.wait_for_write_intent = query.wait_for_write_intent_;
  properties.access_method = options.access_method;
  if (query.order_expressions_.size() == query.order_ascending_.size() &&
      !query.order_expressions_.empty()) {
    std::vector<ColumnName> ordering;
    bool all_columns = true;
    for (const Expression& order : query.order_expressions_) {
      if (order->Type() != TypeTag::kColumnValue) {
        all_columns = false;
        break;
      }
      ordering.push_back(order->AsColumnValue().GetColumnName());
    }
    if (all_columns) {
      properties.ordering = std::move(ordering);
      properties.sort_ascending = query.order_ascending_;
      properties.sort_nulls_first = query.order_nulls_first_;
    }
  }
  if (query.limit_count_ != 0) {
    properties.limit_hint =
        query.limit_offset_ >
                std::numeric_limits<size_t>::max() - query.limit_count_
            ? std::numeric_limits<size_t>::max()
            : query.limit_offset_ + query.limit_count_;
  }
```

- **単純列による ORDER BY のみ要求化される**: ソートキーが単一の列参照である場合のみ `properties.ordering` に設定されます。計算式（`ORDER BY a + b` など）が含まれる場合は物理要求としては下位へ伝播させず、最上位のソート演算子（SortExecutor）に解決を委ねる。
- **`limit_hint` の計算**: `limit_count_ != 0` のときのみ `limit_offset_ + limit_count_` を算出して最大読み出し行数を下位へ伝達します（`OFFSET` のみで `LIMIT` なしのときは無制限のまま `SIZE_MAX` を維持）。

## 50-3. `RequiredChildProperties` — 親ノードから子ノードへの要求変換

親ノードの物理要求を、そのまま子ノードへ渡せるとは限りません。演算子の性質に
応じて要求を変換します（`plan/cascades_search.cpp` の
`SearchEngine::RequiredChildProperties`）。

**1. データソース演算子**:
`kScan` や `kValues` など子ノードを持たない演算子は、空の配列を返します。

**2. 結合演算子**:
2 つの子を持つ結合ノード（`kJoin`、`kOuterJoin` 等）は、子ノードに対する順序要求を解除します。
```cpp
    case LogicalOperator::kJoin:
      if (expression.children.size() == 1) {
        PhysicalProperties child = required;
        child.limit_hint = std::numeric_limits<size_t>::max();
        return {child};
      }
      return {PhysicalProperties{}, PhysicalProperties{}};
```
結合処理は一般に入力行の順序を保存しないため、親の順序要求を子ノードへ
渡しません（単一子の退化形では順序要求を引き継ぎつつ `limit_hint` を消去します）。ソート済み入力を必要とする MergeJoin は、実装 Rule の中で
適切な子プランを選びます。

**3. 集約演算子**:
```cpp
    case LogicalOperator::kAggregation:
      return {PhysicalProperties{}};
```
集約は入力行をまとめ直すため、入力の順序と物理行位置を出力へ引き継ぎません。
RequiredChildProperties は順序・行位置などの親要求を子へ渡さず、空の要求を返します。ただし探索側は別途、グルーピング列や window-style partition 列に沿った ordered child property も候補に加えて比較し、sort aggregate などで活用できます。

**4. 単項のフィルタ・変形演算子および `kLimit`**:
```cpp
    case LogicalOperator::kLimit: {
      PhysicalProperties child = required;
      if (expression.limit_count == 0) {
        child.limit_hint = std::numeric_limits<size_t>::max();
      } else {
        const size_t effective_count =
            std::min(expression.limit_count, required.limit_hint);
        child.limit_hint =
            expression.limit_offset >
                    std::numeric_limits<size_t>::max() - effective_count
                ? std::numeric_limits<size_t>::max()
                : expression.limit_offset + effective_count;
      }
      return {child};
    }
    case LogicalOperator::kSelection:
    case LogicalOperator::kDistinct:
    case LogicalOperator::kWindow:
    case LogicalOperator::kUnnest: {
      PhysicalProperties child = required;
      child.limit_hint = std::numeric_limits<size_t>::max();
      return {child};
    }
```
`kSelection`・`kDistinct`・`kWindow`・`kUnnest` は行の相対順序を保つため親の順序要求を子へ伝達しますが、子の走査が `limit_hint` で早期打ち切りされるとフィルタや重複除去後に必要な行数が不足するため、`limit_hint` は `max`（無制限）へ消去します。`kLimit` は `limit_count == 0`（OFFSET のみ）では無制限とし、有限の `limit_count` がある場合は `limit_offset + min(limit_count, required.limit_hint)` で子要求の `limit_hint` を上限化します。

**5. 集合演算子**:
```cpp
    case LogicalOperator::kUnion:
    case LogicalOperator::kUnionAll:
      return std::vector<PhysicalProperties>(expression.children.size(),
                                             PhysicalProperties{});
```
集合演算は入力間の順序を大域的に保存しないため、すべての子ノードに対する要求を空とします。

**6. ソート演算子（`kSort`）**:
```cpp
    case LogicalOperator::kSort: {
      PhysicalProperties child = required;
      child.ordering.clear();
      child.sort_ascending.clear();
      child.sort_nulls_first.clear();
      child.collation.clear();
      child.limit_hint = std::numeric_limits<size_t>::max();
      return {child};
    }
```
ソート演算子自身が出力行の整列順を確立するため、入力側に対する順序要求（`ordering`・`sort_ascending`・`sort_nulls_first`・`collation`）および `limit_hint` は解除されます。ただし、行位置の保持要求（`require_row_position`）はそのまま子ノードへ伝播します。

**7. Top-N 演算子（`kTopN`）**:
```cpp
    case LogicalOperator::kTopN: {
      PhysicalProperties child;
      child.require_row_position = required.require_row_position;
      child.wait_for_write_intent = required.wait_for_write_intent;
      child.access_method = required.access_method;
      // ...(ソートキー列と CollationOfExpression から child.ordering /
      //    child.collation を設定; 明示 collation が無ければ OptimizeGroupImpl で
      //    CollationOfColumnsInMemo により列定義の collation を補完)...
      const size_t effective_count =
          std::min(expression.limit_count, required.limit_hint);
      child.limit_hint =
          expression.limit_offset >
                  std::numeric_limits<size_t>::max() - effective_count
              ? std::numeric_limits<size_t>::max()
              : expression.limit_offset + effective_count;
      return {child};
    }
```
Top-N 演算子は、自身の整列キーと照合順序を子ノードに対する順序要求として提示します（`CollationOfExpression`、またはスキーマ定義側の `CollationOfColumnsInMemo` で補完）。さらに `OptimizeGroupImpl` は混合向き等のため全キーより短い先頭プレフィックス要求も候補に加え、`sort_incremental` が利用できるようにします。下位のインデックス走査がその順序を自律的に満たせる場合、上位ヒープの構築が不要となり、推定コストが大幅に低減されます。

**8. 射影演算子（`kProjection`）**:
```cpp
    case LogicalOperator::kProjection: {
      PhysicalProperties child = required;
      if (!child.ordering.empty()) {
        // target_list を逆引きし、出力列名を基底の入力列名へ変換する
      }
      return {child};
    }
```
親ノードから指定された順序要求は出力列名で記述されています。そのため、射影リスト（`target_list`）を参照して入力側の列名へ変換し、子ノードへ渡します。計算式などにより入力列へ一意に逆引きできないキーがある場合は、順序要求の伝播を打ち切り、上位側で整列演算子を追加します。

## 50-4. 要求の執行（Enforcement）と候補のスコア

下位ノードから得た物理プランが親ノードの要求順序を満たさない場合、オプティマイザは不足分を候補の比較スコアに反映します（D6 規律）。

```cpp
        double score = cost;
        // Property-driven ordering decision (D6): alternatives that cannot
        // deliver the required ordering carry the sort the engine would have
        // to insert; the engine-side SortExecutor remains the safety net.
        if (needs_ordering &&
            (!alternative.plan->IsOrderedBy(required_order, required_ascending,
                                            properties.sort_nulls_first) ||
             !SatisfiesOrderingCollation(alternative.plan, properties))) {
          const double rows = std::max(0.0, alternative.estimated_rows);
          score += rows * std::log2(std::max(2.0, rows));
        }
```

- 各物理プランは自身が保証する順序を `IsOrderedBy` で判定します。要求は `properties.ordering` から組み立てた `required_order` / `required_ascending` と `properties.sort_nulls_first` で表し、クエリの `order_expressions_` を直接参照しません。順序が足りない場合に加えて、照合順序が要求を満たさない場合（例: `COLLATE 'und:ci'` の順序をバイナリ順序で代用できない場合）も `SatisfiesOrderingCollation` が偽となり罰則が入ります。いずれの場合も実行エンジン側でソート演算子を補完することを想定し、ソートコスト $N \log_2 N$ を候補の比較スコアに加算します。`BestPlan::cost` には加算前の推定コストを保存します。
- 実行エンジンは必要なソートを最後に補うため、コスト見積もりに誤差があっても出力順序は保たれます。

このスコア計算により、要求順序を自然に満たす計画と、後からソートが必要な
計画を同じ基準で比較できます。第 60 章では、論理 Rule と実装 Rule を安全に
追加・管理するための D5 監査、事前条件ゲート、検証方法を説明します。
