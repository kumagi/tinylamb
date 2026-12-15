# self_join_agg_to_window

- 状態: draft / 執筆基準: `phase3-complete` 以降 (2026-12-14)
- 定義位置: `plan/cascades_aggregate_rules.cpp` の `RegisterAggregateAndWindowRules()`（`plan/cascades.cpp` の `RuleSet::Default()` から登録、登録名 `"self_join_agg_to_window"`）

## 概要

`self_join_agg_to_window` は、同一実表 `T` に対する「詳細行スキャン `s`」と「`GROUP BY g` による集約結果 `b`」を `s.g = b.g` で自己内部結合し、その集約列 `b.agg_out` を用いてフィルタ・射影するパターンを、単一スキャンとパーティション付きウィンドウ関数（`<AGG>(arg) OVER (PARTITION BY s.g)`）＋明示的な `s.g IS NOT NULL` フィルタへ変換する論理変換 Rule です。

自己結合を 1 回のスキャンとウィンドウ評価に畳み込むことで、二重走査と結合処理の両方を排除します（TPC-DS Q1 / Q30 / Q65 / Q81 相当の相関自己集約比較パターン）。

## 変換前後の関係

```mermaid
graph TD
  subgraph before["変換前: 同一テーブルと自身の GROUP BY の自己結合"]
    P0["Projection"] --> S0["Selection (s.g = b.g AND s.v > b.agg_v)"]
    S0 --> J0["Join"]
    J0 --> SS["Scan s (table T)"]
    J0 --> AG["Aggregation GROUP BY b.g"]
    AG --> SB["Scan b (table T)"]
  end
  subgraph after["変換後: 単一スキャン + Window + IS NOT NULL ガード"]
    P1["Projection ($self_win_agg_v へ置換)"] --> S1["Selection (s.g IS NOT NULL AND s.v > $self_win_agg_v)"]
    S1 --> W1["Window AGG OVER (PARTITION BY s.g)"]
    W1 --> SW["Scan T (1 回のみ)"]
  end
```

## 適用条件

パターンは `Projection(Any("input"))`、`target` は `LogicalOperator::kProjection` です。主なガード条件は次のとおりです（`plan/cascades_aggregate_rules.cpp`）。

1. **構成形状**: `Projection` の子に `kSelection`（タグが `"self_join_win_sel:"` でない）があり、その子にフィルタなし単一表の `kJoin`（2 子 `s_id`, `agg_id`、左右両順を試行）があること。
2. **詳細側 `s` の条件**: 1 リレーション（`relations.size() == 1`）、scan filter なし、`!sample_barrier`。
3. **同一実表の証明**: カタログスキーマ解決マップ `memo.GetTableSchemas()` を通じ、`s_id` 側のスキャンと `agg_id` の子 `b_scan_id`（同じく 1 リレーション・scan filter なし・`!sample_barrier`）の双方が同一物理テーブル名 `shared_table` を参照していること（別名だけの見かけ上の同一性や別テーブルの偶発的合致を拒否します）。
4. **集約の限定**: `agg_expr` が `HAVING` なし・単一列 `GROUP BY gk_col`（`partition_by` 指定時は同じ列のみ許容）であり、`target_list` は `gk_col` と 1 つの集約関数（`SUM`/`AVG`/`MIN`/`MAX`/`COUNT`、`DISTINCT`・`WHERE` フィルタ・グループ文脈修飾なし、引数は安全かつ `b_rel` 由来）のみを含むこと。
5. **`DOUBLE` キーの除外**: `ResolveMemoColumnType(memo, s_rel.gk_col)` が `ValueType::kDouble` の場合は適用しません。
6. **結合・選択連言の厳密性**: 全連言に `s.gk = b.gk` の等値条件が少なくとも 1 つ含まれ、残りのすべての式および親 `Projection` 内の式が `b` の他の列（サブクエリ・別集約・ウィンドウを含む式）を参照せず `agg_out_name` / `s` の列へ安全に写像できること。

## 意味論的根拠と `IS NOT NULL`・`DOUBLE NaN` ガード

Lean 証明 `lean/TinylambOpt/UnionAndJoinRewrites.lean` の `self_join_group_agg_to_window_sound` および `self_join_agg_window_null_key_bug` に基づきます。

- **`s.g IS NOT NULL` の必要性**: 元の自己内部結合では `s.g = b.g` により `g` が `NULL` の行は `UNKNOWN` となって脱落しますが、`Window` の `PARTITION BY s.g` は `NULL` 同士を 1 つのパーティションにまとめて残してしまいます。そこで書き換え後の `Selection` に `UnaryOperation::kIsNotNull(s.g)` を必ず補います。
- **なぜ `DOUBLE` キーを除外するか**: グループ化 / ウィンドウの `PARTITION BY` では `NaN` と `NaN` が同値パーティションに集約される一方、内部結合の `=` では `NaN = NaN` が `FALSE` となります。単に `IS NOT NULL` を足すだけでは `NaN` キーが生き残って意味が変わるため、`DOUBLE` キーは安全側として対象外にしています。

## 実装の詳細

親 `Projection` グループのリレーション集合 `{s_rel, b_rel}` を保持する派生グループ列として次の 3 段階を構築し、親グループへ置換後の `kProjection` を追加します。

1. `self_join_win_base:` グループに単一 `LogicalOperator::kScan`（`shared_table`）を追加。
2. `self_join_win:` グループに `LogicalOperator::kWindow`（関数名 `SUM`/`AVG`/`MIN`/`MAX`/`COUNT`、引数内の `b_rel` を `s_rel` へ `rebind_rel`、出力列名 `"$self_win_" + agg_out_name`、`partition_by = {s_rel.gk}`）を追加。
3. `self_join_win_sel:` グループに `s_rel.gk IS NOT NULL` と `map_agg_refs` で書き換えた連言の `kSelection` を追加し、書き換え済み `mapped_proj` の `kProjection` を親グループへ追加します。

## 最適化効果

- 自己結合と前段の `GROUP BY` ハッシュ/ソート集約を削除し、単一パススキャン＋パーティション付きウィンドウ評価に置き換えるため、I/O 量・メモリ消費量・結合プローブが半減以下になります。

## 関連 Rule との相互作用

- `self_join_elimination`: 集約を挟まない主キー自己結合を単一スキャンへ統合します。
- `push_selection_through_window` / `window`: 変換後に生成された `Selection` / `Window` に対してさらにパーティション述語プッシュダウンや物理ウィンドウ演算子が適用されます。

## 検証テスト

- `plan/cascades_test_part4.cpp`:
  - `CascadesTest.TpcdsOuterToAntiThroughInnerAndSelfJoinWindowAndEagerDistinct`: 同一実表 `sales` に対するエイリアス `sales_1` と `sales_2` の自己集約結合が `self_join_win_sel:` を介したウィンドウ計画へ変換される一方、物理的に異なる実表同士では変換が抑止されることを検証。
