# 目次 & 進捗トラッカー — tinylamb Cascades オプティマイザ解説

2026-10-02 更新: 到達しない・重複する登録を撤去しました。全件一覧と判断は
[ルール監査](../optimizer_rule_audit.md)を参照してください。

- 執筆方針は [AGENTS.md](AGENTS.md)。各ターン開始時に本表を確認し、
  終了時に更新する。
- 状態: **未執筆 / draft / review / done**
- 基準リビジョン: `909b1b5` (2026-11-22)。**引用の検証は現行作業ツリー
  (HEAD `909b1b5` + 未コミット差分を含む)に対して行われている。**
- 第2部のファイルパスは `part2-rules/<種別>/<rule-name>.md`(表では種別列で省略)。
- 分類(A〜K など)は暫定。執筆時に前後してもよい(AGENTS.md §11)。

進捗サマリ: 全 186 ファイル（基礎編 7、第 2 部 177 [論理解説 96（現行 93 本 + 統合済み旧解説 3 本）・実装解説 45（うち統合・改名済み旧章 5 本を含む）・式個別 36]、管理文書 2。2026-12-21 Wave C.0 Part 1 照合）の原稿を保持。現行コードの登録数は **94 論理・44 物理・62 式**ルールです（`batch_nested_loop{,_outer}.md` は統合済み retired、`batch_nested_loop_{semi,anti}.md` は `{semi,anti}_nested_loop` へ改名済みとして注記、`sort_external_merge` は `sort` へ統合、`outer_merge_join` は分離新設。`apply_decorrelate_to_join`・`mark_single_join`・`outer_merge_join`・`semi_nested_loop`・`anti_nested_loop` の新規章、旧章リネーム／整理、論理 RBO/CBO 分離の反映は Part 2 で実施）。
2026-09-20 に全原稿の日本語を再点検し、敬体の統一、重複の削除、直訳調・冗長表現の修正を実施した。内容とコード引用のレビュー状況は、以下の表にある各章の状態で管理する。

## 第1部 基礎編(`part1-foundations/`)

| # | 章 | 状態 |
|---|---|---|
| 10 | Cascades とは / tinylamb の全体フロー | draft |
| 20 | Memo / Group / LogicalExpression | draft |
| 30 | Pattern DSL と Bindings(Rule の書き方) | draft |
| 40 | SearchEngine / コスト / 枝刈り / 縮退 | draft |
| 50 | PhysicalProperties と enforcement | draft |
| 60 | Rule 追加・無効化・事前条件ゲート(D5) | draft |
| 70 | 式書き換え: フレームワーク + 自明な Rule の一括解説 | draft |

70 章で一括解説する式書き換え Rule(34 本、1 本も飛ばさない):
`fold_binary` / `fold_unary` / `fold_in` / `fold_function` / `singleton_in` /
`canonicalize_comparison` / `boolean_identity` / `double_negation` /
`simplify_case` / `and_idempotent` / `or_idempotent` / `identity_add_zero` /
`identity_subtract_zero` / `identity_multiply_one` / `identity_divide_one` /
`canonicalize_add_negative_constant` / `canonicalize_subtract_negative_constant` /
`multiply_by_negative_one` / `combine_repeated_addend` /
`double_negation_arithmetic` / `double_bitwise_negation` /
`reassociate_add_constants` / `reassociate_subtract_constants` /
`reassociate_subtract_add_constants` / `reassociate_add_subtract_constants` /
`dedupe_in_list` / `uniform_case_result` / `empty_in_list` / `abs_of_abs` /
`concat_flatten` / `array_flatten_optimization` /
`canonicalize_boolean` / `pow_identities` / `greatest_least_fold`

## 第2部 Rule リファレンス(`part2-rules/`)

2026-11-11 追加章（作業ツリー照合、review）:

- [constant_unnest_to_values](part2-rules/logical/constant_unnest_to_values.md)
- [limit_prefix_unordered_window](part2-rules/logical/limit_prefix_unordered_window.md)
- [limit_prefix_ordered_window](part2-rules/logical/limit_prefix_ordered_window.md)
- [json_family_constant_fold](part2-rules/expression/json_family_constant_fold.md)

### 論理 Rule(94 本)

| Rule 名 | 分類 | 状態 |
|---|---|---|
| `join_commutativity` | A 結合順序 | draft |
| `join_enumeration` | A 結合順序 | draft |
| `join_associativity_left` | A 結合順序 | draft |
| `join_associativity_right` | A 結合順序 | draft |
| `join_to_cross_if_no_predicate` | A 結合順序 | draft |
| `cross_to_inner_with_predicate` | A 結合順序 | draft |
| `outer_join_associativity` | A 結合順序 | draft |
| `semi_join_commutativity` | A 結合順序 | draft |
| `semi_join_inner_join_reorder` | A 結合順序 | draft |
| `merge_selections` | B フィルタ | draft |
| `push_selection_into_scan` | B フィルタ | draft |
| `split_selection_over_join` | B フィルタ | draft |
| `push_filter_through_distinct` | B フィルタ | draft |
| `push_filter_through_sort` | B フィルタ | draft |
| `push_filter_through_left_join_left_side` | B フィルタ | draft |
| `push_selection_through_projection` | B フィルタ | draft |
| `push_selection_through_aggregation` | B フィルタ | draft |
| `infer_join_predicates` | B フィルタ | [統合後](part2-rules/logical/infer_join_predicates.md)（旧: [範囲ほか](part2-rules/logical/inferred_inequality_pushdown.md)） |
| `infer_filter_from_equivalence_class` | B フィルタ | draft |
| `join_predicate_transitivity` | B フィルタ | draft |
| `dynamic_filter_pushdown_join` | B フィルタ | draft |
| `functional_dependency_filter_reduction` | B フィルタ | draft |
| `unnest_filter_pushdown` | B フィルタ | draft |
| `recursive_termination_predicate_pushdown` | B フィルタ | draft |
| `cast_pushdown_on_comparison` | B フィルタ | draft |
| `extract_year_sargable` | B フィルタ | draft |
| `comparison_self_predicates` | B フィルタ | draft |
| `eliminate_false_selection` | C 削除・簡約 | draft |
| `eliminate_true_selection` | C 削除・簡約 | draft |
| `join_on_false_to_empty` | C 削除・簡約 | draft |
| `join_empty_simplification` | C 削除・簡約 | draft |
| `setop_empty_simplification` | C 削除・簡約 | draft |
| `setop_empty_identity` | C 削除・簡約 | draft |
| `eliminate_sort_under_unordered_consumer` | C 削除・簡約 | draft |
| `no_op_window_elimination` | C 削除・簡約 | draft |
| `self_join_elimination` | C 削除・簡約 | draft |
| `redundant_join_predicate_elimination` | C 削除・簡約 | draft |
| `pk_unique_distinct_elimination` | C 削除・簡約 | draft |
| `not_null_is_not_null_elimination` | C 削除・簡約 | draft |
| `join_identity_dummy` | C 削除・簡約 | draft |
| `merge_projections` | D Projection | draft |
| `push_projection_through_join` | D Projection | draft |
| `push_projection_through_union` | D Projection | draft |
| `push_projection_through_aggregation` | D Projection | draft |
| `merge_limits` | E LIMIT/SORT | draft |
| `push_limit_through_projection` | E LIMIT/SORT | draft |
| `topn_push_through_projection` | E LIMIT/SORT | draft |
| `union_all_push_limit` | E LIMIT/SORT | draft |
| `push_limit_through_left_join` | E LIMIT/SORT | draft |
| `limit_push_through_sort` | E LIMIT/SORT | draft |
| `sort_merge_of_compatible_orders` | E LIMIT/SORT | draft |
| `distinct_over_group_by` | F 集約 | draft |
| `distinct_over_distinct` | F 集約 | draft |
| `distinct_and_group_by_interchange` | F 集約 | draft |
| `count_star_rewrite_on_not_null` | F 集約 | draft |
| `aggregate_union_transpose` | F 集約 | draft |
| `filter_aggregate_pushdown` | F 集約 | draft |
| `split_window` | G ウィンドウ | draft |
| `merge_adjacent_windows` | G ウィンドウ | draft |
| `push_selection_through_window` | G ウィンドウ | draft |
| `unique_semi_to_inner` | H 結合種別 | draft |
| `outer_to_anti_join` | H 結合種別 | draft |
| `right_to_left_outer_join` | H 結合種別 | draft |
| `full_outer_join_decomposition` | H 結合種別 | draft |
| `outer_to_inner_join_on_null_rejecting_filter` | H 結合種別 | draft |
| `in_list_to_semi_join` | H 結合種別 | draft |
| `setop_to_existence_join` | H 結合種別 | [統合後](part2-rules/logical/setop_to_existence_join.md)（旧: [INTERSECT](part2-rules/logical/intersect_to_semijoin.md)・[EXCEPT](part2-rules/logical/except_to_antijoin.md)） |
| `push_semi_join_through_inner_join` | H 結合種別 | draft |
| `push_filter_past_setop` | J 集合演算 | draft |
| `union_to_union_all_plus_distinct` | J 集合演算 | draft |
| `union_all_merge` | J 集合演算 | draft |
| `values_fold_into_union` | J 集合演算 | draft |
| `push_not_through_expression` | K その他 | draft |
| `apply_decorrelate_to_join` | 現行登録 | 未執筆 |
| `topn_push_through_proven_one_to_one_join` | 現行登録 | draft |
| `or_to_union` | 現行登録 | draft |
| `distinct_eager_over_join` | 現行登録 | draft |
| `topn_push_through_union_all` | 現行登録 | draft |
| `window_halo_topn` | 現行登録 | draft |
| `push_topn_with_ties_through_left_join` | 現行登録 | draft |
| `distinct_idempotent_aggregate_elimination` | F 集約 | draft |
| `inner_join_to_semijoin_idempotent_aggs` | F 集約 | draft |
| `having_extremum_bound_pushdown` | F 集約 | draft |
| `outer_to_inner_join_on_null_rejecting_having` | H 結合種別 | draft |
| `eager_aggregation_over_join` | F 集約 | draft |
| `constant_unnest_to_values` | 現行登録 | draft |
| `limit_prefix_ordered_window` | 現行登録 | draft |
| `limit_prefix_unordered_window` | 現行登録 | draft |
| `disjoint_union_group_by_bypass` | F 集約 | [draft](part2-rules/logical/disjoint_union_group_by_bypass.md) |
| `outer_to_anti_join_through_inner_join` | H 結合種別 | [draft](part2-rules/logical/outer_to_anti_join_through_inner_join.md) |
| `self_join_agg_to_window` | G ウィンドウ | [draft](part2-rules/logical/self_join_agg_to_window.md) |
| `eager_distinct_fact_keys_before_join` | F 集約 | [draft](part2-rules/logical/eager_distinct_fact_keys_before_join.md) |
| `limit_push_through_proven_one_to_one_join` | E LIMIT/SORT | [draft](part2-rules/logical/limit_push_through_proven_one_to_one_join.md) |
| `push_extended_selection_through_aggregation` | B フィルタ | [draft](part2-rules/logical/push_extended_selection_through_aggregation.md) |

### 実装 Rule(44 本)

| Rule 名 | 分類 | 状態 |
|---|---|---|
| `full_scan` | スキャン | draft |
| `index_scan` | スキャン | draft |
| `empty` | 供給 | draft |
| `dummy_scan` | 供給 | draft |
| `values` | 供給 | draft |
| `derived_plan` | 供給 | draft（旧ファイル `relational_ir.md`） |
| `selection` | 選択・射影 | draft |
| `projection` | 選択・射影 | draft |
| `nested_loop_join` | 結合 | draft |
| `hash_join` | 結合 | draft |
| `merge_join` | 結合 | draft |
| `index_join` | 結合 | draft |
| `cross_join` | 結合 | draft |
| `outer_nested_loop` | 結合 | draft |
| `outer_hash_join` | 結合 | draft |
| `outer_merge_join` | 結合 | 未執筆 |
| `semi_hash_join` | 結合 | draft |
| `semi_merge_join` | 結合 | draft |
| `anti_hash_join` | 結合 | draft |
| `anti_merge_join` | 結合 | draft |
| `semi_nested_loop` | 結合 | 未執筆（旧 `batch_nested_loop_semi.md` から改名） |
| `anti_nested_loop` | 結合 | 未執筆（旧 `batch_nested_loop_anti.md` から改名） |
| `aggregation` | 集約・DISTINCT | draft |
| `distinct` | 集約・DISTINCT | draft |
| `sort_distinct` | 集約・DISTINCT | draft |
| `skip_scan_distinct` | 集約・DISTINCT | draft |
| `sort` | ソート・行制限 | draft |
| `topn` | ソート・行制限 | draft |
| `limit` | ソート・行制限 | draft |
| `union` | 集合演算 | draft |
| `union_all` | 集合演算 | draft |
| `intersect` | 集合演算 | draft |
| `intersect_all` | 集合演算 | draft |
| `except` | 集合演算 | draft |
| `except_all` | 集合演算 | draft |
| `unnest` | その他 | draft |
| `apply` | その他 | draft |
| `recursive_cte` | その他 | draft |
| `window` | その他 | draft |
| `sample` | 現行登録 | done |
| `sort_incremental` | 現行登録 | draft |
| `band_join` | 現行登録 | draft |
| `mark_single_join` | 現行登録 | 未執筆 |
| `late_materialization_join` | 現行登録 | draft |

### 式書き換え Rule — 個別章(旧 70 本時点のトラッカー: 個別 36 本＋第 70 章 34 本。現行 62 本の全件一覧は [ルール監査](../optimizer_rule_audit.md) を参照、個別章・70 章の棚卸しは Part 2 で改訂予定)

| Rule 名 | 状態 |
|---|---|
| `json_family_constant_fold` | review |
| `de_morgan` | draft |
| `not_comparison` | draft |
| `not_like` | draft |
| `not_not_like` | draft |
| `not_is_null` | draft |
| `not_is_not_null` | draft |
| `xor_boolean_identity` | draft |
| `xor_to_or_and_not` | draft |
| `absorption_and` | draft |
| `absorption_and_reversed` | draft |
| `absorption_or` | draft |
| `absorption_or_reversed` | draft |
| `like_equality` | draft |
| `not_like_equality` | draft |
| `is_null_of_null_check` | draft |
| `is_not_null_of_null_check` | draft |
| `collapse_nested_identical_cast` | draft |
| `factor_or_common_and` | draft |
| `nullif_to_case` | draft |
| `contradiction_from_null_eq` | draft |
| `in_single_null` | draft |
| `not_in_null_semantics` | draft |
| `boolean_eq_true_false_three_valued` | draft |
| `coalesce_and_nullif_simplification` | draft |
| `datetime_and_string_fold_extent` | draft |
| `json_path_constant_fold` | draft |
| `numeric_widening_cast` | draft |
| `or_of_ranges_to_in` | draft |
| `interval_normalize` | draft |
| `predicate_pushdown_case` | draft |
| `inner_join_not_null_inference` | draft |
| `regexp_prefix_extraction` | draft |
| `deterministic_function_cse` | draft |
| `boolean_filter_pullup` | retired (`factor_or_common_and` へ統合) |
| `distribute_or_over_and_budgeted` | draft |

### 現行登録の確認

現行の登録、削除理由、SQL 到達性と統計の接続は
[2026-10-02 ルール監査](../optimizer_rule_audit.md) を参照してください。
古い解説の登録数や実装済み判定より、登録ソースと監査を優先します。
