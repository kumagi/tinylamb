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

進捗サマリ: 全 186 ファイル（基礎編 7、第 2 部 177、管理文書 2。2026-12-21 Wave C.0 Part 2 — `wave-c/c0-plan-stack` `81d3034b` 照合）の原稿を保持。現行コードの登録数は **21 論理 CBO**（うち 3 本は Wave D 単一 Memo 待ち）**+ Stage 1a RBO 7 パス + Stage 1b RBO 16 パス・44 物理・62 式**ルールです（旧 94 論理ルールの内訳: 4 本統合/撤去、6 本スカラー撤去、62 本 Stage 1b RBO 移管、`dynamic_filter_pushdown_join` および write-only `Group::dynamic_filter_keys` 撤去。`batch_nested_loop{,_outer}.md`・`sort_external_merge.md` は統合済み retired、`batch_nested_loop_{semi,anti}.md` は `{semi,anti}_nested_loop` へ改名済み、`relational_ir.md` は `derived_plan` へ同期済みとして注記）。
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

### 論理 CBO Rule(21 本; Stage 1a 7 パス + Stage 1b 16 パスは [optimizer_rule_audit.md](../optimizer_rule_audit.md) 参照)

| Rule 名 | 分類 | 状態 |
|---|---|---|
| `join_enumeration` | A 結合順序 | draft |
| `join_commutativity` | A 結合順序 | draft |
| `join_associativity_left` | A 結合順序 | draft |
| `join_associativity_right` | A 結合順序 | draft |
| `push_projection_through_join` | D Projection | draft |
| `union_to_union_all_plus_distinct` | J 集合演算（Wave D 待ち） | draft |
| `setop_to_existence_join` | H 結合種別（Wave D 待ち） | [統合後](part2-rules/logical/setop_to_existence_join.md)（旧: [INTERSECT](part2-rules/logical/intersect_to_semijoin.md)・[EXCEPT](part2-rules/logical/except_to_antijoin.md)） |
| `distinct_and_group_by_interchange` | F 集約 | draft |
| `unique_semi_to_inner` | H 結合種別 | draft |
| `right_to_left_outer_join` | H 結合種別 | draft |
| `full_outer_join_decomposition` | H 結合種別 | draft |
| `outer_join_associativity` | A 結合順序 | draft |
| `semi_join_inner_join_reorder` | A 結合順序（旧 `push_semi_join_through_inner_join` 統合） | draft |
| `semi_join_commutativity` | A 結合順序 | draft |
| `in_list_to_semi_join` | H 結合種別 | draft |
| `or_to_union` | 現行登録 | draft |
| `inner_join_to_semijoin_idempotent_aggs` | F 集約 | draft |
| `eager_aggregation_over_join` | F 集約 | draft |
| `aggregate_union_transpose` | F 集約（旧 `disjoint_union_group_by_bypass` 統合） | draft |
| `self_join_agg_to_window` | G ウィンドウ（Wave D 待ち） | [draft](part2-rules/logical/self_join_agg_to_window.md) |
| `eager_distinct_below_join` | F 集約（旧 `distinct_eager_over_join` + `eager_distinct_fact_keys_before_join` 統合） | draft |

*(Stage 1a RBO 7 パス（`plan/optimizer.cpp`）: `outer_join_reduce`, `unused_join_elim`, `scalar_and_filter_simplify`, `equivalence_class_propagate`, `order_by_normalize`, `outer_join_on_pushdown`, `disjunctive_envelope`。Stage 1b RBO 16 パス（`plan/normalize/rbo_passes.cpp`）: `apply_decorrelate`, `simplify_selections_and_joins`, `outer_join_reduce_tree`, `outer_to_anti`, `push_filter_through_ops`, `push_filter_to_scan`, `tree_equivalence_propagate`, `simplify_projections`, `simplify_aggregates`, `eliminate_redundant_distinct`, `simplify_sorts_and_limits`, `push_limit_topn_through_proj`, `push_limit_topn_through_union_all`, `push_limit_topn_through_join`, `simplify_and_schedule_windows`, `simplify_setops_unnest_cte`。旧 62 本の論理 RBO 章 `part2-rules/logical/*.md` は Stage 1b の解説資料として保持。撤去済み: `dynamic_filter_pushdown_join`、`filter_aggregate_pushdown`、スカラー 6 本。)*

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
