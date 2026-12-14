# Lean モジュールの検証記録

元の課題に対する達成範囲と修正後の定理は [仕様監査](AUDIT.md) を参照してください。
全モジュール（`TinylambOpt.*` および `flock.*`）のカーネル公理監査（`sorryAx`・独自 `axiom`・`native_decide` ゼロ）と 100% import カバレッジ検査は `bash scripts/verify_lean_goals.sh` で一括実行されます。

## 仕様監査で追加した回帰テストと定理

| 課題 | 検証した観測結果 |
| --- | --- |
| Thompson NFA | `alternation_keeps_both_singletons` は両枝の受理を検査する。`alternation_does_not_accept_left_prefix` は `(ab または c)` が単独の a、b を拒否し、abx の途中で受理することを検査する。`compiled_search_iff` は全 AST と全入力で元の言語の部分一致まで証明する。 |
| 貪欲な探索 | `greedy_backtracks_before_final_literal` は候補が [2, 1, 0] で、ab 上の .*b が位置 2 で終わることを検査する。候補列の被覆と降順も全長で証明した。 |
| 検査付き SUM | `sql_checked_sum_reaggregation` は実在キーから作る部分・最終グループの bag を比較する。`sql_sum_null_unmatched_regression` と `sql_sum_unmatched_overflow_regression` は全 NULL のグループ、消えるグループ、範囲条件を外したときの早すぎる失敗を区別する。 |
| LEFT JOIN と WITH TIES | `sql_outer_fetch_ties_sound` は三値 ON の leftOuterJoin の出力列を比較する。`mixed_boundary_regression` と `unmatched_null_ties_regression` は未マッチの補完、右の重複、NULL の境界を固定する。 |

## 登録済みコアモジュールと反例

| issue | Lean ファイル | 主定理 | 反例 / 境界定理 |
| --- | --- | --- | --- |
| `deopt-resume` | `TinylambOpt/JitSimd/DeoptResume.lean` | `deopt_resume_sound` | `restart_from_batch_head_unsound` |
| `first-error-ballot` | `TinylambOpt/JitSimd/FirstErrorBallot.lean` | `first_error_ballot_sound` | `op_first_is_wrong` |
| `like-shift-and` | `TinylambOpt/TextMatch/LikeShiftAnd.lean` | `like_shift_and_sound` | `no_reset_spurious_match`, `boundary_widths` |
| `limit-error-frontier` | `TinylambOpt/Execution/LimitErrorFrontier.lean` | `limit_error_frontier_sound`, `limit_error_frontier_batches_sound` | `limit_zero_evaluates_nothing`, `pass_then_error_at_k1`, `error_then_pass_at_k1` |
| `masked-load-tail` | `TinylambOpt/JitSimd/MaskedLoadTail.lean` | `masked_load_tail_sound` | `full_width_load_reads_unassigned`, `full_width_load_violates_tail_access` |
| `regex-bitset-nfa` | `TinylambOpt/TextMatch/RegexBitsetNfa.lean` | `regex_bitset_nfa_sound`, `regex_bitset_nfa_accepts` | `start_injection_once_is_wrong` |
| `simd-group-conflicts` | `TinylambOpt/JitSimd/SimdGroupConflicts.lean` | `simd_group_conflicts_sound` | `naive_gather_add_scatter_loses_increments`, `all_null_group_sum_is_not_zero` |
| `topn-block-fence` | `TinylambOpt/Execution/TopNBlockFence.lean` | `topn_block_fence_sound` | `mixed_order_boundary_example`, `with_ties_equal_boundary_kept_example`, `nulls_placement_example` |

## 検証コマンド

```bash
cd lean && bash scripts/verify_lean_goals.sh
```
