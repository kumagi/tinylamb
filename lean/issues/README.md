# SQL 最適化・正しさの証明課題

このディレクトリは、コア 29 件の最適化証明の仕様監査（[AUDIT.md](AUDIT.md)・[RESULTS.md](RESULTS.md)）、SQL 機能拡張の提案仕様 7 件（[proposals/README.md](proposals/README.md)）、および現行 RDBMS の正しさ検証記録（[research/database-correctness.md](research/database-correctness.md)）を保持します。

全モジュールは `TinylambOpt/{Algebra,Optimizer,Execution,JitSimd,TextMatch,Storage,Transactions}/` および `flock/` に整理されており、`bash scripts/verify_lean_goals.sh`（`lake build` + `lake exe demo` + `CheckProofs.lean` 公理監査 + `check_unimported_proofs.py` 衛生検査）で全件検証されます。

## コア課題モジュール一覧

### Optimizer（論理書き換え・フィルタ順）
- [エラーを保って安いフィルタを前に移す](../TinylambOpt/Optimizer/FilterEvalOrder.lean) — `filter_eval_order_sound`

### Execution（集約・結合・行選択・Top-N・Window）
- [検査付き SUM を結合前に移せる値域](../TinylambOpt/Execution/CheckedEagerSum.lean) — `sql_checked_sum_reaggregation`, `sql_checked_eager_sum_sound`
- [相関 NOT IN を NULL 対応のマーク結合にする](../TinylambOpt/Execution/NullableMarkJoin.lean) — `nullable_mark_join_sound`
- [LEFT JOIN の OR 条件を排他的な等値結合に分解する](../TinylambOpt/Execution/OuterOrBranches.lean) — `outer_or_branches_sound`
- [有界 ROWS フレームのための前後行だけを残す](../TinylambOpt/Execution/WindowHalo.lean) — `window_halo_sound`
- [WITH TIES の候補を結合前に絞る](../TinylambOpt/Execution/OuterFetchTies.lean) — `sql_outer_fetch_ties_sound`
- [複合順序キーの上界で Top-N の残りブロックを飛ばす](../TinylambOpt/Execution/TopNBlockFence.lean) — `topn_block_fence_sound`
- [選択ビットから連続区間だけをデコードする](../TinylambOpt/Execution/MaskToRanges.lean) — `mask_to_ranges_sound`
- [疎な行番号と密なビットマスクをバッチ途中で切り替える](../TinylambOpt/Execution/AdaptiveSelection.lean) — `adaptive_selection_sound`
- [popcount と prefix rank による安定 SIMD 圧縮](../TinylambOpt/Execution/RankScatter.lean) — `rank_scatter_sound`
- [LIMIT を満たした後の SIMD レーンのエラーを抑える](../TinylambOpt/Execution/LimitErrorFrontier.lean) — `limit_error_frontier_sound`

### JitSimd（分岐なし JIT・SIMD）
- [複数のエラーマスクから逐次評価と同じ最初の失敗を返す](../TinylambOpt/JitSimd/FirstErrorBallot.lean) — `first_error_ballot_sound`
- [符号付き区間の二比較を unsigned の一比較にする](../TinylambOpt/JitSimd/SimdInRange.lean) — `simd_in_range_sound`, `int64_range_lowering`
- [同じグループを指す SIMD レーンの加算をまとめる](../TinylambOpt/JitSimd/SimdGroupConflicts.lean) — `simd_group_conflicts_sound`
- [JIT の途中フォールバックで集約を二重計上しない](../TinylambOpt/JitSimd/DeoptResume.lean) — `deopt_resume_sound`
- [マスク付き末尾ロードの値とアクセス範囲を同時に証明する](../TinylambOpt/JitSimd/MaskedLoadTail.lean) — `masked_load_tail_sound`

### TextMatch（LIKE・正規表現のネイティブ化）
- [任意個の % 区切りリテラルを順次検索にコンパイルする](../TinylambOpt/TextMatch/LikeSegmentChain.lean) — `anchored_chain_iff`
- [UTF-8 の _ を含む LIKE の ASCII 高速経路](../TinylambOpt/TextMatch/LikeUnderscore.lean) — `raw_like_fast_sound`
- [ワードをまたぐ Shift-And による %literal% 検索](../TinylambOpt/TextMatch/LikeShiftAnd.lean) — `shift_and_contains`
- [必須 trigram がないブロックを LIKE 検索から外す](../TinylambOpt/TextMatch/TrigramSkip.lean) — `raw_trigram_skip`
- [正規表現から必須リテラルを抽出して行を先に落とす](../TinylambOpt/TextMatch/RegexMandatoryLiteral.lean) — `mandatory_search_sound`
- [小さな正規表現 NFA を一語のビット状態で実行する](../TinylambOpt/TextMatch/RegexBitsetNfa.lean) / [端から端の検索同値](../TinylambOpt/TextMatch/ThompsonSearch.lean) — `compiled_search_iff`
- [キャプチャの開始・終了位置と選択優先順位を保存する](../TinylambOpt/TextMatch/RegexCapturePriority.lean) — `searchSpan_iff`
- [長い一行の正規表現検索をブロック要約で合成する](../TinylambOpt/TextMatch/DfaBlockSummary.lean) — `chunked_rows_reset`

### Storage & Transactions（ブロック枝刈り・MVCC・リカバリ）
- [参照された辞書値だけで述語を一度ずつ評価する](../TinylambOpt/Storage/LazyDictionary.lean) — `lazy_dictionary_sound`
- [更新差分を含むスナップショットでのブロック除外](../TinylambOpt/Storage/SnapshotZoneMap.lean) — `snapshot_skip_with_deletes`
- [三値とエラーを含む複合述語のブロック判定](../TinylambOpt/Storage/BlockKleene.lean) — `dictionary_block_skip`
- [二つの Bloom ビット集合からマッチ不能なブロックを判定する](../TinylambOpt/Storage/BloomBlockIntersection.lean) — `nullSafeSkip_sound`
- [RLE のランと可視行マスクを交差して走査を省く](../TinylambOpt/Storage/RleRunSkip.lean) — `validated_run_scan`
- [MVCC コンパクションとリーダ pin の版保持](../TinylambOpt/Transactions/MvccCompactionPin.lean)（旧 `LateGatherVersions` を包含）
- [現行 RDBMS の正しさ検証（16 モジュール・107 命題）](research/database-correctness.md) → [`TinylambOpt/Transactions/Correctness/`](../TinylambOpt/Transactions/Correctness/)
