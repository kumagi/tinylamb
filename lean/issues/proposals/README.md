# 新規提案: SQL 拡充に効く命題

SQL 機能追加・オプティマイザ拡張の前に固定しておくべき三値論理・NULL・同率・エラー順序の契約を 7 件に整理し、各カテゴリの単一モジュールへ仕様と証明を統合しています（自明だった `collation-key-canonicalization` は整理時に削除済み）。

## 一覧

- [GROUPING SETS を最細粒度の状態から合成する](grouping-sets-state-reuse.md) → [`Execution/GroupingSetsReuse.lean`](../../TinylambOpt/Execution/GroupingSetsReuse.lean)
- [FILTER 付き集約の段階評価と分割結合](filter-aggregate-contract.md) → [`Execution/FilterAggregateContract.lean`](../../TinylambOpt/Execution/FilterAggregateContract.lean)
- [DISTINCT 集約のマージ契約](distinct-agg-merge-contract.md) → [`Optimizer/DistinctAggMergeContract.lean`](../../TinylambOpt/Optimizer/DistinctAggMergeContract.lean)
- [非対応式の Tier 分割と生成コードの翻訳検証](generated-expr-tier-split.md) → [`JitSimd/GeneratedExprTierSplit.lean`](../../TinylambOpt/JitSimd/GeneratedExprTierSplit.lean)
- [QUALIFY と WHERE の交換条件](qualify-pushdown.md) → [`Optimizer/QualifyPushdown.lean`](../../TinylambOpt/Optimizer/QualifyPushdown.lean)
- [DISTINCT ON を group ごと top-1 状態に落とす](distinct-on-top1.md) → [`Execution/DistinctOnTop1.lean`](../../TinylambOpt/Execution/DistinctOnTop1.lean)
- [順序集合集約 PERCENTILE_DISC の二つの定義](ordered-set-percentile.md) → [`Execution/OrderedSetPercentile.lean`](../../TinylambOpt/Execution/OrderedSetPercentile.lean)

各提案の検証状況は [RESULTS.md](RESULTS.md) に記録しています。
